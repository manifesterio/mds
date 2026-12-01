#!/usr/bin/env bash
# Fails if the modules of pulicat/core/src depend on each other in a cycle. A module is a
# foo.rs file or a foo/ directory. A depends on B when A's non-test code names an item declared
# in B through a `use crate::...;` statement or a `crate::item` path. `graph` prints the edges.
set -euo pipefail
cd "$(dirname "$0")/.."
src="${CORE_SRC:-pulicat/core/src}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
mod_of() { local m="${1#"$src"/}"; m="${m%%/*}"; echo "${m%.rs}"; }
body() { sed '/^#\[cfg(test)\]$/,$d' "$1"; }
files="$(find "$src" -name '*.rs' ! -name lib.rs | sort)"
for f in $files; do
    m="$(mod_of "$f")"
    echo "$m $m"
    body "$f" | sed -nE 's/^(pub(\([a-z]+\))? )?(struct|enum|fn|const|trait|type) +([A-Za-z_0-9]+).*/\4 '"$m"'/p'
    body "$f" | awk -v m="$m" '/^(newtype|bounded_bytes|name)!\($/ { w = 1; next }
        w && /^[[:space:]]+[A-Za-z_]/ { sub(/^[[:space:]]+/, ""); sub(/[^A-Za-z_0-9].*/, ""); print $0, m; w = 0 }'
done >"$tmp/decls"
for f in $files; do
    body "$f" | grep -v '^[[:space:]]*//' | tr '\n' ' ' | { grep -oE 'use crate::[^;]*;|crate::[A-Za-z_0-9]+' || true; } |
        { grep -oE '[A-Za-z_][A-Za-z_0-9]*' || true; } | sort -u |
        awk -v m="$(mod_of "$f")" 'NR==FNR { d[$1] = $2; next } ($1 in d) && d[$1] != m { print m, d[$1] }' "$tmp/decls" -
done | sort -u >"$tmp/edges"
[[ "${1:-}" == graph ]] && cat "$tmp/edges"
awk 'function dfs(n,   k, c, i, j, s) {
        st[n] = 1; path[++depth] = n; c = split(g[n], k, " ")
        for (i = 1; i <= c; i++) {
            if (st[k[i]] == 1) {
                s = ""; for (j = 1; j <= depth; j++) if (path[j] == k[i] || s != "") s = s path[j] " -> "
                print "module cycle: " s k[i] > "/dev/stderr"; bad = 1
            } else if (!st[k[i]]) dfs(k[i])
        }
        st[n] = 2; depth--
    }
    { g[$1] = g[$1] " " $2 }
    END { for (n in g) if (!st[n]) dfs(n); exit bad }' "$tmp/edges"
echo "module cycles: none"
