#!/usr/bin/env bash
# Verifies the crate dependency direction using cargo metadata.
#   pulicat-core                  : normal dependencies are exactly serde and postcard (no dev or
#                                   build dependencies), and its whole normal dependency tree
#                                   contains none of the denied crates (async runtimes, rand, clocks, uuid)
#   pulicat-sim, pulicat-adapters : may depend on pulicat-core only (no other internal crate)
#   pulicat-server                : must not depend on pulicat-sim
set -euo pipefail

cd "$(dirname "$0")/.."

metadata="$(cargo metadata --format-version 1 --no-deps)"

# Prints one line per dependency edge: "<package> <dependency-name> <dep-kind>"
edges="$(printf '%s' "$metadata" | python3 -I -c '
import json, sys
meta = json.load(sys.stdin)
for pkg in meta["packages"]:
    for dep in pkg["dependencies"]:
        kind = dep.get("kind") or "normal"
        print(pkg["name"], dep["name"], kind)
')"

internal="$(printf '%s' "$metadata" | python3 -I -c '
import json, sys
meta = json.load(sys.stdin)
print("\n".join(p["name"] for p in meta["packages"]))
')"

failures=0

fail() {
    echo "FAIL: $1" >&2
    failures=$((failures + 1))
}

is_internal() {
    grep -qxF "$1" <<<"$internal"
}

while read -r pkg dep kind; do
    [[ -z "${pkg:-}" ]] && continue
    case "$pkg" in
        pulicat-core)
            if [[ "$kind" != "normal" ]]; then
                fail "pulicat-core must have no $kind dependencies, found '$dep'"
            elif [[ "$dep" != "serde" && "$dep" != "postcard" ]]; then
                fail "pulicat-core may only depend on serde and postcard, found '$dep'"
            fi
            ;;
        pulicat-sim|pulicat-adapters)
            if is_internal "$dep" && [[ "$dep" != "pulicat-core" ]]; then
                fail "$pkg must depend only on pulicat-core, found internal crate '$dep' ($kind)"
            fi
            ;;
        pulicat-server)
            if [[ "$dep" == "pulicat-sim" ]]; then
                fail "pulicat-server must not depend on pulicat-sim ($kind)"
            fi
            ;;
    esac
done <<<"$edges"

deny_list="tokio rand rand_core getrandom time chrono uuid async-std smol"
core_tree="$(cargo tree -p pulicat-core -e normal --prefix none | awk '{print $1}' | sort -u)"
for denied in $deny_list; do
    if grep -qxF "$denied" <<<"$core_tree"; then
        fail "pulicat-core's dependency tree contains denied crate '$denied'"
    fi
done

if (( failures > 0 )); then
    echo "check-deps: $failures violation(s)" >&2
    exit 1
fi

echo "check-deps: OK"
