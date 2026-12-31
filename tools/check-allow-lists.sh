#!/usr/bin/env bash
# Fails when a change removes a name from an allow-list: tests/kafka-conformance/manifester.allow and
# tools/compat/*/tests.allow and tests.tls.allow. Adding names is fine. A name is the first word of a line that is not
# blank and does not start with #.
#   tools/check-allow-lists.sh [base-ref]
# The working tree is compared with the base ref: the argument, else $BASE_REF, else the merge base of
# HEAD and main. Without a .git folder (the build machine) it prints that it skipped and exits 0.
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ ! -e .git ]]; then
    echo "check-allow-lists: skipped, no .git here"
    exit 0
fi

base="${1:-${BASE_REF:-}}"
if [[ -z "$base" ]]; then
    base="$(git merge-base HEAD main)" || {
        echo "check-allow-lists: no merge base of HEAD and main; pass a base ref or set BASE_REF" >&2
        exit 1
    }
fi
git rev-parse --verify --quiet "$base^{commit}" >/dev/null || {
    echo "check-allow-lists: $base is not a commit" >&2
    exit 1
}

names() { { grep -Ev '^[[:space:]]*(#|$)' || true; } | awk '{print $1}' | LC_ALL=C sort -u; }

removed=0
files="$(git ls-tree -r --name-only "$base" tests tools |
    grep -E '^(tests/kafka-conformance/manifester\.allow|tools/compat/[^/]+/tests(\.tls)?\.allow)$' || true)"
while IFS= read -r file; do
    [[ -n "$file" ]] || continue
    now=""
    if [[ -f "$file" ]]; then now="$(names <"$file")"; fi
    gone="$(LC_ALL=C comm -23 <(git show "$base:$file" | names) <(printf '%s\n' "$now" | sed '/^$/d'))"
    if [[ -n "$gone" ]]; then
        echo "check-allow-lists: names removed from $file since ${base:0:10}:" >&2
        printf '  %s\n' $gone >&2
        removed=1
    fi
done <<<"$files"

if (( removed )); then exit 1; fi
echo "check-allow-lists: no name removed since ${base:0:10}"
