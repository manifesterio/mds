#!/usr/bin/env bash
# Verifies the D25 dependency direction using cargo metadata.
#   pulicat-core                  : no dependencies of any kind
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
            fail "pulicat-core must have no dependencies, found '$dep' ($kind)"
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

if (( failures > 0 )); then
    echo "check-deps: $failures violation(s)" >&2
    exit 1
fi

echo "check-deps: OK"
