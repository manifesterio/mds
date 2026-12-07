#!/usr/bin/env bash
# Verifies the crate dependency direction using cargo metadata.
#   pulicat-core                  : normal dependencies are exactly serde, postcard, rpds and crc-fast
#                                   (no dev or build dependencies), and its whole normal dependency tree
#                                   contains none of the denied crates (async runtimes, rand, clocks, uuid)
#   pulicat-contract              : normal dependencies are exactly pulicat-core (no dev or build
#                                   dependencies)
#   pulicat-sim, pulicat-adapters : the only internal crates they may depend on are pulicat-core
#                                   (any kind) and pulicat-contract (dev-dependency only)
#   pulicat-server                : must not depend on pulicat-sim
#   pulicat-proto                 : depends on no other pulicat crate
#   pulicat-cli                   : no crate depends on it
#   pulicat-server-sim            : no crate depends on it (normal, dev or build)
#   tracing-subscriber            : only the binary packages listed in log_installers may have it
#                                   as a normal dependency (dev-dependencies are fine)
#   pulicat-*                     : depends on no workspace crate outside pulicat/ (any kind)
#   mds-kafka-controller-*        : the only pulicat crate they may depend on is pulicat-proto
#   other mds-kafka-*             : depend on no pulicat crate
#   mds-kafka-protocol(-model)    : vendored; any mds-kafka-* crate may depend on them, and the pulicat-*
#                                   rule above already keeps every pulicat crate from doing so
#   outside pulicat/              : only manifester may depend on pulicat-server
#   mds-kafka-controller-core,
#   mds-kafka-broker-core         : no normal dependency on tokio, tonic, prost or any *-server crate
#                                   (they stay sans-IO)
set -euo pipefail

cd "$(dirname "$0")/.."

metadata="$(cargo metadata --format-version 1 --no-deps)"

# Prints one line per dependency edge:
# "<package> <dependency-name> <dep-kind> <package-folder> <dependency-folder>"
# Folders are relative to the workspace root; the dependency folder is "-" for a crate that is
# not a path dependency.
edges="$(printf '%s' "$metadata" | python3 -I -c '
import json, os, sys
meta = json.load(sys.stdin)
root = meta["workspace_root"]
def rel(path):
    return os.path.relpath(path, root)
for pkg in meta["packages"]:
    folder = rel(os.path.dirname(pkg["manifest_path"]))
    for dep in pkg["dependencies"]:
        kind = dep.get("kind") or "normal"
        dep_folder = rel(dep["path"]) if dep.get("path") else "-"
        print(pkg["name"], dep["name"], kind, folder, dep_folder)
')"

internal="$(printf '%s' "$metadata" | python3 -I -c '
import json, sys
meta = json.load(sys.stdin)
print("\n".join(p["name"] for p in meta["packages"]))
')"

# The packages that install a log subscriber. Add a binary package here.
log_installers="pulicat-cli manifester"

failures=0

fail() {
    echo "FAIL: $1" >&2
    failures=$((failures + 1))
}

is_internal() {
    grep -qxF "$1" <<<"$internal"
}

while read -r pkg dep kind pkg_folder dep_folder; do
    [[ -z "${pkg:-}" ]] && continue
    case "$pkg" in
        pulicat-core)
            if [[ "$kind" != "normal" ]]; then
                fail "pulicat-core must have no $kind dependencies, found '$dep'"
            elif [[ "$dep" != "serde" && "$dep" != "postcard" && "$dep" != "rpds" && "$dep" != "crc-fast" ]]; then
                fail "pulicat-core may only depend on serde, postcard, rpds and crc-fast, found '$dep'"
            fi
            ;;
        pulicat-contract)
            if [[ "$kind" != "normal" ]]; then
                fail "pulicat-contract must have no $kind dependencies, found '$dep'"
            elif [[ "$dep" != "pulicat-core" ]]; then
                fail "pulicat-contract may only depend on pulicat-core, found '$dep'"
            fi
            ;;
        pulicat-sim|pulicat-adapters)
            if [[ "$dep" == "pulicat-contract" ]]; then
                if [[ "$kind" != "dev" ]]; then
                    fail "$pkg may use pulicat-contract only as a dev-dependency, found it as a $kind dependency"
                fi
            elif is_internal "$dep" && [[ "$dep" != "pulicat-core" ]]; then
                fail "$pkg must depend only on pulicat-core and (as a dev-dependency) pulicat-contract, found internal crate '$dep' ($kind)"
            fi
            ;;
        pulicat-server)
            if [[ "$dep" == "pulicat-sim" ]]; then
                fail "pulicat-server must not depend on pulicat-sim ($kind)"
            fi
            ;;
        pulicat-proto)
            if is_internal "$dep"; then
                fail "pulicat-proto must not depend on a workspace crate, found '$dep' ($kind)"
            fi
            ;;
    esac
    if [[ "$pkg" == pulicat-* && "$dep_folder" != "-" && "$dep_folder" != pulicat/* ]]; then
        fail "$pkg must not depend on a workspace crate outside pulicat/, found '$dep' ($kind)"
    fi
    case "$pkg" in
        mds-kafka-controller-*)
            if [[ "$dep" == pulicat-* && "$dep" != "pulicat-proto" ]]; then
                fail "$pkg may use only pulicat-proto among the pulicat crates, found '$dep' ($kind)"
            fi
            ;;
        mds-kafka-*)
            if [[ "$dep" == pulicat-* ]]; then
                fail "$pkg must not depend on a pulicat crate, found '$dep' ($kind)"
            fi
            ;;
    esac
    if [[ "$dep" == "pulicat-server" && "$pkg_folder" != pulicat/* && "$pkg" != "manifester" ]]; then
        fail "$pkg must not depend on pulicat-server; only manifester may outside pulicat/ ($kind)"
    fi
    case "$pkg" in
        mds-kafka-controller-core|mds-kafka-broker-core)
            if [[ "$kind" == "normal" ]] && { [[ "$dep" =~ ^(tokio|tonic|prost)$ ]] || [[ "$dep" == *-server ]]; }; then
                fail "$pkg must stay sans-IO: no normal dependency on '$dep'"
            fi
            ;;
    esac
    if [[ "$dep" == "tracing-subscriber" && "$kind" == "normal" && " $log_installers " != *" $pkg "* ]]; then
        fail "$pkg must not have tracing-subscriber as a normal dependency; only binaries install a subscriber ($log_installers)"
    fi
    if [[ "$dep" == "pulicat-cli" ]]; then
        fail "$pkg must not depend on pulicat-cli ($kind)"
    fi
    if [[ "$dep" == "pulicat-server-sim" ]]; then
        fail "$pkg must not depend on pulicat-server-sim ($kind)"
    fi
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
