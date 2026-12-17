#!/usr/bin/env bash
# Runs franz-go's pkg/kgo tests against a broker.
#   BOOTSTRAP_SERVERS  the broker (default localhost:19092), passed to the tests as KGO_SEEDS
#   MODE=allow         (default) run only the tests in tests.allow; any failure, or an allowed test that
#                      reports no result (missing, skipped, crashed), fails the run
#   MODE=ceiling       run only the tests in reference.pass; any of them that does not pass fails the run
#   MODE=reference     run every test of pkg/kgo and write the passing names, sorted, to reference.pass
#   TEST_TIMEOUT       per-test timeout (default 5m)
#   KGO_TEST_RECORDS   records per test (default 10000, as upstream's CI)
# The source, the Go caches and the results all live under target/compat/franz-go. Tests run one at a
# time, each in its own process, so a hang or a panic costs one test and not the rest. pkg/kadm has no
# test that talks to a broker, so it is not in the candidate set.
set -uo pipefail

FRANZ_GO_VERSION=v1.22.4
FRANZ_GO_COMMIT=6cce2748b5a8f385506a35248dc5225bf9d0d3e3   # the commit the annotated tag points at
BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-localhost:19092}"
MODE="${MODE:-allow}"
TEST_TIMEOUT="${TEST_TIMEOUT:-5m}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK="$HERE/../../../target/compat/franz-go"
mkdir -p "$WORK"
WORK="$(cd "$WORK" && pwd)"
SRC="$WORK/src"

export GOPATH="$WORK/gopath" GOMODCACHE="$WORK/gomodcache" GOCACHE="$WORK/gocache"
export GOFLAGS=-p=2 GOTOOLCHAIN=local

if [[ ! -d "$SRC" ]]; then
    git clone -q --depth 1 --branch "$FRANZ_GO_VERSION" https://github.com/twmb/franz-go.git "$SRC" || exit 1
fi
if [[ "$(git -C "$SRC" rev-parse HEAD)" != "$FRANZ_GO_COMMIT" ]]; then
    echo "franz-go: $SRC is not at $FRANZ_GO_VERSION ($FRANZ_GO_COMMIT); remove it" >&2
    exit 1
fi

allowed() { grep -Ev '^[[:space:]]*(#|$)' "$HERE/tests.allow" | awk '{print $1}' | LC_ALL=C sort -u; }

if [[ "$MODE" == allow ]]; then
    missing="$(LC_ALL=C comm -23 <(allowed) <(sed '/^$/d' "$HERE/reference.pass" | LC_ALL=C sort -u))"
    if [[ -n "$missing" ]]; then
        echo "tests.allow names not in reference.pass:" >&2; echo "$missing" >&2; exit 1
    fi
elif [[ "$MODE" != reference && "$MODE" != ceiling ]]; then
    echo "MODE must be allow, ceiling or reference" >&2; exit 2
fi

BIN="$WORK/kgo.test"
(cd "$SRC/pkg/kgo" && go test -c -o "$BIN" .) || { echo "franz-go: build failed" >&2; exit 1; }

all="$("$BIN" -test.list '^Test' | LC_ALL=C sort)"
case "$MODE" in
    allow) names="$(allowed)" ;;
    ceiling) names="$(sed '/^$/d' "$HERE/reference.pass" | LC_ALL=C sort -u)" ;;
    *) names="$all" ;;
esac

export KGO_SEEDS="$BOOTSTRAP_SERVERS" KGO_TEST_RF=1 KGO_LOG_LEVEL=none
export KGO_TEST_RECORDS="${KGO_TEST_RECORDS:-10000}"
results="$WORK/results.txt"; : >"$results"
mkdir -p "$WORK/logs"
start=$SECONDS
for name in $names; do
    if ! grep -qxF "$name" <<<"$all"; then echo "$name NORESULT" >>"$results"; continue; fi
    log="$WORK/logs/$name.log"
    # run inside the source directory: some tests read files relative to the package
    (cd "$SRC/pkg/kgo" && "$BIN" -test.run "^${name}\$" -test.v -test.count=1 -test.timeout "$TEST_TIMEOUT") >"$log" 2>&1
    status="$(grep -E "^--- (PASS|FAIL|SKIP): ${name} " "$log" | head -1 | sed -E 's/^--- ([A-Z]+):.*/\1/')"
    if [[ -z "$status" ]]; then
        if grep -q 'panic: test timed out' "$log"; then status=FAIL; else status=NORESULT; fi
    fi
    echo "$name $status" >>"$results"
    echo "$name $status ($((SECONDS - start)) s)"
done

passed=$(grep -c ' PASS$' "$results"); failed=$(grep -c ' FAIL$' "$results")
noresult=$(grep -cvE ' (PASS|FAIL)$' "$results")
if [[ "$MODE" == reference ]]; then
    grep ' PASS$' "$results" | awk '{print $1}' | LC_ALL=C sort >"$HERE/reference.pass"
    echo "skipped: $(grep -c ' SKIP$' "$results")"
fi
echo "franz-go $FRANZ_GO_VERSION ($MODE) against $BOOTSTRAP_SERVERS: passed $passed, failed $failed, no result $noresult"
if [[ "$MODE" != reference ]]; then
    grep -vE ' PASS$' "$results" | awk '{print "not passing: " $1}' >&2
    (( failed == 0 && noresult == 0 )) || exit 1
fi
