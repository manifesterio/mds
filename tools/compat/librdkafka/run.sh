#!/usr/bin/env bash
# Runs librdkafka's own integration tests (tests/test-runner) against a broker.
#   BOOTSTRAP_SERVERS  the broker (default localhost:19092), written to test.conf as bootstrap.servers
#   BROKERS            a space-separated list of independent brokers, in place of BOOTSTRAP_SERVERS: one
#                      worker per broker takes the next unclaimed test number (default: the one broker)
#   MODE=allow         (default) run only the tests in tests.allow; any failure, or an allowed test that
#                      reports no result (missing, skipped, crashed), fails the run
#   MODE=ceiling       run only the test numbers of reference.pass; any name in reference.pass that does
#                      not pass fails the run, and passing names outside it are printed, not failed
#   MODE=reference     run every candidate test and write the passing names, sorted, to reference.pass
#   TEST_TIMEOUT       hang guard per test number, in seconds (default 900); the runner's own per-test
#                      timeouts (test.timeout.multiplier in test.conf) apply inside it
#   TEST_TIMEOUT_MULTIPLIER  the runner's per-test timeout multiplier (default 1.0)
# The candidate set is every test the runner registers, minus the local-only tests (TEST_F_LOCAL), the
# manual ones (TEST_F_MANUAL) and the names in excluded.txt. The runner picks tests by their four-digit
# number, so each broker runs one number at a time (-p1, one test at a time); tests are judged by name.
# The source, the build and the results all live under target/compat/librdkafka.
# The runner's quick mode (-Q) is not used: it skips most sub-tests and passes the rest vacuously.
# The reference runs with KAFKA_NUM_PARTITIONS=4, as librdkafka's own CI does; manifester runs this suite
# with its cluster setting num.partitions at 4.
set -uo pipefail

LIBRDKAFKA_VERSION=v2.16.0
LIBRDKAFKA_COMMIT=c6c9973cf1b25394c58e0cade13a36f386856f77
KAFKA_VERSION=3.9.1
BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-localhost:19092}"
if [[ -n "${BROKERS:-}" ]]; then brokers=($BROKERS); else brokers=("$BOOTSTRAP_SERVERS"); fi
MODE="${MODE:-allow}"
TEST_TIMEOUT="${TEST_TIMEOUT:-900}"
TEST_TIMEOUT_MULTIPLIER="${TEST_TIMEOUT_MULTIPLIER:-1.0}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK="$HERE/../../../target/compat/librdkafka"
mkdir -p "$WORK"
WORK="$(cd "$WORK" && pwd)"
SRC="$WORK/src"
TESTS_DIR="$SRC/tests"

if [[ "$MODE" != allow && "$MODE" != ceiling && "$MODE" != reference ]]; then echo "MODE must be allow, ceiling or reference" >&2; exit 2; fi

if [[ ! -d "$SRC" ]]; then
    git clone -q --depth 1 --branch "$LIBRDKAFKA_VERSION" https://github.com/confluentinc/librdkafka.git "$SRC" || exit 1
fi
if [[ "$(git -C "$SRC" rev-parse HEAD)" != "$LIBRDKAFKA_COMMIT" ]]; then
    echo "librdkafka: $SRC is not at $LIBRDKAFKA_VERSION ($LIBRDKAFKA_COMMIT); remove it" >&2
    exit 1
fi

# the tests to judge, from the allow-list; with nothing allowed the run is only the consistency checks
allowed() { grep -Ev '^[[:space:]]*(#|$)' "$HERE/tests.allow" | awk '{print $1}' | LC_ALL=C sort -u; }
excluded() { grep -Ev '^[[:space:]]*(#|$)' "$HERE/excluded.txt" | awk '{print $1}' | LC_ALL=C sort -u; }

if [[ "$MODE" == allow ]]; then
    missing="$(LC_ALL=C comm -23 <(allowed) <(sed '/^$/d' "$HERE/reference.pass" | LC_ALL=C sort -u))"
    if [[ -n "$missing" ]]; then
        echo "tests.allow names not in reference.pass:" >&2; echo "$missing" >&2; exit 1
    fi
fi

# the fewest optional features: no SSL, no SASL/GSSAPI, no libcurl (so no OAuth OIDC)
if [[ ! -x "$TESTS_DIR/test-runner" ]]; then
    (cd "$SRC" && ./configure --disable-ssl --disable-gssapi --disable-curl >"$WORK/build.log" 2>&1 &&
        make -j2 libs >>"$WORK/build.log" 2>&1 &&
        make -j2 -C tests build >>"$WORK/build.log" 2>&1) ||
        { echo "librdkafka: build failed, see $WORK/build.log" >&2; exit 1; }
fi

# registered tests: "name flags", from the runner's table in tests/test.c
registered() {
    awk '/^struct test tests\[\]/{f=1; next} f && /^};/{exit} f' "$TESTS_DIR/test.c" | tr '\n' ' ' |
        sed 's/_TEST(/\n_TEST(/g' | grep '^_TEST(' |
        sed -E 's/^_TEST\(([A-Za-z0-9_]+),[[:space:]]*(.*)$/\1 \2/' |
        awk '{ flags = ($0 ~ /TEST_F_LOCAL/ ? "L" : "") ($0 ~ /TEST_F_MANUAL/ ? "M" : ""); print $1, (flags == "" ? "-" : flags) }'
}
reg="$(registered | LC_ALL=C sort)"
bad="$(LC_ALL=C comm -13 <(awk '{print $1}' <<<"$reg") <(excluded))"
if [[ -n "$bad" ]]; then echo "excluded.txt names no registered test:" >&2; echo "$bad" >&2; exit 1; fi
candidates="$(awk '$2 == "-" {print $1}' <<<"$reg" | LC_ALL=C sort | LC_ALL=C comm -23 - <(excluded))"

case "$MODE" in
    allow) names="$(allowed)" ;;
    ceiling) names="$(sed '/^$/d' "$HERE/reference.pass" | LC_ALL=C sort -u)" ;;
    *) names="$candidates" ;;
esac
unknown="$(LC_ALL=C comm -23 <(printf '%s\n' "$names" | sed '/^$/d') <(printf '%s\n' "$candidates"))"
if [[ -n "$unknown" ]]; then echo "not candidate tests:" >&2; echo "$unknown" >&2; exit 1; fi

export TEST_KAFKA_VERSION="$KAFKA_VERSION"
export DYLD_LIBRARY_PATH="$SRC/src:$SRC/src-cpp" LD_LIBRARY_PATH="$SRC/src:$SRC/src-cpp"

# prefer coreutils timeout(1) as the hang guard when present
guard=(); for t in timeout gtimeout; do command -v "$t" >/dev/null && { guard=("$t" "$TEST_TIMEOUT"); break; }; done

results="$WORK/results.txt"; : >"$results"
extra="$WORK/extra.txt"; : >"$extra"
rm -rf "$WORK"/claims.*; claims="$WORK/claims.$$"; mkdir -p "$claims"
mkdir -p "$WORK/logs"
start=$SECONDS
nums="$(awk '{sub(/_.*/, ""); print}' <<<"$names" | sort -u)"

# worker BROKER SUFFIX: run, against BROKER, every test number that no other worker has claimed
worker() {
    local conf="$WORK/test$2.conf" table="$WORK/table$2.txt" num log name state status
    printf 'bootstrap.servers=%s\ntest.timeout.multiplier=%s\n' "$1" "$TEST_TIMEOUT_MULTIPLIER" >"$conf"
    export RDKAFKA_TEST_CONF="$conf"
    for num in $nums; do
        mkdir "$claims/$num" 2>/dev/null || continue    # atomic: one worker gets each number
        log="$WORK/logs/$num.log"
        # the runner matches TESTS by test number and its table lists every test of that number
        (cd "$TESTS_DIR" && TESTS="$num" ${guard[@]+"${guard[@]}"} ./test-runner -p1 -L) >"$log" 2>&1
        sed $'s/\x1b\\[[0-9;]*m//g' "$log" | grep -E '^\| ' | awk -F'|' '{gsub(/ /, "", $2); gsub(/ /, "", $3); print $2, $3}' >"$table"
        if [[ "$MODE" == ceiling ]]; then
            # passing names of this number that are outside the ceiling, for information
            awk -v n="$num" '$2 == "PASSED" && index($1, n "_") == 1 {print $1}' "$table" |
                grep -vxF -f <(printf '%s\n' "$names") >>"$extra"
        fi
        for name in $(grep -E "^${num}_" <<<"$names"); do
            state="$(awk -v n="$name" '$1 == n {print $2}' "$table")"
            case "$state" in
                PASSED) status=PASS ;;
                FAILED) status=FAIL ;;
                SKIPPED) status=SKIP ;;
                *) status=NORESULT ;;
            esac
            echo "$name $status" >>"$results"
            echo "$name $status ($((SECONDS - start)) s)"
        done
    done
}

# the workers ignore Ctrl-C (background jobs do); without the claims directory they claim nothing more
trap 'rm -rf "$claims"; exit 130' INT TERM
i=0
for broker in "${brokers[@]}"; do
    i=$((i + 1))
    if (( i == 1 )); then first="$broker"; else worker "$broker" "-$i" & fi
done
worker "$first" ""
wait
trap - INT TERM
# a worker that died leaves names without a result; they must not go unjudged
for name in $names; do
    grep -q "^$name " "$results" || echo "$name NORESULT" >>"$results"
done

passed=$(grep -c ' PASS$' "$results"); failed=$(grep -c ' FAIL$' "$results")
skipped=$(grep -c ' SKIP$' "$results"); noresult=$(grep -c ' NORESULT$' "$results")
if [[ "$MODE" == reference ]]; then
    grep ' PASS$' "$results" | awk '{print $1}' | LC_ALL=C sort >"$HERE/reference.pass"
    echo "candidates: $(wc -l <<<"$candidates" | tr -d ' '), skipped: $skipped, excluded: $(excluded | wc -l | tr -d ' '), local-only: $(awk '$2 ~ /L/' <<<"$reg" | wc -l | tr -d ' '), manual: $(awk '$2 ~ /M/ && $2 !~ /L/' <<<"$reg" | wc -l | tr -d ' ')"
    echo "run time: $((SECONDS - start)) s"
fi
echo "librdkafka $LIBRDKAFKA_VERSION ($MODE) against ${brokers[*]}: passed $passed, failed $failed, no result $((noresult + skipped))"
if [[ "$MODE" == ceiling && -s "$extra" ]]; then echo "passing outside the ceiling: $(tr '\n' ' ' <"$extra")"; fi
if [[ "$MODE" != reference ]]; then
    grep -vE ' PASS$' "$results" | awk '{print "not passing: " $1}' >&2
    (( failed == 0 && noresult == 0 && skipped == 0 )) || exit 1
fi
