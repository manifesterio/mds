#!/usr/bin/env bash
# Runs the conformance suite and the four external suites against the reference broker, Apache Kafka
# 3.9.1. By default only the ceiling runs: franz-go, librdkafka and kafka-java run only the tests named
# in their reference.pass (MODE=ceiling) and fail if one of them does not pass; passing names outside
# it are printed and do not fail. kafka-cli and the conformance suite are small and run whole, and
# must equal their reference.pass. kafka-cli-tls is kafka-cli over the broker's TLS listener, with
# files of its own, reference.tls.pass; it and the conformance suite get a broker that has one.
# FULL=1 runs every candidate of every suite and fails if any suite's passing names differ from its
# reference.pass as it was when this script started; use it for a version bump or a big release.
# Each suite gets its own fresh broker (container mds-kafka-ref-SUITE-PORT), started with the settings
# that suite was proven with; librdkafka gets 3, and runs its test numbers across them. The suites run
# side by side, except that kafka-java, which needs the memory, starts when the others have finished
# (ALL_AT_ONCE=1: with them). Each suite's output goes to target/compat-reference/SUITE.log and is
# printed whole when the suite ends. The full runs rewrite reference.pass; this script puts the starting
# copy back, also when interrupted, so a run never changes the tree.
#   [FULL=1] [ALL_AT_ONCE=1] tools/compat-reference.sh [suite...]
#   suites: conformance franz-go librdkafka kafka-cli kafka-cli-tls kafka-java
set -uo pipefail

cd "$(dirname "$0")/.."

all=(conformance franz-go librdkafka kafka-cli kafka-cli-tls kafka-java)
asked=("${all[@]}")
(( $# )) && asked=("$@")
logs=target/compat-reference

pass_file() {
    case "$1" in
        conformance) echo tests/kafka-conformance/reference.pass ;;
        kafka-cli-tls) echo tools/compat/kafka-cli/reference.tls.pass ;;
        *) echo "tools/compat/$1/reference.pass" ;;
    esac
}

ports() {
    case "$1" in
        conformance) echo 19192 ;;
        franz-go) echo 19193 ;;
        kafka-cli) echo 19194 ;;
        kafka-java) echo 19195 ;;
        librdkafka) echo 19196 19197 19198 ;;
        kafka-cli-tls) echo 19199 ;;
    esac
}

# The port of the TLS listener of a suite's broker; none for a suite that needs no TLS.
tls_port() {
    case "$1" in
        conformance) echo 19200 ;;
        kafka-cli-tls) echo 19201 ;;
    esac
}

mode_of() {
    if [[ -z "${FULL:-}" ]]; then
        case "$1" in franz-go|librdkafka|kafka-java) echo ceiling; return ;; esac
    fi
    echo reference
}

broker() { # broker start|stop SUITE PORT
    local heap="" partitions=""
    [[ "$2" == librdkafka ]] && { heap="-Xms512m -Xmx512m"; partitions=4; }
    KAFKA_REF_NAME="mds-kafka-ref-$2-$3" KAFKA_REF_PORT="$3" KAFKA_REF_HEAP="$heap" \
        KAFKA_NUM_PARTITIONS="$partitions" KAFKA_REF_TLS_PORT="$(tls_port "$2")" \
        tools/kafka-reference.sh "$1"
}

stop_brokers() { # stop_brokers SUITE
    local port
    for port in $(ports "$1"); do broker stop "$1" "$port" >/dev/null 2>&1; done
}

# One suite, in a background subshell. Exit status: 0 passed, 1 run failed, 3 broker did not start.
run_suite() {
    trap - EXIT
    local suite="$1" port brokers=() status=0
    stop_brokers "$suite"    # left over from a run that was killed
    for port in $(ports "$suite"); do
        broker start "$suite" "$port" || { stop_brokers "$suite"; exit 3; }
        brokers+=("localhost:$port")
    done
    export BOOTSTRAP_SERVERS="${brokers[0]}"
    local ca="" script="$suite"
    [[ -n "$(tls_port "$suite")" ]] &&
        ca="$PWD/target/kafka-reference-tls/mds-kafka-ref-$suite-$(ports "$suite")/cert.pem"
    if [[ "$suite" == kafka-cli-tls ]]; then
        export BOOTSTRAP_SERVERS="localhost:$(tls_port "$suite")" TLS=1 TLS_CA="$ca"
        script=kafka-cli
    fi
    # a caller's CLI_BOOTSTRAP names the host as the kafka-cli container sees it; the port is ours
    [[ -n "${CLI_BOOTSTRAP:-}" ]] && export CLI_BOOTSTRAP="${CLI_BOOTSTRAP%:*}:${BOOTSTRAP_SERVERS##*:}"
    if [[ "$suite" == conformance ]]; then
        KAFKA_TLS_BOOTSTRAP="localhost:$(tls_port "$suite")" KAFKA_TLS_CA="$ca" \
            tools/conformance-reference.sh "$BOOTSTRAP_SERVERS" || status=1
    else
        BROKERS="${brokers[*]}" MODE="$(mode_of "$suite")" "tools/compat/$script/run.sh" || status=1
    fi
    stop_brokers "$suite"
    exit "$status"
}

suites=()
for suite in "${asked[@]}"; do
    [[ -f "$(pass_file "$suite")" ]] || { echo "compat-reference: unknown suite $suite" >&2; exit 2; }
    # named twice, a suite would run against its own broker twice at once
    [[ " ${suites[*]-} " == *" $suite "* ]] || suites+=("$suite")
done

# one row per suite, by index: suites, the pid while it runs, when it began
pids=()
began=()
failed=()
scratch="$(mktemp -d)"

# tree PID: stop PID and its descendants, so that none can start another, and print them
tree() {
    local child
    kill -STOP "$1" 2>/dev/null || return 0
    echo "$1"
    for child in $(pgrep -P "$1"); do tree "$child"; done
}

cleanup() {
    trap '' INT TERM HUP
    local i procs="" waited=0
    for i in $(jobs -p); do procs="$procs $(tree "$i")"; done
    if [[ -n "${procs// /}" ]]; then
        kill -TERM $procs 2>/dev/null
        kill -CONT $procs 2>/dev/null
        while kill -0 $procs 2>/dev/null && (( waited < 10 )); do sleep 1; waited=$((waited + 1)); done
        kill -KILL $procs 2>/dev/null
    fi
    # only now that nothing writes any more: put reference.pass back, then remove the brokers, which can hang
    for i in "${!suites[@]}"; do
        [[ -f "$scratch/${suites[i]}.pass" ]] && cp "$scratch/${suites[i]}.pass" "$(pass_file "${suites[i]}")"
    done
    for i in "${!suites[@]}"; do
        [[ -n "${began[i]:-}" ]] && stop_brokers "${suites[i]}"
    done
    rm -rf "$scratch"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

finish() { # finish INDEX STATUS: print the suite's log and judge it
    local suite="${suites[$1]}" status="$2" file
    file="$(pass_file "$suite")"
    echo "== $suite: finished, its log follows"
    cat "$logs/$suite.log"
    if (( status == 3 )); then
        failed+=("$suite (broker did not start)")
        return
    fi
    (( status == 0 )) || failed+=("$suite (run failed)")
    echo "== $suite: $((SECONDS - began[$1])) s"
    if ! diff -u "$scratch/$suite.pass" "$file" >"$scratch/$suite.diff"; then
        echo "== $suite: results differ from ${file##*/} (- committed, + this run)"
        cat "$scratch/$suite.diff"
        failed+=("$suite (results differ)")
    elif (( status == 0 )); then
        if [[ "$(mode_of "$suite")" == ceiling ]]; then
            echo "== $suite: every ceiling name passed"
        else
            echo "== $suite: results equal ${file##*/}"
        fi
    fi
    cp "$scratch/$suite.pass" "$file"
}

run_together() { # run_together INDEX...: start these suites and judge each as it ends
    local i status left=$#
    (( left )) || return 0
    for i in "$@"; do
        echo "== ${suites[i]}: starting, log in $logs/${suites[i]}.log"
        began[i]=$SECONDS
        run_suite "${suites[i]}" >"$logs/${suites[i]}.log" 2>&1 </dev/null &
        pids[i]=$!
    done
    while (( left )); do
        sleep 1
        for i in "$@"; do
            [[ -n "${pids[i]}" ]] || continue
            kill -0 "${pids[i]}" 2>/dev/null && continue
            wait "${pids[i]}"
            status=$?
            pids[i]=""
            finish "$i" "$status"
            left=$((left - 1))
        done
    done
}

mkdir -p "$logs"
together=()
after=()
for i in "${!suites[@]}"; do
    cp "$(pass_file "${suites[i]}")" "$scratch/${suites[i]}.pass"
    if [[ "${suites[i]}" == kafka-java && "${ALL_AT_ONCE:-}" != 1 ]]; then after+=("$i"); else together+=("$i"); fi
done
run_together ${together[@]+"${together[@]}"}
run_together ${after[@]+"${after[@]}"}

if (( ${#failed[@]} )); then
    echo "compat-reference: FAILED: ${failed[*]}" >&2
    exit 1
fi
if [[ -n "${FULL:-}" ]]; then echo "compat-reference: all suites equal their reference.pass"; else echo "compat-reference: every ceiling name passes"; fi
echo "compat-reference: total $SECONDS s"
