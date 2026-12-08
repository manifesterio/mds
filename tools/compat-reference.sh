#!/usr/bin/env bash
# Runs the conformance suite and the four external suites against the reference broker, Apache Kafka
# 3.9.1. By default only the ceiling runs: franz-go, librdkafka and kafka-java run only the tests named
# in their reference.pass (MODE=ceiling) and fail if one of them does not pass; passing names outside
# it are printed and do not fail. kafka-cli and the conformance suite are small and run whole, and
# must equal their reference.pass.
# FULL=1 runs every candidate of every suite and fails if any suite's passing names differ from its
# reference.pass as it was when this script started; use it for a version bump or a big release.
# Each suite gets a fresh broker, started with the settings that suite was proven with. The full runs
# rewrite reference.pass; this script puts the starting copy back, so a run never changes the tree.
#   [FULL=1] tools/compat-reference.sh [suite...]    suites: conformance franz-go librdkafka kafka-cli kafka-java
set -uo pipefail

cd "$(dirname "$0")/.."

all=(conformance franz-go librdkafka kafka-cli kafka-java)
suites=("${all[@]}")
(( $# )) && suites=("$@")
scratch="$(mktemp -d)"
trap 'tools/kafka-reference.sh stop >/dev/null 2>&1; rm -rf "$scratch"' EXIT

pass_file() {
    case "$1" in
        conformance) echo tests/kafka-conformance/reference.pass ;;
        *) echo "tools/compat/$1/reference.pass" ;;
    esac
}

failed=()
for suite in "${suites[@]}"; do
    file="$(pass_file "$suite")"
    [[ -f "$file" ]] || { echo "compat-reference: unknown suite $suite" >&2; exit 2; }
    cp "$file" "$scratch/$suite.pass"
    mode=reference
    run_ok=1
    suite_start=$SECONDS
    echo "== $suite: starting the reference broker"
    tools/kafka-reference.sh stop >/dev/null 2>&1
    partitions=""
    [[ "$suite" == librdkafka ]] && partitions=4
    if ! KAFKA_NUM_PARTITIONS="$partitions" tools/kafka-reference.sh start; then
        failed+=("$suite (broker did not start)")
        continue
    fi
    if [[ "$suite" == conformance ]]; then
        tools/conformance-reference.sh || { failed+=("$suite (run failed)"); run_ok=0; }
    else
        if [[ -z "${FULL:-}" ]]; then
            case "$suite" in franz-go|librdkafka|kafka-java) mode=ceiling ;; esac
        fi
        MODE="$mode" "tools/compat/$suite/run.sh" || { failed+=("$suite (run failed)"); run_ok=0; }
    fi
    tools/kafka-reference.sh stop >/dev/null 2>&1
    echo "== $suite: $((SECONDS - suite_start)) s"
    if ! diff -u "$scratch/$suite.pass" "$file" >"$scratch/$suite.diff"; then
        echo "== $suite: results differ from reference.pass (- committed, + this run)"
        cat "$scratch/$suite.diff"
        failed+=("$suite (results differ)")
    elif (( run_ok )); then
        if [[ "$mode" == ceiling ]]; then
            echo "== $suite: every ceiling name passed"
        else
            echo "== $suite: results equal reference.pass"
        fi
    fi
    cp "$scratch/$suite.pass" "$file"
done

if (( ${#failed[@]} )); then
    echo "compat-reference: FAILED: ${failed[*]}" >&2
    exit 1
fi
if [[ -n "${FULL:-}" ]]; then echo "compat-reference: all suites equal their reference.pass"; else echo "compat-reference: every ceiling name passes"; fi
echo "compat-reference: total $SECONDS s"
