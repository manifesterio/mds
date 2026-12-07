#!/usr/bin/env bash
# Runs the whole conformance suite against the reference broker (Apache Kafka 3.9.1, started with
# tools/kafka-reference.sh start) and, only when every case passes, writes the names of the cases
# to tests/kafka-conformance/reference.pass.
#   tools/conformance-reference.sh [bootstrap]    bootstrap defaults to localhost:19092
set -euo pipefail

cd "$(dirname "$0")/.."

export KAFKA_TARGET=reference
export KAFKA_BOOTSTRAP="${1:-localhost:19092}"

cargo test -p mds-kafka-conformance --test it

# The cases are the listed tests that are not the suite's own checks.
cargo test -p mds-kafka-conformance --test it -- --list --format terse 2>/dev/null \
    | sed -n 's/^\(.*\): test$/\1/p' \
    | grep -v -e '^declared::' -e '^lists::' \
    | LC_ALL=C sort >tests/kafka-conformance/reference.pass.new
mv tests/kafka-conformance/reference.pass.new tests/kafka-conformance/reference.pass
echo "conformance-reference: wrote $(wc -l <tests/kafka-conformance/reference.pass | tr -d ' ') names to tests/kafka-conformance/reference.pass"
