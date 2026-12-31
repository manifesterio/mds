#!/usr/bin/env bash
# Picks the gates of "All gates" that a pull request can affect, from the files it changes.
#   tools/pick-gates.sh <FILES    one changed file per line; prints "run GATE: why" or
#                                 "skip GATE: why" for every gate, in the order they run
#   tools/pick-gates.sh all       prints "run" for every gate
# CHECK_ALL is how check-all went on the pushed commit: success, in_progress, queued, ... or none.
# The rules follow the crate directions that check-deps.sh enforces: no pulicat crate uses a crate
# outside pulicat/, and pulicat-sim uses only pulicat-core and pulicat-contract.
set -euo pipefail

gates=(check check-all sim-pulicat-sm sim-pulicat sim-kafka
    compat-reference compat-franz-go compat-kafka-cli compat-kafka-cli-tls compat-librdkafka
    compat-kafka-java)

if [[ "${1:-}" == all ]]; then
    printf 'run %s: every gate runs\n' "${gates[@]}"
    exit
fi

# The first changed file that affects each group of gates; empty when none does.
lists="" sm="" pulicat="" kafka="" compat=""
while IFS= read -r file; do
    # An allow list counts for `check`, whatever else it counts for below.
    case "$file" in
        tests/kafka-conformance/manifester.allow | tools/compat/*/tests.allow | tools/compat/*/tests.tls.allow | tools/check-allow-lists.sh)
            lists="${lists:-$file}" ;;
    esac
    case "$file" in
        "" | docs/* | *.md | LICENSE) ;;
        tests/kafka-conformance/*)
            kafka="${kafka:-$file}" compat="${compat:-$file}" ;;
        tools/compat/* | tools/compat-reference.sh | tools/conformance-reference.sh | tools/kafka-reference.sh)
            compat="${compat:-$file}" ;;
        tools/* | deploy/*) ;; # the simulations are plain `cargo test` runs and use none of these
        kafka/* | bin/* | tests/*)
            kafka="${kafka:-$file}" ;;
        pulicat/server/* | pulicat/server-sim/* | pulicat/proto/* | pulicat/cli/* | pulicat/adapters/*)
            pulicat="${pulicat:-$file}" kafka="${kafka:-$file}" ;;
        *) # the rest of pulicat/, and every file that all crates share or that no rule names
            sm="${sm:-$file}" pulicat="${pulicat:-$file}" kafka="${kafka:-$file}" ;;
    esac
done

# pick GATE FILE REASON: run the gate when a file affects it, else skip it for the reason.
pick() {
    if [[ -n "$2" ]]; then echo "run $1: $2 changed"; else echo "skip $1: $3"; fi
}

pick check "$lists" "check-all runs the same tests, and no allow list changed"
case "${CHECK_ALL:-none}" in
    success) echo "skip check-all: it passed when this commit was pushed" ;;
    queued | in_progress) echo "skip check-all: it is already running for this commit" ;;
    *) echo "run check-all: it has not passed on this commit (${CHECK_ALL:-none})" ;;
esac
pick sim-pulicat-sm "$sm" "it uses only pulicat/core, contract and sim, and no such or shared file changed"
pick sim-pulicat "$pulicat" "no pulicat or shared file changed"
pick sim-kafka "$kafka" "no kafka, pulicat or shared file changed"
for gate in "${gates[@]:5}"; do
    pick "$gate" "$compat" "it tests Apache Kafka, and neither tools/compat nor the conformance suite changed"
done
