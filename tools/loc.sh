#!/usr/bin/env bash
# Counts lines of code per crate, grouped by system, and checks each system against its budget.
# Counted: non-blank lines in <crate>/src/**/*.rs that are not pure comment lines (//, ///, //!).
# Each file stops counting at its first line that is exactly #[cfg(test)]. Tests folders are not
# counted, and generated code lives in target/, so it never is.
# Systems:
#   pulicat-core : pulicat/core
#   pulicat      : every pulicat/*/src (core included) except sim, contract and server-sim
#   kafka        : every kafka/**/src except kafka/sim and the vendored kafka/protocol and kafka/protocol-model
#   kafka-gates  : every .rs file under tests/kafka-conformance (comments and blanks skipped; 0 while it is missing)
#   manifester   : every bin/*/src
# The whole-cluster simulation (tests/cluster-sim) is under tests/, so no system counts it.
# Budgets: tools/loc-budget.txt (lines "<system> N"); LOC_BUDGET_FILE overrides the path.
set -euo pipefail

cd "$(dirname "$0")/.."

budget_file="${LOC_BUDGET_FILE:-tools/loc-budget.txt}"
if [[ ! -f "$budget_file" ]]; then
    echo "loc: budget file not found: $budget_file" >&2
    exit 1
fi

systems="pulicat-core pulicat kafka manifester kafka-gates"
# Budgets and totals are kept in variables budget_<system> and total_<system> (hyphens become
# underscores), since the macOS shell has no associative arrays.
var() { echo "$1_${2//-/_}"; }
get() { local v; v="$(var "$1" "$2")"; echo "${!v:-}"; }
set_var() { printf -v "$(var "$1" "$2")" '%s' "$3"; }
while read -r name value _; do
    case "$name" in
        pulicat-core|pulicat|kafka|manifester|kafka-gates) set_var budget "$name" "$value" ;;
        ""|\#*) ;;
        *) echo "loc: unknown budget key in $budget_file: $name" >&2; exit 1 ;;
    esac
done <"$budget_file"
for system in $systems; do
    if [[ -z "$(get budget "$system")" ]]; then
        echo "loc: $budget_file must define '$system'" >&2
        exit 1
    fi
done

# Counts the lines of one crate folder.
count_crate() {
    local crate="$1"
    local total=0
    local file n
    while IFS= read -r -d '' file; do
        n="$(awk '
            /^#\[cfg\(test\)\]$/ { exit }
            /^[[:space:]]*$/ { next }
            /^[[:space:]]*\/\/\// { next }
            /^[[:space:]]*\/\/!/ { next }
            /^[[:space:]]*\/\// { next }
            { count++ }
            END { print count + 0 }
        ' "$file")"
        total=$((total + n))
    done < <(find "$crate/src" -name '*.rs' -print0 2>/dev/null)
    echo "$total"
}

# Counts the lines of the Rust files under one folder, with the same rules, but without stopping
# at #[cfg(test)]. Zero when the folder does not exist.
count_tree() {
    local total=0
    local file n
    [[ -d "$1" ]] || { echo 0; return; }
    while IFS= read -r -d '' file; do
        n="$(awk '
            /^[[:space:]]*$/ { next }
            /^[[:space:]]*\/\// { next }
            { count++ }
            END { print count + 0 }
        ' "$file")"
        total=$((total + n))
    done < <(find "$1" -name '*.rs' -print0)
    echo "$total"
}

# The crate folders (those with a src folder), sorted.
crates() {
    find "$@" -name src -type d -prune 2>/dev/null | sed 's|/src$||' | sort
}

for system in $systems; do set_var total "$system" 0; done

row() { printf '  %-28s %8s\n' "$1" "$2"; }

# Prints the crates of one group. $1 group title, $2 system whose total they add to ("" for none),
# the rest the crate folders.
group() {
    local title="$1" system="$2"
    shift 2
    local crate n
    echo "$title"
    for crate in "$@"; do
        n="$(count_crate "$crate")"
        if [[ -n "$system" ]]; then
            row "$crate" "$n"
            set_var total "$system" $(($(get total "$system") + n))
        else
            row "$crate" "$n (excluded)"
        fi
    done
}

pulicat_counted=()
pulicat_excluded=()
while IFS= read -r crate; do
    case "$crate" in
        pulicat/sim|pulicat/contract|pulicat/server-sim) pulicat_excluded+=("$crate") ;;
        *) pulicat_counted+=("$crate") ;;
    esac
done < <(crates pulicat -maxdepth 2)
kafka_counted=()
kafka_excluded=()
while IFS= read -r crate; do
    case "$crate" in
        kafka/sim|kafka/protocol|kafka/protocol-model) kafka_excluded+=("$crate") ;;
        *) kafka_counted+=("$crate") ;;
    esac
done < <(crates kafka)
manifester_counted=()
while IFS= read -r crate; do
    manifester_counted+=("$crate")
done < <(crates bin -maxdepth 2)

printf '%-30s %8s\n' "crate" "loc"
group "pulicat" pulicat "${pulicat_counted[@]}"
group "pulicat (not counted)" "" "${pulicat_excluded[@]}"
group "kafka" kafka "${kafka_counted[@]}"
group "kafka (not counted)" "" "${kafka_excluded[@]}"
group "manifester" manifester "${manifester_counted[@]}"

set_var total kafka-gates "$(count_tree tests/kafka-conformance)"

# pulicat-core is counted inside pulicat and also has a budget of its own.
set_var total pulicat-core "$(count_crate pulicat/core)"

echo
printf '%-14s %8s %8s\n' "system" "loc" "budget"
status=0
for system in $systems; do
    loc="$(get total "$system")"
    limit="$(get budget "$system")"
    printf '%-14s %8s %8s\n' "$system" "$loc" "$limit"
    if (( loc > limit )); then
        echo "loc: FAIL $system $loc > budget $limit" >&2
        status=1
    fi
done
if (( status == 0 )); then
    echo "loc: OK"
fi
exit "$status"
