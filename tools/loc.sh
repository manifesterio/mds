#!/usr/bin/env bash
# Counts lines of code per crate.
# Counted: non-blank lines in pulicat/<name>/src/**/*.rs that are not pure comment lines
# (//, ///, //!). Each file stops counting at its first line that is exactly #[cfg(test)].
# Excluded: pulicat/*/tests/, and the sim and contract crates (from the total).
# Budgets: tools/loc-budget.txt (lines "core N" and "total N"); LOC_BUDGET_FILE overrides the path.
set -euo pipefail

cd "$(dirname "$0")/.."

budget_file="${LOC_BUDGET_FILE:-tools/loc-budget.txt}"
if [[ ! -f "$budget_file" ]]; then
    echo "loc: budget file not found: $budget_file" >&2
    exit 1
fi

core_budget=""
total_budget=""
while read -r name value _; do
    case "$name" in
        core) core_budget="$value" ;;
        total) total_budget="$value" ;;
        ""|\#*) ;;
        *) echo "loc: unknown budget key in $budget_file: $name" >&2; exit 1 ;;
    esac
done <"$budget_file"

if [[ -z "$core_budget" || -z "$total_budget" ]]; then
    echo "loc: $budget_file must define both 'core' and 'total'" >&2
    exit 1
fi

# Count LOC for one crate directory name.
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
    done < <(find "pulicat/$crate/src" -name '*.rs' -print0 2>/dev/null)
    echo "$total"
}

core_loc="$(count_crate core)"
adapters_loc="$(count_crate adapters)"
server_loc="$(count_crate server)"
proto_loc="$(count_crate proto)"
cli_loc="$(count_crate cli)"
sim_loc="$(count_crate sim)"
contract_loc="$(count_crate contract)"
total_loc=$((core_loc + adapters_loc + server_loc + proto_loc + cli_loc))

printf '%-10s %8s %8s\n' "crate" "loc" "budget"
printf '%-10s %8s %8s\n' "core" "$core_loc" "$core_budget"
printf '%-10s %8s %8s\n' "adapters" "$adapters_loc" "-"
printf '%-10s %8s %8s\n' "server" "$server_loc" "-"
printf '%-10s %8s %8s\n' "proto" "$proto_loc" "-"
printf '%-10s %8s %8s\n' "cli" "$cli_loc" "-"
printf '%-10s %8s %8s\n' "sim" "$sim_loc" "(excluded)"
printf '%-10s %8s %8s\n' "contract" "$contract_loc" "(excluded)"
printf '%-10s %8s %8s\n' "total" "$total_loc" "$total_budget"

status=0
if (( core_loc > core_budget )); then
    echo "loc: FAIL core $core_loc > budget $core_budget" >&2
    status=1
fi
if (( total_loc > total_budget )); then
    echo "loc: FAIL total $total_loc > budget $total_budget" >&2
    status=1
fi
if (( status == 0 )); then
    echo "loc: OK"
fi
exit "$status"
