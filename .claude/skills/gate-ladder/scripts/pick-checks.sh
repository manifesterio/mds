#!/usr/bin/env bash
# Says which checks a change needs. Prints "run CHECK: why" or "skip CHECK: why" for every check in
# the table, in the table's order.
#
#   pick-checks.sh <table> <base>   for the commits made since the branch left <base>, such as origin/main
#   pick-checks.sh <table> -        for the file names on standard input, one per line
#   pick-checks.sh <table> all      "run" for every check, for the nightly run
#
# The table is a text file with two kinds of lines. A line that starts with # is a comment.
#
#   check <name> <what it covers>
#   path  <pattern> <check>...      the checks that a change to these files can affect
#   path  <pattern> none
#
# The first path line that matches a file decides for that file. In a pattern, * also matches /, and
# ? stands for a space. A file that no path line matches runs every check, and so does an empty list
# of files. Uncommitted changes are not counted.
#
# PASSED may name checks that already passed on this exact commit, such as PASSED="unit lint". They
# are skipped, except in the nightly run.
#
# Exit status 0 means the picks were printed. 2 means a mistake in the call or in the table.
set -euo pipefail
set -f # patterns are for file names in the change, not for files on this disk

fail() { echo "pick-checks: $1" >&2; exit 2; }

[ $# -eq 2 ] || fail "usage: pick-checks.sh <table> <base>|-|all"
table="$1"
change="$2"
[ -r "$table" ] || fail "cannot read the table $table"

names=() covers=() patterns=() affects=() reasons=()
while read -r kind first rest || [ -n "$kind" ]; do
  case "$kind" in
    "" | "#"*) ;;
    check)
      [ -n "$rest" ] || fail "the check line '$first' does not say what it covers"
      names+=("$first") covers+=("$rest") reasons+=("")
      ;;
    path)
      [ -n "$rest" ] || fail "the path line '$first' names no check; write none if it affects none"
      patterns+=("$first") affects+=("$rest")
      ;;
    *) fail "a line starts with '$kind'; it must start with check, path or #" ;;
  esac
done <"$table"
[ ${#names[@]} -gt 0 ] || fail "the table has no check lines"
[ ${#patterns[@]} -gt 0 ] || fail "the table has no path lines"

for ((p = 0; p < ${#patterns[@]}; p++)); do
  for ((earlier = 0; earlier < p; earlier++)); do
    # shellcheck disable=SC2254 # the pattern must stay unquoted to match as a pattern
    case "${patterns[p]}" in
      ${patterns[earlier]})
        fail "the path line '${patterns[p]}' is never reached; move it above '${patterns[earlier]}'" ;;
    esac
  done
  [ "${affects[p]}" != none ] || continue
  for name in ${affects[p]}; do
    case " ${names[*]} " in
      *" $name "*) ;;
      *) fail "the path line '${patterns[p]}' names '$name', which has no check line" ;;
    esac
  done
done
for name in "${names[@]}"; do
  case " ${affects[*]} " in
    *" $name "*) ;;
    *) fail "no path line names the check '$name', so no pull request would run it" ;;
  esac
done

case "$change" in
  all) files="" ;;
  -) files="$(cat)" ;;
  *) # A renamed file counts under both names.
    files="$(git -c core.quotePath=false diff --name-only --no-renames "$change...HEAD" --)" ||
      fail "git cannot compare this branch with $change; a shallow clone lacks the commit it left from"
    ;;
esac

while IFS= read -r file; do
  [ -n "$file" ] || continue
  affected=""
  for ((p = 0; p < ${#patterns[@]}; p++)); do
    # shellcheck disable=SC2254
    case "$file" in
      ${patterns[p]}) affected="${affects[p]}"; break ;;
    esac
  done
  for ((i = 0; i < ${#names[@]}; i++)); do
    [ -z "${reasons[i]}" ] || continue
    if [ -z "$affected" ]; then
      reasons[i]="$file changed, and no path line matches it"
    else
      case " $affected " in *" ${names[i]} "*) reasons[i]="$file changed" ;; esac
    fi
  done
done <<<"$files"

for ((i = 0; i < ${#names[@]}; i++)); do
  if [ "$change" = all ]; then
    echo "run ${names[i]}: every check runs"
  elif [[ " ${PASSED:-} " == *" ${names[i]} "* ]]; then
    echo "skip ${names[i]}: it already passed on this commit"
  elif [ -z "$files" ]; then
    echo "run ${names[i]}: the list of changed files is empty"
  elif [ -n "${reasons[i]}" ]; then
    echo "run ${names[i]}: ${reasons[i]}"
  else
    echo "skip ${names[i]}: no changed file can affect ${covers[i]}"
  fi
done
