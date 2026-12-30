#!/usr/bin/env bash
# Fails when a change removes a name from an allow-list, a file that names the tests that must pass.
#
#   check-allow-lists.sh [--base <commit>] [--skip-without-history] <pattern>...
#
# A pattern is a path from the root of the repository, such as 'tests/compat/*/tests.allow'. Quote it,
# so that git expands it and a deleted file is still found.
#
# The working tree is compared with --base, or else with the commit where this branch left the main
# branch. When HEAD is on the main branch, it is compared with HEAD and with the commit before HEAD.
# A build of several commits pushed to main at once needs --base with the commit before the push.
#
# A name is a whole line without the spaces around it. Blank lines and lines that start with # are not
# names. Adding names is fine.
#
# Exit 0: no name was removed. Exit 1: a name was removed. Exit 2: nothing could be compared.
# --skip-without-history is for a machine that gets a copy without git history. The check then prints
# that it skipped and exits 0, so run it somewhere else as well.
set -euo pipefail

say() { echo "check-allow-lists: $*" >&2; }

usage() {
  echo "usage: check-allow-lists.sh [--base <commit>] [--skip-without-history] <pattern>..." >&2
  exit 2
}

no_history() {
  say "$1"
  if [ "$skip" = yes ]; then
    say "SKIPPED. No allow-list was checked."
    exit 0
  fi
  exit 2
}

commit() { git rev-parse --verify --quiet "$1^{commit}"; }

names() {
  LC_ALL=C sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e '/^#/d' -e '/^$/d' | LC_ALL=C sort -u
}

base=""
skip=no
while [ $# -gt 0 ]; do
  case "$1" in
    --base) [ -n "${2:-}" ] || usage; base="$2"; shift 2 ;;
    --skip-without-history) skip=yes; shift ;;
    -*) usage ;;
    *) break ;;
  esac
done
[ $# -gt 0 ] || usage

top="$(git rev-parse --show-toplevel)" || no_history "git finds no repository here."
cd "$top"

if [ -n "$base" ]; then
  bases="$(commit "$base")" || { say "--base $base is not a commit in this repository."; exit 2; }
else
  head="$(commit HEAD)" || no_history "this repository has no commit yet."
  main=""
  for ref in origin/HEAD origin/main origin/master main master; do
    if main="$(commit "$ref")"; then break; fi
  done
  [ -n "$main" ] || no_history "found no main branch. Fetch it, or pass --base."
  bases="$(git merge-base "$head" "$main")" ||
    no_history "HEAD and the main branch share no commit here. Fetch the full history, or pass --base."
  if [ "$bases" = "$head" ]; then
    if parent="$(commit HEAD^1)"; then
      bases="$head $parent"
    elif [ "$(git rev-parse --is-shallow-repository)" = true ]; then
      no_history "the history was cut off at HEAD. Fetch the full history, or pass --base."
    fi
  fi
fi

removed=no
compared=0
for pattern in "$@"; do
  found=no
  for base in $bases; do
    while IFS= read -r -d '' file; do
      found=yes
      in_base="$(git ls-tree "$base" -- "$file")"
      [ -n "$in_base" ] || continue
      compared=$((compared + 1))
      before="$(git show "$base:$file" | names)"
      now=""
      if [ -f "$file" ]; then now="$(names <"$file")"; fi
      gone="$(LC_ALL=C comm -23 <(printf '%s\n' "$before") <(printf '%s\n' "$now"))"
      if [ -n "$gone" ]; then
        say "names removed from $file since ${base:0:10}:"
        printf '%s\n' "$gone" | sed 's/^/  /' >&2
        removed=yes
      fi
    done < <(git ls-files -z --cached --others --with-tree="$base" -- "$pattern")
  done
  if [ "$found" = no ]; then
    say "no file matches $pattern, so nothing was compared."
    exit 2
  fi
done

if [ "$removed" = yes ]; then exit 1; fi
if [ "$compared" -eq 0 ]; then
  echo "check-allow-lists: every allow-list is new, so there was nothing to compare yet"
else
  echo "check-allow-lists: no name was removed"
fi
