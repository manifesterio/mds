#!/usr/bin/env bash
# Records which tree the checks ran on, so that the commit holds exactly that tree.
#
#   checked-tree.sh id                          print the git tree id of the working tree as it is now
#   checked-tree.sh same <id>                   exit 0 if the working tree still has that id, 1 if not
#   checked-tree.sh commit <id> <message-file>  commit the working tree, but only if it still has that id
#
# Tracked changes and untracked files count. Ignored files do not. "id" and "same" never touch the
# real index. "commit" stages everything and runs a normal "git commit", so hooks run as usual. It
# refuses on main, master and trunk unless ALLOW_DEFAULT_BRANCH=1 is set.
set -eu

top="$(git rev-parse --show-toplevel)"

tree_id() {
  local real scratch id
  real="$(git rev-parse --git-path index)"
  scratch="$(mktemp)"
  rm -f "$scratch"
  if [ -f "$real" ]; then cp "$real" "$scratch"; fi
  id="$(cd "$top" && GIT_INDEX_FILE="$scratch" git add -A && GIT_INDEX_FILE="$scratch" git write-tree)"
  rm -f "$scratch"
  printf '%s\n' "$id"
}

same() {
  local now
  now="$(tree_id)"
  if [ "$now" = "$1" ]; then
    echo "same tree: $now"
  else
    echo "the working tree changed since the checks: now $now, checked $1" >&2
    return 1
  fi
}

case "${1:-}" in
  id)
    tree_id
    ;;
  same)
    [ $# -eq 2 ] || { echo "usage: checked-tree.sh same <id>" >&2; exit 2; }
    same "$2"
    ;;
  commit)
    [ $# -eq 3 ] || { echo "usage: checked-tree.sh commit <id> <message-file>" >&2; exit 2; }
    [ -s "$3" ] || { echo "no commit message in $3" >&2; exit 2; }
    branch="$(git symbolic-ref --quiet --short HEAD)" || { echo "not on a branch" >&2; exit 1; }
    case "$branch" in
      main|master|trunk)
        if [ "${ALLOW_DEFAULT_BRANCH:-}" != 1 ]; then
          echo "refusing to commit on $branch; switch to the experiment branch" >&2
          exit 1
        fi
        ;;
    esac
    same "$2" >/dev/null || { echo "not committed: run the checks again on this tree" >&2; exit 1; }
    (cd "$top" && git add -A && git commit -q -F "$3")
    git rev-parse HEAD
    ;;
  *)
    echo "usage: checked-tree.sh id | same <id> | commit <id> <message-file>" >&2
    exit 2
    ;;
esac
