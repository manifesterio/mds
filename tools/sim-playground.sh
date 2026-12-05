#!/usr/bin/env bash
# Look at what the whole-server simulation does. Run `tools/sim-playground.sh help`.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

build() { cargo build --release -q -p pulicat-server-sim --example explore; }
explore() { "$ROOT/target/release/examples/explore" "$@"; }

# Shows the output through a pager only when it is long and goes to a terminal.
page() {
  if [[ -t 1 ]]; then
    local out
    out="$(mktemp)"
    local status=0
    "$@" >"$out" 2>&1 || status=$?
    if [[ "$(wc -l <"$out")" -gt "$(tput lines 2>/dev/null || echo 50)" ]]; then
      less -R "$out"
    else
      cat "$out"
    fi
    rm -f "$out"
    return "$status"
  fi
  "$@"
}

usage() {
  cat <<'USAGE'
usage: tools/sim-playground.sh <command>

  help                          this text
  list                          bug and scenario names
  run <seed> [flags]            one run: setup, fault plan, timeline, checks, coverage
                                flags: --bug <name> (repeatable), --section setup,plan,timeline,checks,coverage,
                                --calls <n> (calls per client), --duration <secs> (simulated time until the faults heal)
  bug <name> [seed]             run a seed (default 0) with one planted bug
  replay <seed> [flags]         run a seed twice and compare the histories (--calls, --duration)
  sweep <from> <to> [flags]     seeds from..to, one line per failing seed (--bug, --calls, --duration)
  stale-trim                    the known hazard of a trim inside the age of a cached chain
  scenarios                     the hand-written scenario tests, with their names
USAGE
}

cmd="${1:-help}"
[[ $# -gt 0 ]] && shift
case "$cmd" in
  help | -h | --help) usage ;;
  list) build; explore --list ;;
  run) build; page explore "${1:?seed needed}" "${@:2}" ;;
  bug) build; page explore "${2:-0}" --bug "${1:?bug name needed}" ;;
  replay) build; explore replay "${1:?seed needed}" "${@:2}" ;;
  sweep) build; explore sweep "${1:?from needed}" "${2:?to needed}" "${@:3}" ;;
  stale-trim) build; page explore 0 --scenario stale-trim ;;
  scenarios)
    cargo test --release -p pulicat-server-sim --test scenarios -- --nocapture --test-threads=1 2>&1 \
      | grep -E '^test |test result'
    ;;
  *) usage; exit 2 ;;
esac
