#!/usr/bin/env bash
# Runs one stress scenario against a pulicat server backed by DynamoDB Local, all in containers
# on one network. Every run gets a fresh DynamoDB Local and a fresh server.
#   tools/stress/run.sh <scenario> <server source>
# Scenarios:
#   sweep     4 connections, 30 s at each of $RATES txn/s; stops two steps after the first that
#             fails (goodput under 99% of offered, or p99 of commits at 1 s or more)
#   overload  $FACTOR (default 4) x $CEILING txn/s for 60 s, then $CEILING / 2 for 30 s;
#             $CONNECTIONS (default 4) connections; $REPEAT runs
#   stall     $RATE txn/s for 55 s; DynamoDB Local is paused for 5 s at 20 s
#   brokers   $CONNECTIONS (default 20) closed-loop senders, 4 commits/s each of 100 puts, at most
#             $INFLIGHT in flight each, for 60 s; with STALL=1 the store is paused as in `stall`
# Server source: a git ref, or `worktree` for the working tree. The load generator and a
# `worktree` server are built on every call; a git ref's image is built once, or with REBUILD=1.
# Results: $OUT (default target/stress/<scenario>-<source>-<time>), one <run>.json per run from the
# load generator and one <run>.stats with the containers' CPU and memory, sampled every second.
# A run whose containers did not all live to the end, or whose store pause did not happen, stops
# the script with an error. Needs podman.
set -euo pipefail

cd "$(dirname "$0")/../.."
scenario="${1:?usage: run.sh <sweep|overload|stall|brokers> <git ref|worktree>}"
ref="${2:?server source: a git ref or worktree}"
engine=podman
out="${OUT:-target/stress/$scenario-${ref//\//-}-$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$out"
out="$(cd "$out" && pwd)"

# build <tag> <package> <binary> <context>
build() {
    if [[ -n "${REBUILD:-}" ]] || ! "$engine" image exists "$1"; then
        "$engine" build -f tools/stress/Containerfile --build-arg PACKAGE="$2" --build-arg BIN="$3" -t "$1" "$4"
    fi
}
REBUILD=1 build stress-loadgen:worktree pulicat-stress pulicat-stress .
if [[ "$ref" == worktree ]]; then
    server=stress-pulicat:worktree
    REBUILD=1 build "$server" pulicat-cli pulicat .
else
    sha="$(git rev-parse --short "$ref^{commit}")"
    server="stress-pulicat:$sha"
    if [[ -n "${REBUILD:-}" ]] || ! "$engine" image exists "$server"; then
        tree="$(mktemp -d)"
        git archive "$sha" | tar -x -C "$tree"
        build "$server" pulicat-cli pulicat "$tree"
        rm -rf "$tree"
    fi
fi

cleanup() {
    "$engine" rm -f stress-lg stress-server stress-ddb >/dev/null 2>&1 || true
    "$engine" volume rm -f stress-ddb-data >/dev/null 2>&1 || true
}
trap cleanup EXIT

table() {
    "$engine" exec stress-ddb curl -sf -X POST http://localhost:8000/ \
        -H 'Content-Type: application/x-amz-json-1.0' -H 'X-Amz-Target: DynamoDB_20120810.CreateTable' \
        -H 'Authorization: AWS4-HMAC-SHA256 Credential=local/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=0' \
        -d '{"TableName":"'"$1"'","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]}' >/dev/null
}

# one <name> <seconds before the store pause, or 0 for none> <load generator flags...>
one() {
    local name="$1" pause_at="$2"
    shift 2
    cleanup
    "$engine" network exists stress-net || "$engine" network create stress-net >/dev/null
    # Memory limits keep the three containers within 2.6 GB, so that an overrun kills one of
    # them rather than whatever else runs on the machine. DynamoDB Local keeps its data on disk.
    "$engine" run -d --name stress-ddb --network stress-net --memory 600m \
        -v stress-ddb-data:/home/dynamodblocal/data:U docker.io/amazon/dynamodb-local:latest \
        -Xmx400m -jar DynamoDBLocal.jar -sharedDb -dbPath /home/dynamodblocal/data -disableTelemetry >/dev/null
    for _ in $(seq 60); do table stress_meta 2>/dev/null && break; sleep 1; done
    table stress_log0
    "$engine" run -d --name stress-server --network stress-net --memory 600m \
        -e PULICAT_BACKEND=dynamo -e PULICAT_DYNAMO_ENDPOINT=http://stress-ddb:8000 \
        -e PULICAT_STATIC_ACCESS_KEY=local -e PULICAT_STATIC_SECRET_KEY=local \
        -e PULICAT_VIRTUAL_TABLE=stress -e PULICAT_META_TABLE=stress_meta -e PULICAT_LOGLET_TABLE=stress_log0 \
        -e PULICAT_LISTEN=0.0.0.0:50051 -e RUST_LOG=info "$server" serve >/dev/null
    rm -f "$out/$name.started"
    while true; do
        "$engine" stats --no-stream --format "$(date +%s) {{.Name}} {{.CPUPerc}} {{.MemUsage}}" \
            stress-server stress-ddb stress-lg 2>/dev/null || true
        sleep 1
    done >"$out/$name.stats" &
    local sampler=$!
    local pauser=""
    rm -f "$out/$name.paused"
    if [[ "$pause_at" != 0 ]]; then
        (while [[ ! -e "$out/$name.started" ]]; do sleep 0.1; done
         sleep "$pause_at"; "$engine" pause stress-ddb >/dev/null
         sleep 5; "$engine" unpause stress-ddb >/dev/null && touch "$out/$name.paused") &
        pauser=$!
    fi
    "$engine" run --name stress-lg --network stress-net --memory 1400m -v "$out:/out" stress-loadgen:worktree \
        --endpoint http://stress-server:50051 --out "/out/$name.json" --marker "/out/$name.started" \
        "$@" >"$out/$name.log" 2>&1 || true
    kill "$sampler" $pauser 2>/dev/null || true
    wait "$sampler" $pauser 2>/dev/null || true
    "$engine" logs stress-server >"$out/$name.server.log" 2>&1 || true
    # A run counts only if the generator wrote its report and the other two lived to the end.
    local lg srv ddb
    lg="$(state stress-lg)" srv="$(state stress-server)" ddb="$(state stress-ddb)"
    if [[ ! -s "$out/$name.json" || "$lg" != "exited 0 oom=false" || "$srv" != "running 0 oom=false" ||
        "$ddb" != "running 0 oom=false" || ( "$pause_at" != 0 && ! -e "$out/$name.paused" ) ]]; then
        echo "$name: not counted: generator $lg, server $srv, dynamodb $ddb, pause at $pause_at s;" \
            "see $out/$name.log" >&2
        if [[ -e "$out/$name.json" ]]; then mv "$out/$name.json" "$out/$name.json.invalid"; fi
        exit 1
    fi
    # Exit code 3 means the run missed the sweep's bar; anything else non-zero is an error.
    local rc=0
    summary "$out/$name.json" || rc=$?
    if [[ "$rc" == 3 ]]; then touch "$out/$name.below-bar"; elif [[ "$rc" != 0 ]]; then exit "$rc"; fi
}

state() { "$engine" inspect "$1" --format '{{.State.Status}} {{.State.ExitCode}} oom={{.State.OOMKilled}}'; }

# Prints one line per phase; exits 3 when the first phase misses the sweep's bar.
summary() {
    python3 -I - "$1" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
for p in r["phases"]:
    print(f'{sys.argv[1].rsplit("/", 1)[-1]} rate {p["rate"]:g}: goodput {p["goodput_per_s"]:.0f}/s of {p["offered_per_s"]:.0f}/s, '
          f'p99 {p["commit_ms"]["p99"]} ms, refused {p["attempts"]["resource_exhausted"]}, '
          f'unavailable {p["attempts"]["unavailable"]}, lost acked writes: {r["verify"]["lost_acked_writes"]} ({r["verify"]["checked_ok"]} of {r["verify"]["checked"]} read back)')
p = r["phases"][0]
ok = p["offered_per_s"] > 0 and p["goodput_per_s"] >= 0.99 * p["offered_per_s"] and (p["commit_ms"]["p99"] or 1e9) < 1000
sys.exit(0 if ok else 3)
PY
}

case "$scenario" in
    sweep)
        first_failed="" steps=0
        for rate in ${RATES:-120 240 480 960 1920 3840 7680}; do
            one "sweep-$rate" 0 --connections 4 --phases "$rate:30"
            if [[ -e "$out/sweep-$rate.below-bar" ]]; then first_failed="${first_failed:-$rate}"; fi
            if [[ -n "$first_failed" ]]; then steps=$((steps + 1)); fi
            if [[ "$steps" -ge 3 ]]; then break; fi
        done ;;
    overload)
        c="${CEILING:?set CEILING to the highest rate the sweep passed}"
        for i in $(seq "${REPEAT:-1}"); do
            one "overload-$i" 0 --connections "${CONNECTIONS:-4}" --phases "$((${FACTOR:-4} * c)):60,$((c / 2)):30"
        done ;;
    stall)
        one stall 20 --connections 4 --phases "${RATE:-480}:55" ;;
    brokers)
        pause=0
        if [[ -n "${STALL:-}" ]]; then pause=20; fi
        one "brokers-n${INFLIGHT:-1}" "$pause" --mode closed --connections "${CONNECTIONS:-20}" \
            --inflight "${INFLIGHT:-1}" --puts 100 --phases 4:60 ;;
    *) echo "unknown scenario $scenario" >&2; exit 2 ;;
esac
echo "results: $out"
