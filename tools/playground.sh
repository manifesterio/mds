#!/usr/bin/env bash
# Local playground for the pulicat gRPC server: DynamoDB Local for the log and chain,
# SeaweedFS S3 for snapshots. Run `tools/playground.sh help` for the subcommands.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

STATE="$ROOT/target/playground"
PIDFILE="$STATE/server.pid"
LOGFILE="$STATE/server.log"
LAST_SNAPSHOT="$STATE/last-snapshot"
SNAPSHOT_KEYS="$STATE/snapshot-keys"
BIN="$ROOT/target/debug/pulicat"

PG_META="${PG_META:-pg-meta}"
PG_LOG="${PG_LOG:-pg-log}"
PG_VT="${PG_VT:-playground}"
DYNAMO_URL="http://localhost:8000"
S3_URL="http://localhost:8333"
BUCKET="pulicat"
PREFIX="playground"
KV_ADDR="localhost:50051"
ADMIN_ADDR="localhost:50052"
PROTO_ARGS=(-plaintext -import-path pulicat/proto/proto -proto pulicat/v1/kv.proto)

mkdir -p "$STATE"

# Every AWS CLI call uses throwaway credentials and an explicit local endpoint.
aws_local() {
  local endpoint="$1"; shift
  AWS_ACCESS_KEY_ID=dummy AWS_SECRET_ACCESS_KEY=dummysecret AWS_REGION=us-east-1 \
    AWS_CONFIG_FILE=/dev/null AWS_PAGER="" aws --endpoint-url "$endpoint" "$@"
}
ddb() { aws_local "$DYNAMO_URL" dynamodb "$@"; }
s3api() { aws_local "$S3_URL" s3api "$@"; }

say() { printf '\n== %s\n' "$*"; }

b64() { printf '%s' "$1" | base64 | tr -d '\n'; }
unb64() { printf '%s' "$1" | base64 -d 2>/dev/null; }
new_txn_id() { head -c16 /dev/urandom | base64 | tr -d '\n'; }

# Prints a grpcurl call, then runs it with the given port address, method and JSON body.
grpc() {
  local addr="$1" method="$2" body="$3"
  printf '$ grpcurl -plaintext -import-path pulicat/proto/proto -proto pulicat/v1/kv.proto -d %q %s %s\n' \
    "$body" "$addr" "$method" >&2
  grpcurl "${PROTO_ARGS[@]}" -d "$body" "$addr" "$method"
}

# Turns "stale", "linear" or "atleast N" into a consistency JSON object.
consistency_json() {
  case "${1:-linear}" in
    stale) echo '{"stale":{}}' ;;
    linear|linearizable) echo '{"linearizable":{}}' ;;
    atleast) echo "{\"at_least\":\"${2:?atleast needs a position}\"}" ;;
    *) echo "unknown consistency: $1 (use stale, linear or atleast N)" >&2; return 1 ;;
  esac
}

server_pid() {
  [[ -f "$PIDFILE" ]] || return 1
  local pid; pid="$(cat "$PIDFILE")"
  kill -0 "$pid" 2>/dev/null && echo "$pid"
}

port_open() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

ensure_table() {
  local out
  if out="$(ddb create-table --table-name "$1" \
      --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
      --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE \
      --billing-mode PAY_PER_REQUEST 2>&1)"; then
    echo "created table $1"
  elif grep -q "ResourceInUseException\|already exists" <<<"$out"; then
    echo "table $1 already exists"
  else
    echo "$out" >&2; return 1
  fi
}

server_env() {
  cat <<ENV
PULICAT_BACKEND=dynamo
PULICAT_DYNAMO_ENDPOINT=$DYNAMO_URL
PULICAT_AWS_REGION=us-east-1
PULICAT_STATIC_ACCESS_KEY=dummy
PULICAT_STATIC_SECRET_KEY=dummysecret
PULICAT_VIRTUAL_TABLE=$PG_VT
PULICAT_META_TABLE=$PG_META
PULICAT_LOGLET_TABLE=$PG_LOG
PULICAT_LISTEN=0.0.0.0:50051
PULICAT_ADMIN_LISTEN=127.0.0.1:50052
PULICAT_SNAPSHOT_BUCKET=$BUCKET
PULICAT_SNAPSHOT_PREFIX=$PREFIX
PULICAT_SNAPSHOT_S3_ENDPOINT=$S3_URL
PULICAT_TRIM_GRACE_SECS=3600
ENV
}

cmd_up() {
  if pid="$(server_pid)"; then echo "server already running (pid $pid)"; return 0; fi
  say "build"
  cargo build -p pulicat-cli || return 1
  say "tables"
  ensure_table "$PG_META" || return 1
  ensure_table "$PG_LOG" || return 1
  say "start server"
  server_env | sed 's/^/  /'
  : >"$LOGFILE"
  # The server reads its configuration from the environment.
  env $(server_env | tr '\n' ' ') nohup "$BIN" serve >>"$LOGFILE" 2>&1 &
  echo $! >"$PIDFILE"
  disown 2>/dev/null || true
  echo "pid $(cat "$PIDFILE"), log $LOGFILE"
  local i
  for i in $(seq 1 100); do
    if ! server_pid >/dev/null; then echo "server exited; log:" >&2; cat "$LOGFILE" >&2; return 1; fi
    if port_open 50051 && port_open 50052; then echo "ports 50051 (Kv) and 50052 (Admin) answer"; return 0; fi
    sleep 0.2
  done
  echo "server did not open its ports in time" >&2; return 1
}

cmd_down() {
  local pid
  if ! pid="$(server_pid)"; then echo "server is not running"; rm -f "$PIDFILE"; return 0; fi
  kill "$pid"
  local i
  for i in $(seq 1 100); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
  kill -0 "$pid" 2>/dev/null && kill -9 "$pid"
  rm -f "$PIDFILE"
  echo "stopped server (pid $pid)"
}

cmd_restart() {
  cmd_down
  cmd_up || return 1
  say "server log after restart"
  sleep 1
  # The startup load logs "loaded snapshot" with its id, extent and elapsed time.
  grep -E "loaded snapshot|no snapshot published" "$LOGFILE" \
    || echo "(no snapshot load line in the log)"
}

# Shows a response, replacing every base64 bytes field named in $2 by its text next to it.
show_found() {
  jq -r '
    def txt: if . == null then "(absent)" else @base64d end;
    "at=\(.at // "0")  " + (
      if .state.found then "found value=\"\(.state.found.value // "" | txt)\" version=\(.state.found.version | tojson)"
      else "not found" end)'
}

cmd_put() {
  local key="${1:?usage: put <key> <value>}" value="${2:?usage: put <key> <value>}"
  local body
  body="{\"txn_id\":\"$(new_txn_id)\",\"ops\":[{\"put\":{\"key\":\"$(b64 "$key")\",\"value\":\"$(b64 "$value")\"}}]}"
  grpc "$KV_ADDR" pulicat.v1.Kv/Submit "$body"
}

cmd_del() {
  local key="${1:?usage: del <key>}"
  local body
  body="{\"txn_id\":\"$(new_txn_id)\",\"ops\":[{\"delete\":{\"key\":\"$(b64 "$key")\"}}]}"
  grpc "$KV_ADDR" pulicat.v1.Kv/Submit "$body"
}

cmd_get() {
  local key="${1:?usage: get <key> [stale|linear|atleast N]}"; shift
  local cons; cons="$(consistency_json "$@")" || return 1
  local body="{\"key\":\"$(b64 "$key")\",\"consistency\":$cons}"
  grpc "$KV_ADDR" pulicat.v1.Kv/Get "$body" | show_found
}

cmd_mget() {
  [[ $# -gt 0 ]] || { echo "usage: mget <k1> <k2>..." >&2; return 1; }
  local keys="" k
  for k in "$@"; do keys+="${keys:+,}\"$(b64 "$k")\""; done
  local body="{\"keys\":[$keys],\"consistency\":{\"linearizable\":{}}}"
  local i=0 out
  out="$(grpc "$KV_ADDR" pulicat.v1.Kv/TransactGet "$body")" || return 1
  echo "at=$(jq -r '.at // "0"' <<<"$out")"
  for k in "$@"; do
    printf '  %s -> ' "$k"
    jq -r --argjson i "$i" '.states[$i] | if .found then "\"\(.found.value // "" | @base64d)\" version=\(.found.version | tojson)" else "not found" end' <<<"$out"
    i=$((i + 1))
  done
}

cmd_fill() {
  local n="${1:?usage: fill <n>}" i
  for i in $(seq 1 "$n"); do
    cmd_put "key-$i" "value-$i" 2>/dev/null | jq -c --arg k "key-$i" '{key:$k, committed:.committed.version}' \
      || return 1
  done
  echo "(each put ran: grpcurl ... pulicat.v1.Kv/Submit with one put op; see 'put' for the raw call)"
}

cmd_snapshot() {
  local out
  out="$(grpc "$ADMIN_ADDR" pulicat.v1.Admin/Snapshot '{}')" || return 1
  jq -r '"covers        = \(.covers // "0")\nsnapshot id   = \(.snapshotId // "0")\nbytes         = \(.bytes // "0")\nlocation      = \(.location)\nchain version = \(.chainVersion // "0")"' <<<"$out"
  local loc; loc="$(jq -r .location <<<"$out")"
  echo "$loc" >"$LAST_SNAPSHOT"
  echo "$loc" >>"$SNAPSHOT_KEYS"
}

# The object key inside the bucket for an s3://bucket/key location.
location_key() { sed "s#^s3://[^/]*/##" <<<"$1"; }

# Prints a time given in milliseconds since the epoch.
fmt_ms() {
  local ms="$1" s
  s=$((ms / 1000))
  date -r "$s" '+%Y-%m-%d %H:%M:%S' 2>/dev/null || date -d "@$s" '+%Y-%m-%d %H:%M:%S'
}

cmd_trim() {
  local out
  out="$(grpc "$ADMIN_ADDR" pulicat.v1.Admin/Trim '{}')" || return 1
  echo "chain version = $(jq -r '.chainVersion // "0"' <<<"$out")"
  echo "deleted:"
  jq -r '(.deleted // [])[] | "  " + (if .loglet then "loglet \(.loglet)" else "snapshot \(.snapshot)" end)' <<<"$out"
  [[ "$(jq '(.deleted // []) | length' <<<"$out")" == 0 ]] && echo "  (none)"
  echo "waiting:"
  local line
  while IFS=$'\t' read -r what ms; do
    [[ -n "$what" ]] && echo "  $what ready at $(fmt_ms "$ms") (unix ms $ms)"
  done < <(jq -r '(.waiting // [])[] | [(.item | if .loglet then "loglet \(.loglet)" else "snapshot \(.snapshot)" end), .readyAtUnixMs] | @tsv' <<<"$out")
  [[ "$(jq '(.waiting // []) | length' <<<"$out")" == 0 ]] && echo "  (none)"
  return 0
}

# Decodes one stored DynamoDB value (base64 blob) with the pulicat decoder.
decode_hex() { # kind; reads base64 lines on stdin
  local kind="$1" line
  while read -r line; do
    printf '%s' "$line" | base64 -d | xxd -p | tr -d '\n'; echo
  done | "$BIN" decode "$kind"
}

cmd_chain() {
  local val
  val="$(ddb get-item --table-name "$PG_META" \
    --key "{\"pk\":{\"S\":\"vt#$PG_VT#meta\"},\"sk\":{\"S\":\"chain\"}}" \
    --query 'Item.val.B' --output text)" || return 1
  if [[ -z "$val" || "$val" == None ]]; then echo "no chain item yet (run 'up')"; return 0; fi
  echo "$val" | decode_hex chain | jq .
  echo "stored chain item: $(printf '%s' "$val" | base64 -d | wc -c | tr -d ' ') bytes"
  return 0
}

cmd_slots() {
  local n="${1:-5}" items
  items="$(ddb scan --table-name "$PG_LOG" --output json)" || return 1
  echo "log items: $(jq '.Items | length' <<<"$items")"
  echo "last $n decoded:"
  local rows row pk sk val
  rows="$(jq -r --argjson n "$n" '.Items | sort_by(.pk.S, .sk.S) | .[-$n:][] | [.pk.S, .sk.S, .val.B] | @tsv' <<<"$items")"
  [[ -z "$rows" ]] && return 0
  while IFS=$'\t' read -r pk sk val; do
    printf '%s %s ' "${pk##*#ll#}" "$sk"
    echo "$val" | decode_hex entry | jq -c .
  done <<<"$rows"
}

cmd_object() {
  [[ -f "$LAST_SNAPSHOT" ]] || { echo "no snapshot taken yet (run 'snapshot')" >&2; return 1; }
  local loc key; loc="$(cat "$LAST_SNAPSHOT")"; key="$(location_key "$loc")"
  echo "object: $loc  (bucket $BUCKET, key $key)"
  echo '$ aws --endpoint-url '"$S3_URL"' s3api head-object --bucket '"$BUCKET"' --key '"$key"
  s3api head-object --bucket "$BUCKET" --key "$key" --query '{size:ContentLength,etag:ETag}' --output json || return 1
  echo "first 64 bytes:"
  s3api get-object --bucket "$BUCKET" --key "$key" --range bytes=0-63 "$STATE/object-head.bin" >/dev/null || return 1
  xxd "$STATE/object-head.bin"
}

cmd_reset() {
  cmd_down
  local t k
  for t in "$PG_META" "$PG_LOG"; do
    if ddb delete-table --table-name "$t" >/dev/null 2>&1; then echo "deleted table $t"; else echo "table $t not present"; fi
  done
  if [[ -f "$SNAPSHOT_KEYS" ]]; then
    while read -r loc; do
      [[ -z "$loc" ]] && continue
      k="$(location_key "$loc")"
      s3api delete-object --bucket "$BUCKET" --key "$k" >/dev/null 2>&1 && echo "deleted object $k"
    done < <(sort -u "$SNAPSHOT_KEYS")
  fi
  rm -f "$SNAPSHOT_KEYS" "$LAST_SNAPSHOT" "$STATE/object-head.bin"
}

cmd_demo() {
  step() { printf '\n\n########## %s\n' "$*"; }
  step "1. up: build, create tables, start the server"; cmd_up || return 1
  step "2. fill 20 keys (key-1..key-20)"; cmd_fill 20
  step "3. linearizable get of key-7"; cmd_get key-7 linear
  step "4. snapshot: seal, capture state, upload to S3, publish in the chain"; cmd_snapshot || return 1
  step "5. put 5 more keys after the snapshot (key-21..key-25)"
  local i; for i in 21 22 23 24 25; do cmd_put "key-$i" "value-$i" 2>/dev/null | jq -c '.committed.version'; done
  step "6. chain: sealed loglets, snapshot manifest, garbage list"; cmd_chain
  step "7. object: the snapshot object in S3"; cmd_object
  step "8. trim: the old loglet waits out the 1 h grace period, so nothing is deleted"; cmd_trim
  step "9. restart: the server loads the snapshot, then replays the log after it"; cmd_restart || return 1
  step "10. keys written before and after the snapshot survived"
  cmd_get key-7 linear; cmd_get key-23 linear
  step "11. down"; cmd_down
}

cmd_append() {
  local key="${1:?usage: append <counter> <value> [n]}" value="${2:?usage: append <counter> <value> [n]}" n="${3:-1}"
  local body out
  body="{\"txn_id\":\"$(new_txn_id)\",\"ops\":[{\"append\":{\"key\":\"$(b64 "$key")\",\"value\":\"$(b64 "$value")\",\"n\":\"$n\"}}]}"
  out="$(grpc "$KV_ADDR" pulicat.v1.Kv/Submit "$body")" || return 1
  echo "$out"
  jq -r 'if .committed then "committed version=\(.committed.version | tojson) counters=\(.committed.counters // [] | tojson)"
         else "aborted op=\(.aborted.failedOp // 0) reason=\(.aborted.reason | keys[0])" end' <<<"$out"
}

# Prints one Scan response: the position, the cursor, then one line per item.
show_page() {
  jq -r '"at=\(.at // "0") cursor=\(if .cursor then (.cursor | @base64d) else "(none)" end)",
    ((.items // [])[] | "  \(.key | @base64d) -> \"\(.value // "" | @base64d)\" version=\(.version | tojson)")'
}

# Runs one Scan. Args: prefix, start JSON fragment (or empty), limit, consistency JSON.
scan_call() {
  local body="{\"prefix\":\"$(b64 "$1")\"${2:+,$2},\"limit\":$3,\"consistency\":$4}"
  grpc "$KV_ADDR" pulicat.v1.Kv/Scan "$body"
}

cmd_scan() {
  local prefix="${1:?usage: scan <prefix> [from <key> | after <key>] [limit <n>] [stale|linear|atleast N]}"; shift
  local start="" limit=100
  while [[ $# -gt 0 ]]; do
    case "$1" in
      from) start="\"from\":\"$(b64 "${2:?from needs a key}")\""; shift 2 ;;
      after) start="\"after\":\"$(b64 "${2:?after needs a key}")\""; shift 2 ;;
      limit) limit="${2:?limit needs a number}"; shift 2 ;;
      *) break ;;
    esac
  done
  local cons; cons="$(consistency_json "$@")" || return 1
  scan_call "$prefix" "$start" "$limit" "$cons" | show_page
}

cmd_scanall() {
  local prefix="${1:?usage: scanall <prefix> [limit <n>]}"; shift
  local limit=100
  [[ "${1:-}" == limit ]] && limit="${2:?limit needs a number}"
  local start="" cons='{"linearizable":{}}' page=0 out at cursor
  while :; do
    page=$((page + 1))
    printf -- '-- page %d\n' "$page"
    out="$(scan_call "$prefix" "$start" "$limit" "$cons")" || return 1
    show_page <<<"$out"
    cursor="$(jq -r '.cursor // empty' <<<"$out")"
    [[ -n "$cursor" ]] || break
    at="$(jq -r '.at // "0"' <<<"$out")"
    start="\"after\":\"$cursor\""
    if [[ "$at" -gt 0 ]]; then cons="{\"at_least\":\"$((at - 1))\"}"; else cons='{"linearizable":{}}'; fi
  done
}

# Narrated Append and Scan demo; assumes the server is already up.
cmd_counters() {
  step() { printf '\n\n########## %s\n' "$*"; }
  local c="orders-$(date +%s)" i
  step "1. three appends to counter $c, one at a time: entries $c/...01, 02, 03"
  for i in 1 2 3; do cmd_append "$c" "order-$i" | tail -1; done
  step "2. one append with n=4: the counter jumps 3 -> 7 and only entry 7 is written"
  cmd_append "$c" "order-7" 4 | tail -1
  step "3. the counter itself is a plain key holding 20 digits"
  cmd_get "$c" linear
  step "4. scan $c/ with limit 3: a cursor shows more keys follow"
  cmd_scan "$c/" limit 3
  step "5. scanall $c/ with limit 3: follows the cursor page by page"
  cmd_scanall "$c/" limit 3
  step "6. scan after the second entry: starts just past $c/00000000000000000002"
  cmd_scan "$c/" after "$c/00000000000000000002"
  step "7. abort: append to a key whose value is not a counter (expect not_a_counter)"
  cmd_put notcounter hello >/dev/null 2>&1
  cmd_append notcounter x | tail -1
  step "8. error: append with n=0 (expect INVALID_ARGUMENT about append.n)"
  cmd_append "$c" x 0 || true
}

cmd_help() {
  cat <<HELP
usage: tools/playground.sh <subcommand> [args]

  up                      build, create the tables, start the server, wait for both ports
  down                    stop the server this script started
  restart                 down, then up, then show the snapshot-load log line
  put <key> <value>       e.g. put a 1
  del <key>               e.g. del a
  get <key> [mode]        e.g. get a   |   get a stale   |   get a atleast 12   (mode: stale, linear, atleast N)
  mget <k1> <k2>...       e.g. mget a b c   (TransactGet)
  fill <n>                put key-1..key-n with value-1..value-n
  append <counter> <value> [n]
                          one Append: counter += n (default 1), value stored at <counter>/<20-digit counter>
  scan <prefix> [from <key> | after <key>] [limit <n>] [mode]
                          one Scan page, e.g. scan orders/ limit 3   |   scan orders/ after orders/00000000000000000002
  scanall <prefix> [limit <n>]
                          follow the cursor page by page until it ends
  counters                narrated Append and Scan demo (server must be up)
  snapshot                Admin Snapshot; saves the object location
  trim                    Admin Trim; shows deleted items and what is still waiting
  chain                   decoded chain: sealed loglets, snapshot manifest, garbage list
  slots [n]               count log items, show the last n decoded entries (default 5)
  object                  HEAD the last snapshot object and show its first bytes
  demo                    narrated end-to-end run
  reset                   down, delete both tables and the recorded snapshot objects
  help                    this text

Environment overrides: PG_META (pg-meta), PG_LOG (pg-log), PG_VT (playground).
State lives under target/playground/.
HELP
}

sub="${1:-help}"; shift || true
case "$sub" in
  up) cmd_up ;;
  down) cmd_down ;;
  restart) cmd_restart ;;
  put) cmd_put "$@" ;;
  del) cmd_del "$@" ;;
  get) cmd_get "$@" ;;
  mget) cmd_mget "$@" ;;
  fill) cmd_fill "$@" ;;
  append) cmd_append "$@" ;;
  scan) cmd_scan "$@" ;;
  scanall) cmd_scanall "$@" ;;
  counters) cmd_counters ;;
  snapshot) cmd_snapshot ;;
  trim) cmd_trim ;;
  chain) cmd_chain ;;
  slots) cmd_slots "$@" ;;
  object) cmd_object ;;
  demo) cmd_demo ;;
  reset) cmd_reset ;;
  help|-h|--help) cmd_help ;;
  *) echo "unknown subcommand: $sub" >&2; cmd_help >&2; exit 1 ;;
esac
