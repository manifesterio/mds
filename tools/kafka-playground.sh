#!/usr/bin/env bash
# Containerized MDS playground: SeaweedFS (S3), DynamoDB Local, a Pulicat metadata server and an
# MDS broker, each in its own container on one podman network, plus the Kafka 3.9.1 CLI.
# `TLS=1 tools/kafka-playground.sh up` starts a broker that serves TLS only.
# Run `tools/kafka-playground.sh help` for the subcommands.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENGINE="${ENGINE:-podman}"
NET=mds-pg
IMAGE="${IMAGE:-localhost/mds-playground:local}"
INSPECT_IMAGE="${INSPECT_IMAGE:-localhost/mds-inspect:local}"
S3_IMAGE=docker.io/chrislusf/seaweedfs:4.56
DDB_IMAGE=docker.io/amazon/dynamodb-local:3.3.2
KAFKA_IMAGE=docker.io/apache/kafka:3.9.1
BUCKET=mds
TABLES=(cluster-meta cluster-log groups-meta groups-log)
TLS_DIR="$ROOT/target/tls"

say() { printf '\n== %s\n' "$*"; }
e() { "$ENGINE" "$@"; }
running() { [[ "$(e inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" == true ]]; }
# Whether the broker's container was started with TLS.
broker_tls() {
  grep -q '^MDS_KAFKA_TLS_CERT=' <<<"$(e inspect -f '{{range .Config.Env}}{{println .}}{{end}}' mds-pg-broker 2>/dev/null)"
}

cmd_build() {
  say "build $IMAGE (release build of the manifester binary)"
  e build -f "$ROOT/tools/stress/Containerfile" \
    --build-arg PACKAGE=manifester --build-arg BIN=manifester -t "$IMAGE" "$ROOT"
}

# Creates one pk/sk table in DynamoDB Local; an existing table is fine.
ddb_table() {
  local out
  out="$(e exec mds-pg-ddb curl -s -X POST http://localhost:8000/ \
    -H 'Content-Type: application/x-amz-json-1.0' -H 'X-Amz-Target: DynamoDB_20120810.CreateTable' \
    -H 'Authorization: AWS4-HMAC-SHA256 Credential=dummy/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=0' \
    -d '{"TableName":"'"$1"'","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]}')" || return 1
  if grep -q TableDescription <<<"$out"; then echo "  created table $1"
  elif grep -q ResourceInUseException <<<"$out"; then echo "  table $1 already exists"
  else echo "$out" >&2; return 1; fi
}

wait_port() { # container port label
  local i
  for i in $(seq 1 120); do
    if e exec "$1" bash -c "exec 3<>/dev/tcp/127.0.0.1/$2" 2>/dev/null; then echo "  $3 is up"; return 0; fi
    running "$1" || { echo "$1 exited; its log:" >&2; e logs "$1" >&2; return 1; }
    sleep 0.5
  done
  echo "$3 did not open port $2 in time; its log:" >&2; e logs "$1" >&2; return 1
}

cmd_up() {
  e image exists "$IMAGE" || cmd_build
  e network exists "$NET" || e network create "$NET" >/dev/null

  say "S3 (SeaweedFS) on localhost:8333, bucket $BUCKET"
  running mds-pg-s3 || { e rm -f mds-pg-s3 >/dev/null 2>&1 || true
    e run -d --name mds-pg-s3 --network "$NET" -p 8333:8333 -v mds-pg-s3-data:/data \
      "$S3_IMAGE" mini -dir=/data -bucket="$BUCKET" >/dev/null; }

  say "DynamoDB Local on localhost:8000"
  running mds-pg-ddb || { e rm -f mds-pg-ddb >/dev/null 2>&1 || true
    e run -d --name mds-pg-ddb --network "$NET" -p 8000:8000 -v mds-pg-ddb-data:/home/dynamodblocal/data:U \
      "$DDB_IMAGE" -Xmx400m -jar DynamoDBLocal.jar -sharedDb -dbPath /home/dynamodblocal/data -disableTelemetry >/dev/null; }
  local i t
  for i in $(seq 1 60); do ddb_table "${TABLES[0]}" 2>/dev/null && break; sleep 1; done
  for t in "${TABLES[@]:1}"; do ddb_table "$t"; done

  say "Pulicat (metadata store on DynamoDB, snapshots to S3): cluster :50051/:50052, groups :50053/:50054"
  running mds-pg-pulicat || { e rm -f mds-pg-pulicat >/dev/null 2>&1 || true
    e run -d --name mds-pg-pulicat --network "$NET" \
      -p 50051:50051 -p 50052:50052 -p 50053:50053 -p 50054:50054 -p 9464:9464 \
      -e RUST_LOG=info -e MANIFESTER_ROLES=pulicat -e MANIFESTER_METRICS_LISTEN=0.0.0.0:9464 \
      -e PULICAT_BACKEND=dynamo -e PULICAT_DYNAMO_ENDPOINT=http://mds-pg-ddb:8000 -e PULICAT_AWS_REGION=us-east-1 \
      -e PULICAT_STATIC_ACCESS_KEY=dummy -e PULICAT_STATIC_SECRET_KEY=dummysecret \
      -e PULICAT_CLUSTER_META_TABLE=cluster-meta -e PULICAT_CLUSTER_LOGLET_TABLE=cluster-log \
      -e PULICAT_GROUPS_META_TABLE=groups-meta -e PULICAT_GROUPS_LOGLET_TABLE=groups-log \
      -e PULICAT_LISTEN=0.0.0.0:50051 -e PULICAT_ADMIN_LISTEN=0.0.0.0:50052 \
      -e PULICAT_GROUPS_LISTEN=0.0.0.0:50053 -e PULICAT_GROUPS_ADMIN_LISTEN=0.0.0.0:50054 \
      -e PULICAT_SNAPSHOT_BUCKET="$BUCKET" -e PULICAT_SNAPSHOT_PREFIX=pulicat \
      -e PULICAT_SNAPSHOT_S3_ENDPOINT=http://mds-pg-s3:8333 \
      "$IMAGE" serve >/dev/null; }
  wait_port mds-pg-pulicat 50051 "pulicat cluster" || return 1
  wait_port mds-pg-pulicat 50053 "pulicat groups" || return 1

  say "MDS broker (Kafka protocol) on localhost:9092"
  local tls=() want=0 has=0
  if [[ "${TLS:-}" == 1 ]]; then
    want=1
    "$ROOT/tools/make-tls-cert.sh"
    printf '%s\n' security.protocol=SSL ssl.truststore.type=PEM ssl.truststore.location=/tls/cert.pem \
      >"$TLS_DIR/client.properties"
    chmod 644 "$TLS_DIR/client.properties"
    tls=(-v "$TLS_DIR:/tls:ro,z" -e MDS_KAFKA_TLS_CERT=/tls/cert.pem -e MDS_KAFKA_TLS_KEY=/tls/key.pem)
  fi
  # a running broker with the other setting is replaced
  if running mds-pg-broker; then
    if broker_tls; then has=1; fi
    [[ "$has" == "$want" ]] || e rm -f mds-pg-broker >/dev/null
  fi
  running mds-pg-broker || { e rm -f mds-pg-broker >/dev/null 2>&1 || true
    e run -d --name mds-pg-broker --network "$NET" --ulimit nofile=4096:4096 -p 9092:9092 -p 9465:9464 \
      ${tls[@]+"${tls[@]}"} \
      -e RUST_LOG=info -e MANIFESTER_ROLES=broker -e MANIFESTER_METRICS_LISTEN=0.0.0.0:9464 \
      -e MDS_BROKER_ID=0 -e MDS_KAFKA_LISTEN=0.0.0.0:9092 -e MDS_KAFKA_ADVERTISED=localhost:9092 \
      -e MDS_CLUSTER_ADDR=mds-pg-pulicat:50051 -e MDS_GROUPS_ADDR=mds-pg-pulicat:50053 \
      -e MDS_NUM_PARTITIONS=3 \
      -e MDS_S3_BUCKET="$BUCKET" -e MDS_S3_ENDPOINT=http://mds-pg-s3:8333 \
      -e MDS_STATIC_ACCESS_KEY=dummy -e MDS_STATIC_SECRET_KEY=dummysecret \
      "$IMAGE" serve >/dev/null; }
  wait_port mds-pg-broker 9092 "broker" || return 1

  cmd_status
  cat <<EOF

Ready. Try:
  tools/kafka-playground.sh cli            # a shell with the Kafka CLI on its PATH
  tools/kafka-playground.sh demo           # create a topic, produce, consume, describe the group
EOF
}

cmd_status() {
  say "containers"
  e ps -a --filter "name=mds-pg-" --format '  {{.Names}}\t{{.Status}}\t{{.Ports}}'
}

cmd_logs() { e logs --tail="${2:-100}" -f "mds-pg-${1:?usage: logs <s3|ddb|pulicat|broker> [lines]}"; }

# The Kafka CLI shares the broker's network namespace, so localhost:9092 (the advertised
# address) reaches the broker from inside it, as it does from the host.
kafka_run() {
  local tty=(-i); [[ -t 0 && -t 1 ]] && tty=(-it)
  local trust=()
  if broker_tls; then
    trust=(-v "$TLS_DIR/cert.pem:/tls/cert.pem:ro,z" -v "$TLS_DIR/client.properties:/tls/client.properties:ro,z")
  fi
  e run --rm "${tty[@]}" --network container:mds-pg-broker ${trust[@]+"${trust[@]}"} \
    -e PATH=/opt/kafka/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    -e KAFKA_OPTS="-Dlog4j.configuration=file:/opt/kafka/config/tools-log4j.properties" \
    -e PS1='kafka-cli \w $ ' -w /opt/kafka/bin --entrypoint "$1" "$KAFKA_IMAGE" "${@:2}"
}

cmd_cli() {
  running mds-pg-broker || { echo "the broker is not running: run 'up' first" >&2; return 1; }
  cat <<'EOF'
Kafka 3.9.1 CLI against MDS at localhost:9092. Examples:
  kafka-topics.sh --bootstrap-server localhost:9092 --list
  kafka-topics.sh --bootstrap-server localhost:9092 --create --topic logs --partitions 3
  seq 1 10 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic logs
  kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic logs --group demo --from-beginning
  kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group demo
  kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name logs
  kafka-broker-api-versions.sh --bootstrap-server localhost:9092
Exit with Ctrl-D.
EOF
  if broker_tls; then
    cat <<'EOF'
This broker serves TLS only. Add the client configuration to each command:
  --producer.config /tls/client.properties   to kafka-console-producer.sh
  --consumer.config /tls/client.properties   to kafka-console-consumer.sh
  --command-config /tls/client.properties    to the other tools above
EOF
  fi
  kafka_run bash
}

# With a broker that serves TLS, each tool gets the client configuration under its own flag.
cmd_kafka() {
  local tool="${1:?usage: kafka <tool.sh> [args...]}" config=()
  shift
  if broker_tls; then
    case "${tool##*/}" in
      kafka-console-producer.sh|kafka-producer-perf-test.sh)
        config=(--producer.config /tls/client.properties) ;;
      kafka-console-consumer.sh|kafka-consumer-perf-test.sh)
        config=(--consumer.config /tls/client.properties) ;;
      kafka-topics.sh|kafka-configs.sh|kafka-consumer-groups.sh|kafka-broker-api-versions.sh|\
      kafka-get-offsets.sh|kafka-delete-records.sh)
        config=(--command-config /tls/client.properties) ;;
    esac
  fi
  kafka_run "$tool" ${config[@]+"${config[@]}"} "$@"
}

cmd_demo() {
  local b=(--bootstrap-server localhost:9092) topic="demo-$(date +%s)"
  say "create topic $topic with 3 partitions"
  cmd_kafka kafka-topics.sh "${b[@]}" --create --topic "$topic" --partitions 3
  cmd_kafka kafka-topics.sh "${b[@]}" --describe --topic "$topic"
  say "produce 10 keyed records"
  for i in $(seq 1 10); do echo "user-$((i % 4)):event-$i"; done \
    | cmd_kafka kafka-console-producer.sh "${b[@]}" --topic "$topic" \
        --property parse.key=true --property key.separator=:
  say "consume them back in group demo-group"
  cmd_kafka kafka-console-consumer.sh "${b[@]}" --topic "$topic" --group demo-group --from-beginning \
    --max-messages 10 --property print.key=true --property print.partition=true --property print.offset=true
  say "group offsets"
  cmd_kafka kafka-consumer-groups.sh "${b[@]}" --describe --group demo-group
  say "the broker's files in S3 (bucket $BUCKET)"
  cmd_s3ls | tail -n 10
}

cmd_s3ls() {
  e run --rm --network "$NET" --entrypoint sh "$S3_IMAGE" -c \
    "wget -q -O- 'http://mds-pg-s3:8333/$BUCKET?list-type=2' \
     | tr '<' '\\n' | sed -n 's/^Key>//p'"
}

cmd_ddb() {
  local t
  for t in "${TABLES[@]}"; do
    printf '  %-14s ' "$t"
    e exec mds-pg-ddb curl -s -X POST http://localhost:8000/ \
      -H 'Content-Type: application/x-amz-json-1.0' -H 'X-Amz-Target: DynamoDB_20120810.Scan' \
      -H 'Authorization: AWS4-HMAC-SHA256 Credential=dummy/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=0' \
      -d '{"TableName":"'"$t"'","Select":"COUNT"}' | jq -r '"\(.Count) items"'
  done
}

cmd_build_inspect() {
  say "build $INSPECT_IMAGE (mds-inspect, the debugging tool for Pulicat's data)"
  e build -f "$ROOT/tools/stress/Containerfile" \
    --build-arg PACKAGE=mds-inspect --build-arg BIN=mds-inspect -t "$INSPECT_IMAGE" "$ROOT"
}

# Runs mds-inspect on the playground network, building its image first if missing.
inspect() {
  e image exists "$INSPECT_IMAGE" || cmd_build_inspect >&2
  e run --rm --network "$NET" -e AWS_ACCESS_KEY_ID=dummy -e AWS_SECRET_ACCESS_KEY=dummysecret \
    "$INSPECT_IMAGE" "$@"
}

# The virtual table named by $1, cluster or groups, else a usage error.
table_arg() {
  case "${1:-cluster}" in cluster|groups) echo "${1:-cluster}" ;;
    *) echo "the table is cluster or groups, not $1" >&2; return 1 ;; esac
}

# Pulicat's "select *": every key of the cluster table (topics, partitions, files) or the groups
# table (consumer groups, committed offsets), with each value decoded by its record type.
cmd_scan() {
  local table port; table="$(table_arg "${1:-}")" || return 1
  [[ "$table" == cluster ]] && port=50051 || port=50053
  inspect scan "mds-pg-pulicat:$port" "${2:-}" --limit "${3:-1000}"
}

# The chain record in DynamoDB: the loglets that make up the log, the snapshot and the garbage.
cmd_chain() {
  local table; table="$(table_arg "${1:-}")" || return 1
  inspect chain --dynamo http://mds-pg-ddb:8000 --vt "$table" --table "$table-meta"
}

# The log entries in DynamoDB, oldest first: each transaction's ops, records decoded.
cmd_log() {
  local table; table="$(table_arg "${1:-}")" || return 1
  inspect log --dynamo http://mds-pg-ddb:8000 --vt "$table" --table "$table-meta" --last "${2:-20}"
}

cmd_down() {
  say "stop and remove the containers (data volumes are kept)"
  e rm -f mds-pg-broker mds-pg-pulicat mds-pg-ddb mds-pg-s3 >/dev/null 2>&1 || true
  cmd_status
}

cmd_reset() {
  cmd_down
  say "remove the data volumes and the network"
  e volume rm -f mds-pg-s3-data mds-pg-ddb-data >/dev/null 2>&1 || true
  e network rm -f "$NET" >/dev/null 2>&1 || true
  echo "  done"
}

cmd_help() {
  cat <<HELP
usage: tools/kafka-playground.sh <subcommand>

  build          build the manifester image ($IMAGE) from this tree
  up             start S3, DynamoDB Local, Pulicat and the broker (builds the image if missing).
                 With TLS=1 the broker serves TLS only, with a certificate made in target/tls/,
                 and clients trust target/tls/cert.pem. kafka and demo then pass the client
                 configuration themselves; in cli, add the flag that cli prints.
  status         list the playground containers
  cli            interactive shell with the Kafka 3.9.1 CLI tools, pointed at localhost:9092
  kafka <tool> [args]
                 run one Kafka CLI tool, e.g. kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
  demo           create a topic, produce, consume, describe the group, list the S3 objects
  s3ls           list the objects in the S3 bucket
  scan <cluster|groups> [prefix] [limit]
                 Pulicat's "select *": every key, its version, what it is and its value decoded,
                 e.g. scan cluster t/   (cluster: topics, partitions, files; groups: consumer
                 groups, committed offsets)
  chain <cluster|groups>
                 the chain record in DynamoDB: which loglets make up the log
  log <cluster|groups> [n]
                 the last n log entries in DynamoDB (default 20), records decoded
  ddb            count the items in each Pulicat DynamoDB table
  build-inspect  build $INSPECT_IMAGE, which scan, chain and log run (built when missing)
  logs <name> [n] follow a container's log: s3, ddb, pulicat or broker
  down           remove the containers, keep the data
  reset          remove the containers, the data volumes and the network

Host ports: Kafka 9092, S3 8333, DynamoDB 8000, Pulicat 50051-50054, metrics 9464 (pulicat) 9465 (broker).
HELP
}

sub="${1:-help}"; shift || true
case "$sub" in
  build) cmd_build ;;
  up) cmd_up ;;
  status) cmd_status ;;
  cli) cmd_cli ;;
  kafka) cmd_kafka "$@" ;;
  demo) cmd_demo ;;
  s3ls) cmd_s3ls ;;
  scan) cmd_scan "$@" ;;
  ddb) cmd_ddb ;;
  chain) cmd_chain "$@" ;;
  log) cmd_log "$@" ;;
  build-inspect) cmd_build_inspect ;;
  logs) cmd_logs "$@" ;;
  down) cmd_down ;;
  reset) cmd_reset ;;
  help|-h|--help) cmd_help ;;
  *) echo "unknown subcommand: $sub" >&2; cmd_help >&2; exit 1 ;;
esac
