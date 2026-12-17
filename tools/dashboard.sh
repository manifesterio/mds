#!/usr/bin/env bash
# Runs one pulicat server with its metrics on a Grafana dashboard, until it is stopped:
#   tools/dashboard.sh
# Everything runs in podman containers named dash-* on one network: the server (`pulicat serve`
# of the working tree), DynamoDB Local for the log, SeaweedFS S3 for the snapshots, a light load,
# Prometheus and Grafana. Only Grafana is published, on 127.0.0.1:$GRAFANA_PORT (default 3000),
# and anyone may view it without a login. A snapshot and a trim run every two minutes.
# Ctrl-C, or `kill` with the pid it prints, stops it and removes its containers, data and network.
# If the server or a store dies, the script says so and exits with code 1.
# The dashboard is deploy/grafana/pulicat.json. NO_BUILD=1 reuses the images of the last run.
# See docs/pulicat/operations.md. Needs podman.
set -euo pipefail

cd "$(dirname "$0")/.."
engine=podman
port="${GRAFANA_PORT:-3000}"
conf="$PWD/target/dashboard"
# Transactions per second and seconds of each phase of the load, which then starts again.
load="${LOAD:-10:60,30:60,60:60,20:60}"
mkdir -p "$conf"
if [[ -f "$conf/pid" ]] && kill -0 "$(cat "$conf/pid")" 2>/dev/null; then
    echo "already running (pid $(cat "$conf/pid"))" >&2
    exit 1
fi

if [[ -z "${NO_BUILD:-}" ]]; then
    "$engine" build -f tools/stress/Containerfile --build-arg PACKAGE=pulicat-cli --build-arg BIN=pulicat \
        -t stress-pulicat:worktree .
    "$engine" build -f tools/stress/Containerfile --build-arg PACKAGE=pulicat-stress --build-arg BIN=pulicat-stress \
        -t stress-loadgen:worktree .
fi

cleanup() {
    "$engine" rm -f -v -t 2 dash-admin dash-load dash-grafana dash-prometheus dash-server dash-s3 dash-dynamodb \
        >/dev/null 2>&1 || true
    "$engine" volume rm -f dash-dynamodb-data >/dev/null 2>&1 || true
    "$engine" network rm -f dash-net >/dev/null 2>&1 || true
    rm -f "$conf/pid"
}
trap cleanup EXIT
trap 'echo "stopping"; exit 0' INT TERM
cleanup
echo $$ >"$conf/pid"
"$engine" network create dash-net >/dev/null

# run <name> <memory limit> <podman run arguments...>
run() { "$engine" run -d --name "$1" --network dash-net --memory "$2" "${@:3}" >/dev/null; }

table() {
    "$engine" exec dash-dynamodb curl -sf -X POST http://localhost:8000/ \
        -H 'Content-Type: application/x-amz-json-1.0' -H 'X-Amz-Target: DynamoDB_20120810.CreateTable' \
        -H 'Authorization: AWS4-HMAC-SHA256 Credential=local/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=0' \
        -d '{"TableName":"'"$1"'","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]}' >/dev/null
}

run dash-dynamodb 500m -v dash-dynamodb-data:/home/dynamodblocal/data:U docker.io/amazon/dynamodb-local:3.3.2 \
    -Xmx300m -jar DynamoDBLocal.jar -sharedDb -dbPath /home/dynamodblocal/data -disableTelemetry
run dash-s3 500m -e GOMEMLIMIT=350MiB docker.io/chrislusf/seaweedfs:4.56 \
    mini -dir=/data -bucket=pulicat -master.telemetry=false
for _ in $(seq 60); do table dash_meta 2>/dev/null && break; sleep 1; done
table dash_log0

# The trim grace period is the shortest the server allows.
run dash-server 300m \
    -e PULICAT_BACKEND=dynamo -e PULICAT_DYNAMO_ENDPOINT=http://dash-dynamodb:8000 \
    -e PULICAT_STATIC_ACCESS_KEY=local -e PULICAT_STATIC_SECRET_KEY=local \
    -e PULICAT_VIRTUAL_TABLE=dashboard -e PULICAT_META_TABLE=dash_meta -e PULICAT_LOGLET_TABLE=dash_log0 \
    -e PULICAT_SNAPSHOT_BUCKET=pulicat -e PULICAT_SNAPSHOT_PREFIX=dashboard \
    -e PULICAT_SNAPSHOT_S3_ENDPOINT=http://dash-s3:8333 -e PULICAT_TRIM_GRACE_SECS=120 \
    -e PULICAT_LISTEN=0.0.0.0:50051 -e PULICAT_ADMIN_LISTEN=0.0.0.0:50052 \
    -e PULICAT_METRICS_LISTEN=0.0.0.0:9464 stress-pulicat:worktree serve
run dash-load 200m --entrypoint sh stress-loadgen:worktree -c \
    "while sleep 1; do app --endpoint http://dash-server:50051 --out /tmp/load.json --puts 2 --phases $load; done"

cat >"$conf/prometheus.yml" <<'YML'
global: { scrape_interval: 5s }
scrape_configs:
  - job_name: pulicat
    static_configs: [{ targets: ["dash-server:9464"] }]
YML
cat >"$conf/datasource.yml" <<'YML'
apiVersion: 1
datasources:
  - { name: Prometheus, uid: prometheus, type: prometheus, url: "http://dash-prometheus:9090", isDefault: true, jsonData: { timeInterval: 5s } }
YML
cat >"$conf/dashboards.yml" <<'YML'
apiVersion: 1
providers: [{ name: pulicat, type: file, options: { path: /etc/dashboards } }]
YML
run dash-prometheus 300m -v "$conf/prometheus.yml:/etc/prometheus/prometheus.yml:ro" docker.io/prom/prometheus:v3.17.0
run dash-grafana 600m -e GOMEMLIMIT=400MiB -p "127.0.0.1:$port:3000" \
    -v "$conf/datasource.yml:/etc/grafana/provisioning/datasources/pulicat.yml:ro" \
    -v "$conf/dashboards.yml:/etc/grafana/provisioning/dashboards/pulicat.yml:ro" \
    -v "$PWD/deploy/grafana:/etc/dashboards:ro" \
    -e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_DISABLE_LOGIN_FORM=true -e GF_AUTH_BASIC_ENABLED=false \
    -e GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=/etc/dashboards/pulicat.json \
    -e GF_ANALYTICS_REPORTING_ENABLED=false -e GF_ANALYTICS_CHECK_FOR_UPDATES=false \
    docker.io/grafana/grafana:13.3.3

# admin <method>: calls the server's admin service. A failure is shown, and counted by the server.
admin() {
    "$engine" run --rm --name dash-admin --network dash-net --memory 100m \
        -v "$PWD/pulicat/proto/proto:/proto:ro" docker.io/fullstorydev/grpcurl:v1.9.3 \
        -plaintext -import-path /proto -proto pulicat/v1/kv.proto -d '{}' dash-server:50052 "pulicat.v1.Admin/$1" \
        >"$conf/$1.json" 2>&1 || { echo "$(date +%H:%M:%S) $1 failed:"; cat "$conf/$1.json"; }
}

# Exits with code 1 if the server or a store is no longer running.
check() {
    local name state
    for name in dash-server dash-dynamodb dash-s3; do
        state="$("$engine" inspect "$name" --format '{{.State.Status}} {{.State.ExitCode}} oom={{.State.OOMKilled}}' 2>&1 || true)"
        if [[ "$state" != running* ]]; then
            echo "$name is not running any more ($state); its last lines:" >&2
            "$engine" logs --tail 20 "$name" >&2 || true
            exit 1
        fi
    done
}

for _ in $(seq 60); do
    check
    curl -sf -o /dev/null "http://127.0.0.1:$port/api/health" && break
    sleep 2
done
curl -sf -o /dev/null "http://127.0.0.1:$port/api/health" || { echo "Grafana does not answer on port $port" >&2; exit 1; }
echo "dashboard: http://localhost:$port/d/pulicat"
echo "Ctrl-C or \`kill $$\` stops it and removes everything it started"

next=$((SECONDS + 60))
while true; do
    check
    if ((SECONDS >= next)); then
        next=$((SECONDS + 120))
        admin Snapshot
        admin Trim
    fi
    sleep 5
done
