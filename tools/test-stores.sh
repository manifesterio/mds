#!/usr/bin/env bash
# Runs the stores that the backend tests need, in Podman, with empty data on each start.
#   tools/test-stores.sh start   DynamoDB Local at localhost:8000, PostgreSQL at localhost:5432 and
#                                SeaweedFS (S3) at localhost:8333; returns once all three answer
#   tools/test-stores.sh stop    removes the containers
# The tests find them through DYNAMO_ENDPOINT, POSTGRES_URL and S3_ENDPOINT.
set -euo pipefail

run() { podman run -d --replace --name "$1" -p "127.0.0.1:$2:$2" "${@:3}" >/dev/null; }

# wait_for <container> <command...>: until the command succeeds, for at most 60 s.
wait_for() {
    local name="$1"
    shift
    for _ in $(seq 60); do
        if "$@" >/dev/null 2>&1; then return; fi
        sleep 1
    done
    echo "test-stores: $name did not answer within 60 s" >&2
    podman logs --tail 20 "$name" >&2 || true
    exit 1
}

start() {
    run mds-test-dynamodb 8000 docker.io/amazon/dynamodb-local:3.3.2 \
        -jar DynamoDBLocal.jar -sharedDb -inMemory -disableTelemetry
    run mds-test-postgres 5432 -e POSTGRES_PASSWORD=pulicat docker.io/library/postgres:18.7
    run mds-test-s3 8333 docker.io/chrislusf/seaweedfs:4.56 \
        mini -dir=/data -bucket=pulicat -master.telemetry=false
    wait_for mds-test-dynamodb curl -s http://localhost:8000
    # Over TCP, as the server that the image runs while it sets itself up has only a socket file.
    wait_for mds-test-postgres podman exec mds-test-postgres pg_isready -h 127.0.0.1 -U postgres
    wait_for mds-test-s3 curl -sf http://localhost:8333/pulicat
    echo "test-stores: ready"
}

case "${1:-}" in
    start) start ;;
    stop) podman rm -f -v mds-test-dynamodb mds-test-postgres mds-test-s3 ;;
    *) echo "usage: $0 start|stop" >&2; exit 2 ;;
esac
