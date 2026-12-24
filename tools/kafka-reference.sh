#!/usr/bin/env bash
# Runs the reference broker, Apache Kafka 3.9.1, for the conformance suite and the external suites.
#   tools/kafka-reference.sh start   single-node KRaft in Podman, container mds-kafka-ref,
#                                    reachable at localhost:19092; returns once the broker answers
#   tools/kafka-reference.sh stop    removes the container
# KAFKA_REF_NAME and KAFKA_REF_PORT, when set, replace the container name and the port, so that several
# brokers can run side by side. KAFKA_REF_HEAP, when set, is passed to the container as KAFKA_HEAP_OPTS
# (unset: the image's own heap).
# KAFKA_NUM_PARTITIONS, when set, is passed as the broker's num.partitions (unset: Kafka's default, 1).
# Settings are Kafka's defaults, with two exceptions. The StandardAuthorizer allows everything that
# has no ACL, and one ACL denies every transactional id, so that the broker itself answers
# TRANSACTIONAL_ID_AUTHORIZATION_FAILED to transactional requests, as the manifester broker does.
# One internal-topic setting is lowered to 1 replica because there is one node.
set -euo pipefail

NAME="${KAFKA_REF_NAME:-mds-kafka-ref}"
IMAGE=docker.io/apache/kafka:3.9.1
PORT="${KAFKA_REF_PORT:-19092}"
KAFKA_BIN=/opt/kafka/bin

ready() {
    podman exec "$NAME" "$KAFKA_BIN/kafka-broker-api-versions.sh" \
        --bootstrap-server localhost:9092 >/dev/null 2>&1
}

start() {
    if podman container exists "$NAME"; then
        echo "kafka-reference: $NAME already exists; run stop first" >&2
        exit 1
    fi
    local partitions=()
    if [[ -n "${KAFKA_NUM_PARTITIONS:-}" ]]; then
        partitions=(-e "KAFKA_NUM_PARTITIONS=$KAFKA_NUM_PARTITIONS")
    fi
    local heap=()
    if [[ -n "${KAFKA_REF_HEAP:-}" ]]; then
        heap=(-e "KAFKA_HEAP_OPTS=$KAFKA_REF_HEAP")
    fi
    podman run -d --name "$NAME" -p "$PORT:$PORT" \
        -e KAFKA_NODE_ID=1 \
        -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS="PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:$PORT" \
        -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://localhost:9092,EXTERNAL://localhost:$PORT" \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT" \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
        -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
        -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
        -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
        -e KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=true \
        ${partitions[@]+"${partitions[@]}"} \
        ${heap[@]+"${heap[@]}"} \
        "$IMAGE" >/dev/null

    local waited=0
    until ready; do
        if (( waited >= 60 )); then
            echo "kafka-reference: the broker did not answer within 60 s" >&2
            podman logs --tail 20 "$NAME" >&2 || true
            exit 1
        fi
        sleep 1
        waited=$((waited + 1))
    done

    podman exec "$NAME" "$KAFKA_BIN/kafka-acls.sh" --bootstrap-server localhost:9092 \
        --add --deny-principal 'User:*' --operation All --transactional-id '*' --force >/dev/null
    echo "kafka-reference: ready at localhost:$PORT after $waited s"
}

stop() {
    podman rm -f "$NAME" >/dev/null 2>&1 || true
    echo "kafka-reference: stopped"
}

case "${1:-}" in
    start) start ;;
    stop) stop ;;
    *) echo "usage: $0 start|stop" >&2; exit 2 ;;
esac
