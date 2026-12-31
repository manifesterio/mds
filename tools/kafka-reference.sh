#!/usr/bin/env bash
# Runs the reference broker, Apache Kafka 3.9.1, for the conformance suite and the external suites.
#   tools/kafka-reference.sh start   single-node KRaft in Podman, container mds-kafka-ref,
#                                    reachable at localhost:19092; returns once the broker answers
#   tools/kafka-reference.sh stop    removes the container
# KAFKA_REF_NAME and KAFKA_REF_PORT, when set, replace the container name and the port, so that several
# brokers can run side by side. KAFKA_REF_HEAP, when set, is passed to the container as KAFKA_HEAP_OPTS
# (unset: the image's own heap).
# KAFKA_REF_TLS_PORT, when set, adds a TLS listener at that port, with Kafka's default of asking for no
# client certificate. Each start makes a new self-signed certificate for localhost and 127.0.0.1 under
# target/kafka-reference-tls/$KAFKA_REF_NAME/ and prints where the certificate to trust is (openssl).
# KAFKA_NUM_PARTITIONS, when set, is passed as the broker's num.partitions (unset: Kafka's default, 1).
# Settings are Kafka's defaults, with two exceptions. The StandardAuthorizer allows everything that
# has no ACL, and one ACL denies every transactional id, so that the broker itself answers
# TRANSACTIONAL_ID_AUTHORIZATION_FAILED to transactional requests, as the manifester broker does.
# One internal-topic setting is lowered to 1 replica because there is one node.
set -euo pipefail

NAME="${KAFKA_REF_NAME:-mds-kafka-ref}"
IMAGE=docker.io/apache/kafka:3.9.1
PORT="${KAFKA_REF_PORT:-19092}"
TLS_PORT="${KAFKA_REF_TLS_PORT:-}"
TLS_DIR="$(cd "$(dirname "$0")/.." && pwd)/target/kafka-reference-tls/$NAME"
KAFKA_BIN=/opt/kafka/bin

ready() {
    podman exec "$NAME" "$KAFKA_BIN/kafka-broker-api-versions.sh" \
        --bootstrap-server localhost:9092 >/dev/null 2>&1
}

# The key store Kafka reads (the key, then the certificate) and the certificate a client trusts.
certificate() {
    mkdir -p "$TLS_DIR"
    # not a CA certificate: a client that checks that refuses one as a server's
    printf '%s\n' '[req]' 'distinguished_name = name' 'x509_extensions = server' 'prompt = no' \
        '[name]' 'CN = localhost' '[server]' 'basicConstraints = critical, CA:FALSE' \
        'subjectAltName = DNS:localhost, IP:127.0.0.1' >"$TLS_DIR/openssl.cnf"
    openssl req -x509 -newkey rsa:2048 -nodes -days 30 -config "$TLS_DIR/openssl.cnf" \
        -keyout "$TLS_DIR/key.pem" -out "$TLS_DIR/cert.pem" 2>/dev/null
    cat "$TLS_DIR/key.pem" "$TLS_DIR/cert.pem" >"$TLS_DIR/keystore.pem"
    # the broker runs as another user; the key is good for this test broker alone
    chmod 755 "$TLS_DIR"
    chmod 644 "$TLS_DIR/keystore.pem" "$TLS_DIR/cert.pem"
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
    local listeners="PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:$PORT"
    local advertised="PLAINTEXT://localhost:9092,EXTERNAL://localhost:$PORT"
    local protocols="CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT"
    local tls=()
    if [[ -n "$TLS_PORT" ]]; then
        certificate
        # The listener is named TLS: the image's start script reads "SSL://" in the advertised
        # listeners as a request for its own Java key store with passwords.
        listeners="$listeners,TLS://:$TLS_PORT"
        advertised="$advertised,TLS://localhost:$TLS_PORT"
        protocols="$protocols,TLS:SSL"
        tls=(-p "$TLS_PORT:$TLS_PORT" -v "$TLS_DIR:/etc/kafka/tls:ro"
            -e KAFKA_SSL_KEYSTORE_TYPE=PEM -e KAFKA_SSL_KEYSTORE_LOCATION=/etc/kafka/tls/keystore.pem)
    fi
    podman run -d --name "$NAME" -p "$PORT:$PORT" \
        ${tls[@]+"${tls[@]}"} \
        -e KAFKA_NODE_ID=1 \
        -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS="$listeners" \
        -e KAFKA_ADVERTISED_LISTENERS="$advertised" \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="$protocols" \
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
    if [[ -n "$TLS_PORT" ]]; then
        echo "kafka-reference: TLS at localhost:$TLS_PORT, trust $TLS_DIR/cert.pem"
    fi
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
