#!/usr/bin/env bash
# Runs Kafka 3.9.1's own command-line tools, from the apache/kafka image in Podman, against a broker.
#   BOOTSTRAP_SERVERS  the broker, as the host sees it (default localhost:19092, with TLS 19093)
#   CLI_BOOTSTRAP      the address the tools use from inside the container (default: BOOTSTRAP_SERVERS).
#                      The container runs with --network host, so localhost reaches the host's
#                      published port from the Podman VM; set it to host.containers.internal:PORT
#                      if your setup does not.
#   BROKER_ID          the node id used to describe broker configs (default 1)
#   MODE=allow         (default) run only the scenarios in tests.allow; any failure fails the run
#   MODE=reference     run every scenario and write the passing names, sorted, to reference.pass
#   TLS=1              the tools connect with security.protocol=SSL and trust the PEM certificate
#   TLS_CA             in this file (default: the one tools/kafka-reference.sh start makes). The lists
#                      of this run are tests.tls.allow and reference.tls.pass.
# Each scenario is a function named t_<name>; the candidate set is every such function.
set -uo pipefail

KAFKA_VERSION=3.9.1
IMAGE=docker.io/apache/kafka:$KAFKA_VERSION
BIN=/opt/kafka/bin
TLS="${TLS:-}"
BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-localhost:$([[ -n "$TLS" ]] && echo 19093 || echo 19092)}"
CLI_BOOTSTRAP="${CLI_BOOTSTRAP:-$BOOTSTRAP_SERVERS}"
BROKER_ID="${BROKER_ID:-1}"
MODE="${MODE:-allow}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK="$HERE/../../../target/compat/kafka-cli${TLS:+-tls}"
mkdir -p "$WORK"
WORK="$(cd "$WORK" && pwd)"
RUN_ID="$(date +%s)$$"
ALLOW="$HERE/tests${TLS:+.tls}.allow"
PASS="$HERE/reference${TLS:+.tls}.pass"

# With TLS, every container of the tools sees the client's configuration and the certificate at /tls.
tls_mount=()
if [[ -n "$TLS" ]]; then
    TLS_CA="${TLS_CA:-$HERE/../../../target/kafka-reference-tls/mds-kafka-ref/cert.pem}"
    mkdir -p "$WORK/client"
    cp "$TLS_CA" "$WORK/client/ca.pem" || exit 1
    printf '%s\n' security.protocol=SSL ssl.truststore.type=PEM ssl.truststore.location=/tls/ca.pem \
        >"$WORK/client/client.properties"
    chmod 755 "$WORK/client"
    chmod 644 "$WORK/client"/*
    tls_mount=(-v "$WORK/client:/tls:ro")
fi

# config_flag TOOL: the option of TOOL that names a client configuration file.
config_flag() {
    case "$1" in
        kafka-console-producer.sh) echo --producer.config ;;
        kafka-console-consumer.sh) echo --consumer.config ;;
        *) echo --command-config ;;
    esac
}

# k TOOL ARGS...: run one Kafka tool against the broker; stdin passes through.
k() {
    local tool="$1" config=(); shift
    [[ -n "$TLS" ]] && config=("$(config_flag "$tool")" /tls/client.properties)
    podman run --rm -i --network host ${tls_mount[@]+"${tls_mount[@]}"} "$IMAGE" "$BIN/$tool" \
        --bootstrap-server "$CLI_BOOTSTRAP" ${config[@]+"${config[@]}"} "$@"
}

fail() { echo "ASSERT FAILED: $*" >&2; return 1; }
contains() { # contains TEXT NEEDLE
    grep -qF -- "$2" <<<"$1" || fail "output lacks '$2'; output was: $1"
}
lacks() {
    ! grep -qF -- "$2" <<<"$1" || fail "output has '$2'; output was: $1"
}
# eventually CMD...: retry for up to 30 s (deletes and group changes settle asynchronously)
eventually() {
    local i
    for i in $(seq 1 30); do
        "$@" 2>/dev/null && return 0
        sleep 1
    done
    "$@"
}

topic() { echo "cli-$1-$RUN_ID"; }
mk() { k kafka-topics.sh --create --topic "$1" --partitions "${2:-1}" --replication-factor 1 "${@:3}" 2>&1; }
# produce_keyed TOPIC N: records k1:v1 ... kN:vN, key and value split at ':'
produce_keyed() {
    seq 1 "$2" | sed 's/.*/k&:v&/' |
        k kafka-console-producer.sh --topic "$1" --property parse.key=true --property key.separator=: 2>/dev/null
}
# consume TOPIC GROUP N [extra args]: from the beginning (or the group's offset), N records, as k=v lines
consume() {
    local t="$1" g="$2" n="$3"; shift 3
    k kafka-console-consumer.sh --topic "$t" --group "$g" --from-beginning --max-messages "$n" \
        --timeout-ms 30000 --property print.key=true --property key.separator== "$@" 2>/dev/null
}
# group_rows GROUP: "topic partition current-offset lag" rows of --describe
group_rows() {
    k kafka-consumer-groups.sh --describe --group "$1" 2>/dev/null |
        awk '$1 == "'"$1"'" && $2 != "" {print $2, $3, $4, $6}'
}
topic_gone() { ! topic_listed "$1"; }
topic_listed() { k kafka-topics.sh --list 2>/dev/null | grep -qxF "$1"; }
group_listed() { k kafka-consumer-groups.sh --list 2>/dev/null | grep -qxF "$1"; }

t_broker_api_versions() {
    local out
    out="$(k kafka-broker-api-versions.sh 2>&1)" || fail "tool failed: $out" || return 1
    contains "$out" "Produce(0): 0 to 11" || return 1
    contains "$out" "Fetch(1): 0 to 17" || return 1
    contains "$out" "Metadata(3): 0 to 12" || return 1
    contains "$out" "ApiVersions(18): 0 to 4" || return 1
    contains "$out" "InitProducerId(22): 0 to 5" || return 1
}

t_topics_create_describe_delete() {
    local t out; t="$(topic create-describe)"
    out="$(mk "$t" 3)" || fail "create: $out" || return 1
    contains "$out" "Created topic $t." || return 1
    eventually topic_listed "$t" || fail "topic not listed" || return 1
    out="$(k kafka-topics.sh --describe --topic "$t" 2>&1)" || fail "describe: $out" || return 1
    contains "$out" "Topic: $t" || return 1
    contains "$out" "PartitionCount: 3" || return 1
    contains "$out" "ReplicationFactor: 1" || return 1
    contains "$out" "Partition: 2" || return 1
    k kafka-topics.sh --delete --topic "$t" >/dev/null 2>&1 || fail "delete failed" || return 1
    eventually topic_gone "$t" ||
        fail "topic still listed after delete" || return 1
}

t_topics_create_duplicate_fails() {
    local t out; t="$(topic dup)"
    mk "$t" >/dev/null || fail "first create failed" || return 1
    if out="$(mk "$t")"; then fail "second create succeeded: $out"; return 1; fi
    contains "$out" "TopicExistsException" || return 1
    out="$(mk "$t" 1 --if-not-exists)" || fail "--if-not-exists failed: $out" || return 1
}

t_topics_create_with_config() {
    local t out; t="$(topic with-config)"
    mk "$t" 1 --config retention.ms=123456 --config max.message.bytes=2048 >/dev/null || fail "create failed" || return 1
    out="$(k kafka-topics.sh --describe --topic "$t" 2>&1)"
    contains "$out" "retention.ms=123456" || return 1
    contains "$out" "max.message.bytes=2048" || return 1
}

t_topics_alter_partitions() {
    local t out; t="$(topic alter)"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    out="$(k kafka-topics.sh --alter --topic "$t" --partitions 4 2>&1)" || fail "alter: $out" || return 1
    out="$(k kafka-topics.sh --describe --topic "$t" 2>&1)"
    contains "$out" "PartitionCount: 4" || return 1
    if out="$(k kafka-topics.sh --alter --topic "$t" --partitions 2 2>&1)"; then
        fail "shrinking succeeded: $out"; return 1
    fi
    contains "$out" "InvalidPartitionsException" || return 1
    out="$(k kafka-topics.sh --describe --topic "$t" 2>&1)"
    contains "$out" "PartitionCount: 4" || return 1
}

t_topics_describe_unknown_fails() {
    local out
    if out="$(k kafka-topics.sh --describe --topic "cli-no-such-$RUN_ID" 2>&1)"; then
        fail "describe of an unknown topic succeeded: $out"; return 1
    fi
    contains "$out" "does not exist" || return 1
}

t_console_roundtrip_keyed() {
    local t out; t="$(topic roundtrip)"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    produce_keyed "$t" 20 || fail "produce failed" || return 1
    out="$(consume "$t" "g-$t" 20)" || fail "consume failed" || return 1
    [[ "$(wc -l <<<"$out" | tr -d ' ')" == 20 ]] || fail "expected 20 records, got: $out" || return 1
    [[ "$(head -1 <<<"$out")" == "k1=v1" ]] || fail "first record: $(head -1 <<<"$out")" || return 1
    [[ "$(tail -1 <<<"$out")" == "k20=v20" ]] || fail "last record: $(tail -1 <<<"$out")" || return 1
    [[ "$out" == "$(seq 1 20 | sed 's/.*/k&=v&/')" ]] || fail "records out of order: $out" || return 1
}

t_console_consumer_group_resumes() {
    local t g out; t="$(topic resume)"; g="g-$t"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    produce_keyed "$t" 10 || fail "produce failed" || return 1
    out="$(consume "$t" "$g" 4)" || fail "first consume failed" || return 1
    [[ "$(tail -1 <<<"$out")" == "k4=v4" ]] || fail "first run ended at: $out" || return 1
    out="$(consume "$t" "$g" 6)" || fail "second consume failed" || return 1
    [[ "$out" == "$(seq 5 10 | sed 's/.*/k&=v&/')" ]] || fail "second run did not resume at 5: $out" || return 1
}

t_console_consumer_partitioned_keys() {
    # keys hash to partitions: every record arrives, and a key keeps its partition
    local t out; t="$(topic partitioned)"
    mk "$t" 3 >/dev/null || fail "create failed" || return 1
    produce_keyed "$t" 30 || fail "produce failed" || return 1
    out="$(consume "$t" "g-$t" 30 --property print.partition=true)" || fail "consume failed" || return 1
    [[ "$(wc -l <<<"$out" | tr -d ' ')" == 30 ]] || fail "expected 30 records: $out" || return 1
    [[ "$(sed -E 's/^Partition:[0-9]+=//' <<<"$out" | sort)" == "$(seq 1 30 | sed 's/.*/k&=v&/' | sort)" ]] ||
        fail "records differ: $out" || return 1
    [[ "$(grep -oE '^Partition:[0-9]+' <<<"$out" | sort -u | wc -l | tr -d ' ')" -ge 2 ]] ||
        fail "all records in one partition: $out" || return 1
}

t_groups_list_describe() {
    local t g out; t="$(topic g-describe)"; g="g-$t"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    produce_keyed "$t" 8 || fail "produce failed" || return 1
    consume "$t" "$g" 5 >/dev/null || fail "consume failed" || return 1
    eventually group_listed "$g" || fail "group not listed" || return 1
    out="$(group_rows "$g")"
    [[ "$out" == "$t 0 5 3" ]] || fail "expected '$t 0 5 3', got '$out'" || return 1
    out="$(k kafka-consumer-groups.sh --describe --group "$g" --state 2>&1)" || fail "state: $out" || return 1
    contains "$out" "Empty" || return 1
}

t_groups_reset_offsets() {
    local t g out; t="$(topic g-reset)"; g="g-$t"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    produce_keyed "$t" 10 || fail "produce failed" || return 1
    consume "$t" "$g" 10 >/dev/null || fail "consume failed" || return 1
    out="$(k kafka-consumer-groups.sh --group "$g" --topic "$t" --reset-offsets --to-earliest 2>&1)" || fail "dry run: $out" || return 1
    [[ "$(group_rows "$g")" == "$t 0 10 0" ]] || fail "dry run changed offsets: $(group_rows "$g")" || return 1
    out="$(k kafka-consumer-groups.sh --group "$g" --topic "$t" --reset-offsets --to-earliest --execute 2>&1)" || fail "execute: $out" || return 1
    [[ "$(group_rows "$g")" == "$t 0 0 10" ]] || fail "after to-earliest: $(group_rows "$g")" || return 1
    k kafka-consumer-groups.sh --group "$g" --topic "$t" --reset-offsets --to-offset 7 --execute >/dev/null 2>&1 || fail "to-offset failed" || return 1
    [[ "$(group_rows "$g")" == "$t 0 7 3" ]] || fail "after to-offset: $(group_rows "$g")" || return 1
    k kafka-consumer-groups.sh --group "$g" --topic "$t" --reset-offsets --shift-by -2 --execute >/dev/null 2>&1 || fail "shift-by failed" || return 1
    [[ "$(group_rows "$g")" == "$t 0 5 5" ]] || fail "after shift-by: $(group_rows "$g")" || return 1
    k kafka-consumer-groups.sh --group "$g" --topic "$t" --reset-offsets --to-latest --execute >/dev/null 2>&1 || fail "to-latest failed" || return 1
    [[ "$(group_rows "$g")" == "$t 0 10 0" ]] || fail "after to-latest: $(group_rows "$g")" || return 1
}

t_groups_delete_offsets() {
    local t g out; t="$(topic g-deloff)"; g="g-$t"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    produce_keyed "$t" 3 || fail "produce failed" || return 1
    consume "$t" "$g" 3 >/dev/null || fail "consume failed" || return 1
    [[ "$(group_rows "$g")" == "$t 0 3 0" ]] || fail "setup offsets: $(group_rows "$g")" || return 1
    out="$(k kafka-consumer-groups.sh --delete-offsets --group "$g" --topic "$t" 2>&1)" || fail "delete-offsets: $out" || return 1
    contains "$out" "Request succeed for deleting offsets with topic $t group $g" || return 1
    [[ -z "$(group_rows "$g")" ]] || fail "offsets remain: $(group_rows "$g")" || return 1
}

t_groups_delete() {
    local t g out; t="$(topic g-del)"; g="g-$t"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    produce_keyed "$t" 3 || fail "produce failed" || return 1
    consume "$t" "$g" 3 >/dev/null || fail "consume failed" || return 1
    eventually group_listed "$g" || fail "group not listed" || return 1
    out="$(k kafka-consumer-groups.sh --delete --group "$g" 2>&1)" || fail "delete: $out" || return 1
    contains "$out" "Deletion of requested consumer groups ('$g') was successful." || return 1
    if group_listed "$g"; then fail "group still listed"; return 1; fi
    out="$(k kafka-consumer-groups.sh --delete --group "$g" 2>&1)"
    contains "$out" "GroupIdNotFoundException" || return 1
}

t_configs_topic_describe_alter() {
    local t out; t="$(topic cfg)"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    out="$(k kafka-configs.sh --entity-type topics --entity-name "$t" --describe 2>&1)" || fail "describe: $out" || return 1
    contains "$out" "Dynamic configs for topic $t are:" || return 1
    out="$(k kafka-configs.sh --entity-type topics --entity-name "$t" --alter --add-config retention.ms=86400000,max.message.bytes=4096 2>&1)" ||
        fail "alter: $out" || return 1
    contains "$out" "Completed updating config for topic $t." || return 1
    out="$(k kafka-configs.sh --entity-type topics --entity-name "$t" --describe 2>&1)"
    contains "$out" "retention.ms=86400000" || return 1
    contains "$out" "max.message.bytes=4096" || return 1
    out="$(k kafka-configs.sh --entity-type topics --entity-name "$t" --describe --all 2>&1)"
    contains "$out" "cleanup.policy=delete" || return 1
    contains "$out" "segment.bytes=1073741824" || return 1
    k kafka-configs.sh --entity-type topics --entity-name "$t" --alter --delete-config retention.ms >/dev/null 2>&1 || fail "delete-config failed" || return 1
    out="$(k kafka-configs.sh --entity-type topics --entity-name "$t" --describe 2>&1)"
    lacks "$out" "retention.ms=" || return 1
    contains "$out" "max.message.bytes=4096" || return 1
}

t_configs_topic_unknown_config_fails() {
    local t out; t="$(topic cfg-bad)"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    if out="$(k kafka-configs.sh --entity-type topics --entity-name "$t" --alter --add-config no.such.config=1 2>&1)"; then
        fail "unknown config accepted: $out"; return 1
    fi
    contains "$out" "InvalidConfigurationException" || return 1
}

t_configs_broker_describe() {
    local out
    out="$(k kafka-configs.sh --entity-type brokers --entity-name "$BROKER_ID" --describe --all 2>&1)" || fail "describe: $out" || return 1
    contains "$out" "All configs for broker $BROKER_ID are:" || return 1
    contains "$out" "num.partitions=1" || return 1
    contains "$out" "log.retention.hours=168" || return 1
    contains "$out" "auto.create.topics.enable=true" || return 1
}

t_delete_records() {
    local t out; t="$(topic delrec)"
    mk "$t" 1 >/dev/null || fail "create failed" || return 1
    produce_keyed "$t" 10 || fail "produce failed" || return 1
    out="$(podman run --rm -i --network host ${tls_mount[@]+"${tls_mount[@]}"} --entrypoint bash "$IMAGE" -c \
        "echo '{\"partitions\":[{\"topic\":\"$t\",\"partition\":0,\"offset\":6}],\"version\":1}' > /tmp/o.json && $BIN/kafka-delete-records.sh --bootstrap-server $CLI_BOOTSTRAP ${TLS:+--command-config /tls/client.properties} --offset-json-file /tmp/o.json" 2>&1)" ||
        fail "delete-records: $out" || return 1
    contains "$out" "partition: $t-0	low_watermark: 6" || return 1
    out="$(consume "$t" "g-$t" 4)" || fail "consume failed" || return 1
    [[ "$out" == "$(seq 7 10 | sed 's/.*/k&=v&/')" ]] || fail "records after delete-records: $out" || return 1
    out="$(k kafka-get-offsets.sh --topic "$t" --time -2 2>&1)" || fail "get-offsets: $out" || return 1
    contains "$out" "$t:0:6" || return 1
}

candidates() { declare -F | awk '$3 ~ /^t_/ {sub(/^t_/, "", $3); print $3}' | LC_ALL=C sort; }
allowed() { grep -Ev '^[[:space:]]*(#|$)' "$ALLOW" | awk '{print $1}' | LC_ALL=C sort -u; }

run_one() { # run_one NAME -> prints PASS/FAIL line, logs to $WORK/NAME.log
    local name="$1"
    if "t_$name" >"$WORK/$name.log" 2>&1; then echo "PASS $name"; else echo "FAIL $name"; fi
}

main() {
    local names results line passed=0 failed=0 noresult=0 name
    case "$MODE" in
        allow) names="$(allowed)"
            local missing
            missing="$(LC_ALL=C comm -23 <(printf '%s\n' "$names" | sed '/^$/d') <(sed '/^$/d' "$PASS" | LC_ALL=C sort))"
            if [[ -n "$missing" ]]; then
                echo "${ALLOW##*/} names not in ${PASS##*/}:" >&2; echo "$missing" >&2; exit 1
            fi ;;
        reference) names="$(candidates)" ;;
        *) echo "MODE must be allow or reference" >&2; exit 2 ;;
    esac
    results="$WORK/results.txt"; : >"$results"
    for name in $names; do
        if ! declare -F "t_$name" >/dev/null; then
            echo "NORESULT $name" | tee -a "$results"; continue
        fi
        run_one "$name" | tee -a "$results"
    done
    passed=$(grep -c '^PASS ' "$results"); failed=$(grep -c '^FAIL ' "$results"); noresult=$(grep -c '^NORESULT ' "$results")
    if [[ "$MODE" == reference ]]; then
        grep '^PASS ' "$results" | awk '{print $2}' | LC_ALL=C sort >"$PASS"
        grep '^FAIL ' "$results" | awk '{print $2}' | while read -r name; do
            echo "--- $name (log: $WORK/$name.log)"; tail -5 "$WORK/$name.log"
        done
    else
        grep '^FAIL ' "$results" | awk '{print $2}' | while read -r name; do
            echo "--- $name"; tail -5 "$WORK/$name.log"
        done
    fi
    echo "kafka-cli $KAFKA_VERSION${TLS:+ over TLS} ($MODE) against $BOOTSTRAP_SERVERS: passed $passed, failed $failed, no result $noresult"
    if [[ "$MODE" == allow ]]; then
        (( failed == 0 && noresult == 0 )) || exit 1
    fi
}
main
