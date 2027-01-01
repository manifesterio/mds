//! `DescribeConfigs`, `AlterConfigs` and `IncrementalAlterConfigs` over the catalog, and broker
//! and broker-logger resources answered without it. Codes and messages are those a Kafka 3.9.1
//! broker answered to the same requests.
use crate::common::{Certified, Conn, Fake, Serving, Step};
use crate::topics::{create, create_ok, creates, topic, with_configs};
use mds_kafka_broker_core::ids::TopicNum;
use mds_kafka_broker_storage::kv::{Cond, put};
use mds_kafka_broker_storage::values::{ClusterValue, TopicValue};
use mds_kafka_protocol::alter_configs_request::{AlterConfigsResource, AlterableConfig};
use mds_kafka_protocol::describe_configs_request::DescribeConfigsResource;
use mds_kafka_protocol::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult,
};
use mds_kafka_protocol::incremental_alter_configs_request as incremental;
use mds_kafka_protocol::{
    AlterConfigsRequest, DescribeConfigsRequest, IncrementalAlterConfigsRequest,
};
use prost::Message as _;
use tonic::Code;

const TOPIC: i8 = 2;
const BROKER: i8 = 4;
const LOGGER: i8 = 8;

const SET: i8 = 0;
const DELETE: i8 = 1;
const APPEND: i8 = 2;
const SUBTRACT: i8 = 3;

/// Kafka's message for `INVALID_REQUEST` when it has no other.
const MALFORMED: &str = "This most likely occurs because of a request being malformed by the \
                         client library or the message was sent to an incompatible broker. See \
                         the broker logs for more details.";

/// A resource to describe; `keys` are the config names asked, `None` for all.
fn resource(kind: i8, name: &str, keys: Option<&[&str]>) -> DescribeConfigsResource {
    let mut resource = DescribeConfigsResource::default();
    resource.resource_type = kind;
    name.clone_into(&mut resource.resource_name);
    resource.configuration_keys = keys.map(|keys| keys.iter().map(|k| (*k).to_owned()).collect());
    resource
}

fn describing(
    resources: Vec<DescribeConfigsResource>,
    synonyms: bool,
    documentation: bool,
) -> DescribeConfigsRequest {
    DescribeConfigsRequest::default()
        .resources(Some(resources))
        .include_synonyms(Some(synonyms))
        .include_documentation(Some(documentation))
}

async fn describe(
    conn: &mut Conn,
    version: i16,
    request: DescribeConfigsRequest,
) -> Vec<DescribeConfigsResult> {
    let answer = conn.call("app", version, request).await;
    answer.results.unwrap_or_default()
}

/// (code, message, config count) of each result.
fn outcomes(results: &[DescribeConfigsResult]) -> Vec<(i16, Option<String>, usize)> {
    let outcome = |r: &DescribeConfigsResult| {
        let count = r.configs.as_ref().map_or(0, Vec::len);
        (r.error_code, r.error_message.clone(), count)
    };
    results.iter().map(outcome).collect()
}

fn failed(code: i16, message: &str) -> (i16, Option<String>, usize) {
    (code, Some(message.to_owned()), 0)
}

/// The config `name` of `result`.
#[track_caller]
fn find<'a>(result: &'a DescribeConfigsResult, name: &str) -> &'a DescribeConfigsResourceResult {
    let configs = result.configs.as_deref().unwrap_or_default();
    let found = configs.iter().find(|c| c.name == name);
    found.unwrap_or_else(|| panic!("{name} is not among {} configs", configs.len()))
}

/// Each synonym of `config` as `name=value:source`, with `null` for no value.
fn synonyms(config: &DescribeConfigsResourceResult) -> Vec<String> {
    let synonyms = config.synonyms.as_deref().unwrap_or_default();
    synonyms
        .iter()
        .map(|s| {
            format!(
                "{}={}:{}",
                s.name,
                s.value.as_deref().unwrap_or("null"),
                s.source
            )
        })
        .collect()
}

/// (value, source, synonyms, read-only, type) of `config`.
fn shown(
    config: &DescribeConfigsResourceResult,
) -> (Option<&str>, Option<i8>, Vec<String>, bool, Option<i8>) {
    (
        config.value.as_deref(),
        config.config_source,
        synonyms(config),
        config.read_only,
        config.config_type,
    )
}

/// The value of config `name` of `topic`, read at version 4.
async fn value(conn: &mut Conn, topic: &str, name: &str) -> Option<String> {
    let request = describing(vec![resource(TOPIC, topic, Some(&[name]))], false, false);
    let results = describe(conn, 4, request).await;
    find(&results[0], name).value.clone()
}

/// An `AlterConfigs` resource that sets each `(name, value)`.
fn replacing(kind: i8, name: &str, configs: &[(&str, Option<&str>)]) -> AlterConfigsResource {
    let configs = configs.iter().map(|(name, value)| {
        AlterableConfig::default()
            .name((*name).to_owned())
            .value(value.map(str::to_owned))
    });
    AlterConfigsResource::default()
        .resource_type(kind)
        .resource_name(name.to_owned())
        .configs(Some(configs.collect()))
}

/// (code, message) of each resource of an `AlterConfigs` request.
async fn alter(
    conn: &mut Conn,
    version: i16,
    resources: Vec<AlterConfigsResource>,
    validate_only: bool,
) -> Vec<(i16, Option<String>)> {
    let request = AlterConfigsRequest::default()
        .resources(Some(resources))
        .validate_only(validate_only);
    let answer = conn.call("app", version, request).await;
    let responses = answer.responses.unwrap_or_default().into_iter();
    responses.map(|r| (r.error_code, r.error_message)).collect()
}

/// An `IncrementalAlterConfigs` resource: each config is `(name, operation, value)`.
fn changing(
    kind: i8,
    name: &str,
    configs: &[(&str, i8, Option<&str>)],
) -> incremental::AlterConfigsResource {
    let configs = configs.iter().map(|(name, operation, value)| {
        incremental::AlterableConfig::default()
            .name((*name).to_owned())
            .config_operation(*operation)
            .value(value.map(str::to_owned))
    });
    incremental::AlterConfigsResource::default()
        .resource_type(kind)
        .resource_name(name.to_owned())
        .configs(Some(configs.collect()))
}

/// (code, message) of each resource of an `IncrementalAlterConfigs` request.
async fn change(
    conn: &mut Conn,
    version: i16,
    resources: Vec<incremental::AlterConfigsResource>,
    validate_only: bool,
) -> Vec<(i16, Option<String>)> {
    let request = IncrementalAlterConfigsRequest::default()
        .resources(Some(resources))
        .validate_only(validate_only);
    let answer = conn.call("app", version, request).await;
    let responses = answer.responses.unwrap_or_default().into_iter();
    responses.map(|r| (r.error_code, r.error_message)).collect()
}

const TIERING: &str = "Tiered Storage functionality is disabled in the broker. Topic cannot be \
                       configured with remote log storage.";

fn ok() -> (i16, Option<String>) {
    (0, None)
}

fn refused(code: i16, message: &str) -> (i16, Option<String>) {
    (code, Some(message.to_owned()))
}

#[tokio::test(start_paused = true)]
async fn describe_answers_every_config_with_its_source_synonyms_type_and_documentation() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let set = [
        ("retention.ms", Some("1000")),
        ("cleanup.policy", Some("compact")),
    ];
    let created = with_configs(topic("orders", 1, 1), &set);
    let results = create(&mut conn, 7, creates(vec![created], 30_000, false)).await;
    assert_eq!(results[0].error_code, 0);
    let request = describing(vec![resource(TOPIC, "orders", None)], true, true);
    let results = describe(&mut conn, 4, request).await;
    assert_eq!(outcomes(&results), [(0, Some(String::new()), 36)]);
    assert_eq!(
        (results[0].resource_type, results[0].resource_name.as_str()),
        (TOPIC, "orders")
    );
    #[rustfmt::skip]
    let rows = [
        ("retention.ms", "1000", 1, vec!["retention.ms=1000:1"], 5),
        ("cleanup.policy", "compact", 1, vec!["cleanup.policy=compact:1", "log.cleanup.policy=delete:5"], 7),
        ("segment.bytes", "1073741824", 5, vec!["log.segment.bytes=1073741824:5"], 3),
        ("segment.ms", "604800000", 5, vec![], 5),
        ("min.cleanable.dirty.ratio", "0.5", 5, vec!["log.cleaner.min.cleanable.ratio=0.5:5"], 6),
        ("preallocate", "false", 5, vec!["log.preallocate=false:5"], 1),
        ("compression.type", "producer", 5, vec!["compression.type=producer:5"], 2),
    ];
    for (name, value, source, expected, kind) in rows {
        let config = find(&results[0], name);
        let expected = expected.into_iter().map(str::to_owned).collect();
        assert_eq!(
            shown(config),
            (Some(value), Some(source), expected, false, Some(kind)),
            "{name}"
        );
        assert!(!config.is_sensitive, "{name}");
    }
    let lz4 = find(&results[0], "compression.lz4.level");
    assert_eq!(
        lz4.documentation.as_deref(),
        Some("The compression level to use if compression.type is set to <code>lz4</code>.")
    );
}

#[tokio::test(start_paused = true)]
async fn each_version_answers_its_own_fields_and_every_version_round_trips() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let created = with_configs(topic("orders", 1, 1), &[("retention.ms", Some("1000"))]);
    create(&mut conn, 7, creates(vec![created], 30_000, false)).await;
    let keys: &[&str] = &["retention.ms", "segment.bytes"];
    // (is_default, source, synonym count, type, documented) of the override, then of a default.
    #[rustfmt::skip]
    let expected = [
        ((Some(false), None, 0, None, false), (Some(false), None, 0, None, false)),
        ((None, Some(1), 1, None, false), (None, Some(5), 1, None, false)),
        ((None, Some(1), 1, None, false), (None, Some(5), 1, None, false)),
        ((None, Some(1), 1, Some(5), true), (None, Some(5), 1, Some(3), true)),
        ((None, Some(1), 1, Some(5), true), (None, Some(5), 1, Some(3), true)),
    ];
    let fields = |c: &DescribeConfigsResourceResult| {
        let count = c.synonyms.as_ref().map_or(0, Vec::len);
        (
            c.is_default,
            c.config_source,
            count,
            c.config_type,
            c.documentation.is_some(),
        )
    };
    for (version, (set, default)) in (0..=4).zip(expected) {
        let request = describing(vec![resource(TOPIC, "orders", Some(keys))], true, true);
        let results = describe(&mut conn, version, request).await;
        assert_eq!(
            outcomes(&results),
            [(0, Some(String::new()), 2)],
            "v{version}"
        );
        let seen = (
            fields(find(&results[0], keys[0])),
            fields(find(&results[0], keys[1])),
        );
        assert_eq!(seen, (set, default), "v{version}");
    }
    let request = describing(vec![resource(TOPIC, "orders", Some(keys))], false, false);
    let results = describe(&mut conn, 4, request).await;
    let plain = (None, Some(1), 0, Some(5), false);
    assert_eq!(fields(find(&results[0], keys[0])), plain, "nothing asked");
    for version in 0..=2 {
        let resources = vec![replacing(TOPIC, "orders", &[("segment.ms", Some("1000"))])];
        assert_eq!(
            alter(&mut conn, version, resources, false).await,
            [ok()],
            "v{version}"
        );
    }
    for version in 0..=1 {
        let resources = vec![changing(
            TOPIC,
            "orders",
            &[("segment.ms", SET, Some("2000"))],
        )];
        assert_eq!(
            change(&mut conn, version, resources, false).await,
            [ok()],
            "v{version}"
        );
    }
    assert_eq!(
        value(&mut conn, "orders", "segment.ms").await.as_deref(),
        Some("2000")
    );
}

#[tokio::test(start_paused = true)]
async fn asked_names_filter_the_configs_and_topic_errors_answer_as_kafka_does() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders"], 1).await;
    let asks: [(&[&str], usize); 3] = [
        (&["no.such", "retention.ms", "log.retention.hours"], 1),
        (&[], 36),
        (&["retention.ms", "retention.ms"], 1),
    ];
    for (keys, count) in asks {
        let request = describing(vec![resource(TOPIC, "orders", Some(keys))], false, false);
        let results = describe(&mut conn, 4, request).await;
        assert_eq!(
            outcomes(&results),
            [(0, Some(String::new()), count)],
            "{keys:?}"
        );
    }
    let invalid = "Topic name is invalid: 'bad name!' contains one or more characters other than \
                   ASCII alphanumerics, '.', '_' and '-'";
    let rows = [
        ("nosuch", (3, Some(String::new()), 0)),
        (
            "",
            failed(17, "Topic name is invalid: the empty string is not allowed"),
        ),
        ("bad name!", failed(17, invalid)),
    ];
    for (name, expected) in rows {
        let request = describing(vec![resource(TOPIC, name, None)], false, false);
        assert_eq!(
            outcomes(&describe(&mut conn, 4, request).await),
            [expected],
            "{name:?}"
        );
    }
    let twice = vec![
        resource(TOPIC, "orders", Some(&["retention.ms"])),
        resource(TOPIC, "orders", Some(&["segment.ms"])),
    ];
    let results = describe(&mut conn, 4, describing(twice, false, false)).await;
    assert_eq!(outcomes(&results), vec![(0, Some(String::new()), 1); 2]);
}

#[tokio::test(start_paused = true)]
async fn an_unknown_resource_type_refuses_every_resource_of_the_request() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders"], 1).await;
    let mixed = vec![
        resource(TOPIC, "nosuch", None),
        resource(BROKER, "0", Some(&["num.partitions"])),
        resource(TOPIC, "orders", Some(&["retention.ms"])),
        resource(99, "x", None),
    ];
    let results = describe(&mut conn, 4, describing(mixed, false, false)).await;
    assert_eq!(outcomes(&results), vec![failed(42, MALFORMED); 4]);
    let echoed: Vec<(i8, &str)> = results
        .iter()
        .map(|r| (r.resource_type, r.resource_name.as_str()))
        .collect();
    assert_eq!(
        echoed,
        [
            (TOPIC, "nosuch"),
            (BROKER, "0"),
            (TOPIC, "orders"),
            (99, "x")
        ]
    );
    for kind in [0, 1, 3, 16, 32] {
        let request = describing(vec![resource(kind, "x", None)], false, false);
        let results = describe(&mut conn, 4, request).await;
        assert_eq!(outcomes(&results), [failed(42, MALFORMED)], "type {kind}");
    }
}

/// Broker 0 of zone `az1` on a cluster that creates topics with 4 partitions, cut off from the
/// store once connected, so that any call to it would hang.
async fn cut_off_broker() -> (Serving, Conn) {
    let fake = Fake::default();
    let cluster = ClusterValue {
        cluster_id: "c".repeat(22),
        layout_format: 1,
        num_partitions: 4,
        auto_create: true,
        created_ms: 0,
    };
    fake.put(b"cluster", &cluster.encode_to_vec());
    let serving = Serving::on(&fake, 0, Some("az1")).await;
    let mut conn = serving.connect().await;
    conn.api_versions(3, 1).await;
    fake.cut_off(true);
    (serving, conn)
}

#[tokio::test(start_paused = true)]
async fn a_broker_is_described_from_kafkas_defaults_and_its_own_settings_without_a_call() {
    let (_serving, mut conn) = cut_off_broker().await;
    let request = describing(vec![resource(BROKER, "0", None)], true, true);
    let results = describe(&mut conn, 4, request).await;
    assert_eq!(outcomes(&results), [(0, Some(String::new()), 314)]);
    let static_ = |name: &str, value: &str, default: Option<&str>| {
        let mut synonyms = vec![format!("{name}={value}:4")];
        synonyms.extend(default.map(|d| format!("{name}={d}:5")));
        synonyms
    };
    let adverts = "PLAINTEXT://host-0:9092";
    #[rustfmt::skip]
    let rows = [
        ("log.retention.hours", Some("168"), 5, vec!["log.retention.hours=168:5".to_owned()], true, 3),
        ("log.retention.ms", None, 5, vec![], false, 5),
        ("node.id", Some("0"), 4, static_("node.id", "0", Some("-1")), true, 3),
        ("broker.id", Some("0"), 4, static_("broker.id", "0", Some("-1")), true, 3),
        ("broker.rack", Some("az1"), 4, static_("broker.rack", "az1", None), true, 2),
        ("advertised.listeners", Some(adverts), 4, static_("advertised.listeners", adverts, None), false, 2),
        ("num.partitions", Some("4"), 4, static_("num.partitions", "4", Some("1")), true, 3),
        ("auto.create.topics.enable", Some("true"), 5, vec!["auto.create.topics.enable=true:5".to_owned()], true, 1),
        ("ssl.key.password", None, 5, vec![], false, 9),
    ];
    for (name, value, source, synonyms, read_only, kind) in rows {
        let config = find(&results[0], name);
        assert_eq!(
            shown(config),
            (value, Some(source), synonyms, read_only, Some(kind)),
            "{name}"
        );
    }
    assert!(find(&results[0], "ssl.key.password").is_sensitive);
    assert!(!find(&results[0], "num.partitions").is_sensitive);
    let rows = [
        ("", (0, Some(String::new()), 0)),
        ("00", (0, Some(String::new()), 314)),
        (
            "1",
            failed(
                42,
                "Unexpected broker id, expected 0 or empty string, but received 1",
            ),
        ),
        (
            "abc",
            failed(42, "Broker id must be an integer, but it is: abc"),
        ),
    ];
    for (name, expected) in rows {
        let request = describing(vec![resource(BROKER, name, None)], false, false);
        assert_eq!(
            outcomes(&describe(&mut conn, 4, request).await),
            [expected],
            "{name:?}"
        );
    }
    let request = describing(
        vec![resource(BROKER, "0", Some(&["num.partitions"]))],
        false,
        false,
    );
    let results = describe(&mut conn, 0, request).await;
    let config = find(&results[0], "num.partitions");
    assert_eq!(
        (config.value.as_deref(), config.is_default),
        (Some("4"), Some(false))
    );
}

#[tokio::test(start_paused = true)]
async fn a_broker_logger_is_described_as_the_root_logger_without_a_call() {
    let (_serving, mut conn) = cut_off_broker().await;
    let request = describing(vec![resource(LOGGER, "0", None)], true, true);
    let results = describe(&mut conn, 4, request).await;
    assert_eq!(outcomes(&results), [(0, Some(String::new()), 1)]);
    let root = find(&results[0], "root");
    assert_eq!(shown(root), (Some("INFO"), Some(6), vec![], false, Some(0)));
    assert_eq!(root.documentation.as_deref(), Some(""));
    let rows = [
        ("", failed(42, "Broker id must not be empty")),
        (
            "1",
            failed(42, "Unexpected broker id, expected 0 but received 1"),
        ),
        (
            "abc",
            failed(42, "Broker id must be an integer, but it is: abc"),
        ),
    ];
    for (name, expected) in rows {
        let request = describing(vec![resource(LOGGER, name, None)], false, false);
        assert_eq!(
            outcomes(&describe(&mut conn, 4, request).await),
            [expected],
            "{name:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn broker_and_logger_changes_are_accepted_and_ignored_without_a_call() {
    let (_serving, mut conn) = cut_off_broker().await;
    let size = [("message.max.bytes", Some("2000000"))];
    let resources = vec![
        replacing(BROKER, "0", &size),
        replacing(BROKER, "", &size),
        replacing(BROKER, "1", &size),
        replacing(BROKER, "abc", &size),
        replacing(LOGGER, "0", &[("root", Some("DEBUG"))]),
    ];
    let expected = [
        ok(),
        ok(),
        refused(42, "Unexpected broker id, expected 0, but received 1"),
        refused(42, "Node id must be an integer, but it is: abc"),
        refused(42, "Unknown resource type 8"),
    ];
    assert_eq!(alter(&mut conn, 2, resources, false).await, expected);
    let size = [("message.max.bytes", SET, Some("2000000"))];
    let debug = [("root", SET, Some("DEBUG"))];
    let resources = vec![
        changing(BROKER, "0", &size),
        changing(BROKER, "x", &size),
        changing(LOGGER, "0", &debug),
        changing(LOGGER, "1", &debug),
        changing(LOGGER, "", &debug),
    ];
    let expected = [
        ok(),
        refused(42, "Node id must be an integer, but it is: x"),
        ok(),
        refused(42, "Unexpected node id. Expected 0, but received 0"),
        refused(42, "Node id must be an integer, but it is: "),
    ];
    assert_eq!(change(&mut conn, 1, resources, false).await, expected);
    let request = describing(
        vec![resource(BROKER, "0", Some(&["message.max.bytes"]))],
        false,
        false,
    );
    let results = describe(&mut conn, 4, request).await;
    let config = find(&results[0], "message.max.bytes");
    assert_eq!(
        (config.value.as_deref(), config.config_source),
        (Some("1048588"), Some(5))
    );
}

#[tokio::test(start_paused = true)]
async fn alter_configs_replaces_every_config_and_incremental_changes_only_those_named() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders"], 1).await;
    let both = [("retention.ms", Some("1000")), ("segment.ms", Some("2000"))];
    assert_eq!(
        alter(&mut conn, 2, vec![replacing(TOPIC, "orders", &both)], false).await,
        [ok()]
    );
    assert_eq!(
        value(&mut conn, "orders", "retention.ms").await.as_deref(),
        Some("1000")
    );
    let one = [("segment.bytes", Some("2097152"))];
    assert_eq!(
        alter(&mut conn, 2, vec![replacing(TOPIC, "orders", &one)], false).await,
        [ok()]
    );
    let values = [
        ("retention.ms", "604800000"),
        ("segment.ms", "604800000"),
        ("segment.bytes", "2097152"),
    ];
    for (name, expected) in values {
        assert_eq!(
            value(&mut conn, "orders", name).await.as_deref(),
            Some(expected),
            "{name}"
        );
    }
    let leader = "leader.replication.throttled.replicas";
    let changes = [
        ("retention.ms", SET, Some("5000")),
        ("segment.bytes", DELETE, None),
        ("cleanup.policy", APPEND, Some("compact")),
        (leader, APPEND, Some("0:1,1:1")),
        ("segment.jitter.ms", DELETE, Some("ignored")),
        ("no.such.config", DELETE, None),
    ];
    let resources = vec![changing(TOPIC, "orders", &changes)];
    assert_eq!(change(&mut conn, 1, resources, false).await, [ok()]);
    let changes = [
        ("cleanup.policy", SUBTRACT, Some("delete")),
        (leader, SUBTRACT, Some("0:1")),
    ];
    let resources = vec![changing(TOPIC, "orders", &changes)];
    assert_eq!(change(&mut conn, 1, resources, false).await, [ok()]);
    let values = [
        ("retention.ms", "5000"),
        ("segment.bytes", "1073741824"),
        ("cleanup.policy", "compact"),
        (leader, "1:1"),
    ];
    for (name, expected) in values {
        assert_eq!(
            value(&mut conn, "orders", name).await.as_deref(),
            Some(expected),
            "{name}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn incremental_errors_answer_kafkas_codes_and_change_nothing() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders", "other"], 1).await;
    let invalid = "Topic name is invalid: 'bad name!' contains one or more characters other than \
                   ASCII alphanumerics, '.', '_' and '-'";
    let lags =
        "conflict topic config setting min.compaction.lag.ms (10) > max.compaction.lag.ms (5)";
    #[rustfmt::skip]
    let rows = vec![
        (TOPIC, "orders", vec![("retention.ms", SET, None)], refused(42, "Null value not supported for : retention.ms")),
        (TOPIC, "orders", vec![("cleanup.policy", APPEND, None), ("segment.ms", SUBTRACT, None)], refused(42, "Null value not supported for : cleanup.policy, segment.ms")),
        (TOPIC, "orders", vec![("retention.ms", SET, Some("1")), ("retention.ms", DELETE, None)], refused(42, "Error due to duplicate config keys")),
        (TOPIC, "orders", vec![("retention.ms", 7, Some("1"))], (-1, None)),
        (TOPIC, "orders", vec![("retention.ms", APPEND, Some("1"))], refused(40, "Can't APPEND to key retention.ms because its type is not LIST.")),
        (TOPIC, "orders", vec![("segment.ms", SET, Some("2000")), ("retention.ms", SET, Some("abc"))], refused(40, "Invalid value abc for configuration retention.ms: Not a number of type LONG")),
        (TOPIC, "orders", vec![("min.compaction.lag.ms", SET, Some("10")), ("max.compaction.lag.ms", SET, Some("5"))], refused(40, lags)),
        (TOPIC, "orders", vec![("remote.storage.enable", SET, Some("true"))], refused(40, TIERING)),
        (TOPIC, "orders", vec![("remote.storage.enable", SET, Some(" TRUE "))], refused(40, TIERING)),
        (TOPIC, "nosuch", vec![("no.such", SET, Some("1"))], refused(40, "Unknown topic config name: no.such")),
        (TOPIC, "nosuch", vec![("retention.ms", SET, Some("1"))], refused(3, "The topic 'nosuch' does not exist.")),
        (TOPIC, "", vec![("retention.ms", SET, Some("1"))], refused(42, "Default topic resources are not allowed.")),
        (TOPIC, "bad name!", vec![("retention.ms", SET, Some("1"))], refused(17, invalid)),
        (99, "x", vec![("a", SET, Some("1"))], refused(42, "Unknown resource type 99")),
        (16, "x", vec![("a", SET, Some("1"))], refused(42, "Unknown resource type 16")),
        (32, "x", vec![("a", SET, Some("1"))], refused(42, "Unknown resource type 32")),
    ];
    for (kind, name, configs, expected) in rows {
        for validate_only in [false, true] {
            let resources = vec![changing(kind, name, &configs)];
            let answered = change(&mut conn, 1, resources, validate_only).await;
            assert_eq!(
                answered,
                std::slice::from_ref(&expected),
                "{name:?} {configs:?}, validate {validate_only}"
            );
        }
    }
    let twice = vec![
        changing(TOPIC, "orders", &[("retention.ms", SET, Some("1"))]),
        changing(TOPIC, "orders", &[("segment.ms", SET, Some("1"))]),
        changing(TOPIC, "other", &[]),
    ];
    let once = refused(42, "Each resource must appear at most once.");
    assert_eq!(
        change(&mut conn, 1, twice, false).await,
        [once.clone(), once, ok()]
    );
    for name in ["retention.ms", "segment.ms", "min.compaction.lag.ms"] {
        let default = if name == "min.compaction.lag.ms" {
            "0"
        } else {
            "604800000"
        };
        assert_eq!(
            value(&mut conn, "orders", name).await.as_deref(),
            Some(default),
            "{name}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn alter_configs_errors_answer_kafkas_codes_and_change_nothing() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders"], 1).await;
    #[rustfmt::skip]
    let rows = vec![
        (TOPIC, "orders", vec![("segment.ms", Some("1")), ("retention.ms", None)], refused(42, "Null value not supported for : retention.ms")),
        (TOPIC, "orders", vec![("retention.ms", Some("1")), ("retention.ms", Some("2"))], refused(42, "Error due to duplicate config keys")),
        (TOPIC, "orders", vec![("retention.ms", Some("abc")), ("segment.ms", Some("1000"))], refused(40, "Invalid value abc for configuration retention.ms: Not a number of type LONG")),
        (TOPIC, "orders", vec![("retention.ms", Some("abc")), ("no.such", Some("1"))], refused(40, "Unknown topic config name: no.such")),
        (TOPIC, "orders", vec![("remote.storage.enable", Some("true"))], refused(40, TIERING)),
        (TOPIC, "nosuch", vec![("no.such", Some("1"))], refused(40, "Unknown topic config name: no.such")),
        (TOPIC, "nosuch", vec![("retention.ms", Some("1"))], refused(3, "The topic 'nosuch' does not exist.")),
        (TOPIC, "", vec![("retention.ms", Some("1"))], refused(42, "Default topic resources are not allowed.")),
        (LOGGER, "0", vec![("root", Some("DEBUG"))], refused(42, "Unknown resource type 8")),
        (99, "x", vec![("a", Some("1"))], refused(42, "Unknown resource type 99")),
    ];
    for (kind, name, configs, expected) in rows {
        for validate_only in [false, true] {
            let resources = vec![replacing(kind, name, &configs)];
            let answered = alter(&mut conn, 2, resources, validate_only).await;
            assert_eq!(
                answered,
                std::slice::from_ref(&expected),
                "{name:?} {configs:?}, validate {validate_only}"
            );
        }
    }
    let twice = vec![
        replacing(TOPIC, "orders", &[("retention.ms", Some("1"))]),
        replacing(TOPIC, "orders", &[("segment.ms", Some("1"))]),
    ];
    let once = refused(42, "Each resource must appear at most once.");
    assert_eq!(
        alter(&mut conn, 2, twice, false).await,
        [once.clone(), once]
    );
    for name in ["retention.ms", "segment.ms"] {
        assert_eq!(
            value(&mut conn, "orders", name).await.as_deref(),
            Some("604800000"),
            "{name}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn each_topic_resource_is_one_version_checked_put_and_validate_only_makes_none() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["a", "b"], 1).await;
    let held = [b"t/1".as_slice(), b"t/2".as_slice()].map(|key| serving.fake.version(key).unwrap());
    let before = serving.fake.submits().len();
    let resources = vec![
        changing(TOPIC, "a", &[("retention.ms", SET, Some("1000"))]),
        changing(TOPIC, "b", &[("segment.ms", SET, Some("2000"))]),
    ];
    assert_eq!(change(&mut conn, 1, resources, false).await, [ok(), ok()]);
    let submits = serving.fake.submits()[before..].to_vec();
    let expected: Vec<_> = [(b"t/1".as_slice(), held[0]), (b"t/2".as_slice(), held[1])]
        .iter()
        .map(|(key, held)| {
            vec![put(
                key.to_vec(),
                serving.fake.value(key).unwrap(),
                Cond::Version(*held),
            )]
        })
        .collect();
    assert_eq!(submits, expected);
    let record = TopicValue::decode(serving.fake.value(b"t/1").unwrap().as_slice()).unwrap();
    let topic = record.into_topic(TopicNum(1)).unwrap();
    assert_eq!(topic.configs.get("retention.ms"), Some("1000"));
    let before = serving.fake.submits().len();
    let set = [("retention.ms", Some("7"))];
    assert_eq!(
        alter(&mut conn, 2, vec![replacing(TOPIC, "a", &set)], true).await,
        [ok()]
    );
    let set = [("retention.ms", SET, Some("7"))];
    assert_eq!(
        change(&mut conn, 1, vec![changing(TOPIC, "b", &set)], true).await,
        [ok()]
    );
    assert_eq!(
        serving.fake.submits().len(),
        before,
        "validate_only makes no Submit"
    );
    assert_eq!(
        value(&mut conn, "a", "retention.ms").await.as_deref(),
        Some("1000")
    );
    assert_eq!(
        value(&mut conn, "b", "retention.ms").await.as_deref(),
        Some("604800000")
    );
    let resources = vec![replacing(TOPIC, "a", &[("segment.ms", Some("5"))])];
    assert_eq!(alter(&mut conn, 2, resources, false).await, [ok()]);
    assert_eq!(
        serving.fake.submits().len(),
        before + 1,
        "one Submit for one resource"
    );
}

#[tokio::test(start_paused = true)]
async fn a_store_that_fails_answers_retriable_or_unknown_server_error() {
    let set = [("retention.ms", Some("1"))];
    let operations = [("retention.ms", SET, Some("1"))];
    // A broker cut off from the store for one call's 5 s, which is less than its 9 s.
    for (store, code) in [("cut off", 7), ("corrupt", -1)] {
        for api in ["describe", "alter", "incremental"] {
            let serving = Serving::start().await;
            let mut conn = serving.connect().await;
            create_ok(&mut conn, &["orders"], 1).await;
            if store == "cut off" {
                serving.fake.cut_off(true);
            } else {
                serving.fake.put(b"t/1", b"\xff not a record");
            }
            let answered = match api {
                "describe" => {
                    let request = describing(vec![resource(TOPIC, "orders", None)], false, false);
                    let results = describe(&mut conn, 4, request).await;
                    let outcomes = outcomes(&results).into_iter();
                    outcomes.map(|(code, message, _)| (code, message)).collect()
                }
                "alter" => alter(&mut conn, 2, vec![replacing(TOPIC, "orders", &set)], false).await,
                _ => {
                    change(
                        &mut conn,
                        1,
                        vec![changing(TOPIC, "orders", &operations)],
                        false,
                    )
                    .await
                }
            };
            serving.fake.cut_off(false);
            assert_eq!(answered, [(code, None)], "{api} on a {store} store");
            if store == "cut off" {
                let retention = value(&mut conn, "orders", "retention.ms").await;
                assert_eq!(
                    retention.as_deref(),
                    Some("604800000"),
                    "{api} changed nothing"
                );
            }
        }
    }
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    conn.api_versions(3, 1).await;
    serving.fake.script([Step::Fail(Code::InvalidArgument)]);
    let request = describing(vec![resource(TOPIC, "nosuch", None)], false, false);
    let results = describe(&mut conn, 4, request).await;
    assert_eq!(outcomes(&results), [(-1, None, 0)], "a refused read");
}

#[tokio::test(start_paused = true)]
async fn an_alter_whose_answer_was_lost_commits_once() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders"], 1).await;
    serving.fake.script([Step::Pass, Step::Pass, Step::Lose]);
    let changes = [("retention.ms", SET, Some("1000"))];
    let resources = vec![changing(TOPIC, "orders", &changes)];
    assert_eq!(change(&mut conn, 1, resources, false).await, [ok()]);
    let ids = serving.fake.txn_ids();
    assert_eq!(
        ids[ids.len() - 2],
        ids[ids.len() - 1],
        "one Submit, sent twice"
    );
    assert_eq!(
        value(&mut conn, "orders", "retention.ms").await.as_deref(),
        Some("1000")
    );
}

#[tokio::test(start_paused = true)]
async fn more_than_100_topics_are_described_with_batched_reads() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let names: Vec<String> = (0..150).map(|n| format!("t{n}")).collect();
    let asked: Vec<&str> = names.iter().map(String::as_str).collect();
    create_ok(&mut conn, &asked, 1).await;
    let before = serving.fake.transact_reads().len();
    let resources = asked
        .iter()
        .map(|name| resource(TOPIC, name, Some(&["retention.ms"])))
        .collect();
    let results = describe(&mut conn, 4, describing(resources, false, false)).await;
    assert_eq!(outcomes(&results), vec![(0, Some(String::new()), 1); 150]);
    let names: Vec<&str> = results.iter().map(|r| r.resource_name.as_str()).collect();
    assert_eq!(names, asked);
    let reads = serving.fake.transact_reads()[before..].to_vec();
    let catalog = reads
        .iter()
        .filter(|keys| keys[0].starts_with(b"tn/") || keys[0].starts_with(b"t/"));
    let sizes: Vec<usize> = catalog.map(Vec::len).collect();
    assert_eq!(
        sizes,
        [100, 50, 100, 50],
        "the names, then the records, in batches"
    );
}

#[tokio::test(start_paused = true)]
async fn a_config_set_through_one_broker_is_seen_at_once_through_another() {
    let fake = Fake::default();
    let (one, other) = (
        Serving::on(&fake, 0, None).await,
        Serving::on(&fake, 1, None).await,
    );
    let (mut first, mut second) = (one.connect().await, other.connect().await);
    create_ok(&mut first, &["orders"], 1).await;
    let changes = [("retention.ms", SET, Some("1000"))];
    let resources = vec![changing(TOPIC, "orders", &changes)];
    assert_eq!(change(&mut first, 1, resources, false).await, [ok()]);
    assert_eq!(
        value(&mut second, "orders", "retention.ms")
            .await
            .as_deref(),
        Some("1000")
    );
    let set = [("segment.ms", Some("2000"))];
    assert_eq!(
        alter(
            &mut second,
            2,
            vec![replacing(TOPIC, "orders", &set)],
            false
        )
        .await,
        [ok()]
    );
    assert_eq!(
        value(&mut first, "orders", "segment.ms").await.as_deref(),
        Some("2000")
    );
    assert_eq!(
        value(&mut first, "orders", "retention.ms").await.as_deref(),
        Some("604800000")
    );
}

#[tokio::test]
async fn a_broker_advertises_the_protocol_its_listener_serves() {
    let certified = Certified::localhost();
    let asked = || {
        let keys: &[&str] = &["advertised.listeners"];
        describing(vec![resource(BROKER, "0", Some(keys))], false, false)
    };
    let listeners =
        |results: &[DescribeConfigsResult]| find(&results[0], "advertised.listeners").value.clone();
    let with_tls = certified.serving().await;
    let mut conn = certified.connect(&with_tls).await;
    conn.api_versions(3, 1).await;
    let answer = conn.call("app", 4, asked()).await;
    assert_eq!(
        listeners(answer.results.as_deref().unwrap_or_default()),
        Some("SSL://host-0:9092".to_owned())
    );
    let plaintext = Serving::start().await;
    let mut conn = plaintext.connect().await;
    conn.api_versions(3, 1).await;
    let results = describe(&mut conn, 4, asked()).await;
    assert_eq!(
        listeners(&results),
        Some("PLAINTEXT://host-0:9092".to_owned())
    );
}
