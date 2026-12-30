//! Creating, deleting and growing topics, and the topics of Metadata, over the catalog.
//! Codes and messages are those a Kafka 3.9.1 broker answered to the same requests.
pub mod configs;
pub mod delete_records;

use crate::common::{Conn, Fake, Serving, Step, cluster};
use mds_kafka_broker_core::configs::config_def;
use mds_kafka_broker_storage::values::ClusterValue;
use mds_kafka_protocol::create_partitions_request::{
    CreatePartitionsAssignment, CreatePartitionsTopic,
};
use mds_kafka_protocol::create_topics_request::{
    CreatableReplicaAssignment, CreatableTopic, CreatableTopicConfig,
};
use mds_kafka_protocol::create_topics_response::CreatableTopicResult;
use mds_kafka_protocol::delete_topics_request::DeleteTopicState;
use mds_kafka_protocol::metadata_request::MetadataRequestTopic;
use mds_kafka_protocol::metadata_response::MetadataResponseTopic;
use mds_kafka_protocol::{
    CreatePartitionsRequest, CreateTopicsRequest, DeleteTopicsRequest, MetadataRequest,
};
use prost::Message as _;
use pulicat_proto::v1::{KeyExists, abort_reason::Reason};
use std::time::Duration;
use tokio::time::{Instant, sleep};
use tonic::Code;

const ZERO: [u8; 16] = [0; 16];

pub fn topic(name: &str, partitions: i32, replication_factor: i16) -> CreatableTopic {
    let mut topic = CreatableTopic::default();
    name.clone_into(&mut topic.name);
    topic.num_partitions = partitions;
    topic.replication_factor = replication_factor;
    topic.assignments = Some(Vec::new());
    topic.configs = Some(Vec::new());
    topic
}

pub fn with_configs(mut topic: CreatableTopic, configs: &[(&str, Option<&str>)]) -> CreatableTopic {
    let configs = configs.iter().map(|(name, value)| {
        let mut config = CreatableTopicConfig::default();
        (*name).clone_into(&mut config.name);
        config.value = value.map(str::to_owned);
        config
    });
    topic.configs = Some(configs.collect());
    topic
}

fn with_assignments(mut topic: CreatableTopic, count: i32) -> CreatableTopic {
    let assignments = (0..count).map(|partition| {
        let mut assignment = CreatableReplicaAssignment::default();
        assignment.partition_index = partition;
        assignment.broker_ids = Some(vec![7]);
        assignment
    });
    topic.assignments = Some(assignments.collect());
    topic
}

pub fn creates(
    topics: Vec<CreatableTopic>,
    timeout_ms: i32,
    validate_only: bool,
) -> CreateTopicsRequest {
    let mut request = CreateTopicsRequest::default().topics(Some(topics));
    request.timeout_ms = timeout_ms;
    request.validate_only = Some(validate_only);
    request
}

pub async fn create(
    conn: &mut Conn,
    version: i16,
    request: CreateTopicsRequest,
) -> Vec<CreatableTopicResult> {
    let answer = conn.call("app", version, request).await;
    answer.topics.unwrap_or_default()
}

/// Creates each of `names` with `partitions` partitions at version 7, expecting success.
pub async fn create_ok(conn: &mut Conn, names: &[&str], partitions: i32) -> Vec<[u8; 16]> {
    let topics = names
        .iter()
        .map(|name| topic(name, partitions, 1))
        .collect();
    let results = create(conn, 7, creates(topics, 30_000, false)).await;
    let codes: Vec<i16> = results.iter().map(|r| r.error_code).collect();
    assert_eq!(
        codes,
        vec![0; names.len()],
        "creating {names:?}: {results:?}"
    );
    results.iter().map(|r| r.topic_id.unwrap()).collect()
}

/// (name, error code, error message) of each result.
fn outcomes(results: &[CreatableTopicResult]) -> Vec<(String, i16, Option<String>)> {
    let outcome =
        |r: &CreatableTopicResult| (r.name.clone(), r.error_code, r.error_message.clone());
    results.iter().map(outcome).collect()
}

fn named(names: &[&str]) -> Vec<MetadataRequestTopic> {
    let asked = names.iter().map(|name| {
        let mut topic = MetadataRequestTopic::default();
        topic.name = Some((*name).to_owned());
        topic.topic_id = Some(ZERO);
        topic
    });
    asked.collect()
}

fn by_id(id: [u8; 16]) -> MetadataRequestTopic {
    let mut topic = MetadataRequestTopic::default();
    topic.topic_id = Some(id);
    topic
}

fn asking(topics: Option<Vec<MetadataRequestTopic>>, auto_create: bool) -> MetadataRequest {
    MetadataRequest::default()
        .topics(topics)
        .allow_auto_topic_creation(Some(auto_create))
        .include_cluster_authorized_operations(Some(false))
        .include_topic_authorized_operations(Some(false))
}

/// The topics of a Metadata answer to `client_id` at `version`.
async fn metadata(
    conn: &mut Conn,
    client_id: &str,
    version: i16,
    request: MetadataRequest,
) -> Vec<MetadataResponseTopic> {
    let answer = conn.call(client_id, version, request).await;
    answer.topics.unwrap_or_default()
}

/// (name, error code, partition count) of each listed topic.
fn listed(topics: &[MetadataResponseTopic]) -> Vec<(String, i16, usize)> {
    let row = |t: &MetadataResponseTopic| {
        let partitions = t.partitions.as_ref().map_or(0, Vec::len);
        (t.name.clone().unwrap_or_default(), t.error_code, partitions)
    };
    topics.iter().map(row).collect()
}

/// (name, error code, partition count) of each of `names`, asked without auto-creation.
async fn lookup(conn: &mut Conn, names: &[&str]) -> Vec<(String, i16, usize)> {
    listed(&metadata(conn, "app", 12, asking(Some(named(names)), false)).await)
}

pub fn deletes_by_name(names: &[&str], timeout_ms: i32) -> DeleteTopicsRequest {
    let names = names.iter().map(|name| (*name).to_owned()).collect();
    let mut request = DeleteTopicsRequest::default().topic_names(Some(names));
    request.timeout_ms = timeout_ms;
    request
}

fn deletes(states: &[(Option<&str>, [u8; 16])], timeout_ms: i32) -> DeleteTopicsRequest {
    let states = states.iter().map(|(name, id)| {
        let mut state = DeleteTopicState::default();
        state.name = name.map(str::to_owned);
        state.topic_id = *id;
        state
    });
    let mut request = DeleteTopicsRequest::default().topics(Some(states.collect()));
    request.timeout_ms = timeout_ms;
    request
}

/// (name, topic id, error code, error message) of each result.
pub async fn delete(
    conn: &mut Conn,
    version: i16,
    request: DeleteTopicsRequest,
) -> Vec<(Option<String>, Option<[u8; 16]>, i16, Option<String>)> {
    let answer = conn.call("app", version, request).await;
    let results = answer.responses.unwrap_or_default().into_iter();
    results
        .map(|r| (r.name, r.topic_id, r.error_code, r.error_message))
        .collect()
}

fn grows(
    topics: &[(&str, i32, Option<usize>)],
    timeout_ms: i32,
    validate_only: bool,
) -> CreatePartitionsRequest {
    let topics = topics.iter().map(|&(name, count, assigned)| {
        let mut topic = CreatePartitionsTopic::default();
        name.clone_into(&mut topic.name);
        topic.count = count;
        topic.assignments = assigned.map(|n| vec![CreatePartitionsAssignment::default(); n]);
        topic
    });
    let mut request = CreatePartitionsRequest::default().topics(Some(topics.collect()));
    request.timeout_ms = timeout_ms;
    request.validate_only = validate_only;
    request
}

/// (name, error code, error message) of each result.
async fn grow(
    conn: &mut Conn,
    version: i16,
    request: CreatePartitionsRequest,
) -> Vec<(String, i16, Option<String>)> {
    let answer = conn.call("app", version, request).await;
    let results = answer.results.unwrap_or_default().into_iter();
    results
        .map(|r| (r.name, r.error_code, r.error_message))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn create_topics_answers_each_topic_on_its_own() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let request = creates(
        vec![
            with_configs(topic("orders", 3, 1), &[("retention.ms", Some("1234"))]),
            topic("defaults", -1, -1),
            topic("bad name", 1, 1),
        ],
        30_000,
        false,
    );
    let results = create(&mut conn, 7, request).await;
    let bad = "Topic name is invalid: 'bad name' contains one or more characters other than ASCII \
               alphanumerics, '.', '_' and '-'";
    assert_eq!(
        outcomes(&results),
        [
            ("orders".to_owned(), 0, None),
            ("defaults".to_owned(), 0, None),
            ("bad name".to_owned(), 17, Some(bad.to_owned())),
        ]
    );
    let shapes: Vec<(bool, Option<i32>, Option<i16>)> = results
        .iter()
        .map(|r| {
            (
                r.topic_id != Some(ZERO),
                r.num_partitions,
                r.replication_factor,
            )
        })
        .collect();
    assert_eq!(
        shapes,
        [
            (true, Some(3), Some(1)),
            (true, Some(1), Some(1)),
            (false, Some(-1), Some(-1))
        ],
        "the defaults are the cluster's partition count and a factor of 1"
    );
    let configs = results[0].configs.clone().unwrap_or_default();
    assert_eq!(configs.len(), 36, "every topic config is listed");
    for config in &configs {
        let (source, value) = match config.name.as_str() {
            "retention.ms" => (1, "1234"),
            name => (5, config_def(name).map_or("?", |def| def.default)),
        };
        let seen = (
            config.config_source,
            config.value.as_deref(),
            config.read_only,
            config.is_sensitive,
        );
        assert_eq!(seen, (source, Some(value), false, false), "{}", config.name);
    }
    assert_eq!(results[2].configs, Some(Vec::new()));
    let topics = metadata(
        &mut conn,
        "app",
        12,
        asking(Some(named(&["orders"])), false),
    )
    .await;
    assert_eq!(listed(&topics), [("orders".to_owned(), 0, 3)]);
    assert_eq!(topics[0].topic_id, results[0].topic_id);
}

#[tokio::test(start_paused = true)]
async fn every_version_of_the_three_apis_round_trips() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let names: Vec<String> = (0..=7).map(|v| format!("v{v}")).collect();
    for (version, name) in (0..=7).zip(&names) {
        let results = create(
            &mut conn,
            version,
            creates(vec![topic(name, 1, 1)], 30_000, false),
        )
        .await;
        assert_eq!(
            outcomes(&results),
            [(name.clone(), 0, None)],
            "CreateTopics v{version}"
        );
    }
    for (version, name) in (0..=3).zip(&names) {
        let results = grow(&mut conn, version, grows(&[(name, 2, None)], 30_000, false)).await;
        assert_eq!(
            results,
            [(name.clone(), 0, None)],
            "CreatePartitions v{version}"
        );
    }
    for (version, name) in (0..=6).zip(&names) {
        let request = if version < 6 {
            deletes_by_name(&[name], 30_000)
        } else {
            deletes(&[(Some(name), ZERO)], 30_000)
        };
        let results = delete(&mut conn, version, request).await;
        let codes: Vec<(Option<String>, i16)> = results.into_iter().map(|r| (r.0, r.2)).collect();
        assert_eq!(codes, [(Some(name.clone()), 0)], "DeleteTopics v{version}");
    }
    let left = lookup(&mut conn, &["v0", "v6", "v7"]).await;
    let codes: Vec<i16> = left.iter().map(|t| t.1).collect();
    assert_eq!(codes, [3, 3, 0]);
}

const TIERING: &str = "Tiered Storage functionality is disabled in the broker. Topic cannot be \
                       configured with remote log storage.";

#[tokio::test(start_paused = true)]
async fn invalid_arguments_answer_kafkas_codes_and_create_nothing() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let long = "x".repeat(250);
    let non_positive = "Number of partitions was set to an invalid non-positive value.";
    let factor = "Replication factor must be larger than 0, or -1 to use the default value.";
    let cases = [
        (topic("zero", 0, 1), 37, non_positive.to_owned()),
        (topic("negative", -2, 1), 37, non_positive.to_owned()),
        (topic("no-replicas", 1, 0), 38, factor.to_owned()),
        (topic("..", 1, 1), 17, "Topic name is invalid: '..' is not allowed".to_owned()),
        (topic("", 1, 1), 17, "Topic name is invalid: the empty string is not allowed".to_owned()),
        (
            topic(&long, 1, 1),
            17,
            format!("Topic name is invalid: the length of '{long}' is longer than the max allowed length 249"),
        ),
        (
            topic("__cluster_metadata", 1, 1),
            42,
            "Creation of internal topic __cluster_metadata is prohibited.".to_owned(),
        ),
        (
            topic("__consumer_offsets", 1, 1),
            42,
            "Creation of internal topic __consumer_offsets is prohibited.".to_owned(),
        ),
        (
            with_configs(topic("unknown-config", 1, 1), &[("no.such.config", Some("1"))]),
            40,
            "Unknown topic config name: no.such.config".to_owned(),
        ),
        (
            with_configs(topic("bad-config", 1, 1), &[("retention.ms", Some("abc"))]),
            40,
            "Invalid value abc for configuration retention.ms: Not a number of type LONG".to_owned(),
        ),
        (
            with_configs(topic("remote", 1, 1), &[("remote.storage.enable", Some("true"))]),
            40,
            TIERING.to_owned(),
        ),
        (
            with_configs(topic("remote-caps", 1, 1), &[("remote.storage.enable", Some(" TRUE "))]),
            40,
            TIERING.to_owned(),
        ),
        (
            with_configs(topic("null-config", 1, 1), &[("retention.ms", None)]),
            40,
            "Null value not supported for topic configs: retention.ms".to_owned(),
        ),
        (
            with_assignments(topic("assigned-factor", -1, 1), 2),
            42,
            "A manual partition assignment was specified, but replication factor was not set to -1."
                .to_owned(),
        ),
        (
            with_assignments(topic("assigned-count", 3, -1), 2),
            42,
            "A manual partition assignment was specified, but numPartitions was not set to -1."
                .to_owned(),
        ),
    ];
    for (asked, code, message) in cases {
        let name = asked.name.clone();
        for version in [7, 4] {
            let results = create(
                &mut conn,
                version,
                creates(vec![asked.clone()], 30_000, false),
            )
            .await;
            let expected = (name.clone(), code, Some(message.clone()));
            assert_eq!(outcomes(&results), [expected], "{name:?} at v{version}");
        }
        let seen = lookup(&mut conn, &[&name]).await;
        assert_ne!(seen[0].1, 0, "{name:?} was created");
    }
}

#[tokio::test(start_paused = true)]
async fn assignments_are_accepted_and_only_their_count_is_kept() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let asked = with_assignments(topic("assigned", -1, -1), 2);
    let results = create(&mut conn, 7, creates(vec![asked], 30_000, false)).await;
    assert_eq!(outcomes(&results), [("assigned".to_owned(), 0, None)]);
    assert_eq!(
        (results[0].num_partitions, results[0].replication_factor),
        (Some(2), Some(1))
    );
    assert_eq!(
        lookup(&mut conn, &["assigned"]).await,
        [("assigned".to_owned(), 0, 2)]
    );
}

#[tokio::test(start_paused = true)]
async fn an_existing_name_answers_topic_already_exists() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders"], 1).await;
    let invalid = [
        topic("orders", 0, 1),
        topic("orders", 1, 0),
        with_configs(topic("orders", 1, 1), &[("retention.ms", Some("abc"))]),
        with_assignments(topic("orders", -1, 1), 1),
    ];
    // As in Kafka 3.9.1, the name is checked before the other arguments.
    for asked in invalid {
        let results = create(&mut conn, 7, creates(vec![asked], 30_000, false)).await;
        let expected = (
            "orders".to_owned(),
            36,
            Some("Topic 'orders' already exists.".to_owned()),
        );
        assert_eq!(outcomes(&results), [expected]);
    }
    for (version, validate_only) in [(7, false), (4, false), (7, true)] {
        let request = creates(vec![topic("orders", 2, 1)], 30_000, validate_only);
        let results = create(&mut conn, version, request).await;
        let expected = (
            "orders".to_owned(),
            36,
            Some("Topic 'orders' already exists.".to_owned()),
        );
        assert_eq!(
            outcomes(&results),
            [expected],
            "v{version}, validate only {validate_only}"
        );
    }
    assert_eq!(
        lookup(&mut conn, &["orders"]).await,
        [("orders".to_owned(), 0, 1)]
    );
}

#[tokio::test(start_paused = true)]
async fn validate_only_answers_as_a_create_and_writes_nothing() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let asked = with_configs(
        topic("orders", 2, -1),
        &[("segment.bytes", Some("1048576"))],
    );
    let results = create(&mut conn, 7, creates(vec![asked], 30_000, true)).await;
    assert_eq!(outcomes(&results), [("orders".to_owned(), 0, None)]);
    let result = &results[0];
    assert!(result.topic_id.is_some_and(|id| id != ZERO));
    assert_eq!(
        (result.num_partitions, result.replication_factor),
        (Some(2), Some(1))
    );
    assert_eq!(result.configs.as_ref().map(Vec::len), Some(36));
    assert_eq!(serving.fake.value(b"tn/orders"), None);
    assert_eq!(
        lookup(&mut conn, &["orders"]).await,
        [("orders".to_owned(), 3, 0)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_name_given_twice_answers_invalid_request_once_and_is_not_acted_on() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let request = creates(
        vec![
            topic("twice", 1, 1),
            topic("once", 1, 1),
            topic("twice", 2, 1),
        ],
        30_000,
        false,
    );
    let results = create(&mut conn, 7, request).await;
    let duplicate = Some("Duplicate topic name.".to_owned());
    assert_eq!(
        outcomes(&results),
        [
            ("twice".to_owned(), 42, duplicate.clone()),
            ("once".to_owned(), 0, None)
        ]
    );
    assert_eq!(
        lookup(&mut conn, &["twice", "once"]).await,
        [("twice".to_owned(), 3, 0), ("once".to_owned(), 0, 1)]
    );
    let results = grow(
        &mut conn,
        3,
        grows(&[("once", 2, None), ("once", 3, None)], 30_000, false),
    )
    .await;
    assert_eq!(results, [("once".to_owned(), 42, duplicate.clone())]);
    let results = delete(&mut conn, 3, deletes_by_name(&["once", "once"], 30_000)).await;
    assert_eq!(results.iter().map(|r| r.2).collect::<Vec<_>>(), [42]);
    let id = create_ok(&mut conn, &["other"], 1).await[0];
    let results = delete(
        &mut conn,
        6,
        deletes(
            &[
                (Some("once"), ZERO),
                (Some("once"), ZERO),
                (None, id),
                (None, id),
            ],
            30_000,
        ),
    )
    .await;
    assert_eq!(
        results,
        [
            (Some("once".to_owned()), Some(ZERO), 42, duplicate),
            (None, Some(id), 42, Some("Duplicate topic id.".to_owned())),
        ]
    );
    assert_eq!(
        lookup(&mut conn, &["once", "other"]).await,
        [("once".to_owned(), 0, 1), ("other".to_owned(), 0, 1)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_timeout_of_zero_answers_request_timed_out_and_does_nothing() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["kept"], 1).await;
    let request = creates(
        vec![topic("a", 1, 1), topic("a", 1, 1), topic("bad name", 1, 1)],
        0,
        false,
    );
    let results = create(&mut conn, 7, request).await;
    let codes: Vec<(String, i16, Option<String>)> = outcomes(&results);
    assert_eq!(
        codes,
        [
            ("a".to_owned(), 7, None),
            ("a".to_owned(), 7, None),
            ("bad name".to_owned(), 7, None)
        ]
    );
    let results = create(&mut conn, 7, creates(vec![topic("b", 1, 1)], -1, true)).await;
    assert_eq!(outcomes(&results), [("b".to_owned(), 7, None)]);
    let results = delete(&mut conn, 6, deletes(&[(Some("kept"), ZERO)], 0)).await;
    assert_eq!(results, [(Some("kept".to_owned()), Some(ZERO), 7, None)]);
    let results = grow(&mut conn, 3, grows(&[("kept", 4, None)], 0, false)).await;
    assert_eq!(results, [("kept".to_owned(), 7, None)]);
    assert_eq!(
        lookup(&mut conn, &["a", "b", "kept"]).await,
        [
            ("a".to_owned(), 3, 0),
            ("b".to_owned(), 3, 0),
            ("kept".to_owned(), 0, 1)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn deletes_by_name_or_id_and_answers_what_is_not_there() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let ids = create_ok(&mut conn, &["a", "b"], 1).await;
    let results = delete(
        &mut conn,
        3,
        deletes_by_name(&["a", "__consumer_offsets", "nothing"], 30_000),
    )
    .await;
    let codes: Vec<(Option<String>, i16)> = results.into_iter().map(|r| (r.0, r.2)).collect();
    assert_eq!(
        codes,
        [
            (Some("a".to_owned()), 0),
            (Some("__consumer_offsets".to_owned()), 3),
            (Some("nothing".to_owned()), 3),
        ]
    );
    let request = deletes(
        &[
            (None, ids[1]),
            (Some("a"), ZERO),
            (None, [7; 16]),
            (Some("x"), [7; 16]),
            (None, ZERO),
        ],
        30_000,
    );
    let results = delete(&mut conn, 6, request).await;
    assert_eq!(
        results,
        [
            (Some("b".to_owned()), Some(ids[1]), 0, None),
            (
                Some("a".to_owned()),
                Some(ZERO),
                3,
                Some("This server does not host this topic-partition.".to_owned())
            ),
            (
                None,
                Some([7; 16]),
                100,
                Some("This server does not host this topic ID.".to_owned())
            ),
            (
                Some("x".to_owned()),
                Some([7; 16]),
                42,
                Some("You may not specify both topic name and topic id.".to_owned())
            ),
            (
                None,
                Some(ZERO),
                42,
                Some("Neither topic name nor id were specified.".to_owned())
            ),
        ]
    );
    let again = create_ok(&mut conn, &["a"], 1).await;
    assert_ne!(again[0], ids[0], "a recreated topic gets a new id");
}

#[tokio::test(start_paused = true)]
async fn create_partitions_grows_a_topic_and_refuses_anything_else() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 3).await;
    let cases = [
        (("t", 5, None), false, 0, None),
        (
            ("t", 5, None),
            false,
            37,
            Some("Topic already has 5 partition(s).".to_owned()),
        ),
        (
            ("t", 2, None),
            false,
            37,
            Some("The topic t currently has 5 partition(s); 2 would not be an increase.".to_owned()),
        ),
        (
            ("t", -1, None),
            false,
            37,
            Some("The topic t currently has 5 partition(s); -1 would not be an increase.".to_owned()),
        ),
        (
            ("t", 7, Some(1)),
            false,
            39,
            Some("Attempted to add 2 additional partition(s), but only 1 assignment(s) were specified.".to_owned()),
        ),
        (
            ("t", 7, Some(3)),
            false,
            39,
            Some("Attempted to add 2 additional partition(s), but only 3 assignment(s) were specified.".to_owned()),
        ),
        (("t", 9, None), true, 0, None),
        (("nothing", 4, None), false, 3, None),
        (("bad name", 4, None), false, 3, None),
        (("t", 6, Some(1)), false, 0, None),
    ];
    for ((name, count, assigned), validate_only, code, message) in cases {
        let results = grow(
            &mut conn,
            3,
            grows(&[(name, count, assigned)], 30_000, validate_only),
        )
        .await;
        assert_eq!(
            results,
            [(name.to_owned(), code, message)],
            "{name} to {count}"
        );
    }
    assert_eq!(lookup(&mut conn, &["t"]).await, [("t".to_owned(), 0, 6)]);
}

#[tokio::test(start_paused = true)]
async fn every_partition_names_the_broker_the_client_is_told_to_use() {
    let serving = cluster(
        Some("az1"),
        &[(5, Some("az2")), (6, Some("az2")), (7, None)],
    )
    .await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders"], 3).await;
    for (client_id, zone) in [
        ("app,mds_az=az2", &[5, 6][..]),
        ("other,mds_az=az2", &[5, 6]),
        ("app,mds_az=az1", &[0]),
        ("app", &[0, 5, 6, 7]),
        ("app,mds_az=az9", &[0]),
    ] {
        let answer = conn
            .call(client_id, 12, asking(Some(named(&["orders"])), false))
            .await;
        let leader = answer.controller_id.unwrap();
        assert!(zone.contains(&leader), "{client_id} was told {leader}");
        let partitions = answer.topics.unwrap_or_default()[0]
            .partitions
            .clone()
            .unwrap_or_default();
        let seen: Vec<_> = partitions
            .iter()
            .map(|p| {
                let nodes = (
                    p.replica_nodes.clone(),
                    p.isr_nodes.clone(),
                    p.offline_replicas.clone(),
                );
                (
                    p.error_code,
                    p.partition_index,
                    p.leader_id,
                    p.leader_epoch,
                    nodes,
                )
            })
            .collect();
        let expected: Vec<_> = (0..3)
            .map(|p| {
                (
                    0,
                    p,
                    leader,
                    Some(-1),
                    (Some(vec![leader]), Some(vec![leader]), Some(vec![])),
                )
            })
            .collect();
        assert_eq!(seen, expected, "{client_id}");
    }
}

#[tokio::test(start_paused = true)]
async fn all_topics_is_asked_with_null_or_at_version_0_with_an_empty_list() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let names: Vec<String> = (1..=12).map(|n| format!("t{n}")).collect();
    let asked: Vec<&str> = names.iter().map(String::as_str).collect();
    create_ok(&mut conn, &asked, 1).await;
    for (version, topics, count) in [
        (12, None, 12),
        (1, None, 12),
        (0, Some(vec![]), 12),
        (1, Some(vec![]), 0),
    ] {
        let seen = listed(&metadata(&mut conn, "app", version, asking(topics, false)).await);
        let expected: Vec<(String, i16, usize)> = names
            .iter()
            .take(count)
            .map(|n| (n.clone(), 0, 1))
            .collect();
        assert_eq!(seen, expected, "v{version}");
    }
}

#[tokio::test(start_paused = true)]
async fn topics_are_looked_up_by_id_from_version_12() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["orders"], 2).await[0];
    let topics = metadata(
        &mut conn,
        "app",
        12,
        asking(Some(vec![by_id(id), by_id([7; 16])]), false),
    )
    .await;
    let seen: Vec<_> = topics
        .iter()
        .map(|t| (t.name.clone(), t.topic_id, t.error_code))
        .collect();
    assert_eq!(
        seen,
        [
            (Some("orders".to_owned()), Some(id), 0),
            (None, Some([7; 16]), 100)
        ]
    );
    let twice = metadata(
        &mut conn,
        "app",
        12,
        asking(Some(named(&["orders", "orders"])), false),
    )
    .await;
    assert_eq!(
        listed(&twice),
        [("orders".to_owned(), 0, 2)],
        "one entry per topic"
    );
    for version in [10, 9] {
        let topics = metadata(
            &mut conn,
            "app",
            version,
            asking(Some(named(&["orders"])), false),
        )
        .await;
        let expected = if version >= 10 { Some(id) } else { None };
        assert_eq!(
            topics[0].topic_id.filter(|id| *id != ZERO),
            expected,
            "v{version}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn metadata_creates_an_unknown_topic_only_when_the_request_and_the_cluster_allow_it() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let first = metadata(&mut conn, "app", 12, asking(Some(named(&["auto"])), true)).await;
    assert_eq!(
        listed(&first),
        [("auto".to_owned(), 3, 0)],
        "the creating request, as Kafka 3.9.1"
    );
    assert_eq!(
        lookup(&mut conn, &["auto"]).await,
        [("auto".to_owned(), 0, 1)]
    );
    let refused = metadata(
        &mut conn,
        "app",
        12,
        asking(Some(named(&["manual"])), false),
    )
    .await;
    assert_eq!(listed(&refused), [("manual".to_owned(), 3, 0)]);
    let odd = metadata(
        &mut conn,
        "app",
        12,
        asking(
            Some(named(&[
                "bad name",
                "__consumer_offsets",
                "__cluster_metadata",
            ])),
            true,
        ),
    )
    .await;
    let seen: Vec<_> = odd
        .iter()
        .map(|t| (t.name.clone().unwrap(), t.error_code, t.is_internal))
        .collect();
    assert_eq!(
        seen,
        [
            ("bad name".to_owned(), 17, Some(false)),
            ("__consumer_offsets".to_owned(), 3, Some(true)),
            ("__cluster_metadata".to_owned(), 3, Some(false)),
        ]
    );
    let after = lookup(
        &mut conn,
        &["manual", "__consumer_offsets", "__cluster_metadata"],
    )
    .await;
    assert!(
        after.iter().all(|t| t.1 == 3),
        "nothing else was created: {after:?}"
    );
    let v3 = metadata(&mut conn, "app", 3, asking(Some(named(&["old"])), true)).await;
    assert_eq!(
        listed(&v3),
        [("old".to_owned(), 3, 0)],
        "before v4 a request always allows it"
    );
    assert_eq!(
        lookup(&mut conn, &["old"]).await,
        [("old".to_owned(), 0, 1)]
    );
}

#[tokio::test(start_paused = true)]
async fn metadata_creates_nothing_when_the_cluster_turns_auto_creation_off() {
    let fake = Fake::default();
    let cluster = ClusterValue {
        cluster_id: "c".repeat(22),
        layout_format: 1,
        num_partitions: 4,
        auto_create: false,
        created_ms: 0,
    };
    fake.put(b"cluster", &cluster.encode_to_vec());
    let serving = Serving::on(&fake, 0, None).await;
    let mut conn = serving.connect().await;
    let topics = metadata(&mut conn, "app", 12, asking(Some(named(&["auto"])), true)).await;
    assert_eq!(listed(&topics), [("auto".to_owned(), 3, 0)]);
    assert_eq!(
        lookup(&mut conn, &["auto"]).await,
        [("auto".to_owned(), 3, 0)]
    );
    let results = create(
        &mut conn,
        7,
        creates(vec![topic("defaults", -1, -1)], 30_000, false),
    )
    .await;
    assert_eq!(
        results[0].num_partitions,
        Some(4),
        "the cluster's partition count"
    );
}

#[tokio::test(start_paused = true)]
async fn an_auto_creation_that_another_broker_won_is_not_an_error() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    lookup(&mut conn, &["raced"]).await;
    serving.fake.abort_next(1, Reason::KeyExists(KeyExists {}));
    let topics = metadata(&mut conn, "app", 12, asking(Some(named(&["raced"])), true)).await;
    assert_eq!(listed(&topics), [("raced".to_owned(), 3, 0)]);
    assert_eq!(
        serving.fake.value(b"tn/raced"),
        None,
        "the create was the one aborted"
    );
}

#[tokio::test(start_paused = true)]
async fn a_store_that_does_not_answer_gives_retriable_codes() {
    let not_there = || Some(ZERO);
    for case in ["lookup", "create", "delete", "grow"] {
        let serving = Serving::start().await;
        let mut conn = serving.connect().await;
        create_ok(&mut conn, &["orders"], 1).await;
        serving.fake.cut_off(true);
        let answered = match case {
            "lookup" => {
                let request = asking(Some(named(&["orders", "new"])), true);
                let topics = listed(&metadata(&mut conn, "app", 12, request).await);
                format!("{topics:?}")
            }
            "create" => {
                let request = creates(vec![topic("new", 1, 1)], 30_000, false);
                format!("{:?}", outcomes(&create(&mut conn, 7, request).await))
            }
            "delete" => {
                let request = deletes(&[(Some("orders"), ZERO)], 30_000);
                let results = delete(&mut conn, 6, request).await;
                format!(
                    "{:?}",
                    results
                        .into_iter()
                        .map(|r| (r.0, r.1, r.2))
                        .collect::<Vec<_>>()
                )
            }
            _ => format!(
                "{:?}",
                grow(&mut conn, 3, grows(&[("orders", 2, None)], 30_000, false)).await
            ),
        };
        serving.fake.cut_off(false);
        let expected = match case {
            "lookup" => format!(
                "{:?}",
                [("orders".to_owned(), 5, 0), ("new".to_owned(), 5, 0)]
            ),
            "create" => format!("{:?}", [("new".to_owned(), 7, None::<String>)]),
            "delete" => format!("{:?}", [(Some("orders".to_owned()), not_there(), 7)]),
            _ => format!("{:?}", [("orders".to_owned(), 7, None::<String>)]),
        };
        assert_eq!(answered, expected, "{case}");
        let after = lookup(&mut conn, &["orders", "new"]).await;
        assert_eq!(
            after,
            [("orders".to_owned(), 0, 1), ("new".to_owned(), 3, 0)],
            "{case}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn corrupt_or_refused_store_answers_unknown_server_error_which_clients_do_not_retry() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders"], 1).await;
    serving.fake.put(b"topics", b"not a counter");
    let asked = asking(Some(named(&["orders", "new"])), true);
    let topics = metadata(&mut conn, "app", 12, asked).await;
    let auto = [("orders".to_owned(), 0, 1), ("new".to_owned(), -1, 0)];
    assert_eq!(
        listed(&topics),
        auto,
        "an auto-creation on a corrupt counter"
    );
    let results = create(
        &mut conn,
        7,
        creates(vec![topic("new", 1, 1)], 30_000, false),
    )
    .await;
    assert_eq!(outcomes(&results), [("new".to_owned(), -1, None)]);
    serving.fake.put(b"t/1", b"\xff not a record");
    let topics = metadata(
        &mut conn,
        "app",
        12,
        asking(Some(named(&["orders"])), false),
    )
    .await;
    assert_eq!(listed(&topics), [("orders".to_owned(), -1, 0)]);
    let results = grow(&mut conn, 3, grows(&[("orders", 2, None)], 30_000, false)).await;
    assert_eq!(results, [("orders".to_owned(), -1, None)]);
    let results = delete(&mut conn, 6, deletes(&[(Some("orders"), ZERO)], 30_000)).await;
    let unexpected = "The server experienced an unexpected error when processing the request.";
    let expected = (
        Some("orders".to_owned()),
        Some(ZERO),
        -1,
        Some(unexpected.to_owned()),
    );
    assert_eq!(results, [expected]);
    serving.fake.script([Step::Fail(Code::InvalidArgument)]);
    let topics = metadata(&mut conn, "app", 12, asking(Some(named(&["other"])), false)).await;
    assert_eq!(
        listed(&topics),
        [("other".to_owned(), -1, 0)],
        "a refused read"
    );
}

#[tokio::test(start_paused = true)]
async fn one_request_creates_at_most_10_000_partitions_as_kafka_does() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let partitions = "Excessively large number of partitions per request.";
    let batch = "Unable to perform excessively large batch operation.";
    let cases = [
        (vec![topic("one", 10_001, 1)], partitions),
        (vec![topic("max", i32::MAX, 1)], partitions),
        (
            vec![
                topic("a", 4_000, 1),
                topic("b", 4_000, 1),
                topic("c", 4_000, 1),
            ],
            partitions,
        ),
        (
            vec![with_assignments(topic("assigned", -1, -1), 10_001)],
            partitions,
        ),
        (vec![topic("exact", 10_000, 1)], batch),
        (vec![topic("d", 5_000, 1), topic("e", 5_000, 1)], batch),
    ];
    for (topics, message) in cases {
        for validate_only in [true, false] {
            let names: Vec<String> = topics.iter().map(|t| t.name.clone()).collect();
            let request = creates(topics.clone(), 30_000, validate_only);
            let results = create(&mut conn, 7, request).await;
            let refused = |name: &String| (name.clone(), 44, Some(message.to_owned()));
            let expected: Vec<_> = names.iter().map(refused).collect();
            assert_eq!(
                outcomes(&results),
                expected,
                "{names:?}, validate only {validate_only}"
            );
        }
    }
    assert_eq!(
        lookup(&mut conn, &["one", "exact", "d"])
            .await
            .iter()
            .map(|t| t.1)
            .collect::<Vec<_>>(),
        [3, 3, 3]
    );
    create_ok(&mut conn, &["largest"], 9_999).await;
}

#[tokio::test(start_paused = true)]
async fn one_request_adds_at_most_10_000_partitions() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["g1", "g2"], 1).await;
    let request = grows(&[("g1", 5_001, None), ("g2", 5_002, None)], 30_000, false);
    let results = grow(&mut conn, 3, request).await;
    let message = "Excessively large number of partitions per request.";
    let expected = [
        ("g1".to_owned(), 0, None),
        ("g2".to_owned(), 44, Some(message.to_owned())),
    ];
    assert_eq!(
        results, expected,
        "the request's second topic passes the limit"
    );
    for (count, code) in [(i32::MAX, 44), (10_002, 44), (10_001, 0)] {
        let results = grow(&mut conn, 3, grows(&[("g2", count, None)], 30_000, false)).await;
        assert_eq!(results[0].1, code, "g2 from 1 to {count}");
    }
    let sizes = lookup(&mut conn, &["g1", "g2"]).await;
    assert_eq!(
        sizes,
        [("g1".to_owned(), 0, 5_001), ("g2".to_owned(), 0, 10_001)]
    );
}

#[tokio::test(start_paused = true)]
async fn names_that_differ_only_in_dots_and_underscores_can_both_exist() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["a.b"], 1).await;
    create_ok(&mut conn, &["a_b"], 2).await;
    let both = lookup(&mut conn, &["a.b", "a_b"]).await;
    assert_eq!(both, [("a.b".to_owned(), 0, 1), ("a_b".to_owned(), 0, 2)]);
}

#[tokio::test(start_paused = true)]
async fn all_topics_are_read_again_until_the_store_answers() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["a", "b"], 1).await;
    let started = Instant::now();
    serving.fake.cut_off(true);
    let fake = serving.fake.clone();
    tokio::spawn(async move {
        sleep(Duration::from_secs(3)).await;
        fake.cut_off(false);
    });
    let topics = metadata(&mut conn, "app", 12, asking(None, false)).await;
    assert_eq!(
        listed(&topics),
        [("a".to_owned(), 0, 1), ("b".to_owned(), 0, 1)]
    );
    assert!(
        started.elapsed() >= Duration::from_secs(3),
        "answered while the store was away"
    );
}

#[tokio::test(start_paused = true)]
async fn more_than_100_topics_are_created_and_listed_in_one_request() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let names: Vec<String> = (0..150).map(|n| format!("t{n}")).collect();
    let asked: Vec<&str> = names.iter().map(String::as_str).collect();
    create_ok(&mut conn, &asked, 1).await;
    let seen = lookup(&mut conn, &asked).await;
    let expected: Vec<(String, i16, usize)> = names.iter().map(|n| (n.clone(), 0, 1)).collect();
    assert_eq!(seen, expected);
}
