//! The answers built on the broker registry: `DescribeCluster`, the broker list of `Metadata`,
//! and `FindCoordinator`.
use crate::common::{Conn, EPOCH_MS, Fake, broker, cluster};
use mds_kafka_broker_core::cluster::Broker;
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_storage::values::{BrokerValue, ClusterValue};
use mds_kafka_protocol::metadata_request::MetadataRequestTopic;
use mds_kafka_protocol::{
    DescribeClusterRequest, ErrorCode, FindCoordinatorRequest, FindCoordinatorResponse,
    MetadataRequest, MetadataResponse,
};
use prost::Message as _;
use std::collections::BTreeSet;
use std::time::Duration;

/// What a client without an authorizer may do with the cluster, and with a topic, in Kafka 3.9.1.
const CLUSTER_OPERATIONS: i32 = 0b1_1111_1010_0000;
const TOPIC_OPERATIONS: i32 = 0b1101_1111_1000;

fn cluster_id(fake: &Fake) -> String {
    let value = fake.value(b"cluster").unwrap();
    ClusterValue::decode(value.as_slice()).unwrap().cluster_id
}

fn topic(name: Option<&str>, id: [u8; 16]) -> MetadataRequestTopic {
    let mut topic = MetadataRequestTopic::default();
    topic.name = name.map(str::to_owned);
    topic.topic_id = Some(id);
    topic
}

fn metadata(topics: Option<Vec<MetadataRequestTopic>>, operations: bool) -> MetadataRequest {
    MetadataRequest::default()
        .topics(topics)
        .allow_auto_topic_creation(Some(false))
        .include_cluster_authorized_operations(Some(operations))
        .include_topic_authorized_operations(Some(operations))
}

fn describe(operations: bool, endpoint_type: i8) -> DescribeClusterRequest {
    DescribeClusterRequest::default()
        .include_cluster_authorized_operations(operations)
        .endpoint_type(Some(endpoint_type))
}

/// The coordinator of `key` of `key_type`, asked in the shape of `version`, as (error, node,
/// host, port, error message).
async fn coordinator(
    conn: &mut Conn,
    version: i16,
    key: &str,
    key_type: i8,
) -> (i16, i32, String, i32, Option<String>) {
    let request = FindCoordinatorRequest::default()
        .key(Some(key.to_owned()))
        .key_type(Some(key_type))
        .coordinator_keys(Some(vec![key.to_owned()]));
    let answer: FindCoordinatorResponse = conn.call("app", version, request).await;
    if version >= 4 {
        let coordinators = answer.coordinators.unwrap_or_default();
        let [one] = &coordinators[..] else {
            panic!("expected one coordinator at v{version}, got {coordinators:?}");
        };
        assert_eq!(one.key, key);
        let message = one.error_message.clone();
        return (
            one.error_code,
            one.node_id,
            one.host.clone(),
            one.port,
            message,
        );
    }
    (
        answer.error_code.expect("an error code"),
        answer.node_id.expect("a node id"),
        answer.host.expect("a host"),
        answer.port.expect("a port"),
        answer.error_message,
    )
}

fn metadata_brokers(answer: &MetadataResponse) -> Vec<(i32, String, i32, Option<String>)> {
    let brokers = answer.brokers.iter().flatten();
    brokers
        .map(|b| (b.node_id, b.host.clone(), b.port, b.rack.clone()))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn every_version_of_the_three_apis_round_trips() {
    let serving = cluster(Some("az1"), &[(5, Some("az2"))]).await;
    let mut conn = serving.connect().await;
    for version in 0..=1 {
        let answer = conn.call("app", version, describe(true, 1)).await;
        let nodes: Vec<i32> = answer
            .brokers
            .iter()
            .flatten()
            .map(|b| b.broker_id)
            .collect();
        assert_eq!((answer.error_code, nodes), (0, vec![0, 5]), "v{version}");
    }
    for version in 0..=12 {
        let asked = Some(vec![topic(Some("orders"), [0; 16])]);
        let answer = conn.call("app", version, metadata(asked, true)).await;
        let nodes: Vec<i32> = metadata_brokers(&answer).iter().map(|b| b.0).collect();
        assert_eq!(nodes, [0, 5], "v{version}");
        let codes: Vec<i16> = answer
            .topics
            .iter()
            .flatten()
            .map(|t| t.error_code)
            .collect();
        // Before version 4 a request always allows auto-creation, so version 0 creates it.
        let expected = if version == 0 { 3 } else { 0 };
        assert_eq!(codes, [expected], "v{version}");
    }
    let five = LiveBrokers::at(vec![broker(0, None), broker(5, None)], EPOCH_MS);
    let owner = five.group_owner("g").unwrap().node_id.0;
    for version in 0..=6 {
        let found = coordinator(&mut conn, version, "g", 0).await;
        let message = match version {
            0 => None,
            1..=3 => Some("NONE".to_owned()),
            _ => Some(String::new()),
        };
        let expected = (0, owner, format!("host-{owner}"), 9092, message);
        assert_eq!(found, expected, "v{version}");
    }
}

#[tokio::test(start_paused = true)]
async fn describe_cluster_lists_the_live_brokers_and_the_cluster_id() {
    let serving = cluster(Some("az1"), &[(5, Some("az2"))]).await;
    let mut conn = serving.connect().await;
    let answer = conn.call("app,mds_az=az1", 1, describe(false, 1)).await;
    let brokers: Vec<(i32, String, i32, Option<String>)> = answer
        .brokers
        .iter()
        .flatten()
        .map(|b| (b.broker_id, b.host.clone(), b.port, b.rack.clone()))
        .collect();
    assert_eq!(
        brokers,
        [
            (0, "host-0".to_owned(), 9092, Some("az1".to_owned())),
            (5, "host-5".to_owned(), 9092, Some("az2".to_owned())),
        ]
    );
    assert_eq!(answer.cluster_id, cluster_id(&serving.fake));
    assert_eq!(answer.controller_id, 0, "the broker of the client's zone");
    assert_eq!(answer.endpoint_type, Some(1));
    assert_eq!(answer.cluster_authorized_operations, i32::MIN, "not asked");
    let asked = conn.call("app", 1, describe(true, 1)).await;
    assert_eq!(asked.cluster_authorized_operations, CLUSTER_OPERATIONS);
}

#[tokio::test(start_paused = true)]
async fn describe_cluster_refuses_another_endpoint_type() {
    let serving = cluster(None, &[]).await;
    let mut conn = serving.connect().await;
    let mismatched = "The request was sent to an endpoint of type BROKER, but we wanted an \
                      endpoint of type CONTROLLER";
    for (endpoint_type, code, message) in [
        (2, 114, mismatched),
        (3, 115, "Unsupported endpoint type 3"),
        (0, 115, "Unsupported endpoint type 0"),
    ] {
        let answer = conn.call("app", 1, describe(false, endpoint_type)).await;
        let found = (answer.error_code, answer.error_message.as_deref());
        assert_eq!(
            found,
            (code, Some(message)),
            "endpoint type {endpoint_type}"
        );
        assert_eq!(answer.brokers.unwrap_or_default(), []);
        assert_eq!((answer.cluster_id.as_str(), answer.controller_id), ("", -1));
    }
}

#[tokio::test(start_paused = true)]
async fn metadata_lists_the_brokers_and_no_topic_yet() {
    let serving = cluster(Some("az1"), &[(5, Some("az2"))]).await;
    let mut conn = serving.connect().await;
    let asked = vec![topic(Some("orders"), [0; 16]), topic(None, [7; 16])];
    let answer = conn
        .call("app,mds_az=az1", 12, metadata(Some(asked), false))
        .await;
    assert_eq!(
        metadata_brokers(&answer),
        [
            (0, "host-0".to_owned(), 9092, Some("az1".to_owned())),
            (5, "host-5".to_owned(), 9092, Some("az2".to_owned())),
        ]
    );
    assert_eq!(answer.cluster_id, Some(cluster_id(&serving.fake)));
    assert_eq!(answer.controller_id, Some(0));
    let topics: Vec<_> = answer
        .topics
        .iter()
        .flatten()
        .map(|t| {
            (
                t.error_code,
                t.name.clone(),
                t.topic_id,
                t.partitions.clone(),
            )
        })
        .collect();
    assert_eq!(
        topics,
        [
            (3, Some("orders".to_owned()), Some([0; 16]), Some(vec![])),
            (100, None, Some([7; 16]), Some(vec![])),
        ],
        "UNKNOWN_TOPIC_OR_PARTITION by name, UNKNOWN_TOPIC_ID by id"
    );
    for (version, all) in [(12, None), (1, None), (1, Some(vec![])), (0, Some(vec![]))] {
        let answer = conn.call("app", version, metadata(all, false)).await;
        assert_eq!(answer.topics.unwrap_or_default(), [], "v{version}");
    }
    let operations = conn
        .call(
            "app",
            9,
            metadata(Some(vec![topic(Some("t"), [0; 16])]), true),
        )
        .await;
    assert_eq!(
        operations.cluster_authorized_operations,
        Some(CLUSTER_OPERATIONS)
    );
    let topic_operations = operations.topics.iter().flatten().next().unwrap();
    assert_eq!(
        topic_operations.topic_authorized_operations,
        Some(TOPIC_OPERATIONS)
    );
    assert_eq!(serving.fake.value(b"tn/orders"), None, "nothing is created");
}

#[tokio::test(start_paused = true)]
async fn the_controller_is_the_broker_this_client_is_told_to_use() {
    let serving = cluster(Some("az1"), &[(5, Some("az2"))]).await;
    let mut conn = serving.connect().await;
    for (client_id, controller) in [
        ("app,mds_az=az2", 5),
        ("app,mds_az=az1", 0),
        ("app,mds_az=az9", 0),
    ] {
        let answer = conn
            .call(client_id, 12, metadata(Some(vec![]), false))
            .await;
        assert_eq!(
            answer.controller_id,
            Some(controller),
            "Metadata for {client_id}"
        );
        let answer = conn.call(client_id, 1, describe(false, 1)).await;
        assert_eq!(
            answer.controller_id, controller,
            "DescribeCluster for {client_id}"
        );
    }
    let mut told = BTreeSet::new();
    for client_id in (0..16).map(|c| format!("app-{c}")) {
        let listed = conn
            .call(&client_id, 12, metadata(Some(vec![]), false))
            .await;
        let described = conn.call(&client_id, 1, describe(false, 1)).await;
        let controller = described.controller_id;
        assert_eq!(listed.controller_id, Some(controller), "{client_id}");
        told.insert(controller);
    }
    assert_eq!(
        told,
        BTreeSet::from([0, 5]),
        "clients that name no zone, asking the broker of az1"
    );
}

#[tokio::test(start_paused = true)]
async fn clients_are_not_sent_to_a_dead_broker_while_commits_are_slow() {
    let serving = cluster(None, &[(7, None)]).await;
    let mut conn = serving.connect().await;
    let told = async |conn: &mut Conn| {
        let mut to_seven = 0;
        for client_id in (0..100).map(|c| format!("client-{c}")) {
            let answer = conn
                .call(&client_id, 12, metadata(Some(vec![]), false))
                .await;
            to_seven += usize::from(answer.controller_id == Some(7));
        }
        to_seven
    };
    assert!(
        told(&mut conn).await > 20,
        "broker 7 is live and shares the clients"
    );
    serving.fake.slow_commits(Duration::from_millis(2_500));
    // Broker 7's heartbeat is 9 s old at 9 s; the brokers are read again every 2 s.
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(
        told(&mut conn).await,
        0,
        "clients told to use dead broker 7"
    );
}

#[tokio::test(start_paused = true)]
async fn metadata_names_its_broker_from_the_brokers_it_lists() {
    let serving = cluster(Some("az1"), &[]).await;
    let mut conn = serving.connect().await;
    let _: MetadataResponse = conn.call("app", 12, metadata(Some(vec![]), false)).await;
    // A broker of the client's zone registers (its heartbeat stamped ahead, so it stays live),
    // and every pulicat read takes 400 ms: the broker reads the brokers again while this
    // Metadata creates eight topics.
    let joined = Broker {
        heartbeat_ms: serving.fake.wall().now_ms() + 60_000,
        ..broker(5, Some("az2"))
    };
    let record = BrokerValue::from_broker(&joined).encode_to_vec();
    serving.fake.put(b"b/5", &record);
    serving.fake.lag(Duration::from_millis(400));
    let topics = ["a", "b", "c", "d", "e", "f", "g", "h"].map(|name| topic(Some(name), [0; 16]));
    let request = metadata(Some(topics.to_vec()), false).allow_auto_topic_creation(Some(true));
    let answer = conn.call("app,mds_az=az2", 12, request).await;
    let listed: Vec<i32> = metadata_brokers(&answer).iter().map(|b| b.0).collect();
    let expected = if listed.contains(&5) { 5 } else { 0 };
    assert_eq!(
        answer.controller_id,
        Some(expected),
        "the broker named, for brokers {listed:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn the_group_owner_is_the_same_whichever_broker_is_asked() {
    let serving = cluster(None, &[(3, None), (5, None)]).await;
    let mut conn = serving.connect().await;
    let groups: Vec<String> = (0..50).map(|n| format!("group-{n}")).collect();
    let request = FindCoordinatorRequest::default()
        .key_type(Some(0))
        .coordinator_keys(Some(groups.clone()));
    let answer = conn.call("app", 6, request).await;
    let found: Vec<i32> = answer
        .coordinators
        .iter()
        .flatten()
        .map(|c| c.node_id)
        .collect();
    let live = LiveBrokers::at(
        vec![broker(5, None), broker(0, None), broker(3, None)],
        EPOCH_MS,
    );
    let expected: Vec<i32> = groups
        .iter()
        .map(|g| live.group_owner(g).unwrap().node_id.0)
        .collect();
    assert_eq!(found, expected);
}

#[tokio::test(start_paused = true)]
async fn other_key_types_are_answered_as_kafka_answers_them() {
    let serving = cluster(None, &[]).await;
    let mut conn = serving.connect().await;
    let invalid = Some(ErrorCode::InvalidRequest.to_string());
    for version in 1..=6 {
        let refused = |code: i16, message: Option<String>| (code, -1, String::new(), -1, message);
        let quiet = |message: &str| Some(if version < 4 { message } else { "" }.to_owned());
        let found = coordinator(&mut conn, version, "txn", 1).await;
        let expected = refused(53, quiet("Transactional Id authorization failed."));
        assert_eq!(found, expected, "transaction key at v{version}");
        let found = coordinator(&mut conn, version, "x", 2).await;
        let expected = match version {
            1..=3 => refused(42, invalid.clone()),
            4 | 5 => refused(42, quiet("")),
            _ => refused(15, quiet("")),
        };
        assert_eq!(found, expected, "share key type at v{version}");
        let found = coordinator(&mut conn, version, "x", 9).await;
        assert_eq!(
            found,
            refused(42, invalid.clone()),
            "key type 9 at v{version}"
        );
    }
}
