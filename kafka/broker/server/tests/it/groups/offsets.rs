//! `OffsetCommit`, `OffsetFetch`, `OffsetDelete`, `ListGroups` and `DeleteGroups` through a
//! connection: what a member and a simple consumer commit and read back, the checks of a commit,
//! commits that share a write, the versions, deleting groups and offsets, and listing groups.
use crate::common::{Conn, EPOCH_MS, Serving, broker};
use crate::groups::{SESSION_MS, code, describe, enter, heartbeat, join_request, leave, sync};
use crate::topics::create_ok;
use bytes::Bytes;
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::{GroupNum, TopicNum, TopicPartition};
use mds_kafka_broker_storage::keys;
use mds_kafka_broker_storage::values::OffsetValue;
use mds_kafka_protocol::consumer::{ConsumerProtocolSubscription, MemberMetadata};
use mds_kafka_protocol::delete_groups_response::DeletableGroupResult;
use mds_kafka_protocol::join_group_request::JoinGroupRequestProtocol;
use mds_kafka_protocol::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use mds_kafka_protocol::offset_delete_request::{
    OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
};
use mds_kafka_protocol::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
};
use mds_kafka_protocol::{
    DeleteGroupsRequest, ErrorCode, JoinGroupRequest, JoinGroupResponse, ListGroupsRequest,
    ListGroupsResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetDeleteRequest,
    OffsetDeleteResponse, OffsetFetchRequest, OffsetFetchResponse,
};
use prost::Message as _;
use std::time::Duration;
use tokio::time::{Instant, sleep, sleep_until};

pub const MINUTE: Duration = Duration::from_secs(60);

/// A broker, a connection to it, and the topics `orders` (3 partitions) and `other` (1).
pub async fn serving_with_topics(serving: Serving) -> (Serving, Conn) {
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["orders"], 3).await;
    create_ok(&mut conn, &["other"], 1).await;
    (serving, conn)
}

/// A commit of `parts`, each a partition and an offset, of one topic.
pub fn commit_request(
    group: &str,
    generation: i32,
    member: &str,
    topic: &str,
    parts: &[(i32, i64)],
) -> OffsetCommitRequest {
    let mut request = OffsetCommitRequest::default();
    group.clone_into(&mut request.group_id);
    request.generation_id_or_member_epoch = Some(generation);
    request.member_id = Some(member.to_owned());
    request.retention_time_ms = Some(-1);
    let mut asked = OffsetCommitRequestTopic::default();
    topic.clone_into(&mut asked.name);
    let partitions = parts.iter().map(|&(partition_index, committed_offset)| {
        let mut part = OffsetCommitRequestPartition::default();
        part.partition_index = partition_index;
        part.committed_offset = committed_offset;
        part.committed_metadata = Some(String::new());
        part.committed_leader_epoch = Some(-1);
        part.commit_timestamp = Some(-1);
        part
    });
    asked.partitions = Some(partitions.collect());
    request.topics = Some(vec![asked]);
    request
}

/// The code of each partition answered, in order.
fn codes(answer: OffsetCommitResponse) -> Vec<i16> {
    let topics = answer.topics.unwrap_or_default().into_iter();
    let partitions = topics.flat_map(|topic| topic.partitions.unwrap_or_default());
    partitions.map(|partition| partition.error_code).collect()
}

/// A commit at version 9 by a simple consumer, or by a member at its generation.
pub async fn commit_at(conn: &mut Conn, version: i16, request: OffsetCommitRequest) -> Vec<i16> {
    codes(conn.call("app", version, request).await)
}

pub async fn simple_commit(
    conn: &mut Conn,
    group: &str,
    topic: &str,
    parts: &[(i32, i64)],
) -> Vec<i16> {
    let request = commit_request(group, -1, "", topic, parts);
    commit_at(conn, 9, request).await
}

/// One partition of an `OffsetFetch` answer.
#[derive(Debug, PartialEq)]
pub struct Row {
    pub partition: i32,
    pub offset: i64,
    pub epoch: Option<i32>,
    pub metadata: Option<String>,
    pub code: i16,
}

/// An `OffsetFetch` answer for one group: its error and its partitions, with their topic.
#[derive(Debug)]
pub struct Fetched {
    pub error: i16,
    pub rows: Vec<(String, Row)>,
}

impl Fetched {
    /// Each partition of the first topic as (partition, offset, code).
    pub fn simple(&self) -> Vec<(i32, i64, i16)> {
        let rows = self.rows.iter().map(|(_, row)| row);
        rows.map(|row| (row.partition, row.offset, row.code))
            .collect()
    }
}

fn fetch_request(
    version: i16,
    group: &str,
    asked: Option<(&str, &[i32])>,
    stable: bool,
) -> OffsetFetchRequest {
    let mut request = OffsetFetchRequest::default();
    request.require_stable = Some(stable);
    if version >= 8 {
        let mut one = OffsetFetchRequestGroup::default();
        group.clone_into(&mut one.group_id);
        one.member_epoch = Some(-1);
        one.topics = asked.map(|(name, parts)| {
            let mut topic = OffsetFetchRequestTopics::default();
            name.clone_into(&mut topic.name);
            topic.partition_indexes = Some(parts.to_vec());
            vec![topic]
        });
        request.groups = Some(vec![one]);
    } else {
        request.group_id = Some(group.to_owned());
        request.topics = asked.map(|(name, parts)| {
            let mut topic = OffsetFetchRequestTopic::default();
            name.clone_into(&mut topic.name);
            topic.partition_indexes = Some(parts.to_vec());
            vec![topic]
        });
    }
    request
}

fn parse(version: i16, answer: OffsetFetchResponse) -> Fetched {
    if version >= 8 {
        let mut groups = answer.groups.unwrap_or_default();
        assert_eq!(groups.len(), 1, "{groups:?}");
        let group = groups.remove(0);
        let topics = group.topics.unwrap_or_default().into_iter();
        let rows = topics.flat_map(|topic| {
            let name = topic.name;
            let parts = topic.partitions.unwrap_or_default().into_iter();
            parts.map(move |p| {
                let row = Row {
                    partition: p.partition_index,
                    offset: p.committed_offset,
                    epoch: Some(p.committed_leader_epoch),
                    metadata: p.metadata,
                    code: p.error_code,
                };
                (name.clone(), row)
            })
        });
        return Fetched {
            error: group.error_code,
            rows: rows.collect(),
        };
    }
    let topics = answer.topics.unwrap_or_default().into_iter();
    let rows = topics.flat_map(|topic| {
        let name = topic.name;
        let parts = topic.partitions.unwrap_or_default().into_iter();
        parts.map(move |p| {
            let row = Row {
                partition: p.partition_index,
                offset: p.committed_offset,
                epoch: p.committed_leader_epoch,
                metadata: p.metadata,
                code: p.error_code,
            };
            (name.clone(), row)
        })
    });
    Fetched {
        error: answer.error_code.unwrap_or_default(),
        rows: rows.collect(),
    }
}

pub async fn fetch(
    conn: &mut Conn,
    version: i16,
    group: &str,
    asked: Option<(&str, &[i32])>,
) -> Fetched {
    fetch_stable(conn, version, group, asked, false).await
}

async fn fetch_stable(
    conn: &mut Conn,
    version: i16,
    group: &str,
    asked: Option<(&str, &[i32])>,
    stable: bool,
) -> Fetched {
    let request = fetch_request(version, group, asked, stable);
    parse(version, conn.call("app", version, request).await)
}

/// A join whose protocol subscribes to `topics`.
pub fn subscribed_join(group: &str, member_id: &str, topics: &[&str]) -> JoinGroupRequest {
    let mut request = join_request(group, member_id, SESSION_MS);
    let subscription = ConsumerProtocolSubscription {
        topics: topics.iter().map(|t| (*t).to_owned()).collect(),
        ..ConsumerProtocolSubscription::default()
    };
    let metadata = MemberMetadata::default().subscription(subscription);
    let protocol = JoinGroupRequestProtocol::default()
        .name("range".to_owned())
        .metadata(Bytes::try_from(&metadata).unwrap());
    request.protocols = Some(vec![protocol]);
    request
}

/// A member of `group` subscribed to `topics`, alone in generation 1 and synced.
pub async fn member(conn: &mut Conn, group: &str, topics: &[&str]) -> JoinGroupResponse {
    let first = conn
        .call("app", 9, subscribed_join(group, "", topics))
        .await;
    let request = subscribed_join(group, &first.member_id, topics);
    let joined = conn.call("app", 9, request).await;
    assert_eq!(joined.error_code, 0, "{joined:?}");
    let synced = sync(conn, group, &joined, &[(&joined.member_id, b"mine")]).await;
    assert_eq!(synced.error_code, 0, "{synced:?}");
    joined
}

/// A member's commit at its generation.
pub async fn member_commit(
    conn: &mut Conn,
    group: &str,
    joined: &JoinGroupResponse,
    topic: &str,
    parts: &[(i32, i64)],
) -> Vec<i16> {
    let request = commit_request(group, joined.generation_id, &joined.member_id, topic, parts);
    commit_at(conn, 9, request).await
}

/// The topic number and partition of each offset stored for the group numbered `num`.
pub fn stored(serving: &Serving, num: u64) -> Vec<(u64, u32)> {
    let found = serving.groups.keys(&keys::group_offsets(GroupNum(num)));
    let at = |key: &Vec<u8>| keys::group_offset_at(key).unwrap();
    found
        .iter()
        .map(at)
        .map(|at| (at.topic.0, at.partition))
        .collect()
}

pub fn has_group(serving: &Serving, name: &str) -> bool {
    serving.groups.value(&keys::group_name(name)).is_some()
}

/// Heartbeats the member every 10 s until `secs` after `started`.
pub async fn heartbeating(
    conn: &mut Conn,
    group: &str,
    joined: &JoinGroupResponse,
    started: Instant,
    secs: u64,
) {
    let until = started + Duration::from_secs(secs);
    while Instant::now() + Duration::from_secs(10) < until {
        sleep(Duration::from_secs(10)).await;
        heartbeat(conn, group, joined.generation_id, &joined.member_id).await;
    }
    sleep_until(until).await;
}

#[tokio::test(start_paused = true)]
async fn what_a_simple_consumer_and_a_member_commit_is_read_back_by_name_and_for_all() {
    let (serving, mut conn) = serving_with_topics(Serving::start().await).await;
    assert_eq!(
        simple_commit(&mut conn, "g", "orders", &[(0, 5), (1, 7)]).await,
        [0, 0]
    );
    for version in [1, 5, 7, 8, 9] {
        let named = fetch(&mut conn, version, "g", Some(("orders", &[0, 1, 2]))).await;
        assert_eq!(named.error, 0);
        assert_eq!(
            named.simple(),
            [(0, 5, 0), (1, 7, 0), (2, -1, 0)],
            "v{version}"
        );
        let uncommitted = &named.rows[2].1;
        assert_eq!(uncommitted.metadata.as_deref(), Some(""), "v{version}");
        if version >= 5 {
            assert_eq!(uncommitted.epoch, Some(-1), "v{version}");
        }
    }
    for version in [2, 7, 8, 9] {
        let all = fetch(&mut conn, version, "g", None).await;
        assert_eq!(all.simple(), [(0, 5, 0), (1, 7, 0)], "all at v{version}");
        assert!(all.rows.iter().all(|(topic, _)| topic == "orders"));
    }
    let joined = member(&mut conn, "m", &["orders"]).await;
    assert_eq!(
        member_commit(&mut conn, "m", &joined, "orders", &[(0, 9)]).await,
        [0]
    );
    let mut request = commit_request(
        "m",
        joined.generation_id,
        &joined.member_id,
        "orders",
        &[(2, 4)],
    );
    let topics = request.topics.as_mut().unwrap();
    let part = &mut topics[0].partitions.as_mut().unwrap()[0];
    part.committed_metadata = Some("note".to_owned());
    part.committed_leader_epoch = Some(3);
    assert_eq!(commit_at(&mut conn, 7, request).await, [0]);
    let read = fetch(&mut conn, 9, "m", Some(("orders", &[0, 2]))).await;
    assert_eq!(read.simple(), [(0, 9, 0), (2, 4, 0)]);
    assert_eq!(read.rows[1].1.metadata.as_deref(), Some("note"));
    assert_eq!(read.rows[1].1.epoch, Some(3));
    let old = fetch(&mut conn, 1, "m", Some(("orders", &[2]))).await;
    assert_eq!(old.rows[0].1.epoch, None, "version 1 has no leader epoch");
    let unknown = fetch(&mut conn, 9, "nosuch", Some(("orders", &[0]))).await;
    assert_eq!((unknown.error, unknown.simple()), (0, vec![(0, -1, 0)]));
    let unknown_topic = fetch(&mut conn, 9, "g", Some(("nosuch", &[0]))).await;
    assert_eq!(unknown_topic.simple(), [(0, -1, 0)], "no topic is checked");
    assert!(
        fetch(&mut conn, 9, "nosuch", None)
            .await
            .simple()
            .is_empty()
    );
    assert!(!has_group(&serving, "nosuch"), "a read creates nothing");
}

#[tokio::test(start_paused = true)]
async fn the_member_and_generation_of_a_commit_are_checked_and_each_partition_answers_on_its_own() {
    let (serving, mut conn) = serving_with_topics(Serving::start().await).await;
    let joined = member(&mut conn, "g", &["orders"]).await;
    let (generation, id) = (joined.generation_id, joined.member_id.as_str());
    let rows = [
        ("the member", generation, id, ErrorCode::None),
        (
            "an unknown member",
            generation,
            "nosuch",
            ErrorCode::UnknownMemberId,
        ),
        (
            "a generation ahead",
            generation + 1,
            id,
            ErrorCode::IllegalGeneration,
        ),
        (
            "an old generation",
            generation - 1,
            id,
            ErrorCode::IllegalGeneration,
        ),
        (
            "no generation and no member",
            -1,
            "",
            ErrorCode::UnknownMemberId,
        ),
        (
            "a member and no generation",
            -1,
            id,
            ErrorCode::IllegalGeneration,
        ),
    ];
    for (name, generation, member, expected) in rows {
        let request = commit_request("g", generation, member, "orders", &[(0, 1)]);
        let answer = commit_at(&mut conn, 9, request).await;
        assert_eq!(answer, [code(expected)], "{name}");
    }
    let nowhere = commit_request("nowhere", 3, "x", "orders", &[(0, 1)]);
    let answer = commit_at(&mut conn, 9, nowhere).await;
    assert_eq!(
        answer,
        [code(ErrorCode::IllegalGeneration)],
        "a group that does not exist"
    );
    let mixed = commit_request("g", generation, id, "orders", &[(0, 2), (9, 2), (1, 2)]);
    let answer = commit_at(&mut conn, 9, mixed).await;
    let unknown = code(ErrorCode::UnknownTopicOrPartition);
    assert_eq!(answer, [0, unknown, 0]);
    let no_topic = commit_request("fresh", -1, "", "nosuch", &[(0, 2)]);
    assert_eq!(commit_at(&mut conn, 9, no_topic).await, [unknown]);
    assert!(
        !has_group(&serving, "fresh"),
        "no partition was left, so no group was asked"
    );
    let mut long = commit_request("g", generation, id, "orders", &[(0, 3), (1, 3)]);
    let topics = long.topics.as_mut().unwrap();
    let parts = topics[0].partitions.as_mut().unwrap();
    parts[0].committed_metadata = Some("x".repeat(4_097));
    let answer = commit_at(&mut conn, 9, long).await;
    assert_eq!(answer, [code(ErrorCode::OffsetMetadataTooLarge), 0]);
    let read = fetch(&mut conn, 9, "g", Some(("orders", &[0, 1]))).await;
    assert_eq!(read.simple(), [(0, 2, 0), (1, 3, 0)]);
    let empty_id = simple_commit(&mut conn, "", "orders", &[(0, 6)]).await;
    assert_eq!(empty_id, [0], "the empty group id is allowed");
    assert_eq!(
        fetch(&mut conn, 9, "", Some(("orders", &[0])))
            .await
            .simple(),
        [(0, 6, 0)]
    );
    let long_id = "g".repeat(1_001);
    let answer = simple_commit(&mut conn, &long_id, "orders", &[(0, 1)]).await;
    assert_eq!(answer, [code(ErrorCode::InvalidGroupId)]);
    let fetched = fetch(&mut conn, 9, &long_id, None).await;
    assert_eq!(fetched.error, code(ErrorCode::InvalidGroupId));
    let fetched = fetch(&mut conn, 5, &long_id, None).await;
    assert_eq!(fetched.error, code(ErrorCode::InvalidGroupId));
}

#[tokio::test(start_paused = true)]
async fn the_time_of_a_commit_and_its_own_expiry_are_stored_as_the_version_gives_them() {
    let (serving, mut conn) = serving_with_topics(Serving::start().await).await;
    let key = |partition| {
        keys::group_offset(
            GroupNum(1),
            TopicPartition {
                topic: TopicNum(1),
                partition,
            },
        )
    };
    let value = |partition| {
        let bytes = serving.groups.value(&key(partition)).unwrap();
        OffsetValue::decode(bytes.as_slice()).unwrap().into_offset()
    };
    let mut at_v1 = commit_request("g", -1, "", "orders", &[(0, 1)]);
    let topics = at_v1.topics.as_mut().unwrap();
    topics[0].partitions.as_mut().unwrap()[0].commit_timestamp = Some(12_345);
    assert_eq!(commit_at(&mut conn, 1, at_v1).await, [0]);
    assert_eq!((value(0).commit_ms, value(0).expire_ms), (12_345, None));
    let mut at_v2 = commit_request("g", -1, "", "orders", &[(1, 1)]);
    at_v2.retention_time_ms = Some(60_000);
    assert_eq!(commit_at(&mut conn, 2, at_v2).await, [0]);
    let second = value(1);
    assert_eq!(second.expire_ms, Some(second.commit_ms + 60_000));
    let mut forever = commit_request("g", -1, "", "orders", &[(2, 1)]);
    forever.retention_time_ms = Some(-1);
    assert_eq!(commit_at(&mut conn, 3, forever).await, [0]);
    assert_eq!(value(2).expire_ms, None);
}

#[tokio::test(start_paused = true)]
async fn a_commit_while_the_group_waits_for_its_assignments_is_told_to_rejoin() {
    let (serving, mut first) = serving_with_topics(Serving::start().await).await;
    let one = member(&mut first, "g", &["orders"]).await;
    let mut second = serving.connect().await;
    let joining = tokio::spawn(async move {
        let joined = enter(&mut second, "g", SESSION_MS).await;
        (second, joined)
    });
    sleep(Duration::from_secs(1)).await;
    let request = commit_request("g", 1, &one.member_id, "orders", &[(0, 3)]);
    assert_eq!(
        commit_at(&mut first, 9, request).await,
        [0],
        "while members rejoin"
    );
    let again = first
        .call("app", 9, subscribed_join("g", &one.member_id, &["orders"]))
        .await;
    let (mut second, two) = joining.await.unwrap();
    assert_eq!((again.generation_id, two.generation_id), (2, 2));
    let request = commit_request("g", 2, &one.member_id, "orders", &[(0, 4)]);
    let answer = commit_at(&mut first, 9, request).await;
    assert_eq!(answer, [code(ErrorCode::RebalanceInProgress)]);
    let old = commit_request("g", 1, &one.member_id, "orders", &[(0, 4)]);
    let answer = commit_at(&mut first, 9, old).await;
    assert_eq!(answer, [code(ErrorCode::IllegalGeneration)]);
    let ids = [one.member_id.as_str(), two.member_id.as_str()];
    let assignments = [(ids[0], &b"one"[..]), (ids[1], &b"two"[..])];
    let (leader, follower) = if again.leader == one.member_id {
        ((&mut first, &again), (&mut second, &two))
    } else {
        ((&mut second, &two), (&mut first, &again))
    };
    let (a, b) = tokio::join!(
        sync(leader.0, "g", leader.1, &assignments),
        sync(follower.0, "g", follower.1, &assignments),
    );
    assert_eq!((a.error_code, b.error_code), (0, 0));
    let request = commit_request("g", 2, &one.member_id, "orders", &[(0, 5)]);
    assert_eq!(commit_at(&mut first, 9, request).await, [0]);
    let read = fetch(&mut first, 9, "g", Some(("orders", &[0]))).await;
    assert_eq!(
        read.simple(),
        [(0, 5, 0)],
        "the refused commit left the offset"
    );
}

#[tokio::test(start_paused = true)]
async fn commits_that_wait_behind_a_slow_write_go_out_as_one_transaction() {
    let (serving, mut conn) = serving_with_topics(Serving::start().await).await;
    assert_eq!(
        simple_commit(&mut conn, "g", "orders", &[(0, 1)]).await,
        [0]
    );
    serving.groups.slow_commits(Duration::from_secs(2));
    let sent = serving.groups.submits().len();
    let commits: [&'static [(i32, i64)]; 3] = [&[(0, 10)], &[(1, 20)], &[(1, 21), (2, 30)]];
    let mut tasks = Vec::new();
    for (index, parts) in commits.into_iter().enumerate() {
        let mut other = serving.connect().await;
        tasks.push(tokio::spawn(async move {
            sleep(Duration::from_millis(100 * index as u64)).await;
            simple_commit(&mut other, "g", "orders", parts).await
        }));
    }
    for task in tasks {
        let answered = task.await.unwrap();
        assert!(answered.iter().all(|&c| c == 0), "{answered:?}");
    }
    let submits = serving.groups.submits().split_off(sent);
    let sizes: Vec<_> = submits.iter().map(Vec::len).collect();
    assert_eq!(
        sizes,
        [2, 3],
        "the first alone, the other two together: {sizes:?}"
    );
    serving.groups.slow_commits(Duration::ZERO);
    let read = fetch(&mut conn, 9, "g", None).await;
    assert_eq!(
        read.simple(),
        [(0, 10, 0), (1, 21, 0), (2, 30, 0)],
        "of one partition the later wins"
    );
}

#[tokio::test(start_paused = true)]
async fn stable_offsets_only_leave_out_the_partitions_whose_commit_is_on_its_way() {
    let (serving, mut conn) = serving_with_topics(Serving::start().await).await;
    assert_eq!(
        simple_commit(&mut conn, "g", "orders", &[(0, 1)]).await,
        [0]
    );
    serving.groups.slow_commits(Duration::from_secs(2));
    let mut committer = serving.connect().await;
    let committing =
        tokio::spawn(async move { simple_commit(&mut committer, "g", "orders", &[(0, 5)]).await });
    sleep(Duration::from_millis(100)).await;
    let unstable = code(ErrorCode::UnstableOffsetCommit);
    for version in [7, 9] {
        let asked = Some(("orders", &[0, 1][..]));
        let stable = fetch_stable(&mut conn, version, "g", asked, true).await;
        assert_eq!(
            stable.simple(),
            [(0, -1, unstable), (1, -1, 0)],
            "v{version}"
        );
        let all = fetch_stable(&mut conn, version, "g", None, true).await;
        assert_eq!(all.simple(), [(0, -1, unstable)], "v{version}");
    }
    let loose = fetch(&mut conn, 9, "g", Some(("orders", &[0]))).await;
    assert_eq!(
        loose.simple(),
        [(0, 1, 0)],
        "without the flag the old offset is read"
    );
    assert_eq!(committing.await.unwrap(), [0]);
    serving.groups.slow_commits(Duration::ZERO);
    let stable = fetch_stable(&mut conn, 9, "g", Some(("orders", &[0])), true).await;
    assert_eq!(stable.simple(), [(0, 5, 0)]);
}

#[tokio::test(start_paused = true)]
async fn version_0_of_commit_and_fetch_is_answered_unsupported_version_for_every_partition() {
    let (_serving, mut conn) = serving_with_topics(Serving::start().await).await;
    let unsupported = code(ErrorCode::UnsupportedVersion);
    let request = commit_request("g", -1, "", "orders", &[(0, 1), (9, 1)]);
    assert_eq!(
        commit_at(&mut conn, 0, request).await,
        [unsupported, unsupported]
    );
    let fetched = fetch(&mut conn, 0, "g", Some(("orders", &[0, 1]))).await;
    assert_eq!(
        fetched.simple(),
        [(0, -1, unsupported), (1, -1, unsupported)]
    );
    assert_eq!(fetched.rows[0].1.metadata.as_deref(), Some(""));
    let (_, answer) = conn.api_versions(4, 5).await;
    let ranges: Vec<_> = answer
        .api_keys
        .unwrap()
        .iter()
        .map(|k| (k.api_key, k.min_version))
        .collect();
    for key in [8, 9] {
        assert!(
            ranges.contains(&(key, 0)),
            "key {key} is advertised from version 0"
        );
    }
    assert_eq!(
        simple_commit(&mut conn, "g", "orders", &[(0, 1)]).await,
        [0]
    );
}

fn delete_request(group: &str, topic: &str, partitions: &[i32]) -> OffsetDeleteRequest {
    let mut asked = OffsetDeleteRequestTopic::default();
    topic.clone_into(&mut asked.name);
    asked.partitions = Some(
        partitions
            .iter()
            .map(|&p| {
                let mut part = OffsetDeleteRequestPartition::default();
                part.partition_index = p;
                part
            })
            .collect(),
    );
    let mut request = OffsetDeleteRequest::default();
    group.clone_into(&mut request.group_id);
    request.topics = Some(vec![asked]);
    request
}

/// The group's error and the code of each partition.
fn deleted(answer: OffsetDeleteResponse) -> (i16, Vec<i16>) {
    let topics = answer.topics.unwrap_or_default().into_iter();
    let partitions = topics.flat_map(|topic| topic.partitions.unwrap_or_default());
    (
        answer.error_code,
        partitions.map(|partition| partition.error_code).collect(),
    )
}

#[tokio::test(start_paused = true)]
async fn offsets_of_a_topic_the_members_do_not_subscribe_to_are_deleted_and_the_others_are_kept() {
    let (_serving, mut conn) = serving_with_topics(Serving::start().await).await;
    let joined = member(&mut conn, "g", &["orders"]).await;
    for topic in ["orders", "other"] {
        assert_eq!(
            member_commit(&mut conn, "g", &joined, topic, &[(0, 3)]).await,
            [0]
        );
    }
    let subscribed = conn
        .call("app", 0, delete_request("g", "orders", &[0]))
        .await;
    assert_eq!(
        deleted(subscribed),
        (0, vec![code(ErrorCode::GroupSubscribedToTopic)])
    );
    let free = conn
        .call("app", 0, delete_request("g", "other", &[0]))
        .await;
    assert_eq!(deleted(free), (0, vec![0]));
    let kept = fetch(&mut conn, 9, "g", Some(("orders", &[0]))).await;
    assert_eq!(kept.simple(), [(0, 3, 0)]);
    let gone = fetch(&mut conn, 9, "g", Some(("other", &[0]))).await;
    assert_eq!(gone.simple(), [(0, -1, 0)]);
    let unknown = conn
        .call("app", 0, delete_request("g", "orders", &[0, 7]))
        .await;
    let unknown_code = code(ErrorCode::UnknownTopicOrPartition);
    let (error, parts) = deleted(unknown);
    assert_eq!(error, 0);
    assert_eq!(
        parts,
        [code(ErrorCode::GroupSubscribedToTopic), unknown_code]
    );
    let left = leave(&mut conn, "g", &joined.member_id).await;
    assert_eq!(left.error_code, 0);
    let empty = conn
        .call("app", 0, delete_request("g", "orders", &[0]))
        .await;
    assert_eq!(
        deleted(empty),
        (0, vec![0]),
        "an empty group loses what is named"
    );
    let read = fetch(&mut conn, 9, "g", Some(("orders", &[0]))).await;
    assert_eq!(read.simple(), [(0, -1, 0)]);
    let nobody = conn
        .call("app", 0, delete_request("nobody", "orders", &[0]))
        .await;
    assert_eq!(deleted(nobody).0, code(ErrorCode::GroupIdNotFound));
    let blank = conn
        .call("app", 0, delete_request("", "orders", &[0]))
        .await;
    assert_eq!(deleted(blank).0, code(ErrorCode::InvalidGroupId));
    let nothing = conn
        .call("app", 0, delete_request("nobody", "nosuch", &[0]))
        .await;
    assert_eq!(
        deleted(nothing),
        (0, vec![unknown_code]),
        "no partition is left to ask the group"
    );
}

async fn delete_groups(conn: &mut Conn, version: i16, names: &[&str]) -> Vec<(String, i16)> {
    let names = names.iter().map(|name| (*name).to_owned()).collect();
    let request = DeleteGroupsRequest::default().groups_names(Some(names));
    let answer = conn.call("app", version, request).await;
    let results = answer.results.unwrap_or_default().into_iter();
    results
        .map(
            |DeletableGroupResult {
                 group_id,
                 error_code,
                 ..
             }| (group_id, error_code),
        )
        .collect()
}

#[tokio::test(start_paused = true)]
async fn deleting_a_group_needs_it_to_be_empty_and_gives_its_name_a_new_number() {
    let (serving, mut conn) = serving_with_topics(Serving::start().await).await;
    let joined = member(&mut conn, "g", &["orders"]).await;
    assert_eq!(
        member_commit(&mut conn, "g", &joined, "orders", &[(0, 3)]).await,
        [0]
    );
    let non_empty = code(ErrorCode::NonEmptyGroup);
    for version in [0, 2] {
        let answer = delete_groups(&mut conn, version, &["g"]).await;
        assert_eq!(answer, [("g".to_owned(), non_empty)], "v{version}");
    }
    assert_eq!(describe(&mut conn, "g").await.group_state, "Stable");
    let answer = delete_groups(&mut conn, 2, &["g", "h", "g", ""]).await;
    let not_found = code(ErrorCode::GroupIdNotFound);
    let expected = [
        ("g".to_owned(), non_empty),
        ("h".to_owned(), not_found),
        (String::new(), not_found),
    ];
    assert_eq!(
        answer, expected,
        "a repeated id is answered once; the empty id is allowed"
    );
    let long = "g".repeat(1_001);
    let answer = delete_groups(&mut conn, 1, &[&long]).await;
    assert_eq!(answer[0].1, code(ErrorCode::InvalidGroupId));
    assert_eq!(leave(&mut conn, "g", &joined.member_id).await.error_code, 0);
    let answer = delete_groups(&mut conn, 2, &["g"]).await;
    assert_eq!(answer, [("g".to_owned(), 0)]);
    assert_eq!(describe(&mut conn, "g").await.group_state, "Dead");
    assert!(!has_group(&serving, "g"));
    let read = fetch(&mut conn, 9, "g", Some(("orders", &[0]))).await;
    assert_eq!(
        read.simple(),
        [(0, -1, 0)],
        "the offsets went with the group"
    );
    assert_eq!(
        simple_commit(&mut conn, "g", "orders", &[(0, 8)]).await,
        [0]
    );
    assert_eq!(
        serving.groups.value(&keys::group_name("g")),
        Some(b"2".to_vec())
    );
    let again = delete_groups(&mut conn, 2, &["g"]).await;
    assert_eq!(
        again,
        [("g".to_owned(), 0)],
        "a group made by a commit is Empty"
    );
}

#[tokio::test(start_paused = true)]
async fn the_keys_of_a_deleted_group_are_cleared_by_the_next_pass() {
    let (serving, mut conn) = serving_with_topics(Serving::start().await).await;
    let joined = member(&mut conn, "g", &["orders"]).await;
    assert_eq!(
        member_commit(&mut conn, "g", &joined, "orders", &[(0, 3), (1, 4)]).await,
        [0, 0]
    );
    assert_eq!(leave(&mut conn, "g", &joined.member_id).await.error_code, 0);
    assert_eq!(
        delete_groups(&mut conn, 2, &["g"]).await,
        [("g".to_owned(), 0)]
    );
    assert_eq!(
        stored(&serving, 1).len(),
        2,
        "the offsets wait for the pass"
    );
    assert_eq!(serving.groups.keys(b"gd/").len(), 1);
    sleep(Duration::from_secs(630)).await;
    assert!(stored(&serving, 1).is_empty());
    assert_eq!(serving.groups.keys(b"gm/"), Vec::<Vec<u8>>::new());
    assert_eq!(serving.groups.keys(b"gd/"), Vec::<Vec<u8>>::new());
}

async fn list(
    conn: &mut Conn,
    version: i16,
    states: &[&str],
    types: &[&str],
) -> ListGroupsResponse {
    let mut request = ListGroupsRequest::default();
    let owned = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect();
    request.states_filter = Some(owned(states));
    request.types_filter = Some(owned(types));
    conn.call("app", version, request).await
}

/// (group, protocol type, state, type) of each group listed, sorted.
fn listed(answer: &ListGroupsResponse) -> Vec<(String, String, Option<String>, Option<String>)> {
    let groups = answer.groups.clone().unwrap_or_default().into_iter();
    let mut found: Vec<_> = groups
        .map(|g| (g.group_id, g.protocol_type, g.group_state, g.group_type))
        .collect();
    found.sort();
    found
}

/// A group name that brokers 0 and 1 together make `node` the owner of.
fn owned_name(node: i32, prefix: &str) -> String {
    let live = LiveBrokers::at(vec![broker(0, None), broker(1, None)], EPOCH_MS);
    (0..1_000)
        .map(|i| format!("{prefix}-{i}"))
        .find(|name| live.group_owner(name).unwrap().node_id.0 == node)
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn each_broker_lists_the_groups_it_owns_with_their_state_and_filters_them() {
    let first = Serving::start().await;
    let second = first.beside(1).await;
    sleep(Duration::from_secs(3)).await;
    let (stable, emptied) = (owned_name(0, "stable"), owned_name(0, "emptied"));
    let (simple, theirs) = (owned_name(0, "simple"), owned_name(1, "theirs"));
    let (mut a, mut b) = (first.connect().await, second.connect().await);
    create_ok(&mut a, &["orders"], 3).await;
    member(&mut a, &stable, &["orders"]).await;
    let left = member(&mut a, &emptied, &["orders"]).await;
    assert_eq!(leave(&mut a, &emptied, &left.member_id).await.error_code, 0);
    assert_eq!(
        simple_commit(&mut a, &simple, "orders", &[(0, 1)]).await,
        [0]
    );
    member(&mut b, &theirs, &["orders"]).await;
    let all = listed(&list(&mut a, 5, &[], &[]).await);
    let names: Vec<_> = all.iter().map(|g| g.0.as_str()).collect();
    let mut mine = [stable.as_str(), emptied.as_str(), simple.as_str()];
    mine.sort_unstable();
    assert_eq!(names, mine, "a broker lists the groups it owns");
    let entry = |name: &str| all.iter().find(|g| g.0 == name).unwrap().clone();
    let classic = Some("classic".to_owned());
    let state = |state: &str| Some(state.to_owned());
    let consumer = "consumer".to_owned();
    assert_eq!(
        entry(&stable),
        (
            stable.clone(),
            consumer.clone(),
            state("Stable"),
            classic.clone()
        )
    );
    assert_eq!(
        entry(&emptied),
        (emptied.clone(), consumer, state("Empty"), classic.clone())
    );
    assert_eq!(
        entry(&simple),
        (simple.clone(), String::new(), state("Empty"), classic)
    );
    let others = listed(&list(&mut b, 5, &[], &[]).await);
    assert_eq!(
        others.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(),
        [theirs.as_str()]
    );
    let only_stable = listed(&list(&mut a, 4, &["stable"], &[]).await);
    assert_eq!(
        only_stable.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(),
        [stable.as_str()]
    );
    let blank = listed(&list(&mut a, 5, &["EMPTY"], &[]).await);
    assert_eq!(blank.len(), 2, "{blank:?}");
    assert!(blank.iter().all(|g| g.2.as_deref() == Some("Empty")));
    let typed = listed(&list(&mut a, 5, &[], &["Classic"]).await);
    assert_eq!(typed.len(), 3, "the type filter is case-insensitive");
    assert!(listed(&list(&mut a, 5, &[], &["consumer"]).await).is_empty());
    let old = listed(&list(&mut a, 3, &["Empty"], &["share"]).await);
    assert_eq!(old.len(), 3, "versions below 4 and 5 have no such filters");
    assert_eq!((old[0].2.clone(), old[0].3.clone()), (None, None));
    let v0 = list(&mut a, 0, &[], &[]).await;
    assert_eq!(v0.error_code, 0);
    assert_eq!(listed(&v0).len(), 3);
}
