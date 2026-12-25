//! `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup` and `DescribeGroups` through a connection: a
//! member's life in a group, a rebalance, a session that ends, an owner that is not the broker asked
//! or that changes, a group that is loaded or written slowly, requests that arrive together, and
//! the fields of each version.

pub mod offsets;
pub mod retention;
use crate::common::{Conn, EPOCH_MS, Serving, Step, broker};
use crate::groups::offsets::{commit_at, commit_request, serving_with_topics, subscribed_join};
use bytes::Bytes;
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::group::GroupRecord;
use mds_kafka_broker_core::ids::{GroupNum, MemberId};
use mds_kafka_broker_storage::keys;
use mds_kafka_broker_storage::values::{GroupFenceValue, GroupValue};
use mds_kafka_protocol::describe_groups_response::DescribedGroup;
use mds_kafka_protocol::join_group_request::JoinGroupRequestProtocol;
use mds_kafka_protocol::leave_group_request::MemberIdentity;
use mds_kafka_protocol::sync_group_request::SyncGroupRequestAssignment;
use mds_kafka_protocol::{
    DescribeGroupsRequest, ErrorCode, HeartbeatRequest, JoinGroupRequest, JoinGroupResponse,
    LeaveGroupRequest, LeaveGroupResponse, SyncGroupRequest, SyncGroupResponse,
};
use prost::Message as _;
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// The session and rebalance timeouts of a member that does not say otherwise.
pub const SESSION_MS: i32 = 30_000;

pub fn code(error: ErrorCode) -> i16 {
    error.into()
}

pub fn join_request(group: &str, member_id: &str, session_ms: i32) -> JoinGroupRequest {
    let mut request = JoinGroupRequest::default();
    group.clone_into(&mut request.group_id);
    request.session_timeout_ms = session_ms;
    request.rebalance_timeout_ms = Some(30_000);
    member_id.clone_into(&mut request.member_id);
    "consumer".clone_into(&mut request.protocol_type);
    let protocol = JoinGroupRequestProtocol::default()
        .name("range".to_owned())
        .metadata(Bytes::from_static(b"subscription"));
    request.protocols = Some(vec![protocol]);
    request
}

fn sync_request(
    group: &str,
    generation: i32,
    member_id: &str,
    assignments: &[(&str, &'static [u8])],
) -> SyncGroupRequest {
    let mut request = SyncGroupRequest::default();
    group.clone_into(&mut request.group_id);
    request.generation_id = generation;
    member_id.clone_into(&mut request.member_id);
    request.protocol_type = Some("consumer".to_owned());
    request.protocol_name = Some("range".to_owned());
    let assignments = assignments.iter().map(|&(member, bytes)| {
        SyncGroupRequestAssignment::default()
            .member_id(member.to_owned())
            .assignment(Bytes::from_static(bytes))
    });
    request.assignments = Some(assignments.collect());
    request
}

fn heartbeat_request(group: &str, generation: i32, member_id: &str) -> HeartbeatRequest {
    let mut request = HeartbeatRequest::default();
    group.clone_into(&mut request.group_id);
    request.generation_id = generation;
    member_id.clone_into(&mut request.member_id);
    request
}

fn leave_request(group: &str, member_ids: &[&str]) -> LeaveGroupRequest {
    let mut request = LeaveGroupRequest::default();
    group.clone_into(&mut request.group_id);
    let members = member_ids
        .iter()
        .map(|id| MemberIdentity::default().member_id((*id).to_owned()));
    request.members = Some(members.collect());
    request
}

/// A member's first join at version 9, which is answered with its id, and its second with it:
/// the answer of the second, once the group's join phase has ended.
pub async fn enter(conn: &mut Conn, group: &str, session_ms: i32) -> JoinGroupResponse {
    let first = conn
        .call("app", 9, join_request(group, "", session_ms))
        .await;
    assert_eq!(
        first.error_code,
        code(ErrorCode::MemberIdRequired),
        "{first:?}"
    );
    let request = join_request(group, &first.member_id, session_ms);
    conn.call("app", 9, request).await
}

pub async fn heartbeat(conn: &mut Conn, group: &str, generation: i32, member_id: &str) -> i16 {
    let request = heartbeat_request(group, generation, member_id);
    conn.call("app", 4, request).await.error_code
}

pub async fn sync(
    conn: &mut Conn,
    group: &str,
    joined: &JoinGroupResponse,
    assignments: &[(&str, &'static [u8])],
) -> SyncGroupResponse {
    let request = sync_request(group, joined.generation_id, &joined.member_id, assignments);
    conn.call("app", 5, request).await
}

pub async fn leave(conn: &mut Conn, group: &str, member_id: &str) -> LeaveGroupResponse {
    conn.call("app", 5, leave_request(group, &[member_id]))
        .await
}

/// The groups `names` as `DescribeGroups` at `version` shows them, with the authorized operations.
async fn describe_all(conn: &mut Conn, version: i16, names: &[&str]) -> Vec<DescribedGroup> {
    let names = names.iter().map(|name| (*name).to_owned()).collect();
    let mut request = DescribeGroupsRequest::default().groups(Some(names));
    request.include_authorized_operations = Some(true);
    let answer = conn.call("app", version, request).await;
    answer.groups.unwrap_or_default()
}

pub async fn describe(conn: &mut Conn, group: &str) -> DescribedGroup {
    let mut described = describe_all(conn, 5, &[group]).await;
    assert_eq!(described.len(), 1, "{described:?}");
    described.remove(0)
}

/// A group's state and the ids of its members, as `DescribeGroups` shows them.
async fn state_of(conn: &mut Conn, group: &str) -> (String, Vec<String>) {
    let described = describe(conn, group).await;
    assert_eq!(described.error_code, 0, "{described:?}");
    let members = described.members.unwrap_or_default().into_iter();
    (
        described.group_state,
        members.map(|m| m.member_id).collect(),
    )
}

/// The record of the group numbered `num`, as stored.
fn record(serving: &Serving, num: u64) -> GroupRecord {
    let value = serving.groups.value(&keys::group(GroupNum(num)));
    GroupValue::decode(value.expect("the group's record").as_slice())
        .unwrap()
        .into_record()
}

/// The generation and member of each member key of the group numbered `num`.
fn member_keys(serving: &Serving, num: u64) -> Vec<(i32, MemberId)> {
    let found = serving.groups.keys(&keys::group_members(GroupNum(num)));
    found
        .iter()
        .map(|key| keys::group_member_at(key).unwrap())
        .collect()
}

/// The node that holds the fence of the group numbered `num`.
fn fence_node(serving: &Serving, num: u64) -> i32 {
    let value = serving.groups.value(&keys::group_fence(GroupNum(num)));
    GroupFenceValue::decode(value.unwrap().as_slice())
        .unwrap()
        .node_id
}

/// A group name that brokers 0 and 1 together make `node` the owner of.
pub fn owned_by(node: i32) -> String {
    let live = LiveBrokers::at(vec![broker(0, None), broker(1, None)], EPOCH_MS);
    (0..1_000)
        .map(|i| format!("group-{i}"))
        .find(|name| live.group_owner(name).unwrap().node_id.0 == node)
        .unwrap()
}

/// A group of one member, synced and stable on broker 0, with broker 1 beside it. Returns after
/// broker 0 has stopped and broker 1 has seen that.
pub async fn failed_over() -> (Serving, String, JoinGroupResponse) {
    let first = Serving::start().await;
    let second = first.beside(1).await;
    sleep(Duration::from_secs(3)).await;
    let group = owned_by(0);
    let mut conn = first.connect().await;
    let joined = enter(&mut conn, &group, SESSION_MS).await;
    let synced = sync(&mut conn, &group, &joined, &[(&joined.member_id, b"mine")]).await;
    assert_eq!(synced.error_code, 0, "{synced:?}");
    first.stop().await;
    sleep(Duration::from_secs(3)).await;
    (second, group, joined)
}

#[tokio::test(start_paused = true)]
async fn one_consumer_joins_syncs_heartbeats_and_leaves() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let first = conn.call("app", 9, join_request("g", "", SESSION_MS)).await;
    assert_eq!(first.error_code, code(ErrorCode::MemberIdRequired));
    assert_eq!((first.generation_id, first.leader.as_str()), (-1, ""));
    let started = Instant::now();
    let request = join_request("g", &first.member_id, SESSION_MS);
    let joined = conn.call("app", 9, request).await;
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_secs(3) && waited < Duration::from_secs(4),
        "the join waited for the first wait of {waited:?}"
    );
    assert_eq!(joined.error_code, 0, "{joined:?}");
    assert_eq!(joined.generation_id, 1);
    assert_eq!(joined.leader, first.member_id);
    assert_eq!(joined.member_id, first.member_id);
    assert_eq!(joined.members.as_ref().map(Vec::len), Some(1));
    let id = joined.member_id.clone();
    let synced = sync(&mut conn, "g", &joined, &[(&id, b"mine")]).await;
    assert_eq!(
        (synced.error_code, synced.assignment),
        (0, Bytes::from("mine"))
    );
    assert_eq!(heartbeat(&mut conn, "g", 1, &id).await, 0);
    assert_eq!(member_keys(&serving, 1), [(1, MemberId(id.clone()))]);
    let left = leave(&mut conn, "g", &id).await;
    assert_eq!(left.error_code, 0);
    let results: Vec<_> = left
        .members
        .iter()
        .flatten()
        .map(|m| m.error_code)
        .collect();
    assert_eq!(results, [0]);
    sleep(Duration::from_secs(1)).await;
    let stored = record(&serving, 1);
    assert!(!stored.stable, "the group is Empty: {stored:?}");
    assert_eq!(member_keys(&serving, 1), []);
}

#[tokio::test(start_paused = true)]
async fn a_second_member_makes_a_new_generation_and_the_old_one_is_gone_from_the_table() {
    let serving = Serving::start().await;
    let mut first = serving.connect().await;
    let one = enter(&mut first, "g", SESSION_MS).await;
    let synced = sync(&mut first, "g", &one, &[(&one.member_id, b"alone")]).await;
    assert_eq!(synced.error_code, 0);
    assert_eq!(member_keys(&serving, 1).len(), 1);
    let mut second = serving.connect().await;
    let joining = tokio::spawn(async move {
        let joined = enter(&mut second, "g", SESSION_MS).await;
        (second, joined)
    });
    sleep(Duration::from_secs(1)).await;
    assert_eq!(
        heartbeat(&mut first, "g", 1, &one.member_id).await,
        code(ErrorCode::RebalanceInProgress)
    );
    let request = join_request("g", &one.member_id, SESSION_MS);
    let again = first.call("app", 9, request).await;
    let (mut second, two) = joining.await.unwrap();
    assert_eq!(
        (again.error_code, two.error_code),
        (0, 0),
        "{again:?} {two:?}"
    );
    assert_eq!((again.generation_id, two.generation_id), (2, 2));
    assert_eq!(again.leader, two.leader);
    let ids = [one.member_id.as_str(), two.member_id.as_str()];
    let assignments = [(ids[0], &b"one"[..]), (ids[1], &b"two"[..])];
    let (leader, follower) = if again.leader == one.member_id {
        (&mut first, &mut second)
    } else {
        (&mut second, &mut first)
    };
    let (leading, following) = if again.leader == one.member_id {
        (&again, &two)
    } else {
        (&two, &again)
    };
    let (lead, follow) = tokio::join!(
        sync(leader, "g", leading, &assignments),
        sync(follower, "g", following, &assignments),
    );
    assert_eq!((lead.error_code, follow.error_code), (0, 0));
    let expected = |id: &str| Bytes::from(if id == ids[0] { "one" } else { "two" });
    assert_eq!(lead.assignment, expected(&leading.member_id));
    assert_eq!(follow.assignment, expected(&following.member_id));
    let stored = record(&serving, 1);
    assert_eq!((stored.stable, stored.generation), (true, 2));
    let keys: Vec<i32> = member_keys(&serving, 1).iter().map(|(g, _)| *g).collect();
    assert_eq!(keys, [2, 2], "no key of generation 1 is left");
}

#[tokio::test(start_paused = true)]
async fn a_member_that_stops_heartbeating_is_removed_after_its_session_and_the_others_rebalance() {
    let serving = Serving::start().await;
    let (mut first, mut second) = (serving.connect().await, serving.connect().await);
    let (one, two) = tokio::join!(
        enter(&mut first, "g", 6_000),
        enter(&mut second, "g", 6_000)
    );
    assert_eq!((one.error_code, two.error_code), (0, 0));
    let ids = [one.member_id.as_str(), two.member_id.as_str()];
    let assignments = [(ids[0], &b"one"[..]), (ids[1], &b"two"[..])];
    let (leader, follower) = if one.leader == one.member_id {
        ((&mut first, &one), (&mut second, &two))
    } else {
        ((&mut second, &two), (&mut first, &one))
    };
    let (from_leader, from_follower) = tokio::join!(
        sync(leader.0, "g", leader.1, &assignments),
        sync(follower.0, "g", follower.1, &assignments),
    );
    assert_eq!((from_leader.error_code, from_follower.error_code), (0, 0));
    // The follower says nothing from now on; the leader keeps its session.
    let (conn, joined) = leader;
    let mut codes = Vec::new();
    for _ in 0..8 {
        sleep(Duration::from_secs(2)).await;
        let answer = heartbeat(conn, "g", joined.generation_id, &joined.member_id).await;
        codes.push(answer);
        if answer != 0 {
            break;
        }
    }
    let rebalancing = code(ErrorCode::RebalanceInProgress);
    assert_eq!(codes.last(), Some(&rebalancing), "{codes:?}");
    assert!(codes.len() >= 2, "not before the session ended: {codes:?}");
    let request = join_request("g", &joined.member_id, 6_000);
    let alone = conn.call("app", 9, request).await;
    assert_eq!((alone.error_code, alone.generation_id), (0, 2), "{alone:?}");
    assert_eq!(alone.members.as_ref().map(Vec::len), Some(1));
    let id = alone.member_id.clone();
    let synced = sync(conn, "g", &alone, &[(&id, b"all")]).await;
    assert_eq!(synced.error_code, 0);
    let stored = record(&serving, 1);
    assert_eq!((stored.stable, stored.generation), (true, 2));
    assert_eq!(member_keys(&serving, 1), [(2, MemberId(id))]);
    let _ = follower;
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_is_not_the_owner_answers_not_coordinator_to_each_request() {
    let first = Serving::start().await;
    let _second = first.beside(1).await;
    sleep(Duration::from_secs(3)).await;
    let group = owned_by(1);
    let mut conn = first.connect().await;
    let not_coordinator = code(ErrorCode::NotCoordinator);
    let joined = conn
        .call("app", 9, join_request(&group, "", SESSION_MS))
        .await;
    assert_eq!(joined.error_code, not_coordinator);
    assert_eq!(heartbeat(&mut conn, &group, 1, "m").await, not_coordinator);
    let request = sync_request(&group, 1, "m", &[]);
    assert_eq!(
        conn.call("app", 5, request).await.error_code,
        not_coordinator
    );
    let left = leave(&mut conn, &group, "m").await;
    assert_eq!(left.error_code, not_coordinator);
}

#[tokio::test(start_paused = true)]
async fn the_new_owner_of_a_stable_group_takes_it_without_a_rebalance() {
    let (second, group, joined) = failed_over().await;
    let mut conn = second.connect().await;
    let answer = heartbeat(&mut conn, &group, joined.generation_id, &joined.member_id).await;
    assert_eq!(answer, 0);
    assert_eq!(
        fence_node(&second, 1),
        1,
        "the table's fence is the new owner's"
    );
    let synced = sync(&mut conn, &group, &joined, &[]).await;
    assert_eq!(
        (synced.error_code, synced.assignment),
        (0, Bytes::from("mine"))
    );
    assert_eq!(record(&second, 1).generation, 1);
}

#[tokio::test(start_paused = true)]
async fn a_join_that_waits_is_answered_not_coordinator_when_the_owner_changes() {
    let first = Serving::start().await;
    let group = owned_by(1);
    let mut conn = first.connect().await;
    let named = conn
        .call("app", 9, join_request(&group, "", SESSION_MS))
        .await;
    assert_eq!(named.error_code, code(ErrorCode::MemberIdRequired));
    let request = join_request(&group, &named.member_id, SESSION_MS);
    let waiting = tokio::spawn(async move { conn.call("app", 9, request).await });
    sleep(Duration::from_millis(100)).await;
    let _second = first.beside(1).await;
    let answer = waiting.await.unwrap();
    assert_eq!(
        answer.error_code,
        code(ErrorCode::NotCoordinator),
        "{answer:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_request_during_a_slow_load_waits_for_it_and_is_answered_as_if_the_group_had_been_there()
{
    let (second, group, joined) = failed_over().await;
    second.groups.lag(Duration::from_millis(600));
    let mut conn = second.connect().await;
    let started = Instant::now();
    let answer = heartbeat(&mut conn, &group, joined.generation_id, &joined.member_id).await;
    let waited = started.elapsed();
    assert_eq!(answer, 0);
    assert!(
        waited >= Duration::from_secs(2) && waited < Duration::from_secs(5),
        "the heartbeat waited {waited:?} for the load"
    );
}

#[tokio::test(start_paused = true)]
async fn a_load_longer_than_5_seconds_answers_each_request_as_a_group_that_is_loading() {
    let (second, group, joined) = failed_over().await;
    second.groups.lag(Duration::from_secs(2));
    let timed = |mut conn: Conn, request: u8| {
        let (group, joined) = (group.clone(), joined.clone());
        async move {
            let started = Instant::now();
            let answer = match request {
                0 => {
                    let request = join_request(&group, "", SESSION_MS);
                    conn.call("app", 3, request).await.error_code
                }
                1 => heartbeat(&mut conn, &group, joined.generation_id, &joined.member_id).await,
                _ => sync(&mut conn, &group, &joined, &[]).await.error_code,
            };
            (answer, started.elapsed())
        }
    };
    let (a, b, c) = (
        second.connect().await,
        second.connect().await,
        second.connect().await,
    );
    let (join, beat, synced) = tokio::join!(timed(a, 0), timed(b, 1), timed(c, 2));
    assert_eq!(join.0, code(ErrorCode::CoordinatorLoadInProgress));
    assert_eq!(beat.0, 0);
    assert_eq!(synced.0, code(ErrorCode::RebalanceInProgress));
    for (_, waited) in [join, beat, synced] {
        assert_eq!(waited.as_secs(), 5, "each waited for the load for 5 s");
    }
    sleep(Duration::from_secs(10)).await;
    let mut conn = second.connect().await;
    let started = Instant::now();
    let answer = heartbeat(&mut conn, &group, joined.generation_id, &joined.member_id).await;
    assert_eq!(answer, 0);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the load went on and ended"
    );
    assert_eq!(fence_node(&second, 1), 1);
}

#[tokio::test(start_paused = true)]
async fn a_generation_write_pulicat_does_not_answer_for_5_seconds_answers_the_syncs_and_lands_later()
 {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let joined = enter(&mut conn, "g", SESSION_MS).await;
    // The group is given its number, its members' old keys are looked for, then the write of the
    // generation is applied and its answer is lost until pulicat is asked again.
    let steps = [Step::Pass, Step::Pass, Step::Pass, Step::Stall];
    serving.groups.script(steps);
    let started = Instant::now();
    let synced = sync(&mut conn, "g", &joined, &[(&joined.member_id, b"mine")]).await;
    assert_eq!(synced.error_code, code(ErrorCode::RebalanceInProgress));
    assert_eq!(started.elapsed().as_secs(), 5);
    sleep(Duration::from_secs(20)).await;
    let stored = record(&serving, 1);
    assert_eq!((stored.stable, stored.generation), (true, 1));
    assert_eq!(member_keys(&serving, 1).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_writes_of_a_group_never_overlap() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let joined = enter(&mut conn, "g", SESSION_MS).await;
    serving.groups.slow_commits(Duration::from_secs(4));
    let id = joined.member_id.clone();
    let syncing = tokio::spawn(async move {
        sync(&mut conn, "g", &joined, &[(&joined.member_id, b"mine")]).await;
        conn
    });
    sleep(Duration::from_millis(100)).await;
    let mut other = serving.connect().await;
    let left = leave(&mut other, "g", &id).await;
    assert_eq!(left.error_code, 0, "{left:?}");
    // The first write takes two submits of 4 s each; the next waits for both.
    sleep(Duration::from_secs(5)).await;
    assert_eq!(
        serving.groups.submits().len(),
        2,
        "the second write has not started"
    );
    sleep(Duration::from_secs(10)).await;
    assert_eq!(serving.groups.submits().len(), 3);
    let _ = syncing.await.unwrap();
    assert!(!record(&serving, 1).stable, "the group is Empty");
}

#[tokio::test(start_paused = true)]
async fn the_lowest_and_highest_versions_answer_with_the_fields_of_their_version() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let low = conn
        .call("app", 0, join_request("low", "", SESSION_MS))
        .await;
    assert_eq!(
        low.error_code, 0,
        "version 0 has no MEMBER_ID_REQUIRED: {low:?}"
    );
    assert_eq!(low.generation_id, 1);
    assert_eq!(low.protocol_name.as_deref(), Some("range"));
    assert_eq!((low.protocol_type, low.skip_assignment), (None, None));
    let id = low.member_id.clone();
    assert!(id.starts_with("app-") && id.len() == 4 + 36, "{id}");
    let request = sync_request("low", 1, &id, &[(&id, b"zero")]);
    let synced = conn.call("app", 0, request).await;
    assert_eq!(
        (synced.error_code, synced.assignment),
        (0, Bytes::from("zero"))
    );
    assert_eq!((synced.protocol_type, synced.protocol_name), (None, None));
    let high = enter(&mut conn, "high", SESSION_MS).await;
    assert_eq!(high.protocol_type.as_deref(), Some("consumer"));
    assert_eq!(high.protocol_name.as_deref(), Some("range"));
    assert_eq!(high.skip_assignment, Some(false));
    let synced = sync(&mut conn, "high", &high, &[(&high.member_id, b"nine")]).await;
    assert_eq!(synced.protocol_type.as_deref(), Some("consumer"));
    assert_eq!(synced.protocol_name.as_deref(), Some("range"));
    let mut request = sync_request("high", 1, &high.member_id, &[]);
    request.protocol_name = None;
    let refused = conn.call("app", 5, request).await;
    assert_eq!(
        refused.error_code,
        code(ErrorCode::InconsistentGroupProtocol)
    );
}

#[tokio::test(start_paused = true)]
async fn a_long_client_id_is_cut_to_200_bytes_in_the_member_id() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let client = "x".repeat(300);
    let request = join_request("g", "", SESSION_MS);
    let answer = conn.call(&client, 9, request).await;
    assert_eq!(answer.error_code, code(ErrorCode::MemberIdRequired));
    let (base, uuid) = answer.member_id.split_at(200);
    assert_eq!(base, &client[..200]);
    assert!(uuid.starts_with('-') && uuid.len() == 37, "{uuid}");
}

#[tokio::test(start_paused = true)]
async fn a_group_id_that_is_empty_or_longer_than_1000_bytes_is_invalid() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let invalid = code(ErrorCode::InvalidGroupId);
    for group in [String::new(), "g".repeat(1_001)] {
        let joined = conn
            .call("app", 9, join_request(&group, "", SESSION_MS))
            .await;
        assert_eq!(joined.error_code, invalid);
        assert_eq!(heartbeat(&mut conn, &group, 1, "m").await, invalid);
        let request = sync_request(&group, 1, "m", &[]);
        assert_eq!(conn.call("app", 5, request).await.error_code, invalid);
        assert_eq!(leave(&mut conn, &group, "m").await.error_code, invalid);
    }
    let fine = "g".repeat(1_000);
    let joined = conn
        .call("app", 9, join_request(&fine, "", SESSION_MS))
        .await;
    assert_eq!(joined.error_code, code(ErrorCode::MemberIdRequired));
}

#[tokio::test(start_paused = true)]
async fn a_group_that_does_not_exist_is_dead_with_no_error_and_each_group_is_answered_on_its_own() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let long = "g".repeat(1_001);
    for version in [0, 3, 5] {
        let described = describe_all(&mut conn, version, &["nosuch", &long, "other"]).await;
        let seen: Vec<_> = described
            .iter()
            .map(|g| (g.group_id.as_str(), g.error_code, g.group_state.as_str()))
            .collect();
        let invalid = code(ErrorCode::InvalidGroupId);
        assert_eq!(
            seen,
            [
                ("nosuch", 0, "Dead"),
                (long.as_str(), invalid, ""),
                ("other", 0, "Dead")
            ],
            "v{version}"
        );
        let dead = &described[0];
        assert_eq!(
            (dead.protocol_type.as_str(), dead.protocol_data.as_str()),
            ("", "")
        );
        assert_eq!(dead.members.as_ref().map(Vec::len), Some(0));
        // Without an authorizer every group operation is allowed: READ, DELETE and DESCRIBE.
        let operations = (version >= 3).then_some(0b1_0100_1000);
        assert_eq!(dead.authorized_operations, operations, "v{version}");
    }
    let joined = enter(&mut conn, "nosuch", SESSION_MS).await;
    assert_eq!(
        (joined.error_code, joined.generation_id),
        (0, 1),
        "{joined:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_group_is_described_in_each_state_of_its_life() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let first = conn.call("app", 9, join_request("g", "", SESSION_MS)).await;
    assert_eq!(state_of(&mut conn, "g").await, ("Empty".to_owned(), vec![]));
    let id = first.member_id.clone();
    let mut joining = serving.connect().await;
    let request = join_request("g", &id, SESSION_MS);
    let waiting = tokio::spawn(async move { joining.call("app", 9, request).await });
    sleep(Duration::from_secs(1)).await;
    let preparing = describe(&mut conn, "g").await;
    assert_eq!(preparing.group_state, "PreparingRebalance");
    assert_eq!(
        (
            preparing.protocol_type.as_str(),
            preparing.protocol_data.as_str()
        ),
        ("consumer", "")
    );
    let members = preparing.members.unwrap_or_default();
    assert_eq!(members.len(), 1);
    assert_eq!(
        (members[0].member_id.as_str(), members[0].client_id.as_str()),
        (id.as_str(), "app")
    );
    assert!(members[0].member_metadata.is_empty() && members[0].member_assignment.is_empty());
    let joined = waiting.await.unwrap();
    assert_eq!(joined.error_code, 0, "{joined:?}");
    assert_eq!(
        state_of(&mut conn, "g").await,
        ("CompletingRebalance".to_owned(), vec![id.clone()])
    );
    let synced = sync(&mut conn, "g", &joined, &[(&id, b"mine")]).await;
    assert_eq!(synced.error_code, 0);
    let stable = describe(&mut conn, "g").await;
    assert_eq!(
        (
            stable.group_state.as_str(),
            stable.protocol_type.as_str(),
            stable.protocol_data.as_str()
        ),
        ("Stable", "consumer", "range")
    );
    let members = stable.members.unwrap_or_default();
    assert_eq!(members.len(), 1);
    let member = &members[0];
    assert_eq!(
        (
            member.member_id.as_str(),
            member.group_instance_id.as_deref()
        ),
        (id.as_str(), None)
    );
    assert_eq!(member.member_metadata, Bytes::from("subscription"));
    assert_eq!(member.member_assignment, Bytes::from("mine"));
    assert!(!member.client_host.is_empty());
    assert_eq!(leave(&mut conn, "g", &id).await.error_code, 0);
    assert_eq!(state_of(&mut conn, "g").await, ("Empty".to_owned(), vec![]));
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_is_not_the_owner_describes_a_group_as_not_coordinator() {
    let first = Serving::start().await;
    let _second = first.beside(1).await;
    sleep(Duration::from_secs(3)).await;
    let group = owned_by(1);
    let mut conn = first.connect().await;
    let described = describe(&mut conn, &group).await;
    assert_eq!(described.error_code, code(ErrorCode::NotCoordinator));
    assert_eq!(described.group_state, "");
}

#[tokio::test(start_paused = true)]
async fn requests_for_a_group_that_does_not_exist_sent_together_are_each_answered() {
    let serving = Serving::start().await;
    let mut conns = Vec::new();
    for _ in 0..6 {
        conns.push(serving.connect().await);
    }
    let asked = conns
        .into_iter()
        .enumerate()
        .map(|(index, mut conn)| async move {
            match index % 3 {
                0 => heartbeat(&mut conn, "g", 1, "m").await,
                1 => {
                    let request = sync_request("g", 1, "m", &[]);
                    conn.call("app", 5, request).await.error_code
                }
                _ => {
                    let left = leave(&mut conn, "g", "m").await;
                    assert_eq!(left.error_code, 0, "{left:?}");
                    left.members.unwrap_or_default()[0].error_code
                }
            }
        });
    let answers = futures::future::join_all(asked).await;
    assert_eq!(answers, [code(ErrorCode::UnknownMemberId); 6]);
    let mut conn = serving.connect().await;
    let joined = enter(&mut conn, "g", SESSION_MS).await;
    assert_eq!(
        (joined.error_code, joined.generation_id),
        (0, 1),
        "{joined:?}"
    );
}

/// The `JoinGroup` of a static member's process that has just started, so with no member id. With
/// `metadata_bytes`, its subscription is that large.
fn static_join(group: &str, instance: &str, metadata_bytes: Option<usize>) -> JoinGroupRequest {
    let mut request = subscribed_join(group, "", &["orders"]);
    request.group_instance_id = Some(instance.to_owned());
    if let Some(bytes) = metadata_bytes {
        let protocol = JoinGroupRequestProtocol::default()
            .name("range".to_owned())
            .metadata(Bytes::from(vec![7; bytes]));
        request.protocols = Some(vec![protocol]);
    }
    request
}

async fn static_heartbeat(conn: &mut Conn, group: &str, member_id: &str, instance: &str) -> i16 {
    let mut request = heartbeat_request(group, 1, member_id);
    request.group_instance_id = Some(instance.to_owned());
    conn.call("app", 4, request).await.error_code
}

/// A Stable group of one static member, `pay-1`, whose process then restarts twice while a commit
/// is on its way: the first restart offers a subscription too large to store, the second a
/// normal one. Returns the answers of the first join and of the last.
async fn restarted_twice(serving: &Serving, conn: Conn) -> (JoinGroupResponse, JoinGroupResponse) {
    let mut conn = conn;
    let joined: JoinGroupResponse = conn.call("app", 9, static_join("g", "pay-1", None)).await;
    assert_eq!(joined.error_code, 0, "{joined:?}");
    let synced = sync(&mut conn, "g", &joined, &[(&joined.member_id, b"mine")]).await;
    assert_eq!(synced.error_code, 0, "{synced:?}");
    let first_id = MemberId(joined.member_id.clone());
    assert_eq!(member_keys(serving, 1), [(1, first_id)]);

    serving.groups.slow_commits(Duration::from_secs(2));
    let commit = commit_request("g", 1, &joined.member_id, "orders", &[(0, 1)]);
    let committing = tokio::spawn(async move { commit_at(&mut conn, 9, commit).await });
    sleep(Duration::from_millis(100)).await;
    let mut second = serving.connect().await;
    let too_large = static_join("g", "pay-1", Some(70 * 1024));
    let first_restart =
        tokio::spawn(async move { second.call("app", 9, too_large).await.error_code });
    sleep(Duration::from_millis(100)).await;
    let mut third = serving.connect().await;
    let rejoined: JoinGroupResponse = third.call("app", 9, static_join("g", "pay-1", None)).await;
    assert_eq!(rejoined.error_code, 0, "{rejoined:?}");
    assert_eq!(committing.await.unwrap(), [0]);
    assert_eq!(
        first_restart.await.unwrap(),
        code(ErrorCode::FencedInstanceId),
        "the first restart was replaced by the second"
    );
    serving.groups.slow_commits(Duration::ZERO);
    (joined, rejoined)
}

#[tokio::test(start_paused = true)]
async fn a_static_member_that_restarts_twice_after_a_failed_restart_is_stored_under_one_id() {
    let (serving, conn) = serving_with_topics(Serving::start().await).await;
    let (_, rejoined) = restarted_twice(&serving, conn).await;
    assert_eq!(
        member_keys(&serving, 1),
        [(1, MemberId(rejoined.member_id))],
        "the member keys of generation 1"
    );
}

#[tokio::test(start_paused = true)]
async fn the_next_owner_of_a_group_whose_static_member_restarted_twice_holds_one_member() {
    let first = Serving::start().await;
    let second = first.beside(1).await;
    sleep(Duration::from_secs(3)).await;
    let (first, conn) = serving_with_topics(first).await;
    let (joined, rejoined) = restarted_twice(&first, conn).await;
    first.stop().await;
    sleep(Duration::from_secs(3)).await;

    let mut conn = second.connect().await;
    let last = static_heartbeat(&mut conn, "g", &rejoined.member_id, "pay-1").await;
    let replaced = static_heartbeat(&mut conn, "g", &joined.member_id, "pay-1").await;
    assert_eq!(
        state_of(&mut conn, "g").await,
        ("Stable".to_owned(), vec![rejoined.member_id.clone()])
    );
    assert_eq!(
        (last, replaced),
        (0, code(ErrorCode::FencedInstanceId)),
        "the heartbeats of the member and of the id it replaced twice ago"
    );
}
