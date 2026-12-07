//! Helpers for the consumer-group cases: join, sync, heartbeat, leave and describe, as a consumer
//! sends them. A request that reaches a coordinator that is still loading is sent again.

use bytes::{BufMut, Bytes, BytesMut};
use mds_kafka_conformance::{Client, Failure};
use mds_kafka_protocol::{
    DescribeGroupsRequest, ErrorCode, HeartbeatRequest, JoinGroupRequest, JoinGroupResponse,
    LeaveGroupRequest, LeaveGroupResponse, OffsetCommitRequest, OffsetFetchRequest,
    SyncGroupRequest, SyncGroupResponse,
    describe_groups_response::DescribedGroup,
    join_group_request::JoinGroupRequestProtocol,
    leave_group_request::MemberIdentity,
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
    offset_fetch_request::{
        OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
    },
    sync_group_request::SyncGroupRequestAssignment,
};

use super::{expect_code, expect_eq, make, missing, send};
use crate::until;

/// The versions of the four calls of a member: the newest of each, and an older set that is not
/// flexible, so that the encoding differs. Version 3 of JoinGroup has no MEMBER_ID_REQUIRED.
#[derive(Debug, Clone, Copy)]
pub struct Versions {
    pub name: &'static str,
    pub join: i16,
    pub sync: i16,
    pub heartbeat: i16,
    pub leave: i16,
}

pub const NEW: Versions = Versions {
    name: "new",
    join: 9,
    sync: 5,
    heartbeat: 4,
    leave: 5,
};
pub const OLD: Versions = Versions {
    name: "old",
    join: 3,
    sync: 3,
    heartbeat: 3,
    leave: 2,
};

/// What a member says when it joins.
#[derive(Debug, Clone)]
pub struct Join<'a> {
    pub group: &'a str,
    pub member_id: &'a str,
    pub instance: Option<&'a str>,
    pub topics: &'a [&'a str],
    pub rebalance_ms: i32,
    pub session_ms: i32,
    pub protocol_type: &'a str,
}

impl<'a> Join<'a> {
    pub fn new(group: &'a str) -> Join<'a> {
        Join {
            group,
            member_id: "",
            instance: None,
            topics: &[],
            rebalance_ms: 30_000,
            session_ms: 30_000,
            protocol_type: "consumer",
        }
    }

    #[must_use]
    pub fn as_member(&self, member_id: &'a str) -> Join<'a> {
        Join {
            member_id,
            ..self.clone()
        }
    }
}

/// A consumer protocol subscription (version 0) to `topics`.
pub fn subscription(topics: &[&str]) -> Bytes {
    let mut bytes = BytesMut::new();
    bytes.put_i16(0);
    bytes.put_i32(i32::try_from(topics.len()).unwrap_or(0));
    for topic in topics {
        bytes.put_i16(i16::try_from(topic.len()).unwrap_or(0));
        bytes.put_slice(topic.as_bytes());
    }
    bytes.put_i32(-1);
    bytes.freeze()
}

fn loading(code: i16) -> bool {
    [
        ErrorCode::CoordinatorLoadInProgress,
        ErrorCode::CoordinatorNotAvailable,
        ErrorCode::NotCoordinator,
    ]
    .iter()
    .any(|c| i16::from(*c) == code)
}

/// One JoinGroup call. The answer may be MEMBER_ID_REQUIRED.
pub async fn join_once(
    client: &mut Client,
    step: &'static str,
    version: i16,
    join: &Join<'_>,
) -> Result<JoinGroupResponse, Failure> {
    for _ in 0..50 {
        let mut request = JoinGroupRequest::default();
        join.group.clone_into(&mut request.group_id);
        request.session_timeout_ms = join.session_ms;
        request.rebalance_timeout_ms = Some(join.rebalance_ms);
        join.member_id.clone_into(&mut request.member_id);
        request.group_instance_id = join.instance.map(str::to_owned);
        join.protocol_type.clone_into(&mut request.protocol_type);
        request.protocols = Some(vec![make(|p: &mut JoinGroupRequestProtocol| {
            "range".clone_into(&mut p.name);
            p.metadata = subscription(join.topics);
        })]);
        let answer = send(client, step, version, request).await?;
        if !loading(answer.error_code) {
            return Ok(answer);
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    Err(Failure::new(step, "a loaded coordinator", "still loading"))
}

/// JoinGroup, sent again with the member ID the broker hands out when it answers MEMBER_ID_REQUIRED.
pub async fn join(
    client: &mut Client,
    step: &'static str,
    version: i16,
    join: &Join<'_>,
) -> Result<JoinGroupResponse, Failure> {
    let answer = join_once(client, step, version, join).await?;
    if answer.error_code != i16::from(ErrorCode::MemberIdRequired) {
        return Ok(answer);
    }
    let id = answer.member_id;
    join_once(client, step, version, &join.as_member(&id)).await
}

/// The answer to a member's join and sync.
#[derive(Debug)]
pub struct Round {
    pub join: JoinGroupResponse,
    pub sync: SyncGroupResponse,
}

/// A member's whole round: join, then sync, with an assignment for every member (its own ID) when
/// it is the leader. The join must be answered without error.
pub async fn round(
    client: &mut Client,
    step: &'static str,
    versions: &Versions,
    asked: &Join<'_>,
) -> Result<Round, Failure> {
    let answer = join(client, step, versions.join, asked).await?;
    expect_code(step, ErrorCode::None, answer.error_code)?;
    let assignments: Vec<(String, Bytes)> = if answer.leader == answer.member_id {
        answer
            .members
            .iter()
            .flatten()
            .map(|m| (m.member_id.clone(), Bytes::from(m.member_id.clone())))
            .collect()
    } else {
        Vec::new()
    };
    let sync = sync(
        client,
        step,
        versions.sync,
        (asked.group, answer.generation_id, &answer.member_id),
        &assignments,
    )
    .await?;
    Ok(Round { join: answer, sync })
}

/// One SyncGroup call.
pub async fn sync(
    client: &mut Client,
    step: &'static str,
    version: i16,
    (group, generation, member_id): (&str, i32, &str),
    assignments: &[(String, Bytes)],
) -> Result<SyncGroupResponse, Failure> {
    let mut request = SyncGroupRequest::default();
    group.clone_into(&mut request.group_id);
    request.generation_id = generation;
    member_id.clone_into(&mut request.member_id);
    request.protocol_type = Some("consumer".to_owned());
    request.protocol_name = Some("range".to_owned());
    request.assignments = Some(
        assignments
            .iter()
            .map(|(id, assignment)| {
                make(|a: &mut SyncGroupRequestAssignment| {
                    a.member_id.clone_from(id);
                    a.assignment = assignment.clone();
                })
            })
            .collect(),
    );
    send(client, step, version, request).await
}

/// A heartbeat; returns its error code.
pub async fn heartbeat(
    client: &mut Client,
    step: &'static str,
    version: i16,
    who: (&str, i32, &str),
) -> Result<i16, Failure> {
    heartbeat_of(client, step, version, who, None).await
}

/// A heartbeat of a member that has a `group.instance.id`.
pub async fn heartbeat_of(
    client: &mut Client,
    step: &'static str,
    version: i16,
    (group, generation, member_id): (&str, i32, &str),
    instance: Option<&str>,
) -> Result<i16, Failure> {
    let mut request = HeartbeatRequest::default();
    request.group_instance_id = instance.map(str::to_owned);
    group.clone_into(&mut request.group_id);
    request.generation_id = generation;
    member_id.clone_into(&mut request.member_id);
    Ok(send(client, step, version, request).await?.error_code)
}

/// A heartbeat that must be answered with `expected`.
pub async fn expect_heartbeat(
    client: &mut Client,
    step: &'static str,
    version: i16,
    who: (&str, i32, &str),
    expected: ErrorCode,
) -> Result<(), Failure> {
    let code = heartbeat(client, step, version, who).await?;
    expect_code(step, expected, code)
}

/// A leave of one member.
pub async fn leave(
    client: &mut Client,
    step: &'static str,
    version: i16,
    group: &str,
    member_id: &str,
) -> Result<LeaveGroupResponse, Failure> {
    let mut request = LeaveGroupRequest::default();
    group.clone_into(&mut request.group_id);
    request.member_id = Some(member_id.to_owned());
    request.members = Some(vec![make(|m: &mut MemberIdentity| {
        member_id.clone_into(&mut m.member_id);
        m.reason = Some("conformance".to_owned());
    })]);
    send(client, step, version, request).await
}

/// The answer of a leave for one member: version 3 and later answer it per member, and earlier
/// versions in the top-level code.
pub fn leave_code(
    step: &'static str,
    version: i16,
    answer: &LeaveGroupResponse,
) -> Result<i16, Failure> {
    if version < 3 {
        return Ok(answer.error_code);
    }
    expect_code(step, ErrorCode::None, answer.error_code)?;
    answer
        .members
        .as_ref()
        .and_then(|m| m.first())
        .map(|m| m.error_code)
        .ok_or_else(|| missing(step, "a member answer"))
}

/// The description of `group`, at `version`.
pub async fn describe(
    client: &mut Client,
    step: &'static str,
    version: i16,
    group: &str,
) -> Result<DescribedGroup, Failure> {
    for _ in 0..50 {
        let mut request = DescribeGroupsRequest::default().groups(Some(vec![group.to_owned()]));
        request.include_authorized_operations = Some(false);
        let answer = send(client, step, version, request).await?;
        let described = answer
            .groups
            .and_then(|g| g.into_iter().next())
            .ok_or_else(|| missing(step, "a group"))?;
        if !loading(described.error_code) {
            return Ok(described);
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    Err(Failure::new(step, "a loaded coordinator", "still loading"))
}

/// Waits until the coordinator of `group` is loaded.
pub async fn ready(client: &mut Client, group: &str) -> Result<(), Failure> {
    describe(client, "coordinator ready", 5, group)
        .await
        .map(drop)
}

/// Waits until `group` is in `state` with `members` members.
pub async fn wait_for(
    client: &mut Client,
    step: &'static str,
    group: &str,
    (state, members): (&str, usize),
) -> Result<(), Failure> {
    until!(step, {
        let described = describe(client, step, 5, group).await?;
        described.group_state == state && described.members.as_ref().map_or(0, Vec::len) == members
    });
    Ok(())
}

/// The state of `group`.
pub async fn state(
    client: &mut Client,
    step: &'static str,
    group: &str,
) -> Result<String, Failure> {
    Ok(describe(client, step, 5, group).await?.group_state)
}

/// Joins one member alone, and syncs: the group is Stable at generation 1 with that member.
pub async fn stable_member(
    client: &mut Client,
    step: &'static str,
    asked: &Join<'_>,
) -> Result<(i32, String), Failure> {
    let done = round(client, step, &NEW, asked).await?;
    expect_code(step, ErrorCode::None, done.sync.error_code)?;
    expect_eq(step, 1, done.join.generation_id)?;
    Ok((done.join.generation_id, done.join.member_id))
}

/// Two members in one group at generation 2: `a` joins and syncs alone, then `b` joins and `a`
/// joins again. Returns the rounds of `a` (the leader) and of `b`.
pub async fn pair(
    a: &mut Client,
    b: &mut Client,
    asked: &Join<'_>,
) -> Result<(Round, Round), Failure> {
    let name = asked.group;
    let (_, first) = stable_member(a, "first member", asked).await?;
    let (second, rejoined) = futures::join!(round(b, "second member", &NEW, asked), async {
        wait_for(a, "rebalance starts", name, ("PreparingRebalance", 2)).await?;
        round(a, "leader rejoins", &NEW, &asked.as_member(&first)).await
    });
    Ok((rejoined?, second?))
}

/// Commits `offsets` (partition, offset) of `topic` for `group`, by a member at a generation
/// (-1 and "" for a commit that belongs to no member). Returns the error code of each partition.
pub async fn commit(
    client: &mut Client,
    step: &'static str,
    version: i16,
    (group, generation, member_id): (&str, i32, &str),
    (topic, offsets): (&str, &[(i32, i64)]),
) -> Result<Vec<i16>, Failure> {
    let mut request = OffsetCommitRequest::default();
    group.clone_into(&mut request.group_id);
    request.generation_id_or_member_epoch = Some(generation);
    request.member_id = Some(member_id.to_owned());
    request.retention_time_ms = Some(-1);
    request.topics = Some(vec![make(|t: &mut OffsetCommitRequestTopic| {
        topic.clone_into(&mut t.name);
        t.partitions = Some(
            offsets
                .iter()
                .map(|&(partition, offset)| {
                    make(|p: &mut OffsetCommitRequestPartition| {
                        p.partition_index = partition;
                        p.committed_offset = offset;
                        p.committed_leader_epoch = Some(-1);
                        p.commit_timestamp = Some(-1);
                        p.committed_metadata = Some(String::new());
                    })
                })
                .collect(),
        );
    })]);
    let answer = send(client, step, version, request).await?;
    Ok(answer
        .topics
        .into_iter()
        .flatten()
        .flat_map(|t| t.partitions.into_iter().flatten())
        .map(|p| p.error_code)
        .collect())
}

/// The committed offsets of `group` for `topic` (all the group's topics when `partitions` is
/// `None`): the group's error code, and each partition's `(partition, offset, error code)`.
pub async fn committed(
    client: &mut Client,
    step: &'static str,
    version: i16,
    (group, topic): (&str, &str),
    partitions: Option<&[i32]>,
) -> Result<(i16, Vec<(i32, i64, i16)>), Failure> {
    let mut request = OffsetFetchRequest::default();
    request.require_stable = Some(false);
    let topics = partitions.map(|p| (topic.to_owned(), p.to_vec()));
    if version >= 8 {
        request.groups = Some(vec![make(|g: &mut OffsetFetchRequestGroup| {
            group.clone_into(&mut g.group_id);
            g.member_epoch = Some(-1);
            g.topics = topics.map(|(name, partition_indexes)| {
                vec![make(|t: &mut OffsetFetchRequestTopics| {
                    t.name = name;
                    t.partition_indexes = Some(partition_indexes);
                })]
            });
        })]);
    } else {
        request.group_id = Some(group.to_owned());
        request.topics = topics.map(|(name, partition_indexes)| {
            vec![make(|t: &mut OffsetFetchRequestTopic| {
                t.name = name;
                t.partition_indexes = Some(partition_indexes);
            })]
        });
    }
    let answer = send(client, step, version, request).await?;
    if version >= 8 {
        let group = answer
            .groups
            .and_then(|g| g.into_iter().next())
            .ok_or_else(|| missing(step, "a group"))?;
        let rows = group
            .topics
            .into_iter()
            .flatten()
            .flat_map(|t| t.partitions.into_iter().flatten())
            .map(|p| (p.partition_index, p.committed_offset, p.error_code))
            .collect();
        return Ok((group.error_code, rows));
    }
    let rows = answer
        .topics
        .into_iter()
        .flatten()
        .flat_map(|t| t.partitions.into_iter().flatten())
        .map(|p| (p.partition_index, p.committed_offset, p.error_code))
        .collect();
    Ok((answer.error_code.unwrap_or(0), rows))
}
