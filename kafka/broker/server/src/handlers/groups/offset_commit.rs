//! OffsetCommit.
use super::{ask_named, locate, topics_named};
use crate::handlers::{Answer, Later};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::group::{self, Commit, CommittedOffset, Request};
use mds_kafka_broker_core::ids::{InstanceId, MemberId};
use mds_kafka_protocol::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use mds_kafka_protocol::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use mds_kafka_protocol::{ErrorCode, OffsetCommitRequest, OffsetCommitResponse};

/// Versions 1 to 9; version 0 answers UNSUPPORTED_VERSION for every partition. Checks each
/// topic and partition against the catalog and answers UNKNOWN_TOPIC_OR_PARTITION for those that do
/// not exist, without asking the group. The group id may be empty. Resolves the topic names to
/// numbers and hands the rest to the group, which checks the member and the generation and writes the
/// offsets. The connection handles its next request meanwhile. While the group is loading it answers
/// COORDINATOR_LOAD_IN_PROGRESS for every partition.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    mut request: OffsetCommitRequest,
) -> Answer {
    let version = ctx.api_version;
    let topics = request.topics.take().unwrap_or_default();
    let now_ms = state.wall().now_ms();
    let found = if version == 0 {
        Ok(Vec::new())
    } else {
        let names: Vec<&str> = topics.iter().map(|topic| topic.name.as_str()).collect();
        topics_named(state, &names).await
    };
    // Each partition's code so far, and where the partitions that go to the group are.
    let mut codes: Vec<Vec<ErrorCode>> = Vec::new();
    let (mut slots, mut offsets) = (Vec::new(), Vec::new());
    for (t, topic) in topics.iter().enumerate() {
        let mut row = Vec::new();
        let partitions = topic.partitions.iter().flatten();
        for (p, part) in partitions.enumerate() {
            let located = match &found {
                _ if version == 0 => Err(ErrorCode::UnsupportedVersion),
                Ok(found) => locate(found[t].as_ref(), part.partition_index),
                Err(code) => Err(*code),
            };
            match located {
                Ok(at) => {
                    slots.push((t, p));
                    offsets.push((at, committed(&request, part, now_ms)));
                    row.push(ErrorCode::None);
                }
                Err(code) => row.push(code),
            }
        }
        codes.push(row);
    }
    let reply = if offsets.is_empty() {
        None
    } else {
        let commit = Commit {
            generation: request.generation_id_or_member_epoch.unwrap_or(-1),
            member_id: request.member_id.filter(|id| !id.is_empty()).map(MemberId),
            instance_id: request.group_instance_id.map(InstanceId),
            offsets,
        };
        Some(ask_named(state, &request.group_id, Request::Commit(commit)).await)
    };
    Answer::Later(Later::new(async move {
        if let Some(reply) = reply {
            let answered = match reply.wait().await {
                Ok(group::Answer::Commit(answered)) => answered,
                Ok(_) => vec![ErrorCode::UnknownServerError; slots.len()],
                Err(error) => vec![error; slots.len()],
            };
            for ((t, p), code) in slots.into_iter().zip(answered) {
                codes[t][p] = code;
            }
        }
        respond(&topics, &codes).into()
    }))
}

/// What a partition of the request commits, at `now_ms` unless version 1 says when.
fn committed(
    request: &OffsetCommitRequest,
    part: &OffsetCommitRequestPartition,
    now_ms: u64,
) -> CommittedOffset {
    let commit_ms = part
        .commit_timestamp
        .and_then(|time| u64::try_from(time).ok())
        .unwrap_or(now_ms);
    let retention = request.retention_time_ms.filter(|&ms| ms != -1);
    CommittedOffset {
        offset: part.committed_offset,
        leader_epoch: part.committed_leader_epoch.filter(|&epoch| epoch >= 0),
        metadata: part.committed_metadata.clone().unwrap_or_default(),
        commit_ms,
        expire_ms: retention.map(|ms| commit_ms.saturating_add_signed(ms)),
    }
}

fn respond(topics: &[OffsetCommitRequestTopic], codes: &[Vec<ErrorCode>]) -> OffsetCommitResponse {
    let answered = topics.iter().zip(codes).map(|(topic, codes)| {
        let indexes = topic.partitions.iter().flatten();
        let partitions = indexes.zip(codes).map(|(part, code)| {
            OffsetCommitResponsePartition::default()
                .partition_index(part.partition_index)
                .error_code((*code).into())
        });
        OffsetCommitResponseTopic::default()
            .name(topic.name.clone())
            .partitions(Some(partitions.collect()))
    });
    OffsetCommitResponse::default()
        .throttle_time_ms(Some(0))
        .topics(Some(answered.collect()))
}
