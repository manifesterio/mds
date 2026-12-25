//! OffsetDelete.
use super::{ask_group, locate, topics_named};
use crate::handlers::{Answer, Later};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::group::{self, Request};
use mds_kafka_protocol::offset_delete_request::OffsetDeleteRequestTopic;
use mds_kafka_protocol::offset_delete_response::{
    OffsetDeleteResponsePartition, OffsetDeleteResponseTopic,
};
use mds_kafka_protocol::{ErrorCode, OffsetDeleteRequest, OffsetDeleteResponse};

/// Version 0. Checks each topic and partition against the catalog and answers
/// UNKNOWN_TOPIC_OR_PARTITION for those that do not exist. The group id may not be empty. Hands the
/// rest to the group, which refuses a partition whose topic the members subscribe to with
/// GROUP_SUBSCRIBED_TO_TOPIC. While the group is loading it answers COORDINATOR_LOAD_IN_PROGRESS.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    _ctx: &RequestContext,
    request: OffsetDeleteRequest,
) -> Answer {
    let topics = request.topics.unwrap_or_default();
    let names: Vec<&str> = topics.iter().map(|topic| topic.name.as_str()).collect();
    let found = topics_named(state, &names).await;
    // Each partition's code so far, and where the partitions that go to the group are.
    let mut codes: Vec<Vec<Option<ErrorCode>>> = Vec::new();
    let (mut slots, mut places) = (Vec::new(), Vec::new());
    for (t, topic) in topics.iter().enumerate() {
        let mut row = Vec::new();
        for (p, part) in topic.partitions.iter().flatten().enumerate() {
            let located = match &found {
                Ok(found) => locate(found[t].as_ref(), part.partition_index),
                Err(code) => Err(*code),
            };
            match located {
                Ok(at) => {
                    slots.push((t, p));
                    places.push((topic.name.clone(), at));
                    row.push(None);
                }
                Err(code) => row.push(Some(code)),
            }
        }
        codes.push(row);
    }
    let reply = if places.is_empty() {
        None
    } else {
        Some(ask_group(state, &request.group_id, Request::DeleteOffsets(places)).await)
    };
    Answer::Later(Later::new(async move {
        let mut error = ErrorCode::None;
        if let Some(reply) = reply {
            match reply.wait().await {
                Ok(group::Answer::DeleteOffsets(Ok(answered))) => {
                    for ((t, p), code) in slots.into_iter().zip(answered) {
                        codes[t][p] = Some(code);
                    }
                }
                Ok(group::Answer::DeleteOffsets(Err(refused))) | Err(refused) => error = refused,
                Ok(_) => error = ErrorCode::UnknownServerError,
            }
        }
        respond(&topics, &codes, error).into()
    }))
}

/// The answer: the group's error, and the codes of the partitions answered, those of a refused
/// group left out.
fn respond(
    topics: &[OffsetDeleteRequestTopic],
    codes: &[Vec<Option<ErrorCode>>],
    error: ErrorCode,
) -> OffsetDeleteResponse {
    let mut answered = Vec::new();
    for (topic, codes) in topics.iter().zip(codes) {
        let indexes = topic.partitions.iter().flatten();
        let partitions: Vec<_> = indexes
            .zip(codes)
            .filter_map(|(part, code)| {
                let code = (*code)?;
                Some(
                    OffsetDeleteResponsePartition::default()
                        .partition_index(part.partition_index)
                        .error_code(code.into()),
                )
            })
            .collect();
        if !partitions.is_empty() {
            answered.push(
                OffsetDeleteResponseTopic::default()
                    .name(topic.name.clone())
                    .partitions(Some(partitions)),
            );
        }
    }
    let mut response = OffsetDeleteResponse::default().topics(Some(answered));
    response.error_code = error.into();
    response
}
