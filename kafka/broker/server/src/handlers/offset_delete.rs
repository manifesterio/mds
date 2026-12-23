//! OffsetDelete.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::OffsetDeleteRequest;

/// Version 0. Checks each topic and partition against the catalog and answers
/// UNKNOWN_TOPIC_OR_PARTITION for those that do not exist. The group id may not be empty. Hands the
/// rest to the group, which refuses a partition whose topic the members subscribe to with
/// GROUP_SUBSCRIBED_TO_TOPIC. While the group is loading it answers COORDINATOR_LOAD_IN_PROGRESS.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: OffsetDeleteRequest,
) -> Answer {
    todo!()
}
