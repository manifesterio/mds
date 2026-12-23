//! OffsetCommit.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::OffsetCommitRequest;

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
    request: OffsetCommitRequest,
) -> Answer {
    todo!()
}
