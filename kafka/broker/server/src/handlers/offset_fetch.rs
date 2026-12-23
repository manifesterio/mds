//! OffsetFetch.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::OffsetFetchRequest;

/// Versions 1 to 9; version 0 answers UNSUPPORTED_VERSION for every partition asked.
/// Versions 1 to 7 name one group; later ones list groups, each with its own topics and its own
/// error. The group id may be empty. Reads the offsets from pulicat, not from memory, and skips
/// topics that are no longer in the catalog. From version 7 a client may ask for stable offsets
/// only, so a partition with a commit in flight answers UNSTABLE_OFFSET_COMMIT. While the group is
/// loading it answers COORDINATOR_LOAD_IN_PROGRESS.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: OffsetFetchRequest,
) -> Answer {
    todo!()
}
