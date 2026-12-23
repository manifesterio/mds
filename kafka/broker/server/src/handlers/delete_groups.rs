//! DeleteGroups.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::DeleteGroupsRequest;

/// Versions 0 to 2. Drops repeated group ids and answers each on its own: the group id may be
/// empty. Asks the group to delete itself, which it does only when it is Empty, otherwise it answers
/// NON_EMPTY_GROUP; a group that does not exist answers GROUP_ID_NOT_FOUND. While the group is
/// loading it answers COORDINATOR_LOAD_IN_PROGRESS.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: DeleteGroupsRequest,
) -> Answer {
    todo!()
}
