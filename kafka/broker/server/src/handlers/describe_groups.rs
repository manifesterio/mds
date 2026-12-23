//! DescribeGroups.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::DescribeGroupsRequest;

/// Versions 0 to 5. Answers each group id on its own: a group that does not exist is Dead
/// with no error. Asks the group to describe itself, so a group that is not yet loaded is loaded
/// first; while it loads that group answers COORDINATOR_LOAD_IN_PROGRESS, and NOT_COORDINATOR when
/// this broker is not its owner.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: DescribeGroupsRequest,
) -> Answer {
    todo!()
}
