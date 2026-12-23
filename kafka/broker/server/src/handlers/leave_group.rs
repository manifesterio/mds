//! LeaveGroup.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::LeaveGroupRequest;

/// Versions 0 to 5. Versions 0 to 2 name one member; later ones list members, and each gets
/// its own code. Checks the group id and asks the group to remove the members. While the group is
/// loading it answers COORDINATOR_LOAD_IN_PROGRESS.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: LeaveGroupRequest,
) -> Answer {
    todo!()
}
