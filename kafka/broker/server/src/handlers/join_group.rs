//! JoinGroup.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::JoinGroupRequest;

/// Versions 0 to 9. Checks the group id (not empty, at most 1,000 bytes) and that the session
/// timeout is within the owner's bounds; version 0 has no rebalance timeout, so the session timeout
/// stands in for it. Then makes a fresh member id from the client id (or the instance id) and hands
/// the join to the group, which parks it until the other members have rejoined. The connection
/// handles its next request meanwhile. While the group is loading it answers
/// COORDINATOR_LOAD_IN_PROGRESS, and NOT_COORDINATOR when this broker is not the group's owner.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: JoinGroupRequest,
) -> Answer {
    todo!()
}
