//! Heartbeat.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::HeartbeatRequest;

/// Versions 0 to 4. Checks the group id and asks the group, which answers from memory and
/// restarts the member's session. While the group is loading it answers NONE, so that members keep
/// their place until the owner knows them again.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: HeartbeatRequest,
) -> Answer {
    todo!()
}
