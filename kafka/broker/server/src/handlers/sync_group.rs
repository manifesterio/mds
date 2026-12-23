//! SyncGroup.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::SyncGroupRequest;

/// Versions 0 to 5. Checks the group id and, for version 5, that the protocol type and the
/// protocol name are both given. Hands the sync to the group: a follower's waits for the leader's,
/// and the leader's answer comes once the generation is written. The connection handles its next
/// request meanwhile. While the group is loading it answers REBALANCE_IN_PROGRESS, which tells the
/// member to join again.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: SyncGroupRequest,
) -> Answer {
    todo!()
}
