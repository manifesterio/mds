//! ListGroups.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::ListGroupsRequest;

/// Versions 0 to 5. Lists the groups this broker owns: the loaded ones as they are now, the
/// others as `groups` holds them. From version 4 it keeps only the states asked for, and from version
/// 5 only the type `classic`. While a group is loading the list answers
/// COORDINATOR_LOAD_IN_PROGRESS with the groups it has.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: ListGroupsRequest,
) -> Answer {
    todo!()
}
