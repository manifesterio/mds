//! Heartbeat.
use super::ask_group;
use crate::handlers::{Answer, Later};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::group::{self, Caller, Request};
use mds_kafka_broker_core::ids::{InstanceId, MemberId};
use mds_kafka_protocol::{ErrorCode, HeartbeatRequest, HeartbeatResponse};

/// Versions 0 to 4. Hands the heartbeat to the group, which answers from memory and restarts the
/// member's session. While the group is loading it answers NONE, so that members keep their place
/// until the owner knows them again.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: HeartbeatRequest,
) -> Answer {
    let caller = Caller {
        member_id: MemberId(request.member_id),
        instance_id: request.group_instance_id.map(InstanceId),
        generation: request.generation_id,
    };
    let reply = ask_group(state, &request.group_id, Request::Heartbeat(caller)).await;
    Answer::Later(Later::new(async move {
        let error = match reply.wait().await {
            Ok(group::Answer::Heartbeat(error)) => error,
            Ok(_) => ErrorCode::UnknownServerError,
            Err(ErrorCode::CoordinatorLoadInProgress) => ErrorCode::None,
            Err(error) => error,
        };
        let response = HeartbeatResponse::default().throttle_time_ms(Some(0));
        response.error_code(error.into()).into()
    }))
}
