//! SyncGroup.
use super::ask_group;
use crate::groups::Reply;
use crate::handlers::{Answer, Later};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::group::{self, Caller, Request, Synced};
use mds_kafka_broker_core::ids::{InstanceId, MemberId};
use mds_kafka_protocol::{ErrorCode, SyncGroupRequest, SyncGroupResponse};

/// Versions 0 to 5. For version 5, a protocol type or protocol name that is null answers
/// INCONSISTENT_GROUP_PROTOCOL before any other check. Hands the sync to the group: a follower's
/// waits for the leader's, and the leader's answer comes once the generation is written. The
/// connection handles its next request meanwhile. While the group is loading it answers
/// REBALANCE_IN_PROGRESS, which tells the member to join again.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: SyncGroupRequest,
) -> Answer {
    let version = ctx.api_version;
    let reply =
        if version >= 5 && (request.protocol_type.is_none() || request.protocol_name.is_none()) {
            Reply::refused(ErrorCode::InconsistentGroupProtocol)
        } else {
            let group = request.group_id.clone();
            ask_group(state, &group, Request::Sync(sync_of(request))).await
        };
    Answer::Later(Later::new(async move {
        let answer = match reply.wait().await {
            Ok(group::Answer::Sync(answer)) => answer,
            Ok(_) => Err(ErrorCode::UnknownServerError),
            Err(ErrorCode::CoordinatorLoadInProgress) => Err(ErrorCode::RebalanceInProgress),
            Err(error) => Err(error),
        };
        respond(version, answer).into()
    }))
}

fn sync_of(request: SyncGroupRequest) -> group::Sync {
    let assignments = request.assignments.unwrap_or_default().into_iter();
    group::Sync {
        caller: Caller {
            member_id: MemberId(request.member_id),
            instance_id: request.group_instance_id.map(InstanceId),
            generation: request.generation_id,
        },
        protocol_type: request.protocol_type,
        protocol: request.protocol_name,
        assignments: assignments
            .map(|a| (MemberId(a.member_id), a.assignment))
            .collect(),
    }
}

/// The answer at `version`: the protocol type and name come from version 5, and only with an
/// assignment.
fn respond(version: i16, answer: Result<Synced, ErrorCode>) -> SyncGroupResponse {
    let response = SyncGroupResponse::default().throttle_time_ms(Some(0));
    match answer {
        Ok(synced) => response
            .error_code(ErrorCode::None.into())
            .protocol_type((version >= 5).then_some(synced.protocol_type))
            .protocol_name((version >= 5).then_some(synced.protocol))
            .assignment(synced.assignment),
        Err(error) => response.error_code(error.into()),
    }
}
