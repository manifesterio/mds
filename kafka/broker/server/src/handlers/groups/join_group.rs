//! JoinGroup.
use super::ask_group;
use crate::handlers::{Answer, Later};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::group::{self, Joined, Protocol, Refused, Request};
use mds_kafka_broker_core::ids::{InstanceId, MemberId};
use mds_kafka_protocol::join_group_response::JoinGroupResponseMember;
use mds_kafka_protocol::{ErrorCode, JoinGroupRequest, JoinGroupResponse};

/// Versions 0 to 9. Makes a fresh member id from the instance id or the client id, and hands the
/// join to the group, which parks it until the other members have rejoined. Version 0 has no
/// rebalance timeout, so the session timeout stands in for it. The connection handles its next
/// request meanwhile. An empty group id, or one of more than 1,000 bytes, answers
/// INVALID_GROUP_ID; a broker that is not the group's owner NOT_COORDINATOR; a group that is
/// loading COORDINATOR_LOAD_IN_PROGRESS.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: JoinGroupRequest,
) -> Answer {
    let version = ctx.api_version;
    let (group, sent) = (request.group_id.clone(), request.member_id.clone());
    let join = join_of(state, ctx, request);
    let reply = ask_group(state, &group, Request::Join(join)).await;
    Answer::Later(Later::new(async move {
        let answer = match reply.wait().await {
            Ok(group::Answer::Join(answer)) => answer,
            Ok(_) => Err(refused(ErrorCode::UnknownServerError, sent)),
            Err(error) => Err(refused(error, sent)),
        };
        respond(version, answer).into()
    }))
}

fn refused(error: ErrorCode, member_id: String) -> Refused {
    Refused { error, member_id }
}

fn join_of(state: &BrokerState, ctx: &RequestContext, request: JoinGroupRequest) -> group::Join {
    let client_id = ctx.client.client_id.clone().unwrap_or_default();
    let base = request.group_instance_id.as_ref().unwrap_or(&client_id);
    let protocols = request.protocols.unwrap_or_default().into_iter();
    group::Join {
        version: ctx.api_version,
        fresh_id: state.groups().fresh_member_id(base),
        member_id: Some(request.member_id)
            .filter(|id| !id.is_empty())
            .map(MemberId),
        instance_id: request.group_instance_id.map(InstanceId),
        client_id,
        host: format!("/{}", ctx.client.address),
        session_ms: request.session_timeout_ms,
        rebalance_ms: request
            .rebalance_timeout_ms
            .unwrap_or(request.session_timeout_ms),
        protocol_type: request.protocol_type,
        protocols: protocols
            .map(|p| Protocol {
                name: p.name,
                metadata: p.metadata,
            })
            .collect(),
    }
}

/// The answer at `version`. An error has generation -1, no leader, no protocol and no members;
/// the protocol type and name are null from version 7, the name empty before.
fn respond(version: i16, answer: Result<Joined, Refused>) -> JoinGroupResponse {
    let response = JoinGroupResponse::default().throttle_time_ms(Some(0));
    match answer {
        Ok(joined) => {
            let members = joined.members.into_iter().map(|member| {
                JoinGroupResponseMember::default()
                    .member_id(member.id.0)
                    .group_instance_id(member.instance_id.map(|id| id.0))
                    .metadata(member.metadata)
            });
            response
                .error_code(ErrorCode::None.into())
                .generation_id(joined.generation)
                .protocol_type((version >= 7).then_some(joined.protocol_type))
                .protocol_name(Some(joined.protocol))
                .leader(joined.leader.0)
                .skip_assignment((version >= 9).then_some(joined.skip_assignment))
                .member_id(joined.member_id.0)
                .members(Some(members.collect()))
        }
        Err(refused) => response
            .error_code(refused.error.into())
            .generation_id(-1)
            .protocol_name((version < 7).then(String::new))
            .skip_assignment((version >= 9).then_some(false))
            .member_id(refused.member_id)
            .members(Some(Vec::new())),
    }
}
