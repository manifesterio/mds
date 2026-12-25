//! LeaveGroup.
use super::ask_group;
use crate::handlers::{Answer, Later};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::group::{self, Leaving, Request};
use mds_kafka_broker_core::ids::{InstanceId, MemberId};
use mds_kafka_protocol::leave_group_response::MemberResponse;
use mds_kafka_protocol::{ErrorCode, LeaveGroupRequest, LeaveGroupResponse};

/// Versions 0 to 5. Versions 0 to 2 name one member and the answer's error is that member's; later
/// ones list members, and each gets its own code. Hands the members to the group to remove. An
/// error of the whole request, such as COORDINATOR_LOAD_IN_PROGRESS while the group is loading, is
/// the answer's error and no member has a code.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: LeaveGroupRequest,
) -> Answer {
    let version = ctx.api_version;
    let leaving = leaving_of(version, &request);
    let named: Vec<(String, Option<String>)> = leaving
        .iter()
        .map(|one| {
            let id = one.member_id.as_ref().map(|id| id.0.clone());
            (
                id.unwrap_or_default(),
                one.instance_id.as_ref().map(|id| id.0.clone()),
            )
        })
        .collect();
    let reply = ask_group(state, &request.group_id, Request::Leave(leaving)).await;
    Answer::Later(Later::new(async move {
        let results = match reply.wait().await {
            Ok(group::Answer::Leave(results)) => Ok(results),
            Ok(_) => Err(ErrorCode::UnknownServerError),
            Err(error) => Err(error),
        };
        respond(version, &named, results).into()
    }))
}

/// The members a request names: the one of versions 0 to 2, or the list of later versions.
fn leaving_of(version: i16, request: &LeaveGroupRequest) -> Vec<Leaving> {
    let named = |id: &str| {
        Some(id)
            .filter(|id| !id.is_empty())
            .map(|id| MemberId(id.to_owned()))
    };
    if version <= 2 {
        let id = request.member_id.as_deref().unwrap_or_default();
        return vec![Leaving {
            member_id: named(id),
            instance_id: None,
        }];
    }
    let members = request.members.iter().flatten();
    members
        .map(|member| Leaving {
            member_id: named(&member.member_id),
            instance_id: member.group_instance_id.clone().map(InstanceId),
        })
        .collect()
}

/// The answer at `version`, with `named` the member id and instance id each member was sent with.
fn respond(
    version: i16,
    named: &[(String, Option<String>)],
    results: Result<Vec<ErrorCode>, ErrorCode>,
) -> LeaveGroupResponse {
    let response = LeaveGroupResponse::default().throttle_time_ms(Some(0));
    let results = match results {
        Ok(results) => results,
        Err(error) => {
            let members = (version >= 3).then(Vec::new);
            return response.error_code(error.into()).members(members);
        }
    };
    if version <= 2 {
        let first = results.first().copied().unwrap_or_default();
        return response.error_code(first.into());
    }
    let members = named.iter().zip(results).map(|((id, instance), error)| {
        MemberResponse::default()
            .member_id(id.clone())
            .group_instance_id(instance.clone())
            .error_code(error.into())
    });
    response
        .error_code(ErrorCode::None.into())
        .members(Some(members.collect()))
}
