//! DescribeGroups.
use super::{GROUP_OPERATIONS, MAX_GROUP_ID_BYTES};
use crate::groups::Reply;
use crate::handlers::{Answer, Later, authorized};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::group::Described;
use mds_kafka_protocol::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use mds_kafka_protocol::{DescribeGroupsRequest, DescribeGroupsResponse, ErrorCode};

/// Versions 0 to 5. Answers each group id on its own: a group that does not exist is Dead
/// with no error. Asks the group to describe itself, so a group that is not yet loaded is loaded
/// first. A group this broker does not own, or that cannot be loaded, answers its code with an
/// empty state. A Stable group shows its protocol and each member's subscription and assignment;
/// a group in another state shows neither.
///
/// Answers `Answer::Later`, so that the connection handles its next request while a group loads.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: DescribeGroupsRequest,
) -> Answer {
    let version = ctx.api_version;
    let operations = (version >= 3).then(|| {
        let asked = request.include_authorized_operations.unwrap_or_default();
        authorized(asked, GROUP_OPERATIONS)
    });
    let live = state.live();
    let mut replies = Vec::new();
    for name in request.groups.unwrap_or_default() {
        let reply = if name.len() > MAX_GROUP_ID_BYTES {
            Reply::refused(ErrorCode::InvalidGroupId)
        } else {
            state.groups().describe(&live, &name).await
        };
        replies.push((name, reply));
    }
    Answer::Later(Later::new(async move {
        let mut groups = Vec::new();
        for (name, reply) in replies {
            let group = described(version, name, reply.wait().await);
            groups.push(group.authorized_operations(operations));
        }
        let response = DescribeGroupsResponse::default().throttle_time_ms(Some(0));
        response.groups(Some(groups)).into()
    }))
}

/// One group's answer at `version`: the instance ids of members come from version 4.
fn described(version: i16, name: String, answer: Result<Described, ErrorCode>) -> DescribedGroup {
    let group = DescribedGroup::default()
        .group_id(name)
        .members(Some(Vec::new()));
    let described = match answer {
        Ok(described) => described,
        Err(error) => return group.error_code(error.into()),
    };
    let members = described.members.into_iter().map(|member| {
        DescribedGroupMember::default()
            .member_id(member.id.0)
            .group_instance_id(member.instance_id.filter(|_| version >= 4).map(|id| id.0))
            .client_id(member.client_id)
            .client_host(member.host)
            .member_metadata(member.subscription)
            .member_assignment(member.assignment)
    });
    group
        .error_code(ErrorCode::None.into())
        .group_state(described.state.name().to_owned())
        .protocol_type(described.protocol_type)
        .protocol_data(described.protocol)
        .members(Some(members.collect()))
}
