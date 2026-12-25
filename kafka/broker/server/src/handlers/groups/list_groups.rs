//! ListGroups.
use crate::handlers::{Answer, Later};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::list_groups_response::ListedGroup;
use mds_kafka_protocol::{ErrorCode, ListGroupsRequest, ListGroupsResponse};

/// The only group type this broker has.
const CLASSIC: &str = "classic";

/// Versions 0 to 5. Lists the groups this broker owns: the loaded ones as they are now, the
/// others as `groups` holds them. From version 4 it keeps only the states asked for, and from version
/// 5 only the type `classic`.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: ListGroupsRequest,
) -> Answer {
    let version = ctx.api_version;
    let live = state.live();
    let groups = state.groups().clone();
    Answer::Later(Later::new(async move {
        let response = ListGroupsResponse::default().throttle_time_ms(Some(0));
        let listed = match groups.list(&live).await {
            Ok(listed) => listed,
            Err(error) => {
                return response
                    .error_code(error.into())
                    .groups(Some(Vec::new()))
                    .into();
            }
        };
        let states: Vec<String> = request
            .states_filter
            .iter()
            .flatten()
            .map(|state| state.to_lowercase())
            .collect();
        let types: Vec<&String> = request.types_filter.iter().flatten().collect();
        let classic = types.is_empty() || types.iter().any(|t| t.eq_ignore_ascii_case(CLASSIC));
        let asked = |name: &str| states.is_empty() || states.contains(&name.to_lowercase());
        let kept = listed
            .into_iter()
            .filter(|(_, state, _)| classic && (version < 4 || asked(state.name())));
        let groups = kept.map(|(name, state, protocol_type)| {
            ListedGroup::default()
                .group_id(name)
                .protocol_type(protocol_type)
                .group_state((version >= 4).then(|| state.name().to_owned()))
                .group_type((version >= 5).then(|| CLASSIC.to_owned()))
        });
        response
            .error_code(ErrorCode::None.into())
            .groups(Some(groups.collect()))
            .into()
    }))
}
