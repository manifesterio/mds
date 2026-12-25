//! DeleteGroups.
use super::ask_named;
use crate::handlers::{Answer, Later};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::group::{self, Request};
use mds_kafka_protocol::delete_groups_response::DeletableGroupResult;
use mds_kafka_protocol::{DeleteGroupsRequest, DeleteGroupsResponse, ErrorCode};
use std::collections::BTreeSet;

/// Versions 0 to 2. Drops repeated group ids and answers each on its own: the group id may be
/// empty. Asks the group to delete itself, which it does only when it is Empty, otherwise it answers
/// NON_EMPTY_GROUP; a group that does not exist answers GROUP_ID_NOT_FOUND. While the group is
/// loading it answers COORDINATOR_LOAD_IN_PROGRESS.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    _ctx: &RequestContext,
    request: DeleteGroupsRequest,
) -> Answer {
    let mut seen = BTreeSet::new();
    let names = request.groups_names.unwrap_or_default();
    let mut replies = Vec::new();
    for name in names.into_iter().filter(|name| seen.insert(name.clone())) {
        let reply = ask_named(state, &name, Request::Delete).await;
        replies.push((name, reply));
    }
    Answer::Later(Later::new(async move {
        let mut results = Vec::new();
        for (name, reply) in replies {
            let error = match reply.wait().await {
                Ok(group::Answer::Delete(error)) | Err(error) => error,
                Ok(_) => ErrorCode::UnknownServerError,
            };
            let result = DeletableGroupResult::default().group_id(name);
            results.push(result.error_code(error.into()));
        }
        let mut response = DeleteGroupsResponse::default().results(Some(results));
        response.throttle_time_ms = 0;
        response.into()
    }))
}
