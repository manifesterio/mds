//! One request in, one answer out: chooses the handler by the kind of request.
use crate::handlers::groups::describe_groups;
use crate::handlers::groups::{
    delete_groups, list_groups, offset_commit, offset_delete, offset_fetch,
};
use crate::handlers::groups::{find_coordinator, heartbeat, join_group, leave_group, sync_group};
use crate::handlers::list_offsets;
use crate::handlers::produce;
use crate::handlers::topics::{create_partitions, create_topics, delete_records, delete_topics};
use crate::handlers::{Answer, fetch, incremental_alter_configs, init_producer_id, metadata};
use crate::handlers::{alter_configs, api_versions, describe_cluster, describe_configs};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::{ApiKey, ApiVersionsRequest, Body, ErrorCode};

/// Runs the handler for `body`. A request with no handler answers `Close`; every other error is
/// in the response.
pub async fn dispatch(state: &BrokerState, ctx: &RequestContext, body: Body) -> Answer {
    Answer::Respond(match body {
        Body::ApiVersionsRequest(_) => api_versions::handle().into(),
        Body::MetadataRequest(r) => metadata::handle(state, ctx, r).await.into(),
        Body::FindCoordinatorRequest(r) => find_coordinator::handle(state, ctx, r).await.into(),
        Body::DescribeClusterRequest(r) => describe_cluster::handle(state, ctx, r).await.into(),
        Body::CreateTopicsRequest(r) => create_topics::handle(state, ctx, r).await.into(),
        Body::DeleteTopicsRequest(r) => delete_topics::handle(state, ctx, r).await.into(),
        Body::DeleteRecordsRequest(r) => delete_records::handle(state, ctx, r).await.into(),
        Body::CreatePartitionsRequest(r) => create_partitions::handle(state, ctx, r).await.into(),
        Body::DescribeConfigsRequest(r) => describe_configs::handle(state, ctx, r).await.into(),
        Body::AlterConfigsRequest(r) => alter_configs::handle(state, ctx, r).await.into(),
        Body::IncrementalAlterConfigsRequest(r) => incremental_alter_configs::handle(state, ctx, r)
            .await
            .into(),
        Body::InitProducerIdRequest(r) => init_producer_id::handle(state, r).await.into(),
        Body::ListOffsetsRequest(r) => list_offsets::handle(state, ctx, r).await.into(),
        Body::ProduceRequest(r) => return produce::handle(state, ctx, r).await,
        Body::FetchRequest(r) => return fetch::handle(state, ctx, r).await,
        Body::JoinGroupRequest(r) => return join_group::handle(state, ctx, r).await,
        Body::SyncGroupRequest(r) => return sync_group::handle(state, ctx, r).await,
        Body::HeartbeatRequest(r) => return heartbeat::handle(state, ctx, r).await,
        Body::LeaveGroupRequest(r) => return leave_group::handle(state, ctx, r).await,
        Body::DescribeGroupsRequest(r) => return describe_groups::handle(state, ctx, r).await,
        Body::OffsetCommitRequest(r) => return offset_commit::handle(state, ctx, r).await,
        Body::OffsetFetchRequest(r) => return offset_fetch::handle(state, ctx, r).await,
        Body::OffsetDeleteRequest(r) => return offset_delete::handle(state, ctx, r).await,
        Body::ListGroupsRequest(r) => return list_groups::handle(state, ctx, r).await,
        Body::DeleteGroupsRequest(r) => return delete_groups::handle(state, ctx, r).await,
        _ => return Answer::Close,
    })
}

/// The answer to a request of an advertised API at a version outside its range, which has no
/// decoded body: ApiVersions is answered in version 0 with UNSUPPORTED_VERSION and the supported
/// ranges; any other API closes the connection.
pub fn unsupported_version(api_key: i16) -> Answer {
    if api_key != ApiVersionsRequest::KEY {
        return Answer::Close;
    }
    let mut response = api_versions::handle();
    response.error_code = ErrorCode::UnsupportedVersion.into();
    if let Some(keys) = &mut response.api_keys {
        keys.retain(|key| key.api_key == api_key);
    }
    Answer::RespondAt {
        api_version: 0,
        body: response.into(),
    }
}
