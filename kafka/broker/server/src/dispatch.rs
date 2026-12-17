//! One request in, one answer out: chooses the handler by the kind of request.
use crate::handlers::{alter_configs, api_versions, create_partitions, create_topics};
use crate::handlers::{delete_topics, describe_cluster, describe_configs, find_coordinator};
use crate::handlers::{incremental_alter_configs, init_producer_id, metadata, produce};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::{ApiKey, ApiVersionsRequest, Body, ErrorCode};
use std::fmt;
use std::future::Future;
use std::pin::Pin;

/// A response that is not ready yet.
pub struct Later(Pin<Box<dyn Future<Output = Body> + Send>>);

impl Later {
    pub fn new(response: impl Future<Output = Body> + Send + 'static) -> Self {
        Self(Box::pin(response))
    }

    /// Waits for the response.
    pub async fn ready(self) -> Body {
        self.0.await
    }
}

impl fmt::Debug for Later {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Later")
    }
}

/// What the connection does with a request.
#[derive(Debug)]
pub enum Answer {
    /// Send this response, encoded at the request's version.
    Respond(Body),
    /// Send this response encoded at `api_version`, not the request's.
    RespondAt { api_version: i16, body: Body },
    /// Handle the connection's next request now, and send this response in its turn.
    Later(Later),
    /// Send nothing: a produce with `acks=0`.
    Nothing,
    /// Close the connection: for an API that is not advertised or that has no handler, and for a
    /// produce with `acks=0` that found an error.
    Close,
}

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
        Body::CreatePartitionsRequest(r) => create_partitions::handle(state, ctx, r).await.into(),
        Body::DescribeConfigsRequest(r) => describe_configs::handle(state, ctx, r).await.into(),
        Body::AlterConfigsRequest(r) => alter_configs::handle(state, ctx, r).await.into(),
        Body::IncrementalAlterConfigsRequest(r) => incremental_alter_configs::handle(state, ctx, r)
            .await
            .into(),
        Body::InitProducerIdRequest(r) => init_producer_id::handle(state, r).await.into(),
        Body::ProduceRequest(r) => return produce::handle(state, ctx, r).await,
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
