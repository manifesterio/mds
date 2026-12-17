//! AlterConfigs.
use crate::handlers::incremental_alter_configs::{Resource, SET, alter};
use crate::handlers::repeated;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::alter_configs_response::AlterConfigsResourceResponse;
use mds_kafka_protocol::{AlterConfigsRequest, AlterConfigsResponse};

/// Replaces the configs of each topic resource: every config named is set and every other is
/// reset, in one catalog write per resource, and each resource is answered on its own. Broker
/// resources of this broker are accepted and ignored without a call; broker loggers are not
/// served, as in Kafka 3.9.1. validate_only checks and writes nothing.
///
/// A resource named twice answers INVALID_REQUEST, as IncrementalAlterConfigs does; Kafka 3.9.1
/// does not answer such a request.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: AlterConfigsRequest,
) -> AlterConfigsResponse {
    let resources = request.resources.unwrap_or_default();
    let twice = repeated(&resources, |r| (r.resource_type, r.resource_name.clone()));
    let mut responses = Vec::with_capacity(resources.len());
    for resource in resources {
        let configs = resource.configs.unwrap_or_default().into_iter();
        let asked = Resource {
            kind: resource.resource_type,
            twice: twice.contains(&(resource.resource_type, resource.resource_name.clone())),
            name: resource.resource_name,
            configs: configs.map(|c| (c.name, SET, c.value)).collect(),
        };
        let response = AlterConfigsResourceResponse::default()
            .resource_type(asked.kind)
            .resource_name(asked.name.clone());
        let (code, message) = alter(state, asked, true, request.validate_only).await;
        responses.push(response.error_code(code.into()).error_message(message));
    }
    AlterConfigsResponse::default()
        .throttle_time_ms(0)
        .responses(Some(responses))
}
