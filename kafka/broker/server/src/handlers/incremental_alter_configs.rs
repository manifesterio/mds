//! IncrementalAlterConfigs, and the checks it shares with AlterConfigs.
use crate::handlers::describe_configs::{BROKER, BROKER_LOGGER, TOPIC};
use crate::handlers::topics::create_topics::{TOO_LARGE, invalid_name};
use crate::handlers::{repeated, store_failure};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::configs::{ConfigChange, ConfigOverrides};
use mds_kafka_broker_core::ids::TopicName;
use mds_kafka_broker_storage::catalog::AlterError;
use mds_kafka_protocol::incremental_alter_configs_response::AlterConfigsResourceResponse;
use mds_kafka_protocol::{
    ErrorCode, IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse,
};

/// The operations, by code.
pub(crate) const SET: i8 = 0;
const DELETE: i8 = 1;
const APPEND: i8 = 2;
const SUBTRACT: i8 = 3;

/// One resource to alter, as both alter APIs give it.
pub(crate) struct Resource {
    pub kind: i8,
    pub name: String,
    /// Each config's name, operation and value.
    pub configs: Vec<(String, i8, Option<String>)>,
    /// Another resource of the request has the same type and name.
    pub twice: bool,
}

/// Applies set, delete, append and subtract to the configs of each topic resource, one catalog
/// write each, and answers each resource on its own. Broker and broker-logger resources of this
/// broker are accepted and ignored without a call. validate_only checks and writes nothing.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: IncrementalAlterConfigsRequest,
) -> IncrementalAlterConfigsResponse {
    let resources = request.resources.unwrap_or_default();
    let twice = repeated(&resources, |r| (r.resource_type, r.resource_name.clone()));
    let mut responses = Vec::with_capacity(resources.len());
    for resource in resources {
        let configs = resource.configs.unwrap_or_default().into_iter();
        let asked = Resource {
            kind: resource.resource_type,
            twice: twice.contains(&(resource.resource_type, resource.resource_name.clone())),
            name: resource.resource_name,
            configs: configs
                .map(|c| (c.name, c.config_operation, c.value))
                .collect(),
        };
        let response = AlterConfigsResourceResponse::default()
            .resource_type(asked.kind)
            .resource_name(asked.name.clone());
        let (code, message) = alter(state, asked, false, request.validate_only).await;
        responses.push(response.error_code(code.into()).error_message(message));
    }
    IncrementalAlterConfigsResponse::default()
        .throttle_time_ms(0)
        .responses(Some(responses))
}

/// Alters one resource, checked in Kafka 3.9.1's order, and returns the code and message to
/// answer. `replace`, for AlterConfigs, makes the configs named a topic's only overrides and
/// serves no broker loggers.
pub(crate) async fn alter(
    state: &BrokerState,
    resource: Resource,
    replace: bool,
    validate_only: bool,
) -> (ErrorCode, Option<String>) {
    let refused = |message: String| (ErrorCode::InvalidRequest, Some(message));
    let names: Vec<&str> = resource.configs.iter().map(|c| c.0.as_str()).collect();
    let nulls = resource
        .configs
        .iter()
        .filter(|c| c.1 != DELETE && c.2.is_none());
    let nulls: Vec<&str> = nulls.map(|c| c.0.as_str()).collect();
    let served: &[i8] = if replace {
        &[TOPIC, BROKER]
    } else {
        &[TOPIC, BROKER, BROKER_LOGGER]
    };
    if resource.twice {
        return refused("Each resource must appear at most once.".to_owned());
    }
    if !repeated(&names, |name| *name).is_empty() {
        return refused("Error due to duplicate config keys".to_owned());
    }
    if !nulls.is_empty() {
        return refused(format!(
            "Null value not supported for : {}",
            nulls.join(", ")
        ));
    }
    if !served.contains(&resource.kind) {
        return refused(format!("Unknown resource type {}", resource.kind));
    }
    let mut changes = Vec::with_capacity(resource.configs.len());
    for (name, operation, value) in resource.configs {
        let change = match (operation, value) {
            (DELETE, _) => ConfigChange::Reset,
            (SET, Some(value)) => ConfigChange::Set(value),
            (APPEND, Some(value)) => ConfigChange::Append(value),
            (SUBTRACT, Some(value)) => ConfigChange::Subtract(value),
            _ => return (ErrorCode::UnknownServerError, None),
        };
        changes.push((name, change));
    }
    let (name, node) = (&resource.name, state.node_id().0);
    let id = name.parse::<i32>();
    match resource.kind {
        TOPIC => alter_topic(state, name, &changes, replace, validate_only).await,
        BROKER if name.is_empty() => (ErrorCode::None, None),
        _ if id.is_err() => refused(format!("Node id must be an integer, but it is: {name}")),
        BROKER if id != Ok(node) => refused(format!(
            "Unexpected broker id, expected {node}, but received {name}"
        )),
        // Kafka 3.9.1 names its own id twice here.
        _ if id != Ok(node) => refused(format!(
            "Unexpected node id. Expected {node}, but received {node}"
        )),
        _ => (ErrorCode::None, None),
    }
}

async fn alter_topic(
    state: &BrokerState,
    name: &str,
    changes: &[(String, ConfigChange)],
    replace: bool,
    validate_only: bool,
) -> (ErrorCode, Option<String>) {
    let topic = match TopicName::parse(name) {
        Ok(topic) => topic,
        Err(_) if name.is_empty() => {
            let message = "Default topic resources are not allowed.".to_owned();
            return (ErrorCode::InvalidRequest, Some(message));
        }
        Err(why) => {
            return (
                ErrorCode::InvalidTopicException,
                Some(invalid_name(name, &why)),
            );
        }
    };
    let none = ConfigOverrides::default();
    let change = |current: &ConfigOverrides| {
        let base = if replace { &none } else { current };
        base.with_changes(changes)
            .and_then(ConfigOverrides::without_remote_storage)
    };
    match state
        .catalog()
        .alter_configs(&topic, change, validate_only)
        .await
    {
        Ok(_) => (ErrorCode::None, None),
        Err(AlterError::NotFound) => {
            let message = format!("The topic '{name}' does not exist.");
            (ErrorCode::UnknownTopicOrPartition, Some(message))
        }
        Err(AlterError::Config(error)) => (ErrorCode::InvalidConfig, Some(error.to_string())),
        Err(AlterError::TooLarge) => (ErrorCode::InvalidConfig, Some(TOO_LARGE.to_owned())),
        Err(AlterError::Store(error)) => (store_failure(&error, ErrorCode::RequestTimedOut), None),
    }
}
