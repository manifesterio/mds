//! DescribeConfigs.
use crate::handlers::store_failure;
use crate::handlers::topics::create_topics::invalid_name;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::broker_configs::broker_configs;
use mds_kafka_broker_core::configs::ConfigKind;
use mds_kafka_broker_core::ids::TopicName;
use mds_kafka_broker_core::topic::Topic;
use mds_kafka_protocol::describe_configs_request::DescribeConfigsResource;
use mds_kafka_protocol::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult, DescribeConfigsSynonym,
};
use mds_kafka_protocol::{DescribeConfigsRequest, DescribeConfigsResponse, ErrorCode};

/// The resource types served.
pub(crate) const TOPIC: i8 = 2;
pub(crate) const BROKER: i8 = 4;
pub(crate) const BROKER_LOGGER: i8 = 8;

/// Where a value comes from, as DescribeConfigs numbers the sources.
const TOPIC_CONFIG: i8 = 1;
const STATIC_BROKER_CONFIG: i8 = 4;
const DEFAULT_CONFIG: i8 = 5;
const BROKER_LOGGER_CONFIG: i8 = 6;

/// What a request asks of each config.
struct Asked<'a> {
    /// The names asked; all when `None` or empty.
    names: Option<&'a [String]>,
    synonyms: bool,
    documentation: bool,
}

impl Asked<'_> {
    fn wants(&self, name: &str) -> bool {
        self.names
            .is_none_or(|names| names.is_empty() || names.iter().any(|n| n == name))
    }
}

/// A config's synonym: its name, value and source.
type Synonym<'a> = (&'a str, Option<&'a str>, i8);

type Outcome = (
    ErrorCode,
    Option<String>,
    Vec<DescribeConfigsResourceResult>,
);

/// Describes each resource on its own, the topics from one batched lookup. A topic lists its 36
/// configs with the defaults filled in; a broker lists Kafka 3.9.1's broker configs at their
/// defaults, but for its own id, rack and listener and the cluster's partition count and
/// auto-creation; a broker logger lists the root logger. Broker resources make no call.
///
/// As Kafka 3.9.1: a resource of a type not served refuses every resource of the request with
/// INVALID_REQUEST; an empty list of names asks for all; a topic or broker described answers the
/// message `""`; at version 0 every config answers that it is not a default.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: DescribeConfigsRequest,
) -> DescribeConfigsResponse {
    let resources = request.resources.unwrap_or_default();
    let served = [TOPIC, BROKER, BROKER_LOGGER];
    let known = resources.iter().all(|r| served.contains(&r.resource_type));
    let topics = resources
        .iter()
        .filter(|r| known && r.resource_type == TOPIC);
    let names: Vec<TopicName> = topics
        .filter_map(|r| TopicName::parse(&r.resource_name).ok())
        .collect();
    let mut found = state.catalog().by_names(&names).await.map(Vec::into_iter);
    let mut results = Vec::with_capacity(resources.len());
    for resource in &resources {
        let asked = Asked {
            names: resource.configuration_keys.as_deref(),
            synonyms: request.include_synonyms.unwrap_or(false),
            documentation: request.include_documentation.unwrap_or(false),
        };
        let (code, message, configs) = match resource.resource_type {
            _ if !known => refused(&ErrorCode::InvalidRequest.to_string()),
            TOPIC => match (TopicName::parse(&resource.resource_name), found.as_mut()) {
                (Err(why), _) => {
                    let message = invalid_name(&resource.resource_name, &why);
                    (ErrorCode::InvalidTopicException, Some(message), Vec::new())
                }
                (Ok(_), Ok(found)) => match found.next().flatten() {
                    Some(topic) => described(topic_configs(&topic, &asked)),
                    None => (
                        ErrorCode::UnknownTopicOrPartition,
                        Some(String::new()),
                        Vec::new(),
                    ),
                },
                (Ok(_), Err(error)) => {
                    let code = store_failure(error, ErrorCode::RequestTimedOut);
                    (code, None, Vec::new())
                }
            },
            BROKER => broker(state, resource, &asked),
            _ => logger(state, resource, &asked),
        };
        let result = DescribeConfigsResult::default()
            .error_code(code.into())
            .error_message(message)
            .resource_type(resource.resource_type)
            .resource_name(resource.resource_name.clone())
            .configs(Some(configs));
        results.push(result);
    }
    DescribeConfigsResponse::default()
        .throttle_time_ms(0)
        .results(Some(results))
}

fn described(configs: Vec<DescribeConfigsResourceResult>) -> Outcome {
    (ErrorCode::None, Some(String::new()), configs)
}

fn refused(message: &str) -> Outcome {
    (
        ErrorCode::InvalidRequest,
        Some(message.to_owned()),
        Vec::new(),
    )
}

/// The broker resource: this broker's configs by its id, or by an empty name the cluster-wide
/// changes, of which there are none.
fn broker(state: &BrokerState, resource: &DescribeConfigsResource, asked: &Asked) -> Outcome {
    let name = &resource.resource_name;
    let node = state.node_id().0;
    match name.parse::<i32>() {
        _ if name.is_empty() => described(Vec::new()),
        Err(_) => refused(&format!("Broker id must be an integer, but it is: {name}")),
        Ok(id) if id != node => refused(&format!(
            "Unexpected broker id, expected {node} or empty string, but received {name}"
        )),
        Ok(_) => described(broker_configs_of(state, asked)),
    }
}

/// Kafka 3.9.1's broker configs at their defaults, but for the settings that this broker or the
/// cluster really has, which are described as set in the broker's configuration.
fn broker_configs_of(state: &BrokerState, asked: &Asked) -> Vec<DescribeConfigsResourceResult> {
    let (this, cluster) = (state.this(), state.cluster());
    let protocol = if state.tls().is_some() {
        "SSL"
    } else {
        "PLAINTEXT"
    };
    let actual = |name: &str| match name {
        "node.id" | "broker.id" => Some(this.node_id.0.to_string()),
        "broker.rack" => this.zone.as_ref().map(ToString::to_string),
        "advertised.listeners" => Some(format!("{protocol}://{}:{}", this.host, this.port)),
        "num.partitions" => Some(cluster.num_partitions.to_string()),
        "auto.create.topics.enable" => Some(cluster.auto_create.to_string()),
        _ => None,
    };
    let wanted = broker_configs().filter(|def| asked.wants(def.name));
    let configs = wanted.map(|def| {
        let set = actual(def.name).filter(|value| Some(value.as_str()) != def.default);
        let mut synonyms: Vec<Synonym> = Vec::new();
        synonyms.extend(
            set.as_deref()
                .map(|v| (def.name, Some(v), STATIC_BROKER_CONFIG)),
        );
        synonyms.extend(def.default.map(|d| (def.name, Some(d), DEFAULT_CONFIG)));
        let source = synonyms.first().map_or(DEFAULT_CONFIG, |s| s.2);
        let value = set.as_deref().or(def.default);
        config(def.name, value, source, &synonyms, asked)
            .read_only(def.read_only)
            .is_sensitive(def.kind == ConfigKind::Password)
            .config_type(Some(def.kind as i8))
    });
    configs.collect()
}

/// The broker-logger resource of this broker: the root logger, at INFO.
fn logger(state: &BrokerState, resource: &DescribeConfigsResource, asked: &Asked) -> Outcome {
    let name = &resource.resource_name;
    let node = state.node_id().0;
    match name.parse::<i32>() {
        _ if name.is_empty() => refused("Broker id must not be empty"),
        Err(_) => refused(&format!("Broker id must be an integer, but it is: {name}")),
        Ok(id) if id != node => refused(&format!(
            "Unexpected broker id, expected {node} but received {name}"
        )),
        Ok(_) => {
            let root = config("root", Some("INFO"), BROKER_LOGGER_CONFIG, &[], asked)
                .documentation(asked.documentation.then(String::new));
            described([root].into_iter().filter(|_| asked.wants("root")).collect())
        }
    }
}

/// A topic's configs: its override, if it has one, comes first among the synonyms, then the
/// broker config whose default it otherwise takes.
fn topic_configs(topic: &Topic, asked: &Asked) -> Vec<DescribeConfigsResourceResult> {
    let wanted = topic.configs.described().into_iter();
    let wanted = wanted.filter(|c| asked.wants(c.def.name));
    let configs = wanted.map(|c| {
        let def = c.def;
        let mut synonyms: Vec<Synonym> = Vec::new();
        if c.is_override {
            synonyms.push((def.name, Some(c.value.as_str()), TOPIC_CONFIG));
        }
        if !def.synonym.is_empty() {
            synonyms.push((def.synonym, Some(def.default), DEFAULT_CONFIG));
        }
        let source = if c.is_override {
            TOPIC_CONFIG
        } else {
            DEFAULT_CONFIG
        };
        config(def.name, Some(c.value.as_str()), source, &synonyms, asked)
            .config_type(Some(def.kind as i8))
            .documentation(asked.documentation.then(|| def.documentation().to_owned()))
    });
    configs.collect()
}

/// One config, writable and not sensitive, of unknown type and with no documentation until the
/// caller says otherwise. Every version's fields are filled in; each version encodes its own.
fn config(
    name: &str,
    value: Option<&str>,
    source: i8,
    synonyms: &[Synonym],
    asked: &Asked,
) -> DescribeConfigsResourceResult {
    let synonyms = synonyms
        .iter()
        .filter(|_| asked.synonyms)
        .map(|(name, value, source)| {
            DescribeConfigsSynonym::default()
                .name((*name).to_owned())
                .value(value.map(str::to_owned))
                .source(*source)
        });
    DescribeConfigsResourceResult::default()
        .name(name.to_owned())
        .value(value.map(str::to_owned))
        .read_only(false)
        .is_default(Some(false))
        .config_source(Some(source))
        .is_sensitive(false)
        .synonyms(Some(synonyms.collect()))
        .config_type(Some(0))
}
