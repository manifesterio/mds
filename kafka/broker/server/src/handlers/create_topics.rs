//! CreateTopics.
use crate::handlers::{once, store_failure};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::{InvalidTopicName, TopicName};
use mds_kafka_broker_core::topic::Topic;
use mds_kafka_broker_storage::catalog::{CreateError, NewTopic};
use mds_kafka_protocol::create_topics_request::CreatableTopic;
use mds_kafka_protocol::create_topics_response::{CreatableTopicConfigs, CreatableTopicResult};
use mds_kafka_protocol::{CreateTopicsRequest, CreateTopicsResponse, ErrorCode};

/// The config sources DescribeConfigs names: a topic's own override, and the default.
const TOPIC_OVERRIDE: i8 = 1;
const DEFAULT: i8 = 5;

/// The most partitions one request may create, and the most records Kafka 3.9.1 writes for one
/// request: a topic and each of its partitions are one record each.
pub(crate) const MAX_PER_REQUEST: u64 = 10_000;

/// The message for configs that would not fit a topic's record.
pub(crate) const TOO_LARGE: &str = "The configs pass the 64 KiB that a topic's record may hold.";

/// Kafka 3.9.1's message when a request asks for more than [`MAX_PER_REQUEST`] partitions.
pub(crate) const TOO_MANY_PARTITIONS: &str = "Excessively large number of partitions per request.";

/// Creates each topic in its own catalog write and answers each one on its own. An existing name
/// answers TOPIC_ALREADY_EXISTS; an invalid name, count or config is refused before any write.
/// validate_only checks everything, the name being free included, and writes nothing.
///
/// As Kafka 3.9.1: a timeout of 0 or less answers REQUEST_TIMED_OUT for every topic and does
/// nothing; a request for more than 10,000 partitions, or 10,000 partitions and topics together,
/// answers POLICY_VIOLATION for every topic and does nothing; a name given twice answers
/// INVALID_REQUEST once; an existing name answers TOPIC_ALREADY_EXISTS before its arguments are
/// checked; -1 partitions is the cluster's count and a factor of -1 is described as 1; explicit
/// assignments give the count and are otherwise ignored.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: CreateTopicsRequest,
) -> CreateTopicsResponse {
    let topics = request.topics.unwrap_or_default();
    let validate_only = request.validate_only.unwrap_or(false);
    let mut results = Vec::with_capacity(topics.len());
    let asked =
        |t: &CreatableTopic| match (t.assignments.as_ref().map_or(0, Vec::len), t.num_partitions) {
            (0, -1) => u64::from(state.cluster().num_partitions),
            (0, n) => u64::try_from(n).unwrap_or(0),
            (n, _) => u64::try_from(n).unwrap_or(u64::MAX),
        };
    let partitions: u64 = topics.iter().map(asked).sum();
    let records = partitions + u64::try_from(topics.len()).unwrap_or(u64::MAX);
    let too_many = "Unable to perform excessively large batch operation.";
    let refusal = if request.timeout_ms <= 0 {
        Some((ErrorCode::RequestTimedOut, None))
    } else if partitions > MAX_PER_REQUEST {
        Some((ErrorCode::PolicyViolation, Some(TOO_MANY_PARTITIONS)))
    } else if records > MAX_PER_REQUEST {
        Some((ErrorCode::PolicyViolation, Some(too_many)))
    } else {
        None
    };
    if let Some((code, message)) = refusal {
        let refusals = topics
            .into_iter()
            .map(|t| refused(t.name, code, message.map(str::to_owned)));
        results.extend(refusals);
    } else {
        for (topic, twice) in once(topics, |t| t.name.clone()) {
            results.push(if twice {
                let message = Some("Duplicate topic name.".to_owned());
                refused(topic.name, ErrorCode::InvalidRequest, message)
            } else {
                create(state, topic, validate_only).await
            });
        }
    }
    CreateTopicsResponse::default()
        .throttle_time_ms(Some(0))
        .topics(Some(results))
}

async fn create(
    state: &BrokerState,
    asked: CreatableTopic,
    validate_only: bool,
) -> CreatableTopicResult {
    let catalog = state.catalog();
    let new = match new_topic(state, &asked) {
        Ok(new) => new,
        Err((code, message)) => {
            let name = TopicName::parse(&asked.name).ok();
            let taken = match name {
                Some(name) => catalog.by_name(&name).await.is_ok_and(|t| t.is_some()),
                None => false,
            };
            return if taken {
                exists(asked.name)
            } else {
                refused(asked.name, code, Some(message))
            };
        }
    };
    match catalog.create(new, validate_only).await {
        Ok(topic) => created(&topic),
        Err(CreateError::AlreadyExists) => exists(asked.name),
        Err(CreateError::TooLarge) => refused(
            asked.name,
            ErrorCode::InvalidConfig,
            Some(TOO_LARGE.to_owned()),
        ),
        Err(CreateError::Store(error)) => refused(
            asked.name,
            store_failure(&error, ErrorCode::RequestTimedOut),
            None,
        ),
    }
}

/// The topic `asked` describes, or the code and message that refuse it, checked in Kafka
/// 3.9.1's order.
fn new_topic(state: &BrokerState, asked: &CreatableTopic) -> Result<NewTopic, (ErrorCode, String)> {
    let invalid = |why| {
        (
            ErrorCode::InvalidTopicException,
            invalid_name(&asked.name, &why),
        )
    };
    let name = TopicName::parse(&asked.name).map_err(invalid)?;
    if name.is_internal() {
        let message = format!("Creation of internal topic {name} is prohibited.");
        return Err((ErrorCode::InvalidRequest, message));
    }
    let assigned = asked.assignments.as_deref().unwrap_or_default().len();
    let manual = |field| {
        let message =
            format!("A manual partition assignment was specified, but {field} was not set to -1.");
        Err((ErrorCode::InvalidRequest, message))
    };
    let partitions = match (assigned, asked.num_partitions) {
        _ if assigned > 0 && asked.replication_factor != -1 => return manual("replication factor"),
        (0, -1) => state.cluster().num_partitions,
        (0, n) => u32::try_from(n).ok().filter(|n| *n > 0).ok_or_else(|| {
            let message = "Number of partitions was set to an invalid non-positive value.";
            (ErrorCode::InvalidPartitions, message.to_owned())
        })?,
        (n, -1) => u32::try_from(n).unwrap_or(u32::MAX),
        _ => return manual("numPartitions"),
    };
    let replication_factor = match asked.replication_factor {
        -1 => 1,
        factor if factor > 0 => factor,
        _ => {
            let message =
                "Replication factor must be larger than 0, or -1 to use the default value.";
            return Err((ErrorCode::InvalidReplicationFactor, message.to_owned()));
        }
    };
    let mut configs = Vec::new();
    for config in asked.configs.iter().flatten() {
        let Some(value) = config.value.clone() else {
            let message = format!(
                "Null value not supported for topic configs: {}",
                config.name
            );
            return Err((ErrorCode::InvalidConfig, message));
        };
        configs.push((config.name.clone(), value));
    }
    let configs =
        ConfigOverrides::from_entries(configs).and_then(ConfigOverrides::without_remote_storage);
    Ok(NewTopic {
        name,
        partitions,
        replication_factor,
        configs: configs.map_err(|e| (ErrorCode::InvalidConfig, e.to_string()))?,
    })
}

/// Kafka 3.9.1's message for an invalid topic name.
pub(crate) fn invalid_name(name: &str, why: &InvalidTopicName) -> String {
    let why = match why {
        InvalidTopicName::Empty => "the empty string is not allowed".to_owned(),
        InvalidTopicName::Dots => format!("'{name}' is not allowed"),
        InvalidTopicName::TooLong(_) => {
            format!("the length of '{name}' is longer than the max allowed length 249")
        }
        InvalidTopicName::BadCharacter(_) => format!(
            "'{name}' contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'"
        ),
    };
    format!("Topic name is invalid: {why}")
}

/// The answer for a topic created, or that would be: its id, counts and all 36 configs.
fn created(topic: &Topic) -> CreatableTopicResult {
    let configs = topic.configs.described().into_iter().map(|config| {
        let source = if config.is_override {
            TOPIC_OVERRIDE
        } else {
            DEFAULT
        };
        CreatableTopicConfigs::default()
            .name(config.def.name.to_owned())
            .value(Some(config.value))
            .read_only(false)
            .config_source(source)
            .is_sensitive(false)
    });
    CreatableTopicResult::default()
        .name(topic.name.to_string())
        .topic_id(Some(topic.id.0))
        .error_code(0)
        .num_partitions(Some(i32::try_from(topic.partitions).unwrap_or(i32::MAX)))
        .replication_factor(Some(topic.replication_factor))
        .configs(Some(configs.collect()))
}

fn exists(name: String) -> CreatableTopicResult {
    let message = format!("Topic '{name}' already exists.");
    refused(name, ErrorCode::TopicAlreadyExists, Some(message))
}

fn refused(name: String, code: ErrorCode, message: Option<String>) -> CreatableTopicResult {
    CreatableTopicResult::default()
        .name(name)
        .topic_id(Some([0; 16]))
        .error_code(code.into())
        .error_message(message)
        .num_partitions(Some(-1))
        .replication_factor(Some(-1))
        .configs(Some(Vec::new()))
}
