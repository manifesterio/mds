//! CreatePartitions.
use crate::handlers::topics::create_topics::{MAX_PER_REQUEST, TOO_MANY_PARTITIONS};
use crate::handlers::{once, store_failure};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::ids::TopicName;
use mds_kafka_broker_storage::catalog::GrowError;
use mds_kafka_protocol::create_partitions_request::CreatePartitionsTopic;
use mds_kafka_protocol::create_partitions_response::CreatePartitionsTopicResult;
use mds_kafka_protocol::{CreatePartitionsRequest, CreatePartitionsResponse, ErrorCode};

/// Grows each topic to the asked partition count; a count that is not above the current one
/// answers INVALID_PARTITIONS. Explicit assignments are accepted and ignored, but their number
/// must be the number of partitions added, as in Kafka 3.9.1. validate_only checks and writes
/// nothing.
///
/// As Kafka 3.9.1: a timeout of 0 or less answers REQUEST_TIMED_OUT and grows nothing; a topic
/// named twice answers INVALID_REQUEST. A topic that would take the partitions the request adds
/// past 10,000 answers POLICY_VIOLATION, where Kafka 3.9.1 fails with UNKNOWN_SERVER_ERROR.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: CreatePartitionsRequest,
) -> CreatePartitionsResponse {
    let topics = request.topics.unwrap_or_default();
    let mut results = Vec::with_capacity(topics.len());
    let mut room = MAX_PER_REQUEST;
    for (topic, twice) in once(topics, |t| t.name.clone()) {
        let (code, message) = if request.timeout_ms <= 0 {
            (ErrorCode::RequestTimedOut, None)
        } else if twice {
            (
                ErrorCode::InvalidRequest,
                Some("Duplicate topic name.".to_owned()),
            )
        } else {
            grow(state, &topic, request.validate_only, &mut room).await
        };
        let result = CreatePartitionsTopicResult::default()
            .name(topic.name)
            .error_code(code.into())
            .error_message(message);
        results.push(result);
    }
    CreatePartitionsResponse::default()
        .throttle_time_ms(0)
        .results(Some(results))
}

/// Grows one topic, with `room` the partitions the request may still add.
async fn grow(
    state: &BrokerState,
    topic: &CreatePartitionsTopic,
    validate_only: bool,
    room: &mut u64,
) -> (ErrorCode, Option<String>) {
    let Ok(name) = TopicName::parse(&topic.name) else {
        return (ErrorCode::UnknownTopicOrPartition, None);
    };
    let catalog = state.catalog();
    let count = u32::try_from(topic.count).unwrap_or(0);
    let current = match catalog.by_name(&name).await {
        Ok(Some(found)) => found.partitions,
        Ok(None) => return (ErrorCode::UnknownTopicOrPartition, None),
        Err(error) => return (store_failure(&error, ErrorCode::RequestTimedOut), None),
    };
    let added = count.saturating_sub(current);
    if u64::from(added) > *room {
        return (
            ErrorCode::PolicyViolation,
            Some(TOO_MANY_PARTITIONS.to_owned()),
        );
    }
    let assigned = topic.assignments.as_ref().map(Vec::len);
    if let Some(assigned) =
        assigned.filter(|n| added > 0 && usize::try_from(added).ok() != Some(*n))
    {
        let message = format!(
            "Attempted to add {added} additional partition(s), but only {assigned} assignment(s) \
             were specified."
        );
        return (ErrorCode::InvalidReplicaAssignment, Some(message));
    }
    *room -= u64::from(added);
    match catalog.grow(&name, count, validate_only).await {
        Ok(_) => (ErrorCode::None, None),
        Err(GrowError::NotFound) => (ErrorCode::UnknownTopicOrPartition, None),
        Err(GrowError::NotAGrowth { current }) if current == count => {
            let message = format!("Topic already has {current} partition(s).");
            (ErrorCode::InvalidPartitions, Some(message))
        }
        Err(GrowError::NotAGrowth { current }) => {
            let message = format!(
                "The topic {name} currently has {current} partition(s); {} would not be an \
                 increase.",
                topic.count
            );
            (ErrorCode::InvalidPartitions, Some(message))
        }
        Err(GrowError::Store(error)) => (store_failure(&error, ErrorCode::RequestTimedOut), None),
    }
}
