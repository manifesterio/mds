//! DeleteTopics.
use crate::handlers::{once, store_failure};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::ids::{TopicId, TopicName};
use mds_kafka_broker_storage::catalog::DeleteError;
use mds_kafka_protocol::delete_topics_response::DeletableTopicResult;
use mds_kafka_protocol::{DeleteTopicsRequest, DeleteTopicsResponse, ErrorCode};

const ZERO: [u8; 16] = [0; 16];

/// Deletes each topic, named or by id, in its own catalog write; one that does not exist answers
/// UNKNOWN_TOPIC_OR_PARTITION or UNKNOWN_TOPIC_ID.
///
/// As Kafka 3.9.1: a timeout of 0 or less answers REQUEST_TIMED_OUT and deletes nothing; a name
/// or id given twice, both a name and an id, or neither answers INVALID_REQUEST. A delete that
/// cannot reach pulicat answers REQUEST_TIMED_OUT.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: DeleteTopicsRequest,
) -> DeleteTopicsResponse {
    let asked: Vec<(Option<String>, [u8; 16])> = match request.topics {
        Some(topics) if ctx.api_version >= 6 => {
            topics.into_iter().map(|t| (t.name, t.topic_id)).collect()
        }
        _ => {
            let names = request.topic_names.unwrap_or_default().into_iter();
            names.map(|name| (Some(name), ZERO)).collect()
        }
    };
    let mut results = Vec::with_capacity(asked.len());
    for ((name, id), twice) in once(asked, |(name, id)| name.clone().ok_or(*id)) {
        let invalid = match (&name, id == ZERO) {
            (Some(_), true) if twice => Some("Duplicate topic name."),
            (None, false) if twice => Some("Duplicate topic id."),
            (Some(_), false) => Some("You may not specify both topic name and topic id."),
            (None, true) => Some("Neither topic name nor id were specified."),
            _ => None,
        };
        let refusal = match invalid {
            _ if request.timeout_ms <= 0 => Some((ErrorCode::RequestTimedOut, None)),
            invalid => invalid.map(|message| (ErrorCode::InvalidRequest, Some(message))),
        };
        results.push(match refusal {
            Some((code, message)) => result(name, id, code, message.map(str::to_owned)),
            None => delete(state, name, id).await,
        });
    }
    DeleteTopicsResponse::default()
        .throttle_time_ms(Some(0))
        .responses(Some(results))
}

/// Looks the topic up by `name`, or by `id` when there is no name, and deletes it.
async fn delete(state: &BrokerState, name: Option<String>, id: [u8; 16]) -> DeletableTopicResult {
    let catalog = state.catalog();
    let found = match &name {
        Some(name) => match TopicName::parse(name) {
            Ok(name) => catalog.by_name(&name).await,
            Err(_) => Ok(None),
        },
        None => catalog.by_id(TopicId(id)).await,
    };
    let missing = if name.is_some() {
        ErrorCode::UnknownTopicOrPartition
    } else {
        ErrorCode::UnknownTopicId
    };
    let code = match found {
        Ok(Some(topic)) => match catalog.delete(topic.num).await {
            Ok(()) => {
                return result(
                    Some(topic.name.to_string()),
                    topic.id.0,
                    ErrorCode::None,
                    None,
                );
            }
            Err(DeleteError::NotFound) => missing,
            Err(DeleteError::Store(error)) => store_failure(&error, ErrorCode::RequestTimedOut),
        },
        Ok(None) => missing,
        Err(error) => store_failure(&error, ErrorCode::RequestTimedOut),
    };
    let message = (code != ErrorCode::RequestTimedOut).then(|| code.to_string());
    result(name, id, code, message)
}

fn result(
    name: Option<String>,
    id: [u8; 16],
    code: ErrorCode,
    message: Option<String>,
) -> DeletableTopicResult {
    DeletableTopicResult::default()
        .name(name)
        .topic_id(Some(id))
        .error_code(code.into())
        .error_message(message)
}
