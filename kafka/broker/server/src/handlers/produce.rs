//! Produce.
use super::store_failure;
use crate::dispatch::{Answer, Later};
use crate::state::{BrokerState, RequestContext};
use crate::writer::Stored;
use mds_kafka_broker_core::batch::CheckedBatch;
use mds_kafka_broker_core::ids::{TopicName, TopicPartition};
use mds_kafka_protocol::produce_request::PartitionProduceData;
use mds_kafka_protocol::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use mds_kafka_protocol::record::deflated;
use mds_kafka_protocol::{Body, ErrorCode, ProduceRequest, ProduceResponse};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout_at};

/// The least time an answer waits for its commits, whatever the request allows: a file waits up
/// to 250 ms before it is even put.
const LEAST_WAIT: Duration = Duration::from_secs(5);

/// A partition's answer, or the way to wait for it.
enum Pending {
    Now(ErrorCode),
    Queued(oneshot::Receiver<Stored>),
}

/// Checks each partition's batch and queues the good ones, in the order of the request, before
/// it returns, so that the connection can handle its next request while this one waits for its
/// commits. One partition's error never affects another's.
///
/// The answer comes when every partition has one, or when the request's `timeout_ms`, at least
/// 5 s, has passed, with REQUEST_TIMED_OUT for the partitions still waiting. A partition whose
/// run ended before its commit is answered NOT_LEADER_OR_FOLLOWER.
///
/// `acks` other than -1, 0 and 1 answers INVALID_REQUIRED_ACKS for every partition. A
/// transactional id, or a transactional batch anywhere in the request, answers
/// TRANSACTIONAL_ID_AUTHORIZATION_FAILED for every partition. With `acks=0` nothing is answered,
/// and an error found before queueing closes the connection, as Kafka 3.9.1 does.
pub async fn handle(state: &BrokerState, ctx: &RequestContext, request: ProduceRequest) -> Answer {
    let topics = request.topic_data.unwrap_or_default();
    let acks = request.acks;
    let transactional = request.transactional_id.is_some()
        || topics
            .iter()
            .flat_map(|topic| topic.partition_data.iter().flatten())
            .flat_map(|partition| partition.records.iter().flat_map(|frame| &frame.batches))
            .any(deflated::Batch::is_transactional);
    let refused = match acks {
        -1..=1 if transactional => Some(ErrorCode::TransactionalIdAuthorizationFailed),
        -1..=1 => None,
        _ => Some(ErrorCode::InvalidRequiredAcks),
    };
    if let Some(code) = refused {
        if acks == 0 {
            return Answer::Close;
        }
        let pending = topics
            .into_iter()
            .map(|topic| {
                let data = topic.partition_data.unwrap_or_default();
                (topic.name, refuse_all(&data, code))
            })
            .collect();
        return Answer::Later(answer(pending, Instant::now()));
    }
    let allowed = Duration::from_millis(u64::try_from(request.timeout_ms).unwrap_or(0));
    let deadline = Instant::now() + LEAST_WAIT.max(allowed);
    let mut pending = Vec::with_capacity(topics.len());
    for topic in topics {
        let data = topic.partition_data.unwrap_or_default();
        let partitions = queue(state, ctx, &topic.name, data).await;
        pending.push((topic.name, partitions));
    }
    if acks != 0 {
        return Answer::Later(answer(pending, deadline));
    }
    let failed = pending
        .iter()
        .flat_map(|(_, partitions)| partitions)
        .any(|(_, pending)| matches!(pending, Pending::Now(_)));
    if failed {
        Answer::Close
    } else {
        Answer::Nothing
    }
}

/// Checks and queues the batch of each partition of the topic `name`.
async fn queue(
    state: &BrokerState,
    ctx: &RequestContext,
    name: &str,
    data: Vec<PartitionProduceData>,
) -> Vec<(i32, Pending)> {
    let highest = data.iter().map(|p| p.index).max().unwrap_or(0);
    let found = match TopicName::parse(name) {
        Ok(name) => {
            let highest = u32::try_from(highest).unwrap_or(0);
            state.topics().find(&name, highest).await
        }
        Err(_) => Ok(None),
    };
    let topic = match found {
        Ok(Some(topic)) => topic,
        Ok(None) => return refuse_all(&data, ErrorCode::UnknownTopicOrPartition),
        Err(error) => {
            let code = store_failure(&error, ErrorCode::KafkaStorageError);
            return refuse_all(&data, code);
        }
    };
    data.into_iter()
        .map(|partition| {
            let index = partition.index;
            let Some(at) = u32::try_from(index)
                .ok()
                .filter(|&p| p < topic.partitions)
                .map(|partition| TopicPartition {
                    topic: topic.num,
                    partition,
                })
            else {
                return (index, Pending::Now(ErrorCode::UnknownTopicOrPartition));
            };
            let checked = CheckedBatch::check(partition.records, ctx.api_version, &topic.configs);
            let pending = match checked {
                Ok(batch) => Pending::Queued(state.writer().append(at, batch)),
                Err(code) => Pending::Now(code),
            };
            (index, pending)
        })
        .collect()
}

fn refuse_all(data: &[PartitionProduceData], code: ErrorCode) -> Vec<(i32, Pending)> {
    data.iter().map(|p| (p.index, Pending::Now(code))).collect()
}

/// The answer, once every partition has one or at `deadline`.
fn answer(pending: Vec<(String, Vec<(i32, Pending)>)>, deadline: Instant) -> Later {
    Later::new(async move {
        let mut responses = Vec::with_capacity(pending.len());
        for (name, partitions) in pending {
            let mut answered = Vec::with_capacity(partitions.len());
            for (index, pending) in partitions {
                let stored = match pending {
                    Pending::Now(code) => Err(code),
                    Pending::Queued(stored) => match timeout_at(deadline, stored).await {
                        Ok(Ok(stored)) => stored,
                        Ok(Err(_)) => Err(ErrorCode::NotLeaderOrFollower),
                        Err(_) => Err(ErrorCode::RequestTimedOut),
                    },
                };
                answered.push(partition_answer(index, stored));
            }
            let topic = TopicProduceResponse::default()
                .name(name)
                .partition_responses(Some(answered));
            responses.push(topic);
        }
        let response = ProduceResponse::default()
            .responses(Some(responses))
            .throttle_time_ms(Some(0))
            .node_endpoints(Some(Vec::new()));
        Body::from(response)
    })
}

fn partition_answer(index: i32, stored: Stored) -> PartitionProduceResponse {
    let (code, base_offset, log_start) = match stored {
        Ok(base_offset) => (ErrorCode::None, base_offset, 0),
        Err(code) => (code, -1, -1),
    };
    PartitionProduceResponse::default()
        .index(index)
        .error_code(code.into())
        .base_offset(base_offset)
        .log_append_time_ms(Some(-1))
        .log_start_offset(Some(log_start))
        .record_errors(Some(Vec::new()))
}
