//! Produce.
use super::{Answer, Later, store_failure};
use crate::state::{BrokerState, RequestContext};
use crate::topics::ProduceTopic;
use crate::writer::Stored;
use mds_kafka_broker_core::batch::{CheckedBatch, Refused};
use mds_kafka_broker_core::ids::{TopicName, TopicPartition};
use mds_kafka_protocol::produce_request::PartitionProduceData;
use mds_kafka_protocol::produce_response::{
    BatchIndexAndErrorMessage, PartitionProduceResponse, TopicProduceResponse,
};
use mds_kafka_protocol::record::deflated;
use mds_kafka_protocol::{Body, ErrorCode, ProduceRequest, ProduceResponse};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout_at};

/// The least time an answer waits for its commits, whatever the request allows: a file waits up
/// to 250 ms before it is even put.
const LEAST_WAIT: Duration = Duration::from_secs(5);

/// A partition's answer, or the way to wait for it, with the time a `LogAppendTime` topic stamped
/// and where the log started, as the broker held it, when the batch was queued.
enum Pending {
    Now(Refused),
    Queued(oneshot::Receiver<Stored>, Option<i64>, u64),
}

/// Reads the topics of the request together, then checks each partition's batch and queues the
/// good ones, in the order of the request, before it returns, so that the connection can handle
/// its next request while this one waits for its commits. One partition's error never affects
/// another's. Each queued batch takes a share of the request's room in the read gate to the writer,
/// which keeps it until the batch is stored or refused, even past the answer.
///
/// The answer comes when every partition has one, or when the request's `timeout_ms`, at least
/// 5 s, has passed, with REQUEST_TIMED_OUT for the partitions still waiting. A partition whose
/// run ended before its commit is answered NOT_LEADER_OR_FOLLOWER.
///
/// `acks` other than -1, 0 and 1 answers INVALID_REQUIRED_ACKS for every partition. A
/// transactional id, or a transactional batch first in a partition's records (Kafka 3.9.1 looks no
/// further), answers TRANSACTIONAL_ID_AUTHORIZATION_FAILED for every partition. With `acks=0`
/// nothing is answered, and an error found before queueing closes the connection, as Kafka 3.9.1
/// does.
pub async fn handle(state: &BrokerState, ctx: &RequestContext, request: ProduceRequest) -> Answer {
    let topics = request.topic_data.unwrap_or_default();
    let acks = request.acks;
    let transactional = request.transactional_id.is_some()
        || topics
            .iter()
            .flat_map(|topic| topic.partition_data.iter().flatten())
            .filter_map(|partition| partition.records.as_ref()?.batches.first())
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
    let wanted: Vec<Option<(TopicName, u32)>> = topics
        .iter()
        .map(|topic| {
            let name = TopicName::parse(&topic.name).ok()?;
            let partitions = topic.partition_data.iter().flatten();
            let highest = partitions.map(|p| p.index).max().unwrap_or(0);
            Some((name, u32::try_from(highest).unwrap_or(0)))
        })
        .collect();
    let asked: Vec<(TopicName, u32)> = wanted.iter().flatten().cloned().collect();
    let mut found = match state.topics().find(&asked).await {
        Ok(found) => Ok(found.into_iter()),
        Err(error) => Err(store_failure(&error, ErrorCode::KafkaStorageError)),
    };
    let now_ms = i64::try_from(state.wall().now_ms()).unwrap_or(i64::MAX);
    let mut pending = Vec::with_capacity(topics.len());
    for (topic, wanted) in topics.into_iter().zip(&wanted) {
        let data = topic.partition_data.unwrap_or_default();
        let this = match (&mut found, wanted) {
            (_, None) => Ok(None),
            (Ok(found), Some(_)) => Ok(found.next().flatten()),
            (Err(code), Some(_)) => Err(*code),
        };
        let partitions = match this {
            Ok(Some(this)) => queue(state, ctx, &this, data, now_ms),
            Ok(None) => refuse_all(&data, ErrorCode::UnknownTopicOrPartition),
            Err(code) => refuse_all(&data, code),
        };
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

/// Checks and queues the batch of each partition of `topic`, stamping at `now_ms` on the broker's
/// clock.
fn queue(
    state: &BrokerState,
    ctx: &RequestContext,
    topic: &ProduceTopic,
    data: Vec<PartitionProduceData>,
    now_ms: i64,
) -> Vec<(i32, Pending)> {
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
                return (
                    index,
                    Pending::Now(ErrorCode::UnknownTopicOrPartition.into()),
                );
            };
            let version = ctx.api_version;
            let checked = CheckedBatch::check(partition.records, version, &topic.configs, now_ms);
            let pending = match checked {
                Ok(batch) => {
                    let stamped = batch.log_append_ms;
                    let held = ctx.held.clone();
                    let start = state.reader().start_held(at);
                    Pending::Queued(state.writer().append(at, batch, held), stamped, start)
                }
                Err(refused) => Pending::Now(refused),
            };
            (index, pending)
        })
        .collect()
}

fn refuse_all(data: &[PartitionProduceData], code: ErrorCode) -> Vec<(i32, Pending)> {
    data.iter()
        .map(|p| (p.index, Pending::Now(code.into())))
        .collect()
}

/// The answer, once every partition has one or at `deadline`.
fn answer(pending: Vec<(String, Vec<(i32, Pending)>)>, deadline: Instant) -> Later {
    Later::new(async move {
        let mut responses = Vec::with_capacity(pending.len());
        for (name, partitions) in pending {
            let mut answered = Vec::with_capacity(partitions.len());
            for (index, pending) in partitions {
                let (stored, stamped, start) = match pending {
                    Pending::Now(refused) => (Err(refused), None, 0),
                    Pending::Queued(stored, stamped, start) => {
                        let stored = match timeout_at(deadline, stored).await {
                            Ok(Ok(stored)) => stored.map_err(Refused::from),
                            Ok(Err(_)) => Err(ErrorCode::NotLeaderOrFollower.into()),
                            Err(_) => Err(ErrorCode::RequestTimedOut.into()),
                        };
                        (stored, stamped, start)
                    }
                };
                answered.push(partition_answer(index, stored, stamped, start));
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

/// A partition's answer. `stamped` is the time a `LogAppendTime` topic stamped its batch, and
/// `start` is where its log starts.
fn partition_answer(
    index: i32,
    stored: Result<i64, Refused>,
    stamped: Option<i64>,
    start: u64,
) -> PartitionProduceResponse {
    let answer = PartitionProduceResponse::default().index(index);
    let refused = match stored {
        Ok(base_offset) => {
            return answer
                .error_code(ErrorCode::None.into())
                .base_offset(base_offset)
                .log_append_time_ms(Some(stamped.unwrap_or(-1)))
                .log_start_offset(Some(i64::try_from(start).unwrap_or(i64::MAX)))
                .record_errors(Some(Vec::new()));
        }
        Err(refused) => refused,
    };
    let message = refused.message();
    let records = refused.records.into_iter().map(|(batch_index, message)| {
        BatchIndexAndErrorMessage::default()
            .batch_index(batch_index)
            .batch_index_error_message(Some(message))
    });
    answer
        .error_code(refused.code.into())
        .base_offset(-1)
        .log_append_time_ms(Some(-1))
        .log_start_offset(Some(-1))
        .record_errors(Some(records.collect()))
        .error_message(message)
}
