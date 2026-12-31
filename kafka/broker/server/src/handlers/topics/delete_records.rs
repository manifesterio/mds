//! DeleteRecords.
use crate::handlers::store_failure;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::ids::{TopicName, TopicPartition};
use mds_kafka_broker_core::retention::Retention;
use mds_kafka_broker_core::topic::Topic;
use mds_kafka_protocol::delete_records_response::{
    DeleteRecordsPartitionResult, DeleteRecordsTopicResult,
};
use mds_kafka_protocol::{DeleteRecordsRequest, DeleteRecordsResponse, ErrorCode};
use std::collections::BTreeMap;

/// The offset that asks for everything up to the end of the partition.
const TO_THE_END: i64 = -1;

/// Answers versions 0 to 2: moves the start of each partition up to the offset asked, or to its
/// end for -1, and answers with the start afterwards, as Kafka 3.9.1 answers with the low
/// watermark. An offset before the start changes nothing and answers the start as it is.
///
/// A partition that does not exist answers UNKNOWN_TOPIC_OR_PARTITION, a partition of a topic whose
/// `cleanup.policy` does not hold `delete` POLICY_VIOLATION, and an offset past the end or below -1
/// OFFSET_OUT_OF_RANGE; the low watermark is then -1. One partition's error never changes
/// another's answer, except that when pulicat cannot be reached, or a start does not move because
/// its topic was deleted meanwhile, every partition that could be moved has the same, which clients
/// retry. A partition asked twice is answered once, for the last offset asked, as Kafka 3.9.1 does.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: DeleteRecordsRequest,
) -> DeleteRecordsResponse {
    let mut asked: BTreeMap<String, BTreeMap<i32, i64>> = BTreeMap::new();
    for topic in request.topics.unwrap_or_default() {
        let partitions = topic.partitions.into_iter().flatten();
        let offsets = partitions.map(|partition| (partition.partition_index, partition.offset));
        asked.entry(topic.name).or_default().extend(offsets);
    }
    let names: Vec<TopicName> = asked
        .keys()
        .filter_map(|name| TopicName::parse(name).ok())
        .collect();
    let failed = |error| store_failure(&error, ErrorCode::KafkaStorageError);
    let found = state.catalog().by_names(&names).await.map_err(failed);
    let found = found.map(|topics| {
        let topics = topics.into_iter().flatten();
        let by_name = topics.map(|topic| (topic.name.to_string(), topic));
        by_name.collect::<BTreeMap<_, _>>()
    });
    // For each partition asked, in order, what is to be deleted or the code that refuses it.
    let mut places = Vec::new();
    for (name, partitions) in &asked {
        for (&index, &offset) in partitions {
            let topic = found.as_ref().map(|found| found.get(name));
            let topic = topic.map_err(|&code| code);
            places.push(topic.and_then(|topic| place(topic, index, offset)));
        }
    }
    let moves: Vec<_> = places.iter().flatten().copied().collect();
    let starts = state.reader().delete_before(&moves).await.map_err(failed);
    // One start for each partition that was not refused, in order.
    let mut starts = starts.map(Vec::into_iter);
    let mut results = places.into_iter().map(|place| {
        place?;
        let start = starts.as_mut().map_err(|&mut code| code)?.next().flatten();
        start.ok_or(ErrorCode::OffsetOutOfRange)
    });
    let topics = asked.into_iter().map(|(name, partitions)| {
        let results = partitions.into_keys().zip(&mut results);
        let results = results.map(|(index, start)| partition(index, start));
        DeleteRecordsTopicResult::default()
            .name(name)
            .partitions(Some(results.collect()))
    });
    DeleteRecordsResponse::default()
        .throttle_time_ms(0)
        .topics(Some(topics.collect()))
}

/// The partition `index` of `topic` and the offset its log is to start at, `None` for its end, or
/// the code it is answered with, checked in the order in which Kafka 3.9.1 checks.
fn place(
    topic: Option<&Topic>,
    index: i32,
    offset: i64,
) -> Result<(TopicPartition, Option<u64>), ErrorCode> {
    let unknown = ErrorCode::UnknownTopicOrPartition;
    let topic = topic.ok_or(unknown)?;
    let partition = u32::try_from(index).ok().filter(|&p| p < topic.partitions);
    let at = TopicPartition {
        topic: topic.num,
        partition: partition.ok_or(unknown)?,
    };
    Retention::of(&topic.configs).ok_or(ErrorCode::PolicyViolation)?;
    let offset = match offset {
        TO_THE_END => None,
        offset => Some(u64::try_from(offset).map_err(|_| ErrorCode::OffsetOutOfRange)?),
    };
    Ok((at, offset))
}

fn partition(index: i32, start: Result<u64, ErrorCode>) -> DeleteRecordsPartitionResult {
    let (code, start) = match start {
        Ok(start) => (ErrorCode::None, i64::try_from(start).unwrap_or(i64::MAX)),
        Err(code) => (code, -1),
    };
    DeleteRecordsPartitionResult::default()
        .partition_index(index)
        .low_watermark(start)
        .error_code(code.into())
}
