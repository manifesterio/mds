//! Fetch.
use super::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::FetchRequest;

/// Answers the partitions of the request in the order it names them, as Kafka 3.9.1 does for
/// versions 4 to 17: topics are named by name up to version 12 and by id from 13. A fetch at an
/// offset inside a batch returns the whole batch. Only the first partition that has data may pass
/// the request's `max_bytes`, and each partition stops at its `partition_max_bytes` the same way.
///
/// The answer comes at once when `min_bytes` are there, else when they arrive or `max_wait_ms`
/// passes. An offset outside `start..=end` answers OFFSET_OUT_OF_RANGE; an unknown topic or
/// partition answers UNKNOWN_TOPIC_OR_PARTITION, and an unknown topic id UNKNOWN_TOPIC_ID. A
/// partition whose file cannot be read answers KAFKA_STORAGE_ERROR and the others are answered as
/// usual. No sessions are kept: the session id is always 0. `read_committed` reads like
/// `read_uncommitted`.
///
/// The answer is `Answer::Later`, so the connection handles its next request meanwhile.
pub async fn handle(state: &BrokerState, ctx: &RequestContext, request: FetchRequest) -> Answer {
    todo!()
}
