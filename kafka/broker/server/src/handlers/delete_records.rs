//! DeleteRecords.
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::{DeleteRecordsRequest, DeleteRecordsResponse};

/// Answers versions 0 to 2: moves the start of each partition up to the offset asked, or to its
/// end for -1, and answers with the start afterwards, as Kafka 3.9.1 answers with the low
/// watermark. An offset before the start changes nothing and answers the start as it is.
///
/// A partition that does not exist answers UNKNOWN_TOPIC_OR_PARTITION, an offset past the end or
/// below -1 OFFSET_OUT_OF_RANGE, and a partition of a topic whose `cleanup.policy` does not hold
/// `delete` POLICY_VIOLATION; the low watermark is then -1. One partition's error never changes
/// another's answer.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: DeleteRecordsRequest,
) -> DeleteRecordsResponse {
    unimplemented!("the starts moved and answered")
}
