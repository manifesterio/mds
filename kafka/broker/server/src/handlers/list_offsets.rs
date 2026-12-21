//! ListOffsets.
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::{ListOffsetsRequest, ListOffsetsResponse};

/// Answers versions 0 to 9, reading at the newest state of pulicat (`Consistency::Linearizable`):
/// the earliest offset of a partition, its latest, or the first offset whose timestamp is at or
/// after the one asked.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: ListOffsetsRequest,
) -> ListOffsetsResponse {
    todo!()
}
