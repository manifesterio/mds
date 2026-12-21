//! InitProducerId.
use super::store_failure;
use crate::state::BrokerState;
use mds_kafka_protocol::{ErrorCode, InitProducerIdRequest, InitProducerIdResponse};

/// Gives a producer without a transactional id a new producer id at epoch 0, whatever id and
/// epoch it carries, as Kafka 3.9.1 does; but an id without an epoch, or an epoch without an id,
/// is INVALID_REQUEST. A transactional id, the empty one too, answers
/// TRANSACTIONAL_ID_AUTHORIZATION_FAILED, as 3.9.1 does when ACLs deny every transactional id.
/// While pulicat does not answer, COORDINATOR_LOAD_IN_PROGRESS, which clients retry, as 3.9.1
/// answers while it waits for a block of ids. Every error carries producer id and epoch -1.
pub async fn handle(state: &BrokerState, request: InitProducerIdRequest) -> InitProducerIdResponse {
    let refused = |code: ErrorCode| {
        InitProducerIdResponse::default()
            .error_code(code.into())
            .producer_id(-1)
            .producer_epoch(-1)
    };
    if request.transactional_id.is_some() {
        return refused(ErrorCode::TransactionalIdAuthorizationFailed);
    }
    let no_id = request.producer_id.unwrap_or(-1) == -1;
    let no_epoch = request.producer_epoch.unwrap_or(-1) == -1;
    if no_id != no_epoch {
        return refused(ErrorCode::InvalidRequest);
    }
    match state.producer_ids().next().await {
        Ok(id) => InitProducerIdResponse::default()
            .producer_id(id.0)
            .producer_epoch(0),
        Err(error) => refused(store_failure(&error, ErrorCode::CoordinatorLoadInProgress)),
    }
}
