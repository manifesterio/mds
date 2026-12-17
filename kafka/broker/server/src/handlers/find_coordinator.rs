//! FindCoordinator.
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::find_coordinator_response::Coordinator;
use mds_kafka_protocol::{ErrorCode, FindCoordinatorRequest, FindCoordinatorResponse};

/// Answers the broker that owns each group key, by rendezvous hash over the live brokers. A
/// transaction key answers TRANSACTIONAL_ID_AUTHORIZATION_FAILED and node -1; a share-group key
/// INVALID_REQUEST before version 6 and COORDINATOR_NOT_AVAILABLE from it; any other key type
/// INVALID_REQUEST; codes and messages as Kafka 3.9.1 answers them. Versions 0 to 3 ask for one
/// key, later ones for a list.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: FindCoordinatorRequest,
) -> FindCoordinatorResponse {
    let live = state.live();
    let (version, key_type) = (ctx.api_version, request.key_type.unwrap_or_default());
    let find = |key: &str| {
        let owner = live.group_owner(key).filter(|_| key_type == 0);
        let code = match (key_type, version, owner) {
            (_, _, Some(_)) => ErrorCode::None,
            (1, ..) => ErrorCode::TransactionalIdAuthorizationFailed,
            (0, ..) | (2, 6.., _) => ErrorCode::CoordinatorNotAvailable,
            _ => ErrorCode::InvalidRequest,
        };
        let (node, host, port) = owner.map_or((-1, String::new(), -1), |b| {
            (b.node_id.0, b.host.clone(), b.port.into())
        });
        (code, node, host, port)
    };
    let answer = FindCoordinatorResponse::default().throttle_time_ms(Some(0));
    if version >= 4 {
        // An unknown key type fails the request as a whole, which answers with the error's text.
        let unknown = !(0..=2).contains(&key_type);
        let keys = request.coordinator_keys.unwrap_or_default().into_iter();
        let coordinators = keys.map(|key| {
            let (code, node, host, port) = find(&key);
            let message = if unknown {
                code.to_string()
            } else {
                String::new()
            };
            Coordinator::default()
                .key(key)
                .node_id(node)
                .host(host)
                .port(port)
                .error_code(code.into())
                .error_message(Some(message))
        });
        return answer.coordinators(Some(coordinators.collect()));
    }
    let (code, node, host, port) = find(request.key.as_deref().unwrap_or_default());
    let message = match code {
        ErrorCode::None => "NONE".to_owned(),
        code => code.to_string(),
    };
    answer
        .error_code(Some(code.into()))
        .error_message(Some(message))
        .node_id(Some(node))
        .host(Some(host))
        .port(Some(port))
}
