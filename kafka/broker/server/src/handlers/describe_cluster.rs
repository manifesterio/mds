//! DescribeCluster.
use crate::handlers::{CLUSTER_OPERATIONS, authorized};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_protocol::describe_cluster_response::DescribeClusterBroker;
use mds_kafka_protocol::{DescribeClusterRequest, DescribeClusterResponse, ErrorCode};

/// The endpoint type of brokers.
const BROKERS: i8 = 1;

/// Lists the live brokers and the cluster id, from the same data as Metadata. The controller is
/// the broker this client is told to use, a live one, because admin clients send CreateTopics to
/// it. Controllers as the endpoint type answer MISMATCHED_ENDPOINT_TYPE and any other type
/// UNSUPPORTED_ENDPOINT_TYPE, as Kafka 3.9.1 answers; version 0 has no endpoint type.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: DescribeClusterRequest,
) -> DescribeClusterResponse {
    let answer = DescribeClusterResponse::default()
        .endpoint_type(Some(BROKERS))
        .controller_id(-1)
        .brokers(Some(Vec::new()))
        .cluster_authorized_operations(i32::MIN);
    let refused = match request.endpoint_type.unwrap_or(BROKERS) {
        BROKERS => None,
        2 => Some((
            ErrorCode::MismatchedEndpointType,
            "The request was sent to an endpoint of type BROKER, but we wanted an endpoint of \
             type CONTROLLER"
                .to_owned(),
        )),
        other => Some((
            ErrorCode::UnsupportedEndpointType,
            format!("Unsupported endpoint type {other}"),
        )),
    };
    if let Some((code, message)) = refused {
        return answer.error_code(code.into()).error_message(Some(message));
    }
    let live = state.live();
    let brokers = live.iter().map(|broker| {
        DescribeClusterBroker::default()
            .broker_id(broker.node_id.0)
            .host(broker.host.clone())
            .port(i32::from(broker.port))
            .rack(broker.zone.as_ref().map(ToString::to_string))
    });
    let asked = request.include_cluster_authorized_operations;
    answer
        .cluster_id(state.cluster().cluster_id.clone())
        .controller_id(state.broker_for(&live, &ctx.client).0)
        .brokers(Some(brokers.collect()))
        .cluster_authorized_operations(authorized(asked, CLUSTER_OPERATIONS))
}
