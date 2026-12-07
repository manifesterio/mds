use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::{
    ErrorCode, FindCoordinatorRequest, find_coordinator_response::Coordinator,
};

use crate::common::{connect, expect_code, expect_eq, missing, send};
use crate::until;

/// Version 2 is not flexible and asks for one key; version 6 is flexible and asks for a list.
const VERSIONS: &[(&str, i16)] = &[("v2", 2), ("v6", 6)];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "find_coordinator::group_key_answers_a_broker",
            group_key_answers_a_broker
        ),
        case!(
            "find_coordinator::transaction_key_answers_transactional_id_authorization_failed",
            transaction_key
        ),
    ]
}

/// Asks for the coordinator of `key`, of `key_type` (0 group, 1 transaction).
async fn find(
    client: &mut mds_kafka_conformance::Client,
    step: &'static str,
    version: i16,
    key: &str,
    key_type: i8,
) -> Result<Coordinator, Failure> {
    let mut request = FindCoordinatorRequest::default();
    request.key_type = Some(key_type);
    if version >= 4 {
        request.coordinator_keys = Some(vec![key.to_owned()]);
    } else {
        request.key = Some(key.to_owned());
    }
    let answer = send(client, step, version, request).await?;
    if version >= 4 {
        return answer
            .coordinators
            .and_then(|c| c.into_iter().next())
            .ok_or_else(|| missing(step, "a coordinator"));
    }
    let mut coordinator = Coordinator::default();
    coordinator.error_code = answer
        .error_code
        .ok_or_else(|| missing(step, "error_code"))?;
    coordinator.node_id = answer.node_id.ok_or_else(|| missing(step, "node_id"))?;
    coordinator.host = answer.host.ok_or_else(|| missing(step, "host"))?;
    coordinator.port = answer.port.ok_or_else(|| missing(step, "port"))?;
    Ok(coordinator)
}

async fn group_key_answers_a_broker(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for &(step, version) in VERSIONS {
        let group = ctx.names.group("coordinator");
        // Kafka creates its offsets topic for the first group it is asked about, and answers
        // COORDINATOR_NOT_AVAILABLE until that topic has leaders.
        until!(
            step,
            find(&mut client, step, version, &group, 0)
                .await?
                .error_code
                == 0
        );
        let coordinator = find(&mut client, step, version, &group, 0).await?;
        expect_code(step, ErrorCode::None, coordinator.error_code)?;
        expect_eq(
            step,
            true,
            coordinator.node_id >= 0 && coordinator.port > 0 && !coordinator.host.is_empty(),
        )?;
    }
    Ok(())
}

async fn transaction_key(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for &(step, version) in VERSIONS {
        let id = ctx.names.group("txn");
        let coordinator = find(&mut client, step, version, &id, 1).await?;
        expect_code(
            step,
            ErrorCode::TransactionalIdAuthorizationFailed,
            coordinator.error_code,
        )?;
        expect_eq(step, -1, coordinator.node_id)?;
    }
    Ok(())
}
