use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{connect, expect_code, expect_eq, init_producer_id_answer};

/// Version 1 is not flexible, version 5 is and carries a producer id and epoch to bump.
const VERSIONS: &[(&str, i16)] = &[("v1", 1), ("v5", 5)];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "init_producer_id::without_a_transactional_id_gets_a_producer_id",
            without_a_transactional_id
        ),
        case!(
            "init_producer_id::with_a_transactional_id_answers_transactional_id_authorization_failed",
            with_a_transactional_id
        ),
    ]
}

async fn without_a_transactional_id(ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let mut seen = Vec::new();
    for &(step, version) in VERSIONS {
        let answer = init_producer_id_answer(&mut client, step, version, None).await?;
        expect_code(step, ErrorCode::None, answer.error_code)?;
        expect_eq(step, true, answer.producer_id >= 0)?;
        expect_eq(step, 0, answer.producer_epoch)?;
        expect_eq(step, false, seen.contains(&answer.producer_id))?;
        seen.push(answer.producer_id);
    }
    Ok(())
}

async fn with_a_transactional_id(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for &(step, version) in VERSIONS {
        let id = ctx.names.group("txn");
        let answer = init_producer_id_answer(&mut client, step, version, Some(id)).await?;
        expect_code(
            step,
            ErrorCode::TransactionalIdAuthorizationFailed,
            answer.error_code,
        )?;
        expect_eq(step, -1, answer.producer_id)?;
    }
    Ok(())
}
