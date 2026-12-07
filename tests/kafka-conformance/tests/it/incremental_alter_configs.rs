use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    config::{APPEND, DELETE, SET, SUBTRACT, expect_value, incremental},
    connect, create_topic, expect_code,
};

/// Version 1 is flexible; version 0 is not.
const VERSIONS: &[(&str, i16)] = &[("v1", 1), ("v0", 0)];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "incremental_alter_configs::set_and_delete_one_config_of_each_class",
            set_and_delete
        ),
        case!(
            "incremental_alter_configs::append_and_subtract_change_a_list_config",
            append_and_subtract
        ),
        case!(
            "incremental_alter_configs::unknown_configs_answer_invalid_config_and_validate_only_changes_nothing",
            invalid_and_validate_only
        ),
    ]
}

/// A config of each class: applied, applied when compaction is built, and no effect.
const ONE_OF_EACH: &[(&str, &str, &str)] = &[
    ("retention.ms", "3600000", "604800000"),
    ("min.compaction.lag.ms", "1000", "0"),
    ("segment.bytes", "1048576", "1073741824"),
];

async fn set_and_delete(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for &(step, version) in VERSIONS {
        let topic = ctx.names.topic("incr");
        create_topic(&mut client, "create", &topic, 1).await?;
        for &(name, value, default) in ONE_OF_EACH {
            let code = incremental(
                &mut client,
                name,
                version,
                &topic,
                &[(name, SET, Some(value))],
                false,
            )
            .await?;
            expect_code(name, ErrorCode::None, code)?;
            expect_value(&mut client, name, 4, &topic, (name, value)).await?;
            let code = incremental(
                &mut client,
                name,
                version,
                &topic,
                &[(name, DELETE, None)],
                false,
            )
            .await?;
            expect_code(step, ErrorCode::None, code)?;
            expect_value(&mut client, name, 4, &topic, (name, default)).await?;
        }
    }
    Ok(())
}

async fn append_and_subtract(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("incrlist");
    create_topic(&mut client, "create", &topic, 1).await?;
    let list = "leader.replication.throttled.replicas";
    for (step, operation, value, expected) in [
        ("append the first", APPEND, "0:1", "0:1"),
        ("append the second", APPEND, "1:1", "0:1,1:1"),
        ("subtract the first", SUBTRACT, "0:1", "1:1"),
    ] {
        let code = incremental(
            &mut client,
            step,
            1,
            &topic,
            &[(list, operation, Some(value))],
            false,
        )
        .await?;
        expect_code(step, ErrorCode::None, code)?;
        expect_value(&mut client, step, 4, &topic, (list, expected)).await?;
    }
    let code = incremental(
        &mut client,
        "append to a number",
        1,
        &topic,
        &[("retention.ms", APPEND, Some("1"))],
        false,
    )
    .await?;
    expect_code("append to a number", ErrorCode::InvalidConfig, code)
}

async fn invalid_and_validate_only(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("incrbad");
    create_topic(&mut client, "create", &topic, 1).await?;
    let unknown = ctx.names.topic("nosuch");
    for &(step, version) in VERSIONS {
        let code = incremental(
            &mut client,
            step,
            version,
            &topic,
            &[("no.such.config", SET, Some("1"))],
            false,
        )
        .await?;
        expect_code("unknown name", ErrorCode::InvalidConfig, code)?;
        let code = incremental(
            &mut client,
            step,
            version,
            &topic,
            &[("retention.ms", SET, Some("abc"))],
            false,
        )
        .await?;
        expect_code("not a number", ErrorCode::InvalidConfig, code)?;
        let code = incremental(
            &mut client,
            step,
            version,
            &topic,
            &[("retention.ms", SET, Some("7000000"))],
            true,
        )
        .await?;
        expect_code("valid, validate only", ErrorCode::None, code)?;
        let code = incremental(
            &mut client,
            step,
            version,
            &topic,
            &[("no.such.config", SET, Some("1"))],
            true,
        )
        .await?;
        expect_code("invalid, validate only", ErrorCode::InvalidConfig, code)?;
        expect_value(&mut client, step, 4, &topic, ("retention.ms", "604800000")).await?;
        let code = incremental(
            &mut client,
            step,
            version,
            &unknown,
            &[("retention.ms", SET, Some("1000"))],
            false,
        )
        .await?;
        expect_code("unknown topic", ErrorCode::UnknownTopicOrPartition, code)?;
    }
    Ok(())
}
