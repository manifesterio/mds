use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    config::{alter, expect_value},
    connect, create_topic, expect_code,
};

/// Version 2 is flexible; version 0 is not.
const VERSIONS: &[(&str, i16)] = &[("v2", 2), ("v0", 0)];

/// One config of each class: applied, applied when compaction is built, and no effect.
const ONE_OF_EACH: &[(&str, &str)] = &[
    ("retention.ms", "3600000"),
    ("min.compaction.lag.ms", "1000"),
    ("segment.bytes", "1048576"),
];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "alter_configs::one_config_of_each_class_is_set_and_the_unlisted_revert_to_default",
            one_of_each_class
        ),
        case!(
            "alter_configs::unknown_or_invalid_configs_answer_invalid_config",
            invalid_configs
        ),
        case!(
            "alter_configs::validate_only_changes_nothing",
            validate_only
        ),
    ]
}

async fn one_of_each_class(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for &(step, version) in VERSIONS {
        let topic = ctx.names.topic("alter");
        create_topic(&mut client, "create", &topic, 1).await?;
        let code = alter(&mut client, step, version, &topic, ONE_OF_EACH, false).await?;
        expect_code(step, ErrorCode::None, code)?;
        for &(name, value) in ONE_OF_EACH {
            expect_value(&mut client, name, 4, &topic, (name, value)).await?;
        }
        // AlterConfigs replaces every config: the ones it leaves out go back to their defaults.
        let code = alter(
            &mut client,
            step,
            version,
            &topic,
            &[("segment.bytes", "2097152")],
            false,
        )
        .await?;
        expect_code(step, ErrorCode::None, code)?;
        expect_value(
            &mut client,
            "segment.bytes",
            4,
            &topic,
            ("segment.bytes", "2097152"),
        )
        .await?;
        expect_value(
            &mut client,
            "retention.ms reverts",
            4,
            &topic,
            ("retention.ms", "604800000"),
        )
        .await?;
        expect_value(
            &mut client,
            "min.compaction.lag.ms reverts",
            4,
            &topic,
            ("min.compaction.lag.ms", "0"),
        )
        .await?;
    }
    Ok(())
}

async fn invalid_configs(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("alterbad");
    create_topic(&mut client, "create", &topic, 1).await?;
    let unknown = ctx.names.topic("nosuch");
    for &(step, version) in VERSIONS {
        for (what, name, value) in [
            ("unknown name", "no.such.config", "1"),
            ("not a number", "retention.ms", "abc"),
            ("below the minimum", "segment.bytes", "10"),
        ] {
            let code = alter(&mut client, what, version, &topic, &[(name, value)], false).await?;
            expect_code(what, ErrorCode::InvalidConfig, code)?;
        }
        // The valid config next to an invalid one is not applied either.
        let code = alter(
            &mut client,
            step,
            version,
            &topic,
            &[("retention.ms", "5000000"), ("no.such.config", "1")],
            false,
        )
        .await?;
        expect_code(step, ErrorCode::InvalidConfig, code)?;
        expect_value(&mut client, step, 4, &topic, ("retention.ms", "604800000")).await?;
        let code = alter(
            &mut client,
            step,
            version,
            &unknown,
            &[("retention.ms", "1000")],
            false,
        )
        .await?;
        expect_code(step, ErrorCode::UnknownTopicOrPartition, code)?;
    }
    Ok(())
}

async fn validate_only(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("altervalid");
    create_topic(&mut client, "create", &topic, 1).await?;
    for &(step, version) in VERSIONS {
        let code = alter(&mut client, step, version, &topic, ONE_OF_EACH, true).await?;
        expect_code(step, ErrorCode::None, code)?;
        let code = alter(
            &mut client,
            step,
            version,
            &topic,
            &[("no.such.config", "1")],
            true,
        )
        .await?;
        expect_code(step, ErrorCode::InvalidConfig, code)?;
        expect_value(&mut client, step, 4, &topic, ("retention.ms", "604800000")).await?;
        expect_value(
            &mut client,
            step,
            4,
            &topic,
            ("segment.bytes", "1073741824"),
        )
        .await?;
    }
    Ok(())
}
