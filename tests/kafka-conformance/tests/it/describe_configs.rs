use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{config::describe, connect, create_topic, expect_code, expect_eq};

/// Version 4 is flexible; version 0 is not, and has no config source or synonyms.
const VERSIONS: &[(&str, i16)] = &[("v4", 4), ("v0", 0)];

/// One config of each class, and its default on a new topic.
const DEFAULTS: &[(&str, &str)] = &[
    ("retention.ms", "604800000"),
    ("retention.bytes", "-1"),
    ("cleanup.policy", "delete"),
    ("max.message.bytes", "1048588"),
    ("message.timestamp.type", "CreateTime"),
    ("min.compaction.lag.ms", "0"),
    ("delete.retention.ms", "86400000"),
    ("compression.type", "producer"),
    ("segment.bytes", "1073741824"),
    ("min.insync.replicas", "1"),
];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "describe_configs::a_new_topic_has_all_36_configs_at_their_defaults",
            defaults
        ),
        case!(
            "describe_configs::asked_names_filter_and_an_unknown_topic_is_refused",
            names_and_unknown_topic
        ),
    ]
}

async fn defaults(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("describe");
    create_topic(&mut client, "create", &topic, 1).await?;
    for &(step, version) in VERSIONS {
        let (code, configs) = describe(&mut client, step, version, &topic, None).await?;
        expect_code(step, ErrorCode::None, code)?;
        expect_eq(step, 36, configs.len())?;
        for &(name, default) in DEFAULTS {
            let value = configs
                .iter()
                .find(|(n, _)| n == name)
                .and_then(|(_, v)| v.as_deref());
            expect_eq(name, Some(default), value)?;
        }
    }
    Ok(())
}

async fn names_and_unknown_topic(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("describe2");
    create_topic(&mut client, "create", &topic, 1).await?;
    let unknown = ctx.names.topic("nosuch");
    for &(step, version) in VERSIONS {
        let (code, configs) = describe(
            &mut client,
            step,
            version,
            &topic,
            Some(&["retention.ms", "segment.bytes"]),
        )
        .await?;
        expect_code(step, ErrorCode::None, code)?;
        let mut names: Vec<&str> = configs.iter().map(|(n, _)| n.as_str()).collect();
        names.sort_unstable();
        expect_eq(step, vec!["retention.ms", "segment.bytes"], names)?;
        let (code, _) = describe(&mut client, step, version, &unknown, None).await?;
        expect_code(step, ErrorCode::UnknownTopicOrPartition, code)?;
    }
    Ok(())
}
