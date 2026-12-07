use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::{ErrorCode, create_topics_request::CreateTopicsRequest};

use crate::common::{
    connect, create_topics_request, expect_code, expect_eq, metadata, missing, send, topic_of,
};
use crate::until;

/// A Metadata encoding: version 8 is not flexible, version 12 is, and carries topic IDs.
const VERSIONS: &[(&str, i16)] = &[("v8", 8), ("v12", 12)];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "metadata::auto_creates_an_unknown_topic_with_one_partition",
            auto_creates_an_unknown_topic
        ),
        case!(
            "metadata::auto_creation_off_answers_unknown_topic",
            auto_creation_off_answers_unknown_topic
        ),
        case!(
            "metadata::cluster_metadata_is_never_created",
            cluster_metadata_is_never_created
        ),
        case!(
            "metadata::topic_ids_are_present_from_version_10",
            topic_ids_are_present_from_version_10
        ),
    ]
}

/// Asks for `name` with auto-creation until it answers without error, and returns its
/// partition count. Kafka answers UNKNOWN_TOPIC_OR_PARTITION to the request that creates it.
async fn created_partitions(
    ctx: &Ctx,
    step: &'static str,
    version: i16,
    name: &str,
) -> Result<usize, Failure> {
    let mut client = connect(ctx).await?;
    until!(step, {
        let answer = metadata(&mut client, step, version, &[name], true).await?;
        topic_of(step, &answer, name)?.error_code == 0
    });
    let answer = metadata(&mut client, step, version, &[name], false).await?;
    Ok(topic_of(step, &answer, name)?
        .partitions
        .as_ref()
        .map_or(0, Vec::len))
}

async fn auto_creates_an_unknown_topic(mut ctx: Ctx) -> Result<(), Failure> {
    for &(step, version) in VERSIONS {
        let name = ctx.names.topic("auto");
        expect_eq(
            step,
            1,
            created_partitions(&ctx, step, version, &name).await?,
        )?;
        let mut client = connect(&ctx).await?;
        let answer = metadata(&mut client, step, 12, &[&name], false).await?;
        let topic = topic_of(step, &answer, &name)?;
        expect_code(step, ErrorCode::None, topic.error_code)?;
        expect_eq(step, Some(false), topic.is_internal)?;
        expect_eq(step, Some(true), topic.topic_id.map(|id| id != [0; 16]))?;
    }
    Ok(())
}

async fn auto_creation_off_answers_unknown_topic(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for &(step, version) in VERSIONS {
        let name = ctx.names.topic("noauto");
        for _ in 0..2 {
            let answer = metadata(&mut client, step, version, &[&name], false).await?;
            let topic = topic_of(step, &answer, &name)?;
            expect_code(step, ErrorCode::UnknownTopicOrPartition, topic.error_code)?;
            expect_eq(step, 0, topic.partitions.as_ref().map_or(0, Vec::len))?;
        }
    }
    Ok(())
}

/// Kafka 3.9.1 answers UNKNOWN_TOPIC_OR_PARTITION for `__cluster_metadata`, and never creates it.
async fn cluster_metadata_is_never_created(ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let step = "__cluster_metadata";
    for auto_create in [true, false, true] {
        let answer = metadata(&mut client, step, 12, &["__cluster_metadata"], auto_create).await?;
        let topic = topic_of(step, &answer, "__cluster_metadata")?;
        expect_code(step, ErrorCode::UnknownTopicOrPartition, topic.error_code)?;
        expect_eq(step, 0, topic.partitions.as_ref().map_or(0, Vec::len))?;
    }
    Ok(())
}

async fn topic_ids_are_present_from_version_10(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.topic("ids");
    let request: CreateTopicsRequest = create_topics_request(&name, (1, 1), &[], false);
    let created = send(&mut client, "create", 7, request).await?;
    let Some(created_id) = created
        .topics
        .as_ref()
        .and_then(|t| t.first())
        .and_then(|t| t.topic_id)
    else {
        return Err(missing("create", "topic_id"));
    };
    until!("visible", {
        let answer = metadata(&mut client, "visible", 12, &[&name], false).await?;
        topic_of("visible", &answer, &name)?.error_code == 0
    });
    for (step, version, expected) in [
        ("v12", 12, created_id),
        ("v10", 10, created_id),
        ("v9", 9, [0; 16]),
    ] {
        let answer = metadata(&mut client, step, version, &[&name], false).await?;
        let id = topic_of(step, &answer, &name)?.topic_id.unwrap_or([0; 16]);
        expect_eq(step, expected, id)?;
    }
    Ok(())
}
