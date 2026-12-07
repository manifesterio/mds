use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    connect, create_topic_result, create_topics_request, expect_code, expect_eq, metadata, topic_of,
};
use crate::until;

/// A topic with these partitions and replication factor, created at this version, is answered
/// with the error, and has this many partitions afterwards.
struct Create {
    step: &'static str,
    version: i16,
    shape: (i32, i16),
    expect: ErrorCode,
    partitions_after: usize,
}

/// Version 4 is not flexible; version 7 is, and answers the topic ID and the partition count.
const CREATES: &[Create] = &[
    Create {
        step: "v7, 3 partitions",
        version: 7,
        shape: (3, 1),
        expect: ErrorCode::None,
        partitions_after: 3,
    },
    Create {
        step: "v4, 2 partitions",
        version: 4,
        shape: (2, 1),
        expect: ErrorCode::None,
        partitions_after: 2,
    },
    Create {
        step: "v7, broker defaults",
        version: 7,
        shape: (-1, -1),
        expect: ErrorCode::None,
        partitions_after: 1,
    },
];

const INVALID: &[Create] = &[
    Create {
        step: "v7, zero partitions",
        version: 7,
        shape: (0, 1),
        expect: ErrorCode::InvalidPartitions,
        partitions_after: 0,
    },
    Create {
        step: "v4, negative partitions",
        version: 4,
        shape: (-2, 1),
        expect: ErrorCode::InvalidPartitions,
        partitions_after: 0,
    },
    Create {
        step: "v7, zero replicas",
        version: 7,
        shape: (1, 0),
        expect: ErrorCode::InvalidReplicationFactor,
        partitions_after: 0,
    },
];

/// A config the topic is created with, and what the broker answers.
struct Config {
    step: &'static str,
    name: &'static str,
    value: &'static str,
    expect: ErrorCode,
}

const CONFIGS: &[Config] = &[
    Config {
        step: "applied: retention.ms",
        name: "retention.ms",
        value: "3600000",
        expect: ErrorCode::None,
    },
    Config {
        step: "applied: cleanup.policy=delete",
        name: "cleanup.policy",
        value: "delete",
        expect: ErrorCode::None,
    },
    Config {
        step: "applied with compaction: cleanup.policy=compact",
        name: "cleanup.policy",
        value: "compact",
        expect: ErrorCode::None,
    },
    Config {
        step: "applied with compaction: min.compaction.lag.ms",
        name: "min.compaction.lag.ms",
        value: "1000",
        expect: ErrorCode::None,
    },
    Config {
        step: "no effect: compression.type",
        name: "compression.type",
        value: "gzip",
        expect: ErrorCode::None,
    },
    Config {
        step: "no effect: segment.bytes",
        name: "segment.bytes",
        value: "1048576",
        expect: ErrorCode::None,
    },
    Config {
        step: "unknown name",
        name: "no.such.config",
        value: "1",
        expect: ErrorCode::InvalidConfig,
    },
    Config {
        step: "not a number",
        name: "retention.ms",
        value: "abc",
        expect: ErrorCode::InvalidConfig,
    },
];

pub fn cases() -> Vec<Case> {
    vec![
        case!("create_topics::creates_a_topic", creates_a_topic),
        case!(
            "create_topics::existing_topic_answers_topic_already_exists",
            existing_topic
        ),
        case!(
            "create_topics::invalid_arguments_answer_their_codes",
            invalid_arguments
        ),
        case!(
            "create_topics::invalid_names_answer_invalid_topic",
            invalid_names
        ),
        case!(
            "create_topics::validate_only_creates_nothing",
            validate_only_creates_nothing
        ),
        case!(
            "create_topics::configs_of_every_class_are_accepted_and_unknown_ones_refused",
            configs
        ),
    ]
}

async fn creates_a_topic(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for row in CREATES {
        let name = ctx.names.topic("create");
        let result = create_topic_result(
            &mut client,
            row.step,
            row.version,
            create_topics_request(&name, row.shape, &[], false),
        )
        .await?;
        expect_code(row.step, row.expect, result.error_code)?;
        if row.version >= 5 {
            expect_eq(
                row.step,
                Some(true),
                result.topic_id.map(|id| id != [0; 16]),
            )?;
            expect_eq(
                row.step,
                Some(i32::try_from(row.partitions_after).unwrap_or(-1)),
                result.num_partitions,
            )?;
        }
        // The topic shows in Metadata a moment after CreateTopics answers.
        until!(row.step, {
            let answer = metadata(&mut client, row.step, 12, &[&name], false).await?;
            topic_of(row.step, &answer, &name)?
                .partitions
                .as_ref()
                .map_or(0, Vec::len)
                == row.partitions_after
        });
    }
    Ok(())
}

async fn existing_topic(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.topic("exists");
    for (step, version, expect) in [
        ("first", 7, ErrorCode::None),
        ("second, v7", 7, ErrorCode::TopicAlreadyExists),
        ("third, v4", 4, ErrorCode::TopicAlreadyExists),
    ] {
        let result = create_topic_result(
            &mut client,
            step,
            version,
            create_topics_request(&name, (1, 1), &[], false),
        )
        .await?;
        expect_code(step, expect, result.error_code)?;
    }
    Ok(())
}

async fn invalid_arguments(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for row in INVALID {
        let name = ctx.names.topic("invalid");
        let result = create_topic_result(
            &mut client,
            row.step,
            row.version,
            create_topics_request(&name, row.shape, &[], false),
        )
        .await?;
        expect_code(row.step, row.expect, result.error_code)?;
        let answer = metadata(&mut client, row.step, 12, &[&name], false).await?;
        expect_code(
            row.step,
            ErrorCode::UnknownTopicOrPartition,
            topic_of(row.step, &answer, &name)?.error_code,
        )?;
    }
    Ok(())
}

async fn invalid_names(ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for (step, name, expect) in [
        ("a space", "bad name", ErrorCode::InvalidTopicException),
        ("a dot", ".", ErrorCode::InvalidTopicException),
        ("empty", "", ErrorCode::InvalidTopicException),
        (
            "cluster metadata",
            "__cluster_metadata",
            ErrorCode::InvalidRequest,
        ),
    ] {
        let result = create_topic_result(
            &mut client,
            step,
            7,
            create_topics_request(name, (1, 1), &[], false),
        )
        .await?;
        expect_code(step, expect, result.error_code)?;
    }
    Ok(())
}

async fn validate_only_creates_nothing(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.topic("validate");
    for (step, version) in [("v7", 7), ("v4", 4)] {
        let result = create_topic_result(
            &mut client,
            step,
            version,
            create_topics_request(&name, (2, 1), &[], true),
        )
        .await?;
        expect_code(step, ErrorCode::None, result.error_code)?;
        let answer = metadata(&mut client, step, 12, &[&name], false).await?;
        expect_code(
            step,
            ErrorCode::UnknownTopicOrPartition,
            topic_of(step, &answer, &name)?.error_code,
        )?;
    }
    let invalid = create_topic_result(
        &mut client,
        "invalid",
        7,
        create_topics_request(&name, (0, 1), &[], true),
    )
    .await?;
    expect_code("invalid", ErrorCode::InvalidPartitions, invalid.error_code)
}

async fn configs(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for row in CONFIGS {
        let name = ctx.names.topic("config");
        let request = create_topics_request(&name, (1, 1), &[(row.name, row.value)], false);
        let result = create_topic_result(&mut client, row.step, 7, request).await?;
        expect_code(row.step, row.expect, result.error_code)?;
        if row.expect == ErrorCode::None {
            until!(row.step, {
                let after = metadata(&mut client, row.step, 12, &[&name], false).await?;
                topic_of(row.step, &after, &name)?.error_code == 0
            });
        } else {
            let after = metadata(&mut client, row.step, 12, &[&name], false).await?;
            expect_code(
                row.step,
                ErrorCode::UnknownTopicOrPartition,
                topic_of(row.step, &after, &name)?.error_code,
            )?;
        }
    }
    Ok(())
}
