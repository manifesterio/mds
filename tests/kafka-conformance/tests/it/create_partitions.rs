use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{
    CreatePartitionsRequest, ErrorCode, create_partitions_request::CreatePartitionsTopic,
};

use crate::common::{
    connect, create_topic, expect_code, expect_eq, metadata, missing, send, topic_of,
};
use crate::until;

/// A request to take a topic of 3 partitions to `count`, at `version`, with `validate_only`; the
/// answer, and the partitions the topic has afterwards. Version 3 is flexible, version 1 is not.
struct Grow {
    step: &'static str,
    version: i16,
    count: i32,
    validate_only: bool,
    expect: ErrorCode,
    partitions_after: usize,
}

const GROWS: &[Grow] = &[
    Grow {
        step: "v3 grows to 5",
        version: 3,
        count: 5,
        validate_only: false,
        expect: ErrorCode::None,
        partitions_after: 5,
    },
    Grow {
        step: "v1 grows to 7",
        version: 1,
        count: 7,
        validate_only: false,
        expect: ErrorCode::None,
        partitions_after: 7,
    },
];

const REFUSED: &[Grow] = &[
    Grow {
        step: "v3 shrinks to 1",
        version: 3,
        count: 1,
        validate_only: false,
        expect: ErrorCode::InvalidPartitions,
        partitions_after: 3,
    },
    Grow {
        step: "v1 stays at 3",
        version: 1,
        count: 3,
        validate_only: false,
        expect: ErrorCode::InvalidPartitions,
        partitions_after: 3,
    },
    Grow {
        step: "v3 zero",
        version: 3,
        count: 0,
        validate_only: false,
        expect: ErrorCode::InvalidPartitions,
        partitions_after: 3,
    },
    Grow {
        step: "v3 validate only, shrinks",
        version: 3,
        count: 2,
        validate_only: true,
        expect: ErrorCode::InvalidPartitions,
        partitions_after: 3,
    },
];

const VALIDATE_ONLY: &[Grow] = &[
    Grow {
        step: "v3 validate only, grows",
        version: 3,
        count: 6,
        validate_only: true,
        expect: ErrorCode::None,
        partitions_after: 3,
    },
    Grow {
        step: "v1 validate only, grows",
        version: 1,
        count: 9,
        validate_only: true,
        expect: ErrorCode::None,
        partitions_after: 3,
    },
];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "create_partitions::growing_adds_partitions",
            growing_adds_partitions
        ),
        case!(
            "create_partitions::shrinking_or_equal_answers_invalid_partitions",
            shrinking_or_equal
        ),
        case!(
            "create_partitions::validate_only_changes_nothing",
            validate_only_changes_nothing
        ),
        case!(
            "create_partitions::unknown_topic_answers_unknown_topic_or_partition",
            unknown_topic
        ),
    ]
}

async fn grow(client: &mut Client, row: &Grow, name: &str) -> Result<i16, Failure> {
    let mut topic = CreatePartitionsTopic::default();
    topic.name = name.to_owned();
    topic.count = row.count;
    let mut request = CreatePartitionsRequest::default().topics(Some(vec![topic]));
    request.timeout_ms = 30_000;
    request.validate_only = row.validate_only;
    let answer = send(client, row.step, row.version, request).await?;
    answer
        .results
        .and_then(|r| r.into_iter().next())
        .map(|r| r.error_code)
        .ok_or_else(|| missing(row.step, "a topic result"))
}

/// Runs each row against a new topic of 3 partitions.
async fn run(mut ctx: Ctx, rows: &[Grow]) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for row in rows {
        let name = ctx.names.topic("partitions");
        create_topic(&mut client, row.step, &name, 3).await?;
        expect_code(row.step, row.expect, grow(&mut client, row, &name).await?)?;
        until!(row.step, {
            let answer = metadata(&mut client, row.step, 12, &[&name], false).await?;
            topic_of(row.step, &answer, &name)?
                .partitions
                .as_ref()
                .map_or(0, Vec::len)
                == row.partitions_after
        });
        let answer = metadata(&mut client, row.step, 12, &[&name], false).await?;
        expect_eq(
            row.step,
            row.partitions_after,
            topic_of(row.step, &answer, &name)?
                .partitions
                .as_ref()
                .map_or(0, Vec::len),
        )?;
    }
    Ok(())
}

async fn growing_adds_partitions(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, GROWS).await
}

async fn shrinking_or_equal(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, REFUSED).await
}

async fn validate_only_changes_nothing(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, VALIDATE_ONLY).await
}

async fn unknown_topic(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.topic("nopartitions");
    let row = Grow {
        step: "unknown topic",
        version: 3,
        count: 4,
        validate_only: false,
        expect: ErrorCode::UnknownTopicOrPartition,
        partitions_after: 0,
    };
    expect_code(row.step, row.expect, grow(&mut client, &row, &name).await?)
}
