use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{
    ErrorCode, ListOffsetsRequest,
    list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
    list_offsets_response::ListOffsetsPartitionResponse,
};

use crate::common::{
    batch, connect, create_topic, expect_code, expect_eq, missing, now_ms, produce, send,
};

pub const EARLIEST: i64 = -2;
pub const LATEST: i64 = -1;

/// A lookup at `version` of `timestamp`, and the offset and timestamp it answers. The topic holds
/// three records, at offsets 0, 1 and 2, created 10, 20 and 30 seconds after a base time. A
/// timestamp or answer that is not negative is that many milliseconds after the base time.
/// Version 0 answers a list of offsets and no timestamp, and a lookup at a time is not part of it.
struct Lookup {
    step: &'static str,
    version: i16,
    timestamp: i64,
    offset: i64,
    answered_timestamp: Option<i64>,
}

const fn lookup(
    step: &'static str,
    version: i16,
    timestamp: i64,
    offset: i64,
    answered_timestamp: Option<i64>,
) -> Lookup {
    Lookup {
        step,
        version,
        timestamp,
        offset,
        answered_timestamp,
    }
}

const EARLIEST_AND_LATEST: &[Lookup] = &[
    lookup("v9 earliest", 9, EARLIEST, 0, Some(-1)),
    lookup("v9 latest", 9, LATEST, 3, Some(-1)),
    lookup("v3 earliest", 3, EARLIEST, 0, Some(-1)),
    lookup("v3 latest", 3, LATEST, 3, Some(-1)),
    lookup("v0 earliest", 0, EARLIEST, 0, None),
    lookup("v0 latest", 0, LATEST, 3, None),
];

const BY_TIMESTAMP: &[Lookup] = &[
    lookup("v9 exactly the second", 9, 20_000, 1, Some(20_000)),
    lookup("v9 between records", 9, 25_000, 2, Some(30_000)),
    lookup("v9 before the first", 9, 0, 0, Some(10_000)),
    lookup("v9 after the last", 9, 99_999, -1, Some(-1)),
    lookup("v3 exactly the second", 3, 20_000, 1, Some(20_000)),
    lookup("v1 after the last", 1, 99_999, -1, Some(-1)),
];

pub fn cases() -> Vec<Case> {
    vec![
        case!("list_offsets::earliest_and_latest", earliest_and_latest),
        case!("list_offsets::by_timestamp", by_timestamp),
        case!(
            "list_offsets::unknown_partition_answers_unknown_topic_or_partition",
            unknown_partition
        ),
    ]
}

pub async fn list(
    client: &mut Client,
    step: &'static str,
    version: i16,
    (topic, partition): (&str, i32),
    timestamp: i64,
) -> Result<ListOffsetsPartitionResponse, Failure> {
    let mut asked = ListOffsetsPartition::default();
    asked.partition_index = partition;
    asked.current_leader_epoch = Some(-1);
    asked.timestamp = timestamp;
    asked.max_num_offsets = Some(1);
    let mut asked_topic = ListOffsetsTopic::default();
    asked_topic.name = topic.to_owned();
    asked_topic.partitions = Some(vec![asked]);
    let mut request = ListOffsetsRequest::default().topics(Some(vec![asked_topic]));
    request.replica_id = -1;
    request.isolation_level = Some(0);
    let answer = send(client, step, version, request).await?;
    answer
        .topics
        .and_then(|t| t.into_iter().next())
        .and_then(|t| t.partitions)
        .and_then(|p| p.into_iter().next())
        .ok_or_else(|| missing(step, "a partition answer"))
}

/// A time relative to the base: negative values are special lookups and answers.
fn at(base: i64, time: i64) -> i64 {
    if time < 0 { time } else { base + time }
}

/// A topic with the three records of [`Lookup`], and the base time.
async fn topic_with_records(ctx: &mut Ctx, client: &mut Client) -> Result<(String, i64), Failure> {
    let topic = ctx.names.topic("offsets");
    create_topic(client, "create", &topic, 1).await?;
    let base = now_ms() - 3_600_000;
    for delay in [10_000, 20_000, 30_000] {
        let records = batch("produce", (-1, -1, -1), 1, base + delay, 10)?;
        let answer = produce(client, "produce", 11, (&topic, 0), -1, &records).await?;
        expect_code("produce", ErrorCode::None, answer.error_code)?;
    }
    Ok((topic, base))
}

async fn run(mut ctx: Ctx, rows: &[Lookup]) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, base) = topic_with_records(&mut ctx, &mut client).await?;
    for row in rows {
        let answer = list(
            &mut client,
            row.step,
            row.version,
            (&topic, 0),
            at(base, row.timestamp),
        )
        .await?;
        expect_code(row.step, ErrorCode::None, answer.error_code)?;
        let offset = if row.version == 0 {
            answer.old_style_offsets.and_then(|o| o.first().copied())
        } else {
            answer.offset
        };
        expect_eq(row.step, Some(row.offset), offset)?;
        if let Some(timestamp) = row.answered_timestamp {
            expect_eq(row.step, Some(at(base, timestamp)), answer.timestamp)?;
        }
    }
    Ok(())
}

async fn earliest_and_latest(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, EARLIEST_AND_LATEST).await
}

async fn by_timestamp(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, BY_TIMESTAMP).await
}

async fn unknown_partition(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, _) = topic_with_records(&mut ctx, &mut client).await?;
    let unknown_topic = ctx.names.topic("nosuch");
    for (step, version, target) in [
        ("v9 partition 7", 9, (topic.as_str(), 7)),
        ("v3 partition 7", 3, (topic.as_str(), 7)),
        ("v9 unknown topic", 9, (unknown_topic.as_str(), 0)),
    ] {
        let answer = list(&mut client, step, version, target, LATEST).await?;
        expect_code(step, ErrorCode::UnknownTopicOrPartition, answer.error_code)?;
    }
    Ok(())
}
