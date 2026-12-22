use bytes::Bytes;
use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{
    BatchAttribute, Compression, ErrorCode, ListOffsetsRequest,
    list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
    list_offsets_response::ListOffsetsPartitionResponse,
    record::{Record, deflated, inflated},
};

use crate::common::{
    batch, connect, create_topic, expect_code, expect_eq, missing, now_ms, produce, send,
};

pub const EARLIEST: i64 = -2;
pub const LATEST: i64 = -1;
const MAX_TIMESTAMP: i64 = -3;
const EARLIEST_LOCAL: i64 = -4;
const LATEST_TIERED: i64 = -5;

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

const SPECIAL: &[Lookup] = &[
    lookup("v7 largest timestamp", 7, MAX_TIMESTAMP, 2, Some(30_000)),
    lookup("v9 largest timestamp", 9, MAX_TIMESTAMP, 2, Some(30_000)),
    lookup("v8 earliest local", 8, EARLIEST_LOCAL, 0, Some(-1)),
    lookup("v9 earliest local", 9, EARLIEST_LOCAL, 0, Some(-1)),
    lookup("v9 latest tiered", 9, LATEST_TIERED, -1, Some(-1)),
];

/// The same lookups as a consumer that reads only committed records.
const COMMITTED: &[Lookup] = &[
    lookup("v2 latest", 2, LATEST, 3, Some(-1)),
    lookup("v9 latest", 9, LATEST, 3, Some(-1)),
    lookup("v9 earliest", 9, EARLIEST, 0, Some(-1)),
    lookup("v9 largest timestamp", 9, MAX_TIMESTAMP, 2, Some(30_000)),
    lookup("v9 exactly the second", 9, 20_000, 1, Some(20_000)),
];

/// A lookup that a version does not answer, or that no version does.
const UNSUPPORTED: &[(&str, i16, i64)] = &[
    ("v0 largest timestamp", 0, MAX_TIMESTAMP),
    ("v1 largest timestamp", 1, MAX_TIMESTAMP),
    ("v6 largest timestamp", 6, MAX_TIMESTAMP),
    ("v6 earliest local", 6, EARLIEST_LOCAL),
    ("v7 earliest local", 7, EARLIEST_LOCAL),
    ("v8 latest tiered", 8, LATEST_TIERED),
    ("v7 latest tiered", 7, LATEST_TIERED),
    ("v9 one below the special ones", 9, -6),
    ("v9 far below", 9, -100),
    ("v1 one below the special ones", 1, -6),
    ("v4 far below", 4, -1_000_000),
];

/// A special timestamp that the version does not have, asked of a topic that does not exist.
const UNSUPPORTED_ON_UNKNOWN_TOPIC: &[(&str, i16, i64)] = &[
    ("v0 largest timestamp", 0, MAX_TIMESTAMP),
    ("v6 largest timestamp", 6, MAX_TIMESTAMP),
    ("v7 earliest local", 7, EARLIEST_LOCAL),
    ("v8 latest tiered", 8, LATEST_TIERED),
];

/// When a version 0 lookup asks, as a moment of the topic's life.
#[derive(Clone, Copy)]
enum When {
    Latest,
    Earliest,
    /// An hour after the topic's records were created: later than any of them.
    Future,
    /// Before the topic's records were last written to.
    Past,
}

/// A version 0 lookup, and the offsets it answers, newest first.
struct Old {
    step: &'static str,
    when: When,
    max_num_offsets: i32,
    code: ErrorCode,
    offsets: &'static [i64],
}

const fn old(step: &'static str, when: When, max_num_offsets: i32, offsets: &'static [i64]) -> Old {
    Old {
        step,
        when,
        max_num_offsets,
        code: ErrorCode::None,
        offsets,
    }
}

/// On the topic of three records.
const OLD_OFFSETS: &[Old] = &[
    old("latest, room for 5", When::Latest, 5, &[3, 0]),
    old("latest, room for 2", When::Latest, 2, &[3, 0]),
    old("latest, room for 1", When::Latest, 1, &[3]),
    old("latest, room for 0", When::Latest, 0, &[]),
    old("earliest, room for 5", When::Earliest, 5, &[0]),
    old("earliest, room for 0", When::Earliest, 0, &[]),
    old("a past time", When::Past, 5, &[]),
    old("a time to come, room for 5", When::Future, 5, &[3, 0]),
    old("a time to come, room for 1", When::Future, 1, &[3]),
    Old {
        code: ErrorCode::UnknownServerError,
        ..old("room for -1", When::Latest, -1, &[])
    },
];

/// On a topic with no records.
const OLD_OFFSETS_EMPTY: &[Old] = &[
    old("empty, latest", When::Latest, 5, &[0]),
    old("empty, earliest", When::Earliest, 5, &[0]),
    old("empty, a time to come", When::Future, 5, &[0]),
    old("empty, a past time", When::Past, 5, &[]),
];

pub fn cases() -> Vec<Case> {
    vec![
        case!("list_offsets::earliest_and_latest", earliest_and_latest),
        case!("list_offsets::by_timestamp", by_timestamp),
        case!(
            "list_offsets::unknown_partition_answers_unknown_topic_or_partition",
            unknown_partition
        ),
        case!(
            "list_offsets::special_timestamps_are_answered_from_the_version_that_added_them",
            special
        ),
        case!(
            "list_offsets::unsupported_timestamps_answer_unsupported_version",
            unsupported
        ),
        case!(
            "list_offsets::version_0_answers_a_list_of_offsets",
            version_0
        ),
        case!(
            "list_offsets::read_committed_answers_as_read_uncommitted_without_transactions",
            committed
        ),
        case!(
            "list_offsets::an_empty_partition_answers_its_start_and_no_timestamp",
            empty
        ),
        case!(
            "list_offsets::the_largest_timestamp_is_at_the_first_offset_that_has_it",
            largest_timestamp
        ),
        case!(
            "list_offsets::the_largest_timestamp_in_a_compressed_batch_is_at_its_first_record_that_has_it",
            largest_timestamp_compressed
        ),
        case!(
            "list_offsets::an_unsupported_timestamp_on_an_unknown_topic_answers_unsupported_version",
            unsupported_on_unknown_topic
        ),
        case!(
            "list_offsets::a_partition_named_twice_answers_invalid_request_each_time",
            named_twice
        ),
        case!(
            "list_offsets::leader_epoch_is_that_of_the_log",
            leader_epoch
        ),
    ]
}

/// What a ListOffsets request asks of one topic: each `(partition, timestamp)`, and the old
/// version's limit and the isolation level.
#[derive(Debug)]
pub struct Query<'a> {
    pub topic: &'a str,
    pub partitions: &'a [(i32, i64)],
    pub max_num_offsets: i32,
    pub isolation: i8,
}

pub async fn list_all(
    client: &mut Client,
    step: &'static str,
    version: i16,
    query: &Query<'_>,
) -> Result<Vec<ListOffsetsPartitionResponse>, Failure> {
    let partitions = query
        .partitions
        .iter()
        .map(|&(partition, timestamp)| {
            let mut asked = ListOffsetsPartition::default();
            asked.partition_index = partition;
            asked.current_leader_epoch = Some(-1);
            asked.timestamp = timestamp;
            asked.max_num_offsets = Some(query.max_num_offsets);
            asked
        })
        .collect();
    let mut asked_topic = ListOffsetsTopic::default();
    asked_topic.name = query.topic.to_owned();
    asked_topic.partitions = Some(partitions);
    let mut request = ListOffsetsRequest::default().topics(Some(vec![asked_topic]));
    request.replica_id = -1;
    request.isolation_level = Some(query.isolation);
    let answer = send(client, step, version, request).await?;
    answer
        .topics
        .and_then(|t| t.into_iter().next())
        .and_then(|t| t.partitions)
        .ok_or_else(|| missing(step, "the partition answers"))
}

pub async fn list(
    client: &mut Client,
    step: &'static str,
    version: i16,
    (topic, partition): (&str, i32),
    timestamp: i64,
) -> Result<ListOffsetsPartitionResponse, Failure> {
    let query = Query {
        topic,
        partitions: &[(partition, timestamp)],
        max_num_offsets: 1,
        isolation: 0,
    };
    let answers = list_all(client, step, version, &query).await?;
    answers
        .into_iter()
        .next()
        .ok_or_else(|| missing(step, "a partition answer"))
}

/// A time relative to the base: negative values are special lookups and answers.
fn at(base: i64, time: i64) -> i64 {
    if time < 0 { time } else { base + time }
}

/// A topic with a record at each of `times`, one batch each.
async fn topic_with_times(
    ctx: &mut Ctx,
    client: &mut Client,
    times: &[i64],
) -> Result<String, Failure> {
    let topic = ctx.names.topic("offsets");
    create_topic(client, "create", &topic, 1).await?;
    for &time in times {
        let records = batch("produce", (-1, -1, -1), 1, time, 10)?;
        let answer = produce(client, "produce", 11, (&topic, 0), -1, &records).await?;
        expect_code("produce", ErrorCode::None, answer.error_code)?;
    }
    Ok(topic)
}

/// A topic with the three records of [`Lookup`], and the base time.
async fn topic_with_records(ctx: &mut Ctx, client: &mut Client) -> Result<(String, i64), Failure> {
    let base = now_ms() - 3_600_000;
    let times = [10_000, 20_000, 30_000].map(|delay| base + delay);
    Ok((topic_with_times(ctx, client, &times).await?, base))
}

async fn run(mut ctx: Ctx, rows: &[Lookup], isolation: i8) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, base) = topic_with_records(&mut ctx, &mut client).await?;
    for row in rows {
        let query = Query {
            topic: &topic,
            partitions: &[(0, at(base, row.timestamp))],
            max_num_offsets: 1,
            isolation,
        };
        let answers = list_all(&mut client, row.step, row.version, &query).await?;
        let answer = answers
            .first()
            .ok_or_else(|| missing(row.step, "a partition answer"))?;
        expect_code(row.step, ErrorCode::None, answer.error_code)?;
        let offset = if row.version == 0 {
            answer
                .old_style_offsets
                .as_ref()
                .and_then(|o| o.first().copied())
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
    run(ctx, EARLIEST_AND_LATEST, 0).await
}

async fn by_timestamp(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, BY_TIMESTAMP, 0).await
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

async fn special(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, SPECIAL, 0).await
}

async fn committed(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, COMMITTED, 1).await
}

/// A refused lookup answers offset and timestamp -1, and no offsets at version 0.
async fn unsupported(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, _) = topic_with_records(&mut ctx, &mut client).await?;
    for &(step, version, timestamp) in UNSUPPORTED {
        let answer = list(&mut client, step, version, (&topic, 0), timestamp).await?;
        expect_code(step, ErrorCode::UnsupportedVersion, answer.error_code)?;
        if version == 0 {
            expect_eq(step, Some(Vec::new()), answer.old_style_offsets)?;
        } else {
            expect_eq(
                step,
                (Some(-1), Some(-1)),
                (answer.offset, answer.timestamp),
            )?;
        }
        if version >= 4 {
            expect_eq(step, Some(-1), answer.leader_epoch)?;
        }
    }
    Ok(())
}

async fn old_offsets(
    client: &mut Client,
    topic: &str,
    base: i64,
    rows: &[Old],
) -> Result<(), Failure> {
    for row in rows {
        let timestamp = match row.when {
            When::Latest => LATEST,
            When::Earliest => EARLIEST,
            When::Future => now_ms() + 3_600_000,
            When::Past => base + 25_000,
        };
        let query = Query {
            topic,
            partitions: &[(0, timestamp)],
            max_num_offsets: row.max_num_offsets,
            isolation: 0,
        };
        let answers = list_all(client, row.step, 0, &query).await?;
        let answer = answers
            .first()
            .ok_or_else(|| missing(row.step, "a partition answer"))?;
        expect_code(row.step, row.code, answer.error_code)?;
        expect_eq(
            row.step,
            Some(row.offsets.to_vec()),
            answer.old_style_offsets.clone(),
        )?;
    }
    Ok(())
}

async fn version_0(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, base) = topic_with_records(&mut ctx, &mut client).await?;
    old_offsets(&mut client, &topic, base, OLD_OFFSETS).await?;
    let empty = topic_with_times(&mut ctx, &mut client, &[]).await?;
    old_offsets(&mut client, &empty, base, OLD_OFFSETS_EMPTY).await
}

async fn empty(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = topic_with_times(&mut ctx, &mut client, &[]).await?;
    for (step, timestamp, offset) in [
        ("latest", LATEST, 0),
        ("earliest", EARLIEST, 0),
        ("largest timestamp", MAX_TIMESTAMP, -1),
        ("earliest local", EARLIEST_LOCAL, 0),
        ("latest tiered", LATEST_TIERED, -1),
        ("a time", 0, -1),
    ] {
        let answer = list(&mut client, step, 9, (&topic, 0), timestamp).await?;
        expect_code(step, ErrorCode::None, answer.error_code)?;
        expect_eq(
            step,
            (Some(offset), Some(-1)),
            (answer.offset, answer.timestamp),
        )?;
    }
    Ok(())
}

/// Three records created at `time - 1000`, `time - 1000` and `time - 5000`.
async fn largest_timestamp(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let time = now_ms();
    let times = [time - 1000, time - 1000, time - 5000];
    let topic = topic_with_times(&mut ctx, &mut client, &times).await?;
    let step = "largest timestamp";
    let answer = list(&mut client, step, 9, (&topic, 0), MAX_TIMESTAMP).await?;
    expect_eq(
        step,
        (Some(0), Some(time - 1000)),
        (answer.offset, answer.timestamp),
    )?;
    // The first record at or after a time is not the one with the smallest time above it.
    let step = "a time before the third record";
    let answer = list(&mut client, step, 9, (&topic, 0), time - 3000).await?;
    expect_eq(
        step,
        (Some(0), Some(time - 1000)),
        (answer.offset, answer.timestamp),
    )?;
    Ok(())
}

/// One batch compressed with `codec` that holds a record at each of `times`.
fn timed_batch(
    step: &'static str,
    times: &[i64],
    codec: Compression,
) -> Result<deflated::Batch, Failure> {
    let base = times.first().copied().unwrap_or_default();
    let count = i32::try_from(times.len()).unwrap_or(i32::MAX);
    let mut builder = inflated::Batch::builder()
        .attributes(BatchAttribute::default().compression(codec).into())
        .producer_id(-1)
        .producer_epoch(-1)
        .base_sequence(-1)
        .base_timestamp(base)
        .max_timestamp(times.iter().copied().max().unwrap_or(base))
        .last_offset_delta(count - 1);
    for (offset, &time) in (0..).zip(times) {
        builder = builder.record(
            Record::builder()
                .offset_delta(offset)
                .timestamp_delta(time - base)
                .value(Some(Bytes::from_static(b"value"))),
        );
    }
    builder
        .build()
        .and_then(deflated::Batch::try_from)
        .map_err(|e| Failure::new(step, "a record batch", e.to_string()))
}

/// A gzip batch of records created at `time - 5000`, `time - 1000` and `time - 1000` (offsets 0
/// to 2), then a plain batch of one record created at `time - 1000` (offset 3).
async fn largest_timestamp_compressed(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("offsets");
    create_topic(&mut client, "create", &topic, 1).await?;
    let time = now_ms();
    let batches = [
        (
            &[time - 5000, time - 1000, time - 1000][..],
            Compression::Gzip,
        ),
        (&[time - 1000][..], Compression::None),
    ];
    for (times, codec) in batches {
        let records = timed_batch("produce", times, codec)?;
        let answer = produce(&mut client, "produce", 11, (&topic, 0), -1, &records).await?;
        expect_code("produce", ErrorCode::None, answer.error_code)?;
    }
    for (step, version) in [("v7", 7), ("v9", 9)] {
        let answer = list(&mut client, step, version, (&topic, 0), MAX_TIMESTAMP).await?;
        expect_code(step, ErrorCode::None, answer.error_code)?;
        expect_eq(
            step,
            (Some(1), Some(time - 1000)),
            (answer.offset, answer.timestamp),
        )?;
    }
    Ok(())
}

/// The timestamp is refused before the topic is looked up, at version 0 too.
async fn unsupported_on_unknown_topic(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("nosuch");
    for &(step, version, timestamp) in UNSUPPORTED_ON_UNKNOWN_TOPIC {
        let answer = list(&mut client, step, version, (&topic, 0), timestamp).await?;
        expect_code(step, ErrorCode::UnsupportedVersion, answer.error_code)?;
    }
    Ok(())
}

async fn named_twice(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("twice");
    create_topic(&mut client, "create", &topic, 2).await?;
    // Kafka answers NOT_LEADER_OR_FOLLOWER for a moment after it creates a topic.
    crate::until!("partition 1 ready", {
        let answer = list(&mut client, "partition 1 ready", 9, (&topic, 1), LATEST).await?;
        answer.error_code == 0
    });
    let query = Query {
        topic: &topic,
        partitions: &[(0, LATEST), (0, EARLIEST), (1, LATEST)],
        max_num_offsets: 1,
        isolation: 0,
    };
    for version in [1, 9] {
        let step = if version == 1 { "v1" } else { "v9" };
        let answers = list_all(&mut client, step, version, &query).await?;
        let got: Vec<(i32, i16, Option<i64>)> = answers
            .iter()
            .map(|a| (a.partition_index, a.error_code, a.offset))
            .collect();
        let invalid = i16::from(ErrorCode::InvalidRequest);
        let expected = vec![
            (0, invalid, Some(-1)),
            (0, invalid, Some(-1)),
            (1, 0, Some(0)),
        ];
        expect_eq(step, expected, got)?;
    }
    Ok(())
}

/// The log's epoch of what is answered, and -1 when nothing is.
async fn leader_epoch(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, base) = topic_with_records(&mut ctx, &mut client).await?;
    for (step, version, timestamp, epoch) in [
        ("v9 earliest", 9, EARLIEST, Some(0)),
        ("v9 latest", 9, LATEST, Some(0)),
        ("v9 a time", 9, at(base, 20_000), Some(0)),
        ("v9 largest timestamp", 9, MAX_TIMESTAMP, Some(0)),
        ("v9 after the last", 9, at(base, 99_999), Some(-1)),
        ("v4 latest", 4, LATEST, Some(0)),
        ("v3 latest", 3, LATEST, None),
    ] {
        let answer = list(&mut client, step, version, (&topic, 0), timestamp).await?;
        expect_eq(step, epoch, answer.leader_epoch)?;
    }
    Ok(())
}
