use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{
    ErrorCode, FetchRequest,
    fetch_request::{FetchPartition, FetchTopic},
    fetch_response::PartitionData,
};
use tokio::time::{Duration, Instant};

use crate::common::{
    batch, connect, create_topic, expect_code, expect_eq, missing, now_ms, produce, send, topic_id,
};
use crate::until;

/// What a fetch asks: each `(partition, offset)` of the topic, and its limits.
#[derive(Debug)]
pub struct Ask<'a> {
    pub partitions: &'a [(i32, i64)],
    pub max_wait_ms: i32,
    pub max_bytes: i32,
}

/// A fetch at `version` from `offset`, and the base offsets of the batches it returns. The topic
/// holds two batches of 3 records, with base offsets 0 and 3. Version 4 names the topic and is
/// not flexible; version 17 uses the topic ID.
struct Start {
    step: &'static str,
    version: i16,
    at: i64,
    bases: &'static [i64],
}

const OFFSETS: &[Start] = &[
    Start {
        step: "v17 at the first batch",
        version: 17,
        at: 0,
        bases: &[0, 3],
    },
    Start {
        step: "v17 inside the first batch",
        version: 17,
        at: 1,
        bases: &[0, 3],
    },
    Start {
        step: "v17 at its last record",
        version: 17,
        at: 2,
        bases: &[0, 3],
    },
    Start {
        step: "v17 inside the last batch",
        version: 17,
        at: 4,
        bases: &[3],
    },
    Start {
        step: "v11 inside the first batch",
        version: 11,
        at: 1,
        bases: &[0, 3],
    },
    Start {
        step: "v4 inside the last batch",
        version: 4,
        at: 5,
        bases: &[3],
    },
];

/// A fetch from `offset` of a topic whose log ends at 6, and its answer.
struct Range {
    step: &'static str,
    version: i16,
    partition: i32,
    offset: i64,
    expect: ErrorCode,
}

const RANGES: &[Range] = &[
    Range {
        step: "v17 at the log end",
        version: 17,
        partition: 0,
        offset: 6,
        expect: ErrorCode::None,
    },
    Range {
        step: "v17 past the log end",
        version: 17,
        partition: 0,
        offset: 100,
        expect: ErrorCode::OffsetOutOfRange,
    },
    Range {
        step: "v11 one past the log end",
        version: 11,
        partition: 0,
        offset: 7,
        expect: ErrorCode::OffsetOutOfRange,
    },
    Range {
        step: "v17 negative",
        version: 17,
        partition: 0,
        offset: -1,
        expect: ErrorCode::OffsetOutOfRange,
    },
    Range {
        step: "v11 unknown partition",
        version: 11,
        partition: 9,
        offset: 0,
        expect: ErrorCode::UnknownTopicOrPartition,
    },
];

/// A fetch with `max_wait_ms` at the log end or at the start, and how long it may take.
struct Wait {
    step: &'static str,
    version: i16,
    pub max_wait_ms: i32,
    offset: i64,
    batches: usize,
    at_least: Duration,
    at_most: Duration,
}

const WAITS: &[Wait] = &[
    Wait {
        step: "v17 waits 1000 ms at the log end",
        version: 17,
        max_wait_ms: 1000,
        offset: 6,
        batches: 0,
        at_least: Duration::from_millis(900),
        at_most: Duration::from_millis(4000),
    },
    Wait {
        step: "v11 waits 600 ms at the log end",
        version: 11,
        max_wait_ms: 600,
        offset: 6,
        batches: 0,
        at_least: Duration::from_millis(500),
        at_most: Duration::from_millis(4000),
    },
    Wait {
        step: "v17 max_wait 0 at the log end",
        version: 17,
        max_wait_ms: 0,
        offset: 6,
        batches: 0,
        at_least: Duration::ZERO,
        at_most: Duration::from_millis(800),
    },
    Wait {
        step: "v17 max_wait 0 with data",
        version: 17,
        max_wait_ms: 0,
        offset: 0,
        batches: 2,
        at_least: Duration::ZERO,
        at_most: Duration::from_millis(800),
    },
    Wait {
        step: "v11 max_wait 0 with data",
        version: 11,
        max_wait_ms: 0,
        offset: 3,
        batches: 1,
        at_least: Duration::ZERO,
        at_most: Duration::from_millis(800),
    },
];

/// A fetch that has an error, at `version` with `isolation`, and what the answer holds besides the
/// code: a partition of an unknown topic or an unknown partition lists no aborted transactions,
/// an empty list, and an offset out of range lists none, null.
struct Failing {
    step: &'static str,
    version: i16,
    isolation: i8,
    what: Fault,
}

#[derive(Clone, Copy)]
enum Fault {
    OutOfRange,
    UnknownPartition,
    UnknownTopic,
}

const fn failing(step: &'static str, version: i16, isolation: i8, what: Fault) -> Failing {
    Failing {
        step,
        version,
        isolation,
        what,
    }
}

const FAILING: &[Failing] = &[
    failing("v17 out of range", 17, 0, Fault::OutOfRange),
    failing("v17 out of range, committed", 17, 1, Fault::OutOfRange),
    failing("v17 unknown partition", 17, 0, Fault::UnknownPartition),
    failing("v17 unknown topic", 17, 1, Fault::UnknownTopic),
    failing("v11 out of range", 11, 0, Fault::OutOfRange),
    failing("v11 unknown partition", 11, 1, Fault::UnknownPartition),
    failing("v11 unknown topic", 11, 0, Fault::UnknownTopic),
    failing("v4 out of range", 4, 1, Fault::OutOfRange),
    failing("v4 unknown partition", 4, 0, Fault::UnknownPartition),
    failing("v4 unknown topic", 4, 1, Fault::UnknownTopic),
];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "fetch::an_error_answers_null_records_and_offsets_of_minus_one",
            error_answer
        ),
        case!(
            "fetch::aborted_transactions_are_null_unless_the_isolation_level_is_committed",
            aborted_transactions
        ),
        case!(
            "fetch::offset_inside_batch_returns_whole_batch",
            offset_inside_batch
        ),
        case!(
            "fetch::only_the_first_non_empty_partition_may_exceed_max_bytes",
            first_partition_exceeds_max_bytes
        ),
        case!(
            "fetch::max_wait_is_honoured_and_zero_returns_what_is_there",
            max_wait
        ),
        case!(
            "fetch::offset_past_log_end_answers_offset_out_of_range",
            out_of_range
        ),
    ]
}

/// Fetches, and returns the answers for each partition in the order of the answer.
pub async fn fetch(
    client: &mut Client,
    step: &'static str,
    version: i16,
    target: (&str, [u8; 16]),
    ask: &Ask<'_>,
) -> Result<Vec<PartitionData>, Failure> {
    fetch_iso(client, step, version, target, ask, 0).await
}

pub async fn fetch_iso(
    client: &mut Client,
    step: &'static str,
    version: i16,
    (topic, id): (&str, [u8; 16]),
    ask: &Ask<'_>,
    isolation: i8,
) -> Result<Vec<PartitionData>, Failure> {
    let partitions = ask
        .partitions
        .iter()
        .map(|&(partition, offset)| {
            let mut p = FetchPartition::default();
            p.partition = partition;
            p.current_leader_epoch = Some(-1);
            p.fetch_offset = offset;
            p.last_fetched_epoch = Some(-1);
            p.log_start_offset = Some(-1);
            p.partition_max_bytes = 1_048_576;
            p.replica_directory_id = Some([0; 16]);
            p
        })
        .collect();
    let mut asked = FetchTopic::default();
    asked.topic = Some(topic.to_owned());
    asked.topic_id = Some(id);
    asked.partitions = Some(partitions);
    let mut request = FetchRequest::default().topics(Some(vec![asked]));
    request.replica_id = Some(-1);
    request.max_wait_ms = ask.max_wait_ms;
    request.min_bytes = 1;
    request.max_bytes = Some(ask.max_bytes);
    request.isolation_level = Some(isolation);
    request.session_id = Some(0);
    request.session_epoch = Some(-1);
    request.forgotten_topics_data = Some(Vec::new());
    request.rack_id = Some(String::new());
    let answer = send(client, step, version, request).await?;
    Ok(answer
        .responses
        .unwrap_or_default()
        .into_iter()
        .flat_map(|t| t.partitions.unwrap_or_default())
        .collect())
}

fn batches(partition: &PartitionData) -> Vec<i64> {
    partition.records.as_ref().map_or_else(Vec::new, |r| {
        r.batches.iter().map(|b| b.base_offset).collect()
    })
}

fn first<'a>(
    step: &'static str,
    partitions: &'a [PartitionData],
) -> Result<&'a PartitionData, Failure> {
    partitions
        .first()
        .ok_or_else(|| missing(step, "a partition answer"))
}

/// A topic of `partitions` partitions with two batches of 3 records on partition 0.
async fn topic_with_batches(
    ctx: &mut Ctx,
    client: &mut Client,
    partitions: i32,
) -> Result<(String, [u8; 16]), Failure> {
    let topic = ctx.names.topic("fetch");
    create_topic(client, "create", &topic, partitions).await?;
    for _ in 0..2 {
        let records = batch("produce", (-1, -1, -1), 3, now_ms(), 10)?;
        let answer = produce(client, "produce", 11, (&topic, 0), -1, &records).await?;
        expect_code("produce", ErrorCode::None, answer.error_code)?;
    }
    let id = topic_id(client, "topic id", &topic).await?;
    // Both batches can be read before any row runs.
    let ask = Ask {
        partitions: &[(0, 0)],
        max_wait_ms: 0,
        max_bytes: 1_048_576,
    };
    until!("both batches readable", {
        let answer = fetch(client, "both batches readable", 17, (&topic, id), &ask).await?;
        answer
            .first()
            .is_some_and(|p| p.error_code == 0 && batches(p).len() == 2)
    });
    Ok((topic, id))
}

async fn offset_inside_batch(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, id) = topic_with_batches(&mut ctx, &mut client, 1).await?;
    for row in OFFSETS {
        let ask = Ask {
            partitions: &[(0, row.at)],
            max_wait_ms: 500,
            max_bytes: 1_048_576,
        };
        let answer = fetch(&mut client, row.step, row.version, (&topic, id), &ask).await?;
        let partition = first(row.step, &answer)?;
        expect_code(row.step, ErrorCode::None, partition.error_code)?;
        expect_eq(row.step, row.bases.to_vec(), batches(partition))?;
    }
    Ok(())
}

async fn first_partition_exceeds_max_bytes(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("kip74");
    create_topic(&mut client, "create", &topic, 3).await?;
    for partition in [1, 2] {
        let records = batch("produce", (-1, -1, -1), 1, now_ms(), 2000)?;
        let answer = produce(
            &mut client,
            "produce",
            11,
            (&topic, partition),
            -1,
            &records,
        )
        .await?;
        expect_code("produce", ErrorCode::None, answer.error_code)?;
    }
    let id = topic_id(&mut client, "topic id", &topic).await?;
    // Each batch is over 2000 bytes, and the whole answer may hold 100. The first partition that
    // has data returns its batch anyway; the next one returns none.
    for (step, order, with_data) in [("p0 p1 p2", [0, 1, 2], 1), ("p2 p1 p0", [2, 1, 0], 2)] {
        let ask = Ask {
            partitions: &order.map(|p| (p, 0)),
            max_wait_ms: 500,
            max_bytes: 100,
        };
        let answer = fetch(&mut client, step, 17, (&topic, id), &ask).await?;
        let with_batches: Vec<i32> = answer
            .iter()
            .filter(|p| !batches(p).is_empty())
            .map(|p| p.partition_index)
            .collect();
        expect_eq(step, vec![with_data], with_batches)?;
        // A partition that is passed over for want of room has no error and no records, and
        // still says where its log ends: partition 0 is empty and the others hold one record.
        for partition in answer.iter().filter(|p| batches(p).is_empty()) {
            let end = i64::from(partition.partition_index != 0);
            expect_code(step, ErrorCode::None, partition.error_code)?;
            expect_eq(
                step,
                (end, true),
                (partition.high_watermark, partition.records.is_none()),
            )?;
        }
    }
    Ok(())
}

async fn max_wait(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, id) = topic_with_batches(&mut ctx, &mut client, 1).await?;
    for row in WAITS {
        let ask = Ask {
            partitions: &[(0, row.offset)],
            max_wait_ms: row.max_wait_ms,
            max_bytes: 1_048_576,
        };
        let started = Instant::now();
        let answer = fetch(&mut client, row.step, row.version, (&topic, id), &ask).await?;
        let elapsed = started.elapsed();
        let partition = first(row.step, &answer)?;
        expect_code(row.step, ErrorCode::None, partition.error_code)?;
        expect_eq(row.step, row.batches, batches(partition).len())?;
        expect_eq(
            row.step,
            true,
            elapsed >= row.at_least && elapsed <= row.at_most,
        )
        .map_err(|_| {
            Failure::new(
                row.step,
                format!("between {:?} and {:?}", row.at_least, row.at_most),
                format!("{elapsed:?}"),
            )
        })?;
    }
    Ok(())
}

async fn out_of_range(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, id) = topic_with_batches(&mut ctx, &mut client, 1).await?;
    for row in RANGES {
        let ask = Ask {
            partitions: &[(row.partition, row.offset)],
            max_wait_ms: 0,
            max_bytes: 1_048_576,
        };
        let answer = fetch(&mut client, row.step, row.version, (&topic, id), &ask).await?;
        expect_code(row.step, row.expect, first(row.step, &answer)?.error_code)?;
    }
    Ok(())
}

async fn error_answer(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, id) = topic_with_batches(&mut ctx, &mut client, 1).await?;
    let unknown = ctx.names.topic("nosuch");
    for row in FAILING {
        let (target, partition, offset, code) = match row.what {
            Fault::OutOfRange => ((topic.as_str(), id), 0, 100, ErrorCode::OffsetOutOfRange),
            Fault::UnknownPartition => (
                (topic.as_str(), id),
                9,
                0,
                ErrorCode::UnknownTopicOrPartition,
            ),
            Fault::UnknownTopic if row.version >= 13 => {
                ((unknown.as_str(), [7; 16]), 0, 0, ErrorCode::UnknownTopicId)
            }
            Fault::UnknownTopic => (
                (unknown.as_str(), [7; 16]),
                0,
                0,
                ErrorCode::UnknownTopicOrPartition,
            ),
        };
        let ask = Ask {
            partitions: &[(partition, offset)],
            max_wait_ms: 0,
            max_bytes: 1_048_576,
        };
        let answer = fetch_iso(
            &mut client,
            row.step,
            row.version,
            target,
            &ask,
            row.isolation,
        )
        .await?;
        let answer = first(row.step, &answer)?;
        expect_code(row.step, code, answer.error_code)?;
        expect_eq(row.step, true, answer.records.is_none())?;
        expect_eq(
            row.step,
            (-1, Some(-1)),
            (answer.high_watermark, answer.last_stable_offset),
        )?;
        if row.version >= 5 {
            expect_eq(row.step, Some(-1), answer.log_start_offset)?;
        }
        let aborted = match row.what {
            Fault::OutOfRange => None,
            Fault::UnknownPartition | Fault::UnknownTopic => Some(Vec::new()),
        };
        expect_eq(row.step, aborted, answer.aborted_transactions.clone())?;
    }
    Ok(())
}

/// A partition read without transactions lists no aborted transactions when it reads every
/// record, and an empty list when it reads only committed ones. One at the log end has no records.
async fn aborted_transactions(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, id) = topic_with_batches(&mut ctx, &mut client, 1).await?;
    for (step, version, isolation) in [
        ("v17 uncommitted", 17, 0),
        ("v17 committed", 17, 1),
        ("v11 uncommitted", 11, 0),
        ("v11 committed", 11, 1),
        ("v4 uncommitted", 4, 0),
        ("v4 committed", 4, 1),
    ] {
        for (offset, batches_read) in [(0, 2), (6, 0)] {
            let ask = Ask {
                partitions: &[(0, offset)],
                max_wait_ms: 0,
                max_bytes: 1_048_576,
            };
            let answer =
                fetch_iso(&mut client, step, version, (&topic, id), &ask, isolation).await?;
            let answer = first(step, &answer)?;
            expect_code(step, ErrorCode::None, answer.error_code)?;
            expect_eq(step, batches_read, batches(answer).len())?;
            expect_eq(step, batches_read == 0, answer.records.is_none())?;
            expect_eq(
                step,
                isolation == 1,
                answer.aborted_transactions == Some(Vec::new()),
            )?;
            expect_eq(step, isolation == 0, answer.aborted_transactions.is_none())?;
        }
    }
    Ok(())
}
