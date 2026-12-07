use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    batch, connect, create_topic, expect_code, expect_eq, init_producer_id, metadata, missing,
    now_ms, produce, produce_request, send, topic_of,
};

/// Version 8 is not flexible, version 11 is.
const VERSIONS: &[i16] = &[11, 8];

/// One produce call with `acks`, at `version`, of 2 records.
struct Call {
    step: &'static str,
    version: i16,
    required: i16,
}

const ACKS: &[Call] = &[
    Call {
        step: "v11 acks=1",
        version: 11,
        required: 1,
    },
    Call {
        step: "v11 acks=-1",
        version: 11,
        required: -1,
    },
    Call {
        step: "v8 acks=1",
        version: 8,
        required: 1,
    },
    Call {
        step: "v8 acks=-1",
        version: 8,
        required: -1,
    },
];

/// A batch of an idempotent producer: its epoch above the id's first, its first sequence, and
/// its record count; the error it is answered with and, when not -1, its base offset.
struct Batch {
    step: &'static str,
    epoch: i16,
    sequence: i32,
    records: i32,
    expect: ErrorCode,
    offset: i64,
}

const fn row(
    step: &'static str,
    (epoch, sequence, records): (i16, i32, i32),
    expect: ErrorCode,
    offset: i64,
) -> Batch {
    Batch {
        step,
        epoch,
        sequence,
        records,
        expect,
        offset,
    }
}

/// The broker keeps the last 5 batches of a producer: a retry of one gets its first answer.
const RETRIES: &[Batch] = &[
    row("seq 0", (0, 0, 1), ErrorCode::None, 0),
    row("seq 1", (0, 1, 1), ErrorCode::None, 1),
    row("seq 2", (0, 2, 1), ErrorCode::None, 2),
    row("seq 3", (0, 3, 1), ErrorCode::None, 3),
    row("seq 4", (0, 4, 1), ErrorCode::None, 4),
    row("seq 5", (0, 5, 1), ErrorCode::None, 5),
    row("seq 6", (0, 6, 1), ErrorCode::None, 6),
    row("retry of the last batch", (0, 6, 1), ErrorCode::None, 6),
    row(
        "retry of the oldest of the last 5",
        (0, 2, 1),
        ErrorCode::None,
        2,
    ),
    row(
        "retry of a batch older than the last 5",
        (0, 1, 1),
        ErrorCode::OutOfOrderSequenceNumber,
        -1,
    ),
    row("the retries stored nothing", (0, 7, 1), ErrorCode::None, 7),
];

const EPOCHS: &[Batch] = &[
    row("epoch 0, seq 0", (0, 0, 2), ErrorCode::None, 0),
    row("epoch 0, seq 2", (0, 2, 1), ErrorCode::None, 2),
    row(
        "new epoch must start at seq 0",
        (1, 5, 1),
        ErrorCode::OutOfOrderSequenceNumber,
        -1,
    ),
    row("epoch 1, seq 0", (1, 0, 1), ErrorCode::None, 3),
    row(
        "older epoch 0",
        (0, 3, 1),
        ErrorCode::InvalidProducerEpoch,
        -1,
    ),
    row("epoch 1, seq 1", (1, 1, 1), ErrorCode::None, 4),
    row("epoch 2, seq 0", (2, 0, 1), ErrorCode::None, 5),
    row(
        "older epoch 1",
        (1, 2, 1),
        ErrorCode::InvalidProducerEpoch,
        -1,
    ),
];

const GAPS: &[Batch] = &[
    row("seq 0", (0, 0, 1), ErrorCode::None, 0),
    row(
        "gap: seq 5 after seq 0",
        (0, 5, 1),
        ErrorCode::OutOfOrderSequenceNumber,
        -1,
    ),
    row("seq 1 after the refused gap", (0, 1, 1), ErrorCode::None, 1),
];

const NEGATIVE: &[Batch] = &[
    row("base sequence -1", (0, -1, 1), ErrorCode::InvalidRecord, -1),
    row("base sequence -7", (0, -7, 1), ErrorCode::InvalidRecord, -1),
    row(
        "seq 0 after the refused batches",
        (0, 0, 1),
        ErrorCode::None,
        0,
    ),
];

/// The first batch holds sequences `i32::MAX - 1`, `i32::MAX` and 0; the next one is 1.
const WRAP: &[Batch] = &[
    row(
        "seq i32::MAX - 1, 3 records",
        (0, i32::MAX - 1, 3),
        ErrorCode::None,
        0,
    ),
    row("seq 1 follows the wrap", (0, 1, 1), ErrorCode::None, 3),
    row(
        "seq 5 is a gap",
        (0, 5, 1),
        ErrorCode::OutOfOrderSequenceNumber,
        -1,
    ),
    row("retry of seq 1", (0, 1, 1), ErrorCode::None, 3),
    row("seq 2", (0, 2, 1), ErrorCode::None, 4),
];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "produce::acks_one_and_all_append_at_consecutive_offsets",
            acks_append
        ),
        case!(
            "produce::errors_are_answered_per_partition_and_the_connection_stays_open",
            errors_per_partition
        ),
        case!(
            "produce::future_create_time_is_accepted",
            future_create_time
        ),
        case!(
            "produce::idempotent_retry_of_any_of_the_last_5_batches_gets_its_offset",
            idempotent_retries
        ),
        case!(
            "produce::idempotent_epoch_bump_and_older_epoch",
            idempotent_epochs
        ),
        case!(
            "produce::idempotent_sequence_gap_is_out_of_order",
            idempotent_gaps
        ),
        case!(
            "produce::idempotent_negative_base_sequence_is_invalid_record",
            idempotent_negative
        ),
        case!(
            "produce::idempotent_sequence_wraps_at_i32_max",
            idempotent_wrap
        ),
    ]
}

async fn acks_append(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("acks");
    create_topic(&mut client, "create", &topic, 1).await?;
    let mut next = 0;
    for row in ACKS {
        let records = batch(row.step, (-1, -1, -1), 2, now_ms(), 10)?;
        let answer = produce(
            &mut client,
            row.step,
            row.version,
            (&topic, 0),
            row.required,
            &records,
        )
        .await?;
        expect_code(row.step, ErrorCode::None, answer.error_code)?;
        expect_eq(row.step, next, answer.base_offset)?;
        next += 2;
    }
    Ok(())
}

async fn errors_per_partition(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (topic, missing_topic) = (ctx.names.topic("errors"), ctx.names.topic("nosuch"));
    create_topic(&mut client, "create", &topic, 1).await?;
    for &version in VERSIONS {
        let step = "three partitions in one request";
        let records = batch(step, (-1, -1, -1), 1, now_ms(), 10)?;
        let request = produce_request(
            1,
            &[(&topic, 0), (&topic, 9), (&missing_topic, 0)],
            &records,
        );
        let answer = send(&mut client, step, version, request).await?;
        let codes: Vec<(String, i32, i16)> = answer
            .responses
            .unwrap_or_default()
            .into_iter()
            .flat_map(|t| {
                t.partition_responses
                    .unwrap_or_default()
                    .into_iter()
                    .map(move |p| (t.name.clone(), p.index, p.error_code))
            })
            .collect();
        for (name, index, expect) in [
            (&topic, 0, ErrorCode::None),
            (&topic, 9, ErrorCode::UnknownTopicOrPartition),
            (&missing_topic, 0, ErrorCode::UnknownTopicOrPartition),
        ] {
            let Some((_, _, code)) = codes.iter().find(|(n, i, _)| n == name && *i == index) else {
                return Err(missing(step, &format!("an answer for {name}-{index}")));
            };
            expect_code(step, expect, *code)?;
        }
    }
    let mut corrupt = batch("corrupt", (-1, -1, -1), 1, now_ms(), 10)?;
    corrupt.crc ^= 1;
    let large = batch("large", (-1, -1, -1), 1, now_ms(), 1_100_000)?;
    for (step, records, expect) in [
        ("bad crc", &corrupt, ErrorCode::CorruptMessage),
        (
            "record over max.message.bytes",
            &large,
            ErrorCode::MessageTooLarge,
        ),
    ] {
        let answer = produce(&mut client, step, 11, (&topic, 0), 1, records).await?;
        expect_code(step, expect, answer.error_code)?;
    }
    // The connection is still open: it answers a request after every error above.
    let answer = metadata(&mut client, "after the errors", 12, &[&topic], false).await?;
    expect_code(
        "after the errors",
        ErrorCode::None,
        topic_of("after the errors", &answer, &topic)?.error_code,
    )
}

async fn future_create_time(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("future");
    create_topic(&mut client, "create", &topic, 1).await?;
    for (&version, days) in VERSIONS.iter().zip([2, 400]) {
        let step = if version == 11 {
            "v11, 2 days ahead"
        } else {
            "v8, 400 days ahead"
        };
        let records = batch(step, (-1, -1, -1), 1, now_ms() + days * 86_400_000, 10)?;
        let answer = produce(&mut client, step, version, (&topic, 0), 1, &records).await?;
        expect_code(step, ErrorCode::None, answer.error_code)?;
    }
    Ok(())
}

/// Sends the rows of `rows` in order, as one idempotent producer, at each version.
async fn run(mut ctx: Ctx, slug: &str, rows: &[Batch]) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for &version in VERSIONS {
        let topic = ctx.names.topic(slug);
        create_topic(&mut client, "create", &topic, 1).await?;
        let (producer_id, first_epoch) = init_producer_id(&mut client, "init producer id").await?;
        send_rows(
            &mut client,
            version,
            (&topic, producer_id, first_epoch),
            rows,
        )
        .await?;
    }
    Ok(())
}

async fn send_rows(
    client: &mut Client,
    version: i16,
    (topic, producer_id, first_epoch): (&str, i64, i16),
    rows: &[Batch],
) -> Result<(), Failure> {
    for row in rows {
        let records = batch(
            row.step,
            (producer_id, first_epoch + row.epoch, row.sequence),
            row.records,
            now_ms(),
            10,
        )?;
        let answer = produce(client, row.step, version, (topic, 0), -1, &records).await?;
        expect_code(row.step, row.expect, answer.error_code)?;
        if row.offset >= 0 {
            expect_eq(row.step, row.offset, answer.base_offset)?;
        }
    }
    Ok(())
}

async fn idempotent_retries(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, "retries", RETRIES).await
}

async fn idempotent_epochs(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, "epochs", EPOCHS).await
}

async fn idempotent_gaps(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, "gaps", GAPS).await
}

async fn idempotent_negative(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, "negative", NEGATIVE).await
}

async fn idempotent_wrap(ctx: Ctx) -> Result<(), Failure> {
    run(ctx, "wrap", WRAP).await
}
