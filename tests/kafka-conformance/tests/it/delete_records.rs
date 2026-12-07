use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{
    DeleteRecordsRequest, ErrorCode,
    delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic},
};

use crate::{
    common::{
        batch, connect, create_topic, expect_code, expect_eq, make, missing, now_ms, produce, send,
        topic_id,
    },
    fetch::{Ask, fetch},
    list_offsets::{EARLIEST, list},
};

/// Version 2 is flexible; version 0 is not.
const VERSIONS: &[(&str, i16)] = &[("v2", 2), ("v0", 0)];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "delete_records::advances_the_log_start_offset",
            advances_the_start_offset
        ),
        case!(
            "delete_records::an_offset_past_the_high_watermark_is_out_of_range",
            offset_past_the_end
        ),
        case!(
            "delete_records::a_fetch_below_the_new_start_is_out_of_range",
            fetch_below_the_start
        ),
    ]
}

/// A topic of one partition holding three records, at offsets 0, 1 and 2.
async fn topic_with_records(ctx: &mut Ctx, client: &mut Client) -> Result<String, Failure> {
    let topic = ctx.names.topic("delrec");
    create_topic(client, "create", &topic, 1).await?;
    for _ in 0..3 {
        let records = batch("produce", (-1, -1, -1), 1, now_ms(), 10)?;
        let answer = produce(client, "produce", 11, (&topic, 0), -1, &records).await?;
        expect_code("produce", ErrorCode::None, answer.error_code)?;
    }
    Ok(topic)
}

/// Deletes the records of partition `partition` before `offset`: the error code and the new low
/// watermark.
async fn delete(
    client: &mut Client,
    step: &'static str,
    version: i16,
    (topic, partition): (&str, i32),
    offset: i64,
) -> Result<(i16, i64), Failure> {
    let request = DeleteRecordsRequest::default()
        .topics(Some(vec![make(|t: &mut DeleteRecordsTopic| {
            topic.clone_into(&mut t.name);
            t.partitions = Some(vec![make(|p: &mut DeleteRecordsPartition| {
                p.partition_index = partition;
                p.offset = offset;
            })]);
        })]))
        .timeout_ms(30_000);
    let answer = send(client, step, version, request).await?;
    answer
        .topics
        .and_then(|t| t.into_iter().next())
        .and_then(|t| t.partitions)
        .and_then(|p| p.into_iter().next())
        .map(|p| (p.error_code, p.low_watermark))
        .ok_or_else(|| missing(step, "a partition result"))
}

async fn earliest(
    client: &mut Client,
    step: &'static str,
    topic: &str,
) -> Result<Option<i64>, Failure> {
    let answer = list(client, step, 9, (topic, 0), EARLIEST).await?;
    expect_code(step, ErrorCode::None, answer.error_code)?;
    Ok(answer.offset)
}

async fn advances_the_start_offset(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = topic_with_records(&mut ctx, &mut client).await?;
    expect_eq(
        "before",
        Some(0),
        earliest(&mut client, "before", &topic).await?,
    )?;
    let none = i16::from(ErrorCode::None);
    // (step, version, offset asked, low watermark answered). -1 means up to the high watermark;
    // an offset below the start changes nothing.
    for (step, version, offset, low) in [
        ("v2 to 1", 2, 1, 1),
        ("v0 to 2", 0, 2, 2),
        ("v2 below the start", 2, 1, 2),
        ("v0 to the high watermark with -1", 0, -1, 3),
    ] {
        expect_eq(
            step,
            (none, low),
            delete(&mut client, step, version, (&topic, 0), offset).await?,
        )?;
        expect_eq(step, Some(low), earliest(&mut client, step, &topic).await?)?;
    }
    Ok(())
}

async fn offset_past_the_end(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = topic_with_records(&mut ctx, &mut client).await?;
    let unknown = ctx.names.topic("nosuch");
    for &(step, version) in VERSIONS {
        let (code, low) = delete(&mut client, step, version, (&topic, 0), 4).await?;
        expect_eq(
            step,
            (i16::from(ErrorCode::OffsetOutOfRange), -1),
            (code, low),
        )?;
        let (code, _) = delete(&mut client, step, version, (&topic, 7), 1).await?;
        expect_code(step, ErrorCode::UnknownTopicOrPartition, code)?;
        let (code, _) = delete(&mut client, step, version, (&unknown, 0), 1).await?;
        expect_code(step, ErrorCode::UnknownTopicOrPartition, code)?;
    }
    expect_eq(
        "nothing was deleted",
        Some(0),
        earliest(&mut client, "after", &topic).await?,
    )
}

async fn fetch_below_the_start(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = topic_with_records(&mut ctx, &mut client).await?;
    let id = topic_id(&mut client, "id", &topic).await?;
    let (code, _) = delete(&mut client, "delete", 2, (&topic, 0), 2).await?;
    expect_code("delete", ErrorCode::None, code)?;
    for (step, version, offset, expected) in [
        ("v17 below the start", 17, 1, ErrorCode::OffsetOutOfRange),
        ("v11 at 0", 11, 0, ErrorCode::OffsetOutOfRange),
        ("v17 at the start", 17, 2, ErrorCode::None),
    ] {
        let ask = Ask {
            partitions: &[(0, offset)],
            max_wait_ms: 0,
            max_bytes: 1_048_576,
        };
        let answers = fetch(&mut client, step, version, (&topic, id), &ask).await?;
        let Some(first) = answers.first() else {
            return Err(missing(step, "a partition answer"));
        };
        expect_code(step, expected, first.error_code)?;
    }
    Ok(())
}
