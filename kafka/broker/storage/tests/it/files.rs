//! How a file is laid out: each partition's batches together, partitions in order, then the
//! footer, its length and the format byte.
use crate::common::Bucket;
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::ids::{FileName, ProducerId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::files::{FILE_FORMAT, FileBody, FileError, Files, Slice};
use mds_kafka_broker_storage::values::{FooterBatch, FooterPart, FooterValue, SliceValue};
use std::time::Duration;
use tokio::time::{Instant, sleep};

fn at(topic: u64, partition: u32) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(topic),
        partition,
    }
}

fn batch(fill: u8, len: usize, records: u32, max_timestamp_ms: i64) -> CheckedBatch {
    CheckedBatch {
        bytes: Bytes::from(vec![fill; len]),
        records,
        max_timestamp_ms,
        sequenced: None,
        log_append_ms: None,
    }
}

fn sequenced(producer: i64, first_seq: i32, last_seq: i32) -> Sequenced {
    Sequenced {
        producer: ProducerId(producer),
        epoch: 2,
        first_seq,
        last_seq,
    }
}

/// Five batches of three partitions, given out of order. One partition mixes batches with and
/// without a producer.
fn batches() -> Vec<(TopicPartition, CheckedBatch)> {
    let idempotent = |mut batch: CheckedBatch, seq| {
        batch.sequenced = Some(seq);
        batch
    };
    vec![
        (
            at(9, 0),
            idempotent(batch(b'a', 10, 2, 500), sequenced(7, 0, 1)),
        ),
        (at(2, 4), batch(b'b', 20, 3, 900)),
        (at(9, 0), batch(b'e', 3, 5, 50)),
        (
            at(9, 0),
            idempotent(batch(b'c', 5, 1, 400), sequenced(7, 2, 2)),
        ),
        (at(2, 1), batch(b'd', 7, 4, 100)),
    ]
}

fn joined(body: &FileBody) -> Vec<u8> {
    body.payload
        .iter()
        .flat_map(|part| part.iter().copied())
        .collect()
}

fn slice_value(topic: u64, partition: u32, start: u64, len: u64, records: u32) -> SliceValue {
    SliceValue {
        topic,
        partition,
        start,
        len,
        records,
    }
}

#[test]
fn batches_are_grouped_by_partition_in_order_and_kept_in_the_order_given() {
    let body = FileBody::of(&batches());
    let place = |at, start, len, records| Slice {
        at,
        start,
        len,
        records,
    };
    let expected = [
        place(at(9, 0), 27, 10, 2),
        place(at(2, 4), 7, 20, 3),
        place(at(9, 0), 37, 3, 5),
        place(at(9, 0), 40, 5, 1),
        place(at(2, 1), 0, 7, 4),
    ];
    assert_eq!(body.places, expected);
    assert_eq!(body.footer_batches, [Some(0), None, None, Some(1), None]);
    let file = joined(&body);
    for ((_, batch), place) in batches().iter().zip(&body.places) {
        let start = usize::try_from(place.start).unwrap();
        assert_eq!(file[start..start + batch.bytes.len()], batch.bytes[..]);
    }
    assert_eq!(body.payload.content_length(), file.len());
}

#[test]
fn the_footer_lists_each_partition_with_its_batches_that_have_a_producer() {
    let file = Bytes::from(joined(&FileBody::of(&batches())));
    let footer = FileBody::footer(&file).unwrap();
    let part = |slice, max_timestamp_ms, producers| FooterPart {
        slice: Some(slice),
        max_timestamp_ms,
        producers,
    };
    let footer_batch = |first_seq, last_seq, delta| FooterBatch {
        producer: 7,
        epoch: 2,
        first_seq,
        last_seq,
        delta,
    };
    let expected = FooterValue {
        parts: vec![
            part(slice_value(2, 1, 0, 7, 4), 100, vec![]),
            part(slice_value(2, 4, 7, 20, 3), 900, vec![]),
            part(
                slice_value(9, 0, 27, 18, 8),
                500,
                vec![footer_batch(0, 1, 0), footer_batch(2, 2, 7)],
            ),
        ],
    };
    assert_eq!(footer, expected);
    let footer_len = file.len() - 45 - 5;
    let length = u32::try_from(footer_len).unwrap().to_be_bytes();
    assert_eq!(file[file.len() - 5..file.len() - 1], length);
    assert_eq!(file[file.len() - 1], FILE_FORMAT);
}

#[test]
fn the_producer_fields_of_each_batch_are_read_back_from_the_footer() {
    let edges = [
        sequenced(0, 0, 0),
        Sequenced {
            epoch: i16::MAX,
            ..sequenced(i64::MAX, i32::MAX - 2, 4)
        },
        sequenced(7, i32::MAX, i32::MAX),
    ];
    let mut given = vec![(at(3, 0), batch(b'n', 4, 1, -1))];
    for (n, seq) in (0_u32..).zip(edges) {
        let mut idempotent = batch(b'i', 6, 1, 10);
        idempotent.sequenced = Some(seq);
        given.push((at(3, n % 2), idempotent));
    }
    let file = Bytes::from(joined(&FileBody::of(&given)));
    let footer = FileBody::footer(&file).unwrap();
    let read: Vec<Vec<(Sequenced, u32)>> = footer
        .parts
        .iter()
        .map(|part| {
            let read = |b: &FooterBatch| {
                let sequenced = Sequenced {
                    producer: ProducerId(b.producer),
                    epoch: i16::try_from(b.epoch).unwrap(),
                    first_seq: b.first_seq,
                    last_seq: b.last_seq,
                };
                (sequenced, b.delta)
            };
            part.producers.iter().map(read).collect()
        })
        .collect();
    let expected = [vec![(edges[0], 1), (edges[2], 2)], vec![(edges[1], 0)]];
    assert_eq!(read, expected);
    let max_timestamps: Vec<i64> = footer.parts.iter().map(|p| p.max_timestamp_ms).collect();
    assert_eq!(max_timestamps, [10, 10]);
}

#[test]
fn the_bytes_of_a_batch_are_shared_not_copied() {
    let given = batches();
    let body = FileBody::of(&given);
    let parts: Vec<*const u8> = body.payload.iter().map(|part| part.as_ptr()).collect();
    for (_, batch) in &given {
        assert!(
            parts.contains(&batch.bytes.as_ptr()),
            "a batch of {} bytes was copied",
            batch.bytes.len()
        );
    }
}

#[test]
fn a_file_of_no_batches_has_an_empty_footer() {
    let body = FileBody::of(&[]);
    assert!(body.places.is_empty());
    let file = Bytes::from(joined(&body));
    assert_eq!(FileBody::footer(&file), Ok(FooterValue::default()));
}

#[test]
fn a_tail_of_another_format_or_too_short_for_its_footer_is_refused() {
    let file = joined(&FileBody::of(&batches()));
    let mut other_format = file.clone();
    *other_format.last_mut().unwrap() = 2;
    let end = file.len() - 5;
    let mut too_long = file.clone();
    too_long[end..end + 4].copy_from_slice(&u32::MAX.to_be_bytes());
    let cut = file[file.len() - 20..].to_vec();
    for (what, tail) in [
        ("another format", other_format),
        ("a length past the start", too_long),
        ("a tail without all its footer", cut),
        ("4 bytes", vec![0, 0, 0, FILE_FORMAT]),
        ("nothing", vec![]),
    ] {
        let read = FileBody::footer(&Bytes::from(tail));
        let Err(FileError::Refused(_)) = read else {
            panic!("{what}: expected a refusal, got {read:?}");
        };
    }
}

const NAME: FileName = FileName {
    run: RunId(9),
    seq: 3,
};

/// Puts `batches()` as file 9/3 of cluster `c1` in `bucket`, and how long it took.
async fn put_in(bucket: &Bucket) -> (Result<(), FileError>, Duration) {
    let started = Instant::now();
    let files = Files::new(bucket.store(), "c1");
    let put = files.put(NAME, &FileBody::of(&batches())).await;
    (put, started.elapsed())
}

#[tokio::test(start_paused = true)]
async fn a_file_is_put_under_the_cluster_id_by_its_run_and_number() {
    let bucket = Bucket::default();
    let (put, _) = put_in(&bucket).await;
    assert_eq!(put, Ok(()));
    assert_eq!(bucket.attempts(), ["c1/wal/9/3"]);
    let stored = bucket.object("c1/wal/9/3").await.unwrap();
    assert_eq!(stored, joined(&FileBody::of(&batches())));
}

#[tokio::test(start_paused = true)]
async fn a_failed_put_is_sent_again_every_200_ms() {
    let bucket = Bucket::default();
    bucket.down(true);
    let up = bucket.clone();
    tokio::spawn(async move {
        sleep(Duration::from_millis(1_100)).await;
        up.down(false);
    });
    let (put, took) = put_in(&bucket).await;
    assert_eq!(put, Ok(()));
    assert_eq!(took, Duration::from_millis(1_200));
    assert_eq!(bucket.attempts().len(), 7, "at 0, 200, ..., 1200 ms");
    assert!(bucket.object("c1/wal/9/3").await.is_some());
}

#[tokio::test(start_paused = true)]
async fn a_file_s3_does_not_take_for_10_s_is_given_up() {
    let bucket = Bucket::default();
    bucket.down(true);
    let (put, took) = put_in(&bucket).await;
    let Err(FileError::Unavailable(_)) = put else {
        panic!("expected Unavailable, got {put:?}");
    };
    assert!(
        (Duration::from_secs(10)..Duration::from_millis(10_200)).contains(&took),
        "given up after {took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_put_that_hangs_is_cut_after_5_s_and_sent_again() {
    let bucket = Bucket::default();
    bucket.slow_puts([Duration::from_secs(60)]);
    let (put, took) = put_in(&bucket).await;
    assert_eq!(put, Ok(()));
    assert_eq!(took, Duration::from_millis(5_200));
    assert_eq!(bucket.attempts().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn an_object_an_earlier_attempt_put_counts_as_put() {
    let bucket = Bucket::default();
    assert_eq!(put_in(&bucket).await.0, Ok(()));
    assert_eq!(put_in(&bucket).await.0, Ok(()));
    assert_eq!(bucket.attempts().len(), 2);
}
