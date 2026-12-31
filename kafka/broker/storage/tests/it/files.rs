//! How a file is laid out: each partition's batches together, partitions in order, then the
//! footer, its length and the format byte.
use crate::common::Bucket;
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::ids::{FileName, ProducerId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::files::{FILE_FORMAT, FileBody, FileError, Files, Slice};
use mds_kafka_broker_storage::values::{FooterBatch, FooterPart, FooterValue, SliceValue};
use object_store::path::Path;
use object_store::{ObjectStore as _, PutMode, PutPayload};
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
    let footer_batch = |first_seq, last_seq| FooterBatch {
        producer: 7,
        epoch: 2,
        first_seq,
        last_seq,
    };
    let expected = FooterValue {
        parts: vec![
            part(slice_value(2, 1, 0, 7, 4), 100, vec![]),
            part(slice_value(2, 4, 7, 20, 3), 900, vec![]),
            part(
                slice_value(9, 0, 27, 18, 8),
                500,
                vec![footer_batch(0, 1), footer_batch(2, 2)],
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
    let read: Vec<Vec<Sequenced>> = footer
        .parts
        .iter()
        .map(|part| {
            let read = |b: &FooterBatch| Sequenced {
                producer: ProducerId(b.producer),
                epoch: i16::try_from(b.epoch).unwrap(),
                first_seq: b.first_seq,
                last_seq: b.last_seq,
            };
            part.producers.iter().map(read).collect()
        })
        .collect();
    let expected = [vec![edges[0], edges[2]], vec![edges[1]]];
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

#[tokio::test(start_paused = true)]
async fn the_footer_is_read_from_the_last_16_kib_and_more_only_when_it_is_longer() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), "c1");
    let body = FileBody::of(&batches());
    files.put(NAME, &body).await.unwrap();
    let bytes = u64::try_from(body.payload.content_length()).unwrap();
    let footer = files.footer(NAME, bytes).await.unwrap();
    assert_eq!(
        footer,
        FileBody::footer(&Bytes::from(joined(&body))).unwrap()
    );
    assert_eq!(bucket.reads(), [("c1/wal/9/3".to_owned(), 0..bytes)]);

    let long = FileName { seq: 4, ..NAME };
    let many: Vec<(TopicPartition, CheckedBatch)> = (0..2_000)
        .map(|n| {
            let mut idempotent = batch(b'x', 10, 1, 0);
            let seq = 1_000_000 + i32::try_from(n).unwrap();
            idempotent.sequenced = Some(sequenced(n, seq, seq));
            (at(5, u32::try_from(n % 7).unwrap()), idempotent)
        })
        .collect();
    let body = FileBody::of(&many);
    files.put(long, &body).await.unwrap();
    let bytes = u64::try_from(body.payload.content_length()).unwrap();
    let footer = files.footer(long, bytes).await.unwrap();
    let producers: usize = footer.parts.iter().map(|part| part.producers.len()).sum();
    assert_eq!(producers, 2_000);
    let reads = bucket.reads();
    let lengths: Vec<u64> = reads[1..].iter().map(|(_, r)| r.end - r.start).collect();
    assert_eq!(
        lengths.len(),
        2,
        "the last 16 KiB, then the whole footer: {lengths:?}"
    );
    assert_eq!(lengths[0], 16 * 1024);
    assert!(lengths[1] > 16 * 1024 && lengths[1] < bytes);
}

#[tokio::test(start_paused = true)]
async fn a_footer_that_cannot_be_read_is_an_error() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), "c1");
    let body = FileBody::of(&batches());
    files.put(NAME, &body).await.unwrap();
    let bytes = u64::try_from(body.payload.content_length()).unwrap();
    bucket.unreadable(true);
    let read = files.footer(NAME, bytes).await;
    let Err(FileError::Unavailable(_)) = read else {
        panic!("expected Unavailable, got {read:?}");
    };
    let missing = files.footer(FileName { seq: 99, ..NAME }, bytes).await;
    let Err(FileError::Unavailable(_)) = missing else {
        panic!("expected Unavailable for a file never put, got {missing:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn a_whole_file_is_read_with_one_get() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), "c1");
    let body = FileBody::of(&batches());
    files.put(NAME, &body).await.unwrap();
    let read = files.whole(NAME).await.unwrap();
    assert_eq!(read, joined(&body));
    assert_eq!(bucket.reads().len(), 1, "gets");
    assert_eq!(bucket.reads()[0].0, "c1/wal/9/3");
}

#[tokio::test(start_paused = true)]
async fn a_range_of_an_object_is_read_under_the_cluster_id() {
    let bucket = Bucket::default();
    let store = bucket.store();
    let object = Path::from("c1/split/17/3/00000000000000001250");
    store
        .put_opts(
            &object,
            PutPayload::from(&b"0123456789"[..]),
            PutMode::Create.into(),
        )
        .await
        .unwrap();
    let files = Files::new(store, "c1");
    let read = files.range("split/17/3/00000000000000001250", 2..6).await;
    assert_eq!(read, Ok(Bytes::from_static(b"2345")));
    assert_eq!(bucket.reads(), [(object.to_string(), 2..6)]);
}

#[tokio::test(start_paused = true)]
async fn a_file_or_range_that_cannot_be_read_is_unavailable() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), "c1");
    files.put(NAME, &FileBody::of(&batches())).await.unwrap();
    bucket.unreadable(true);
    let whole = files.whole(NAME).await;
    let range = files.range("wal/9/3", 0..4).await;
    for read in [whole, range] {
        let Err(FileError::Unavailable(_)) = read else {
            panic!("expected Unavailable, got {read:?}");
        };
    }
    let missing = files.whole(FileName { seq: 99, ..NAME }).await;
    let Err(FileError::Unavailable(_)) = missing else {
        panic!("expected Unavailable for a file never put, got {missing:?}");
    };
}

/// The names of the deletes sent, in order.
fn deleted(bucket: &Bucket) -> Vec<String> {
    bucket.deletes().into_iter().map(|(name, _)| name).collect()
}

#[tokio::test(start_paused = true)]
async fn a_file_is_deleted_by_its_name_and_one_that_is_gone_counts_as_deleted() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), "c1");
    let next = FileName { seq: 4, ..NAME };
    for file in [NAME, next] {
        files.put(file, &FileBody::of(&batches())).await.unwrap();
    }
    assert_eq!(files.delete(NAME).await, Ok(()));
    assert_eq!(deleted(&bucket), ["c1/wal/9/3"], "one call");
    assert_eq!(bucket.object("c1/wal/9/3").await, None);
    assert!(bucket.object("c1/wal/9/4").await.is_some(), "the next file");
    assert_eq!(files.delete(NAME).await, Ok(()), "sent again");
}

#[tokio::test(start_paused = true)]
async fn a_delete_that_fails_or_takes_5_s_is_not_done_and_is_sent_once() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), "c1");
    files.put(NAME, &FileBody::of(&batches())).await.unwrap();
    bucket.undeletable("c1/wal/9/3", true);
    let refused = files.delete(NAME).await;
    let Err(FileError::Unavailable(_)) = refused else {
        panic!("expected Unavailable, got {refused:?}");
    };
    bucket.undeletable("c1/wal/9/3", false);
    bucket.slow_deletes(Duration::from_secs(60));
    let started = Instant::now();
    let hung = files.delete(NAME).await;
    let Err(FileError::Unavailable(_)) = hung else {
        panic!("expected Unavailable, got {hung:?}");
    };
    assert_eq!(started.elapsed(), Duration::from_secs(5));
    assert_eq!(deleted(&bucket).len(), 2, "the caller tries again, later");
}
