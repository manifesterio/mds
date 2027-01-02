//! How a file is laid out: each partition's batches together, partitions in order, then the
//! footer, its length and the format byte.
use crate::common::Bucket;
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::ids::{FileName, ProducerId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::files::{
    FILE_FORMAT, FileBody, FileError, Files, INDEX_FORMAT, LANE_FORMAT, LaneBody, Slice,
    SliceBytes, index_block, index_directory, index_object, lane_footer, lane_tail,
};
use mds_kafka_broker_storage::values::{
    FooterBatch, FooterPart, FooterValue, IndexDirectoryValue, IndexPartitionValue, LaneFileValue,
    RangeValue, RangesValue, SliceValue,
};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use object_store::path::Path;
use object_store::{ObjectStore as _, PutMode, PutPayload};
use prost::Message as _;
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
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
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
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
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
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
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
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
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
    let files = Files::new(store, bucket.parts(), "c1");
    let read = files.range("split/17/3/00000000000000001250", 2..6).await;
    assert_eq!(read, Ok(Bytes::from_static(b"2345")));
    assert_eq!(bucket.reads(), [(object.to_string(), 2..6)]);
}

#[tokio::test(start_paused = true)]
async fn a_file_or_range_that_cannot_be_read_is_unavailable() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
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
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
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
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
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

const MIB: usize = 1 << 20;

/// The most bytes of a range.
const RANGE: u64 = 16 * 1024 * 1024;

/// A batch of `records` records whose largest timestamp is `max_timestamp_ms`, as a producer
/// sends it, with base offset 0, of exactly `len` bytes.
fn sent(records: i32, len: usize, max_timestamp_ms: i64) -> Bytes {
    let encoded = |filler: usize| {
        let mut builder = inflated::Batch::builder()
            .base_timestamp(max_timestamp_ms)
            .max_timestamp(max_timestamp_ms)
            .last_offset_delta(records - 1);
        for delta in 0..records {
            let value = if delta == 0 { filler } else { 1 };
            builder = builder.record(
                Record::builder()
                    .offset_delta(delta)
                    .value(Some(Bytes::from(vec![b'v'; value]))),
            );
        }
        Bytes::from(deflated::Batch::try_from(builder.build().unwrap()).unwrap())
    };
    let guess = len - usize::try_from(records).unwrap() * 10 - 100;
    let batch = encoded(guess + len - encoded(guess).len());
    assert_eq!(batch.len(), len, "the batch of the test");
    batch
}

/// The batches of `at` from offset `base` on, one after the other.
fn slice_of(at: TopicPartition, base: u64, batches: &[Bytes]) -> SliceBytes {
    SliceBytes {
        at,
        base,
        bytes: batches.concat().into(),
    }
}

fn range(at: TopicPartition, start: usize, len: usize, base: u64, end: u64) -> RangeValue {
    RangeValue {
        topic: at.topic.0,
        partition: at.partition,
        start: start as u64,
        len: len as u64,
        base,
        end,
        records: u32::try_from(end - base).unwrap(),
        ..RangeValue::default()
    }
}

fn at_time(range: RangeValue, max_timestamp_ms: i64) -> RangeValue {
    RangeValue {
        max_timestamp_ms,
        ..range
    }
}

fn bytes_of(payload: &PutPayload) -> Bytes {
    let parts = payload.iter().flat_map(|part| part.iter().copied());
    parts.collect::<Vec<u8>>().into()
}

#[test]
fn the_slices_of_a_fast_partition_are_one_range_with_the_base_offsets_written_in() {
    let orders = at(17, 3);
    // 12 MiB and 12,000 records, out of two level-0 files that follow each other.
    let batches: Vec<Bytes> = (0..12).map(|n| sent(1_000, MIB, 100 + n)).collect();
    let slices = [
        slice_of(orders, 1_188_000, &batches[..5]),
        slice_of(orders, 1_193_000, &batches[5..]),
    ];
    let body = LaneBody::of(&slices, RANGE).unwrap();
    let whole = range(orders, 0, 12 * MIB, 1_188_000, 1_200_000);
    assert_eq!(body.ranges.ranges, [at_time(whole, 111)]);

    let file = bytes_of(&body.payload);
    assert_eq!(file.len(), 12 * MIB + lane_tail(&body.ranges).len());
    assert_eq!(file[12 * MIB..], lane_tail(&body.ranges)[..]);
    let mut base = 1_188_000_i64;
    for (n, given) in batches.iter().enumerate() {
        let stored = file.slice(n * MIB..(n + 1) * MIB);
        assert_eq!(stored[..8], base.to_be_bytes(), "batch {n}");
        assert_eq!(stored[8..], given[8..], "batch {n}");
        let read = deflated::Batch::try_from(stored).unwrap();
        assert_eq!(read.computed_crc(), read.crc, "the CRC of batch {n}");
        base += 1_000;
    }
}

#[test]
fn a_slice_larger_than_a_range_is_cut_on_batch_boundaries() {
    let orders = at(17, 3);
    let batches: Vec<Bytes> = (0..40).map(|_| sent(10, MIB, 5)).collect();
    let body = LaneBody::of(&[slice_of(orders, 0, &batches)], RANGE).unwrap();
    let expected = [
        range(orders, 0, 16 * MIB, 0, 160),
        range(orders, 16 * MIB, 16 * MIB, 160, 320),
        range(orders, 32 * MIB, 8 * MIB, 320, 400),
    ];
    assert_eq!(body.ranges.ranges, expected.map(|r| at_time(r, 5)));
}

#[test]
fn a_batch_larger_than_a_range_is_a_range_by_itself() {
    let orders = at(17, 3);
    let batches = [sent(1, MIB, 5), sent(1, 20 * MIB, 9), sent(1, MIB, 7)];
    let body = LaneBody::of(&[slice_of(orders, 30, &batches)], RANGE).unwrap();
    let expected = [
        at_time(range(orders, 0, MIB, 30, 31), 5),
        at_time(range(orders, MIB, 20 * MIB, 31, 32), 9),
        at_time(range(orders, 21 * MIB, MIB, 32, 33), 7),
    ];
    assert_eq!(body.ranges.ranges, expected);
}

#[test]
fn ranges_are_in_partition_order_and_end_where_offsets_do_not_follow_on() {
    let (first, second) = (at(2, 1), at(9, 0));
    let batch = sent(3, 200, 5);
    // A file left in place holds offsets 103..110 of the first partition.
    let slices = [
        slice_of(second, 0, std::slice::from_ref(&batch)),
        slice_of(first, 110, std::slice::from_ref(&batch)),
        slice_of(first, 100, std::slice::from_ref(&batch)),
    ];
    let body = LaneBody::of(&slices, RANGE).unwrap();
    let expected = [
        range(first, 0, 200, 100, 103),
        range(first, 200, 200, 110, 113),
        range(second, 400, 200, 0, 3),
    ];
    assert_eq!(body.ranges.ranges, expected.map(|r| at_time(r, 5)));
    let file = bytes_of(&body.payload);
    assert_eq!(file[200..208], 110_i64.to_be_bytes());
}

#[test]
fn bytes_that_are_not_whole_batches_are_refused() {
    let batch = sent(3, 200, 5);
    let cut = slice_of(at(2, 1), 0, &[batch.slice(..150)]);
    let read = LaneBody::of(&[cut], RANGE);
    let Err(FileError::Refused(_)) = read else {
        panic!("expected a refusal, got {read:?}");
    };
}

#[test]
fn the_footer_of_a_lane_file_is_read_back_and_other_formats_are_refused() {
    let ranges = RangesValue {
        ranges: vec![
            range(at(2, 1), 0, 200, 100, 103),
            range(at(9, 0), 200, 9, 0, 3),
        ],
    };
    let tail = lane_tail(&ranges);
    assert_eq!(lane_footer(&tail), Ok(ranges));
    let footer_len = u32::try_from(tail.len() - 5).unwrap().to_be_bytes();
    assert_eq!(tail[tail.len() - 5..tail.len() - 1], footer_len);
    assert_eq!(tail[tail.len() - 1], LANE_FORMAT);
    for format in [FILE_FORMAT, INDEX_FORMAT] {
        let mut other = tail.to_vec();
        *other.last_mut().unwrap() = format;
        let read = lane_footer(&Bytes::from(other));
        let Err(FileError::Refused(_)) = read else {
            panic!("format {format}: expected a refusal, got {read:?}");
        };
    }
}

#[tokio::test(start_paused = true)]
async fn the_footer_of_a_lane_file_is_read_from_the_last_16_kib_and_more_only_when_longer() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    let batch = sent(1, 200, 5);
    for (name, partitions) in [("ln/bs2/5907/812/0", 2), ("ln/bs2/5907/812/1", 2_000)] {
        let slices: Vec<_> = (0..partitions)
            .map(|partition| slice_of(at(5, partition), 7, std::slice::from_ref(&batch)))
            .collect();
        let body = LaneBody::of(&slices, RANGE).unwrap();
        let object = Path::from(format!("c1/{name}"));
        let put = bucket.store();
        let put = put.put_opts(&object, body.payload.clone(), PutMode::Create.into());
        put.await.unwrap();
        let bytes = body.payload.content_length() as u64;
        assert_eq!(files.lane_footer(name, bytes).await, Ok(body.ranges));
    }
    let lengths: Vec<u64> = bucket
        .reads()
        .iter()
        .map(|(_, r)| r.end - r.start)
        .collect();
    let [short, first, whole] = lengths[..] else {
        panic!("expected three reads, got {lengths:?}");
    };
    assert!(short < 16 * 1024);
    assert_eq!(first, 16 * 1024);
    assert!(whole > 16 * 1024);
}

const LANE_FILE: &str = "ln/bs2/5907/812/0";

#[tokio::test(start_paused = true)]
async fn an_upload_of_three_parts_reads_back_whole() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    let upload = files.start_upload(LANE_FILE).await.unwrap();
    let mut parts = Vec::new();
    for (number, part) in ["first, ", "second, ", "third"].into_iter().enumerate() {
        let put = files.put_part(LANE_FILE, &upload, number, part.into());
        parts.push(put.await.unwrap());
    }
    assert_eq!(bucket.object("c1/ln/bs2/5907/812/0").await, None);
    let completed = files.complete_upload(LANE_FILE, &upload, parts).await;
    assert_eq!(completed, Ok(()));
    let stored = bucket.object("c1/ln/bs2/5907/812/0").await.unwrap();
    assert_eq!(stored, "first, second, third");
}

#[tokio::test(start_paused = true)]
async fn an_aborted_upload_leaves_no_object_and_one_that_is_gone_counts_as_aborted() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    let upload = files.start_upload(LANE_FILE).await.unwrap();
    let part = files.put_part(LANE_FILE, &upload, 0, "abc".into()).await;
    let part = part.unwrap();
    assert_eq!(files.abort_upload(LANE_FILE, &upload).await, Ok(()));
    assert_eq!(bucket.object("c1/ln/bs2/5907/812/0").await, None);
    let completed = files.complete_upload(LANE_FILE, &upload, vec![part]).await;
    let Err(FileError::Unavailable(_)) = completed else {
        panic!("expected Unavailable, got {completed:?}");
    };
    assert_eq!(
        files.abort_upload(LANE_FILE, &upload).await,
        Ok(()),
        "again"
    );
}

#[tokio::test(start_paused = true)]
async fn an_object_is_deleted_by_its_name_and_a_missing_one_counts_as_deleted() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    files.put(NAME, &FileBody::of(&batches())).await.unwrap();
    assert_eq!(files.delete_object("wal/9/3").await, Ok(()));
    assert_eq!(bucket.object("c1/wal/9/3").await, None);
    assert_eq!(files.delete_object("wal/9/3").await, Ok(()), "sent again");
    assert_eq!(files.delete_object(LANE_FILE).await, Ok(()), "never put");
    let sent = ["c1/wal/9/3", "c1/wal/9/3", "c1/ln/bs2/5907/812/0"];
    assert_eq!(deleted(&bucket), sent);
}

#[tokio::test(start_paused = true)]
async fn a_part_that_takes_5_s_is_not_done() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    let upload = files.start_upload(LANE_FILE).await.unwrap();
    bucket.slow_puts([Duration::from_secs(60)]);
    let started = Instant::now();
    let put = files.put_part(LANE_FILE, &upload, 0, "abc".into()).await;
    let Err(FileError::Unavailable(_)) = put else {
        panic!("expected Unavailable, got {put:?}");
    };
    assert_eq!(started.elapsed(), Duration::from_secs(5));
}

#[tokio::test(start_paused = true)]
async fn a_whole_read_tells_an_object_that_is_not_there_from_no_answer() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    let gone = files.whole(NAME).await;
    let Err(FileError::Missing(_)) = gone else {
        panic!("expected Missing, got {gone:?}");
    };
    files.put(NAME, &FileBody::of(&batches())).await.unwrap();
    bucket.unreadable(true);
    let silent = files.whole(NAME).await;
    let Err(FileError::Unavailable(_)) = silent else {
        panic!("expected Unavailable, got {silent:?}");
    };
}

/// A range of an index block: the bytes `start..start + len` of the directory's file `file`.
fn in_file(file: u32, start: u64, len: u64, base: u64, end: u64, newest_ms: i64) -> RangeValue {
    RangeValue {
        start,
        len,
        base,
        end,
        records: u32::try_from(end - base).unwrap(),
        max_timestamp_ms: newest_ms,
        file,
        ..RangeValue::default()
    }
}

fn lane_file(job: u64, bytes: u64) -> LaneFileValue {
    LaneFileValue {
        job,
        number: 0,
        bytes,
    }
}

#[test]
fn an_index_object_is_a_block_for_each_partition_then_the_directory_its_length_and_format_3() {
    let files = [lane_file(812, 1_000), lane_file(815, 2_000)];
    let orders = RangesValue {
        ranges: vec![
            in_file(0, 0, 400, 1_188_000, 1_200_000, 11),
            in_file(1, 0, 300, 1_200_000, 1_203_000, 12),
        ],
    };
    let payments = RangesValue {
        ranges: vec![in_file(1, 300, 50, 700, 705, 9)],
    };
    let blocks = [(at(17, 3), orders.clone()), (at(21, 0), payments.clone())];
    let (object, directory) = index_object(&files, &blocks);

    let (first, second) = (orders.encoded_len(), payments.encoded_len());
    let expected = IndexDirectoryValue {
        files: files.to_vec(),
        partitions: vec![
            IndexPartitionValue {
                topic: 17,
                partition: 3,
                start: 0,
                len: first as u64,
                base: 1_188_000,
                end: 1_203_000,
                bytes: 700,
                max_timestamp_ms: 12,
            },
            IndexPartitionValue {
                topic: 21,
                partition: 0,
                start: first as u64,
                len: second as u64,
                base: 700,
                end: 705,
                bytes: 50,
                max_timestamp_ms: 9,
            },
        ],
    };
    assert_eq!(directory, expected);
    assert_eq!(RangesValue::decode(&object[..first]), Ok(orders));
    let block = &object[first..first + second];
    assert_eq!(RangesValue::decode(block), Ok(payments));

    let tail = object.slice(first + second..);
    assert_eq!(tail.len(), expected.encoded_len() + 5);
    let length = u32::try_from(tail.len() - 5).unwrap().to_be_bytes();
    assert_eq!(tail[tail.len() - 5..tail.len() - 1], length);
    assert_eq!(tail[tail.len() - 1], INDEX_FORMAT);
    assert_eq!(index_directory(&tail), Ok(expected.clone()));
    assert_eq!(index_directory(&object), Ok(expected), "from more than it");
    for format in [FILE_FORMAT, LANE_FORMAT] {
        let mut other = tail.to_vec();
        *other.last_mut().unwrap() = format;
        let read = index_directory(&Bytes::from(other));
        let Err(FileError::Refused(_)) = read else {
            panic!("format {format}: expected a refusal, got {read:?}");
        };
    }
}

#[test]
fn an_index_object_of_no_partitions_is_its_directory_alone() {
    let (object, directory) = index_object(&[], &[]);
    assert_eq!(directory, IndexDirectoryValue::default());
    assert_eq!(object[..], [0, 0, 0, 0, INDEX_FORMAT]);
    assert_eq!(index_directory(&object), Ok(directory));
}

#[tokio::test(start_paused = true)]
async fn an_index_object_is_put_once_and_read_whole_its_directory_and_blocks_decode() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    // So many partitions that the directory is longer than 16 KiB.
    let blocks: Vec<_> = (0..2_000)
        .map(|partition| {
            let range = in_file(0, u64::from(partition) * 200, 200, 7, 8, 5);
            let block = RangesValue {
                ranges: vec![range],
            };
            (at(5, partition), block)
        })
        .collect();
    let (object, directory) = index_object(&[lane_file(812, 400_000)], &blocks);
    let name = "ix/bf9/5907/830";
    assert_eq!(files.put_index(name, object.clone()).await, Ok(()));
    let stored = bucket.object("c1/ix/bf9/5907/830").await;
    assert_eq!(stored.as_ref(), Some(&object));
    // An index object is never written again.
    let again = files.put_index(name, Bytes::from_static(b"other")).await;
    assert!(again.is_err(), "{again:?}");
    assert_eq!(bucket.object("c1/ix/bf9/5907/830").await, stored);

    let whole = files.whole_object(name).await.unwrap();
    let read = index_directory(&whole);
    assert_eq!(read.as_ref(), Ok(&directory));
    let place = &directory.partitions[1_234];
    let within = |bytes: u64| usize::try_from(bytes).unwrap();
    let block = index_block(&whole[within(place.start)..within(place.start + place.len)]);
    assert_eq!(block.as_ref(), Ok(&blocks[1_234].1));
}

#[tokio::test(start_paused = true)]
async fn an_index_object_is_read_whole_in_one_get_and_a_missing_one_is_an_error() {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    let block = RangesValue {
        ranges: vec![in_file(0, 0, 200, 7, 8, 5)],
    };
    let (object, _) = index_object(&[lane_file(812, 400_000)], &[(at(5, 0), block)]);
    let name = "ix/bf9/5907/830";
    assert_eq!(files.put_index(name, object.clone()).await, Ok(()));
    assert_eq!(files.whole_object(name).await, Ok(object));
    let whole = ("c1/ix/bf9/5907/830".to_owned(), 0..u64::MAX);
    assert_eq!(bucket.reads(), [whole], "one GET, with no range");

    let missing = files.whole_object("ix/bf9/5907/831").await;
    let Err(FileError::Unavailable(_)) = missing else {
        panic!("expected Unavailable for an object never put, got {missing:?}");
    };
    bucket.slow_reads(Duration::from_secs(600));
    let started = Instant::now();
    let silent = files.whole_object(name).await;
    let Err(FileError::Unavailable(_)) = silent else {
        panic!("expected Unavailable, got {silent:?}");
    };
    assert_eq!(started.elapsed(), Duration::from_secs(5));
}
