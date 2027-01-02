//! The cache of old data: the ranges of lane files, the slices of files left in place and the
//! index objects that reads fetch, each with one GET that is shared, kept up to a limit and
//! counted by what served the read.
use crate::common::{Bucket, Serving, recorder, value};
use bytes::Bytes;
use futures::future::{join, join_all};
use mds_kafka_broker_core::batch::CheckedBatch;
use mds_kafka_broker_core::ids::{FileName, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_server::ranges::{Ranges, Served};
use mds_kafka_broker_server::segments::Segments;
use mds_kafka_broker_storage::files::{FileBody, FileError, Files};
use metrics_exporter_prometheus::PrometheusHandle;
use object_store::path::Path;
use object_store::{ObjectStore as _, PutMode, PutPayload};
use std::ops::Range;
use std::time::Duration;
use tokio::time::Instant;

/// The ten counters of what a fetch costs, by what served it.
pub const SOURCES: [&str; 5] = ["unsplit", "entry", "window", "hour", "day"];

/// The GETs and the bytes counted so far for each of [`SOURCES`], in their order.
pub fn counted(metrics: &PrometheusHandle) -> [(u64, u64); 5] {
    SOURCES.map(|source| {
        let count = |what: &str| {
            let name = format!("kafka_fetch_{what}_{source}_total");
            format!("{:.0}", value(metrics, &name)).parse().unwrap()
        };
        (count("gets"), count("bytes"))
    })
}

async fn put(bucket: &Bucket, name: &str, bytes: Bytes) {
    let store = bucket.store();
    store
        .put_opts(
            &Path::from(name),
            PutPayload::from(bytes),
            PutMode::Create.into(),
        )
        .await
        .unwrap();
}

/// A bucket with the objects `ln/a` and `ln/b` of cluster `c1`, each of `len` bytes, all `a` or
/// all `b`, and its files.
async fn with_objects(len: usize) -> (Bucket, Files) {
    let bucket = Bucket::default();
    for (name, fill) in [("c1/ln/a", b'a'), ("c1/ln/b", b'b')] {
        put(&bucket, name, Bytes::from(vec![fill; len])).await;
    }
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    (bucket, files)
}

/// The ranges read from the bucket so far, without the cluster id.
fn gets(bucket: &Bucket) -> Vec<(String, Range<u64>)> {
    let reads = bucket.reads().into_iter();
    reads
        .map(|(name, range)| (name.trim_start_matches("c1/").to_owned(), range))
        .collect()
}

fn get(object: &str, range: Range<u64>) -> (String, Range<u64>) {
    (object.to_owned(), range)
}

#[tokio::test(start_paused = true)]
async fn a_range_is_read_with_one_get_of_exactly_its_bytes_and_kept() {
    let (bucket, files) = with_objects(1_000).await;
    let ranges = Ranges::new(files, 10_000);
    for step in ["not kept", "kept"] {
        let read = ranges.read("ln/a", 100..400, Served::Entry).await;
        assert_eq!(read, Ok(Bytes::from(vec![b'a'; 300])), "{step}");
    }
    assert_eq!(gets(&bucket), [get("ln/a", 100..400)]);
    // The same bytes of another object, and other bytes of the same, are other ranges.
    let other = ranges.read("ln/b", 100..400, Served::Entry).await;
    assert_eq!(other, Ok(Bytes::from(vec![b'b'; 300])));
    let next = ranges.read("ln/a", 400..500, Served::Entry).await;
    assert_eq!(next.map(|bytes| bytes.len()), Ok(100));
    assert_eq!(gets(&bucket).len(), 3);
}

#[tokio::test(start_paused = true)]
async fn many_reads_of_one_range_at_the_same_moment_make_one_get() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (bucket, files) = with_objects(1_000).await;
    let ranges = Ranges::new(files, 10_000);
    bucket.slow_reads(Duration::from_millis(500));
    let reads = (0..20).map(|_| ranges.read("ln/a", 0..1_000, Served::Window));
    for read in join_all(reads).await {
        assert_eq!(read.map(|bytes| bytes.len()), Ok(1_000));
    }
    assert_eq!(gets(&bucket), [get("ln/a", 0..1_000)]);
    assert_eq!(
        counted(&metrics)[2],
        (1, 0),
        "one GET counted, for a window"
    );
}

#[tokio::test(start_paused = true)]
async fn past_the_limit_the_least_recently_used_range_is_dropped() {
    let (bucket, files) = with_objects(1_000).await;
    // Room for two ranges of 400 bytes and not for three.
    let ranges = Ranges::new(files, 1_000);
    let read = |start: u64| ranges.read("ln/a", start..start + 400, Served::Entry);
    // The first was dropped when the third was kept, and the second when the first came back.
    let steps = [
        ("the first", 0, 1),
        ("the second", 400, 2),
        ("the third", 600, 3),
        ("the third is kept", 600, 3),
        ("the first was dropped", 0, 4),
        ("the third is still kept", 600, 4),
        ("the second was dropped", 400, 5),
    ];
    for (step, start, gets_so_far) in steps {
        assert_eq!(
            read(start).await.map(|bytes| bytes.len()),
            Ok(400),
            "{step}"
        );
        assert_eq!(gets(&bucket).len(), gets_so_far, "{step}: GETs");
    }
}

#[tokio::test(start_paused = true)]
async fn a_range_larger_than_the_limit_is_still_returned() {
    let (bucket, files) = with_objects(1_000).await;
    let ranges = Ranges::new(files, 100);
    for gets_so_far in [1, 2] {
        let read = ranges.read("ln/a", 0..1_000, Served::Entry).await;
        assert_eq!(read, Ok(Bytes::from(vec![b'a'; 1_000])));
        assert!(gets(&bucket).len() <= gets_so_far, "{:?}", gets(&bucket));
    }
}

fn file(seq: u64) -> FileName {
    FileName {
        run: RunId(42),
        seq,
    }
}

/// Puts the level-0 file `seq` with one batch of 500 bytes.
async fn put_file(files: &Files, seq: u64) {
    let at = TopicPartition {
        topic: TopicNum(1),
        partition: 0,
    };
    let batch = CheckedBatch {
        bytes: Bytes::from(vec![b'f'; 500]),
        records: 1,
        max_timestamp_ms: 7,
        sequenced: None,
        log_append_ms: None,
    };
    files
        .put(file(seq), &FileBody::of(&[(at, batch)]))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_replay_of_old_data_drops_no_level_0_file_and_level_0_files_drop_no_range() {
    let (bucket, files) = with_objects(4_000).await;
    for seq in 1..=8 {
        put_file(&files, seq).await;
    }
    // Each cache has room for two of what it keeps.
    let segments = Segments::new(files.clone(), 1_400);
    let ranges = Ranges::new(files, 1_000);
    segments.read(file(1), 0..500).await.unwrap();
    for start in (0..4_000).step_by(400) {
        let replayed = ranges.read("ln/a", start..start + 400, Served::Entry);
        replayed.await.unwrap();
    }
    let before = gets(&bucket).len();
    segments.read(file(1), 0..500).await.unwrap();
    assert_eq!(gets(&bucket).len(), before, "the file is still kept");

    ranges.read("ln/b", 0..400, Served::Entry).await.unwrap();
    for seq in 2..=8 {
        segments.read(file(seq), 0..500).await.unwrap();
    }
    let before = gets(&bucket).len();
    ranges.read("ln/b", 0..400, Served::Entry).await.unwrap();
    assert_eq!(gets(&bucket).len(), before, "the range is still kept");
}

#[tokio::test(start_paused = true)]
async fn a_range_shorter_than_asked_is_refused_and_not_kept() {
    let (bucket, files) = with_objects(1_000).await;
    let ranges = Ranges::new(files, 10_000);
    for gets_so_far in [1, 2] {
        // The object ends 200 bytes into the range.
        let read = ranges.read("ln/a", 800..1_400, Served::Entry).await;
        let Err(FileError::Unavailable(_) | FileError::Refused(_)) = read else {
            panic!("expected an error, got {read:?}");
        };
        assert_eq!(gets(&bucket).len(), gets_so_far, "read again, so not kept");
    }
}

#[tokio::test(start_paused = true)]
async fn a_get_that_fails_is_not_kept_and_one_that_does_not_answer_costs_one_timeout() {
    let (bucket, files) = with_objects(1_000).await;
    let ranges = Ranges::new(files, 10_000);
    bucket.unreadable(true);
    let failed = ranges.read("ln/a", 0..100, Served::Entry).await;
    let Err(FileError::Unavailable(_)) = failed else {
        panic!("expected Unavailable, got {failed:?}");
    };
    let failed = ranges.index("ln/b", Served::Window).await;
    let Err(FileError::Unavailable(_)) = failed else {
        panic!("expected Unavailable, got {failed:?}");
    };
    bucket.unreadable(false);
    let again = ranges.read("ln/a", 0..100, Served::Entry).await;
    assert_eq!(again.map(|bytes| bytes.len()), Ok(100), "read again");
    let again = ranges.index("ln/b", Served::Window).await;
    assert_eq!(again.map(|bytes| bytes.len()), Ok(1_000), "read again");
    assert_eq!(gets(&bucket).len(), 4);

    bucket.slow_reads(Duration::from_secs(600));
    let started = Instant::now();
    let silent = ranges.read("ln/a", 100..200, Served::Entry).await;
    let Err(FileError::Unavailable(_)) = silent else {
        panic!("expected Unavailable, got {silent:?}");
    };
    assert_eq!(started.elapsed(), Duration::from_secs(5));
}

#[tokio::test(start_paused = true)]
async fn a_kept_range_of_another_length_is_not_returned_and_is_replaced() {
    let (bucket, files) = with_objects(1_000).await;
    let ranges = Ranges::new(files, 10_000);
    let read = |end: u64| ranges.read("ln/a", 100..end, Served::Entry);
    assert_eq!(read(400).await.map(|bytes| bytes.len()), Ok(300));
    assert_eq!(read(200).await.map(|bytes| bytes.len()), Ok(100), "shorter");
    assert_eq!(read(200).await.map(|bytes| bytes.len()), Ok(100), "kept");
    assert_eq!(read(900).await.map(|bytes| bytes.len()), Ok(800), "longer");
    let expected = [
        get("ln/a", 100..400),
        get("ln/a", 100..200),
        get("ln/a", 100..900),
    ];
    assert_eq!(gets(&bucket), expected);
}

#[tokio::test(start_paused = true)]
async fn an_index_object_is_read_whole_with_one_get_shared_and_kept_apart_from_every_range() {
    let (bucket, files) = with_objects(1_000).await;
    let ranges = Ranges::new(files, 10_000);
    bucket.slow_reads(Duration::from_millis(500));
    let reads = (0..20).map(|_| ranges.index("ln/a", Served::Window));
    for read in join_all(reads).await {
        assert_eq!(read, Ok(Bytes::from(vec![b'a'; 1_000])));
    }
    assert_eq!(gets(&bucket), [get("ln/a", 0..u64::MAX)], "whole, once");
    // A range of the same object from its first byte is not the object.
    let range = ranges.read("ln/a", 0..10, Served::Window).await;
    assert_eq!(range.map(|bytes| bytes.len()), Ok(10));
    let kept = ranges.index("ln/a", Served::Window).await;
    assert_eq!(kept.map(|bytes| bytes.len()), Ok(1_000));
    assert_eq!(gets(&bucket).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn each_get_is_counted_for_what_served_it_and_timed_and_a_kept_range_counts_nothing() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (bucket, files) = with_objects(1_000).await;
    let ranges = Ranges::new(files, 10_000);
    assert_eq!(counted(&metrics), [(0, 0); 5]);
    bucket.slow_reads(Duration::from_millis(250));
    for _ in 0..2 {
        ranges.read("ln/a", 0..100, Served::Entry).await.unwrap();
    }
    assert_eq!(counted(&metrics), [(0, 0), (1, 0), (0, 0), (0, 0), (0, 0)]);
    for _ in 0..2 {
        ranges.index("ln/b", Served::Window).await.unwrap();
        ranges.read("ln/b", 0..100, Served::Window).await.unwrap();
    }
    // The bytes are counted where a fetch answers them, and nothing is read by the hour or day.
    assert_eq!(counted(&metrics), [(0, 0), (1, 0), (2, 0), (0, 0), (0, 0)]);
    assert_eq!(gets(&bucket).len(), 3);
    let timed = |what: &str| value(&metrics, &format!("kafka_range_get_seconds_{what}"));
    assert!(
        (timed("count") - 3.0).abs() < f64::EPSILON,
        "a sample a GET"
    );
    assert!(
        (timed("sum") - 0.75).abs() < 1e-6,
        "250 ms each: {}",
        timed("sum")
    );
    // A GET that fails is a GET.
    bucket.unreadable(true);
    ranges
        .read("ln/a", 500..600, Served::Entry)
        .await
        .unwrap_err();
    assert_eq!(counted(&metrics)[1], (2, 0));
    assert!(
        (timed("count") - 4.0).abs() < f64::EPSILON,
        "a sample a GET"
    );
}

#[tokio::test(start_paused = true)]
async fn a_get_of_a_level_0_file_is_counted_as_data_not_yet_split() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (_bucket, files) = with_objects(100).await;
    put_file(&files, 1).await;
    let segments = Segments::new(files, 10_000);
    for _ in 0..2 {
        segments.read(file(1), 0..500).await.unwrap();
    }
    assert_eq!(counted(&metrics), [(1, 0), (0, 0), (0, 0), (0, 0), (0, 0)]);
    assert!((value(&metrics, "kafka_file_gets_total") - 1.0).abs() < f64::EPSILON);
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_has_served_nothing_shows_all_ten_counters_at_0() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let serving = Serving::start().await;
    // The broker runs, since it answers, and has read nothing.
    serving.connect().await.api_versions(3, 1).await;
    let shown = metrics.render();
    for source in SOURCES {
        for what in ["gets", "bytes"] {
            let series = format!("kafka_fetch_{what}_{source}_total 0");
            let there = shown.lines().any(|line| line == series);
            assert!(there, "no line `{series}` in:\n{shown}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn two_reads_of_one_start_with_two_lengths_at_the_same_moment_get_no_other_bytes() {
    let (bucket, files) = with_objects(1_000).await;
    // An object whose every stretch of bytes differs from the others.
    let object: Bytes = (0..1_000_u32)
        .map(|n| u8::try_from(n % 251).unwrap())
        .collect();
    put(&bucket, "c1/ln/c", object.clone()).await;
    let ranges = Ranges::new(files, 10_000);
    bucket.slow_reads(Duration::from_millis(500));
    // The longer read first, and then the shorter first, over what the first pair left kept.
    for (first, second) in [(400, 200), (200, 400)] {
        let read = |end: usize| ranges.read("ln/c", 100..end as u64, Served::Entry);
        let (one, other) = join(read(first), read(second)).await;
        let mut answered = 0;
        for (end, read) in [(first, one), (second, other)] {
            if let Ok(bytes) = read {
                assert_eq!(bytes, object.slice(100..end), "the bytes 100..{end}");
                answered += 1;
            }
        }
        assert!(answered >= 1, "one of the two may fail, not both");
    }
}

#[tokio::test(start_paused = true)]
async fn an_index_object_larger_than_the_limit_is_still_read_and_returned() {
    let (bucket, files) = with_objects(1_000).await;
    let ranges = Ranges::new(files, 100);
    for gets_so_far in [1, 2] {
        let read = ranges.index("ln/a", Served::Window).await;
        assert_eq!(read, Ok(Bytes::from(vec![b'a'; 1_000])));
        assert!(gets(&bucket).len() <= gets_so_far, "{:?}", gets(&bucket));
    }
}
