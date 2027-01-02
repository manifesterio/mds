//! Retention over windows: a pass moves each log start past the sealed windows that its topic's
//! retention lets go, and then deletes the rows at or below the start.
use crate::common::{Fault, Serving, recorder, value};
use crate::compaction::reads::rows::settle;
use crate::compaction::workers::split::{batches_from, entries, reader};
use crate::compaction::{Setup, WINDOW, at, batch, fast};
use crate::fetch::{self, ROOM, ROOMY, all_fast, batches, codes, compaction_of, partitions};
use crate::jobs::with_topics;
use futures::future::join;
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_server::compaction::{Compactor, Planner};
use mds_kafka_broker_storage::kv::{Cond, StoreError, check, delete, put};
use mds_kafka_broker_storage::values::{
    EntryValue, LaneWindowState, RowLevel, decode_counter, encode_counter,
};
use mds_kafka_protocol::ErrorCode;
use prost::Message as _;
use pulicat_proto::v1::abort_reason::Reason;
use pulicat_proto::v1::{KeyMissing, VersionMismatch};
use std::time::Duration;
use tokio::time::sleep;

pub const DAY: Duration = Duration::from_hours(24);

/// The window of the clock in a cluster of [`orders`]: 8 days and 5 minutes after window 0.
pub const CURRENT: u64 = 8 * 288 + 1;

/// A window that ended 6 days before [`CURRENT`] began.
pub const RECENT: u64 = 2 * 288;

/// A cluster whose first topic is number 17.
pub fn cluster() -> Setup {
    let setup = Setup::start();
    setup.fake.put(b"topics", &encode_counter(16));
    setup
}

fn key(at: TopicPartition, what: &str) -> Vec<u8> {
    format!("d/{}/{}/{what}", at.topic.0, at.partition).into_bytes()
}

/// Where the log of `at` starts, as stored.
pub fn start(setup: &Setup, at: TopicPartition) -> u64 {
    let stored = setup.fake.value(&key(at, "s"));
    stored.map_or(0, |start| decode_counter(&start).unwrap())
}

/// Moves the start of `at`, as a request to delete records does.
pub fn set_start(setup: &Setup, at: TopicPartition, start: u64) {
    setup.fake.put(&key(at, "s"), &encode_counter(start));
}

/// The offsets at which the rows of `at` end.
pub fn ends(setup: &Setup, at: TopicPartition) -> Vec<u64> {
    let found = entries(setup, at);
    found.iter().map(|&(end, _)| end).collect()
}

/// Puts rows of `at` by hand, each at the offset it ends at; the log ends with the last.
pub fn rows(setup: &Setup, at: TopicPartition, rows: &[(u64, EntryValue)]) {
    for (end, row) in rows {
        let place = format!("l/{end:020}");
        setup.fake.put(&key(at, &place), &row.encode_to_vec());
    }
    let end = rows.last().map_or(0, |&(end, _)| end);
    setup.fake.put(&key(at, "l"), &encode_counter(end));
}

/// The record of a sealed window of the lane `lane`: the 100 offsets before `end`, in 100 bytes.
pub fn sealed_in(lane: &str, end: u64, window: u64) -> (u64, EntryValue) {
    let row = EntryValue {
        object: format!("ix/{lane}/{window}/830"),
        len: 120,
        base: Some(end - 100),
        level: RowLevel::Window.into(),
        period: window,
        bytes: 100,
        ..EntryValue::default()
    };
    (end, row)
}

pub fn sealed(end: u64, window: u64) -> (u64, EntryValue) {
    sealed_in("bf0", end, window)
}

/// An entry of a lane file of `window`, which is not sealed: the 100 offsets before `end`.
pub fn entry(end: u64, window: u64) -> (u64, EntryValue) {
    let row = EntryValue {
        object: format!("ln/bf0/{window}/812/0"),
        len: 100,
        records: 100,
        base: Some(end - 100),
        ..EntryValue::default()
    };
    (end, row)
}

/// The entry of a level-0 file left in place, which counts in `window`.
fn left(end: u64, window: u64) -> (u64, EntryValue) {
    let row = EntryValue {
        object: "wal/42/19".to_owned(),
        start: 20_480,
        len: 100,
        records: 100,
        max_timestamp_ms: i64::MAX,
        base: Some(end - 100),
        period: window,
        left_in_lane: Some("bf0".to_owned()),
        ..EntryValue::default()
    };
    (end, row)
}

/// `orders`, topic 17, of 4 partitions with `configs`, 8 days and 5 minutes after the start, so
/// that window 0 ended 8 days ago and [`RECENT`] 6 days ago. Its partition 3 starts at 1000.
pub async fn orders(configs: &[(&str, &str)]) -> (Setup, Compactor, TopicPartition) {
    let setup = cluster();
    let orders = setup.topic("orders", 4, configs).await;
    assert_eq!(orders, TopicNum(17));
    let partition = at(orders, 3);
    set_start(&setup, partition, 1_000);
    sleep(8 * DAY + WINDOW).await;
    let compactor = setup.compactor(0, Knobs::default());
    (setup, compactor, partition)
}

#[tokio::test(start_paused = true)]
async fn a_pass_moves_a_start_past_the_window_that_expired_and_then_deletes_its_row() {
    let mut setup = cluster();
    let orders = setup.topic("orders", 4, &[]).await;
    let partition = at(orders, 3);
    set_start(&setup, partition, 1_000);
    setup.ends.insert(partition, 1_000);
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    // 100 records in window 0 and, two days later, 400 in another window.
    let hundred = [(partition, 100, batch(100, 2_000))];
    setup.split(&compactor, &mut planner, &hundred).await;
    sleep(2 * DAY).await;
    for _ in 0..4 {
        setup.split(&compactor, &mut planner, &hundred).await;
    }
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    let sealed = entries(&setup, partition);
    let levels: Vec<_> = sealed.iter().map(|(end, row)| (*end, row.level)).collect();
    let window = i32::from(RowLevel::Window);
    assert_eq!(levels, [(1_100, window), (1_500, window)]);
    // Now the first window ended 8 days ago, and the second 6 days ago.
    sleep(6 * DAY).await;
    let reader = reader(&setup);
    let kept = batches_from(&reader, partition, 1_100).await;
    assert_eq!(kept.len(), 4);

    let before = setup.fake.submits().len();
    let read = setup.fake.version(b"d/17/3/s").unwrap();
    let row = b"d/17/3/l/00000000000000001100".to_vec();
    let row_read = setup.fake.version(&row).unwrap();
    compactor.retain().await.unwrap();
    let moved = vec![
        check(b"t/17".to_vec(), Cond::Exists),
        put(
            b"d/17/3/s".to_vec(),
            encode_counter(1_100),
            Cond::Version(read),
        ),
    ];
    let deleted = vec![delete(row, Cond::Version(row_read))];
    assert_eq!(setup.fake.submits().split_off(before), [moved, deleted]);
    assert_eq!(start(&setup, partition), 1_100);
    assert_eq!(ends(&setup, partition), [1_500]);
    let bounds = reader.fresh(partition).await.unwrap();
    assert_eq!((bounds.start, bounds.end), (1_100, 1_500));
    assert_eq!(batches_from(&reader, partition, 1_100).await, kept);

    // A second pass finds nothing to do, and reads nothing from S3.
    let (before, gets) = (setup.fake.submits().len(), setup.bucket.reads().len());
    compactor.retain().await.unwrap();
    assert_eq!(setup.fake.submits().len(), before);
    assert_eq!(setup.bucket.reads().len(), gets);
}

#[tokio::test(start_paused = true)]
async fn after_a_pass_a_fetch_below_the_start_is_out_of_range_and_one_at_it_reads_as_before() {
    // The pass of the broker itself is never due here.
    let serving = Serving::configured(|config| config.retention_interval = 30 * DAY).await;
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[("retention.ms", Some("600000"))])]).await;
    let mut sent = Vec::new();
    for count in [2, 2] {
        sent.push(fetch::produce(&mut conn, "t", 0, count).await.1);
    }
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    sleep(WINDOW).await;
    sent.push(fetch::produce(&mut conn, "t", 0, 3).await.1);
    settle(&setup, &compactor, &mut planner).await;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    let partition = fetch::of_t(0);
    assert_eq!(ends(&setup, partition), [4, 7]);
    // The first window ended 10 minutes ago, and the second 5 minutes ago.
    sleep(WINDOW).await;
    compactor.retain().await.unwrap();
    assert_eq!(
        (start(&setup, partition), ends(&setup, partition)),
        (4, vec![7])
    );

    let (_other, mut beside) = fetch::through(&serving, 1).await;
    for reading in [&mut conn, &mut beside] {
        let topic = ("t", [0; 16]);
        let below = fetch::fetch(reading, 11, topic, &[(0, 3, ROOM)], ROOMY).await;
        let out_of_range = i16::from(ErrorCode::OffsetOutOfRange);
        assert_eq!(codes(&below), [(0, out_of_range)]);
        let at_start = fetch::fetch(reading, 11, topic, &[(0, 4, ROOM)], ROOMY).await;
        assert_eq!(codes(&at_start), [(0, 0)]);
        let found = partitions(&at_start)[0];
        assert_eq!(found.log_start_offset, Some(4));
        let [one] = batches(found) else {
            panic!("expected one batch, got {found:?}");
        };
        let mut as_sent = one.clone();
        as_sent.base_offset = 0;
        assert_eq!(bytes::Bytes::from(as_sent), sent[2]);
    }
}

#[tokio::test(start_paused = true)]
async fn an_entry_whose_window_is_not_sealed_stops_its_partition_and_no_other() {
    let (setup, compactor, partition) = orders(&[]).await;
    let other = at(partition.topic, 0);
    // Both windows are older than the retention; the first lane-window was never sealed.
    rows(&setup, partition, &[entry(1_100, 0), sealed(1_200, 1)]);
    rows(
        &setup,
        other,
        &[sealed(100, 0), entry(200, 1), sealed(300, 2)],
    );
    compactor.retain().await.unwrap();
    assert_eq!(start(&setup, partition), 1_000);
    assert_eq!(ends(&setup, partition), [1_100, 1_200]);
    assert_eq!(
        (start(&setup, other), ends(&setup, other)),
        (100, vec![200, 300])
    );
}

#[tokio::test(start_paused = true)]
async fn a_topic_with_no_limit_or_only_compacted_keeps_its_start_and_loses_the_rows_below_it() {
    for configs in [("retention.ms", "-1"), ("cleanup.policy", "compact")] {
        let (setup, compactor, partition) = orders(&[configs]).await;
        let three = [sealed(1_100, 0), sealed(1_200, 1), sealed(1_300, RECENT)];
        rows(&setup, partition, &three);
        compactor.retain().await.unwrap();
        assert_eq!(start(&setup, partition), 1_000, "{configs:?}");
        assert_eq!(
            ends(&setup, partition),
            [1_100, 1_200, 1_300],
            "{configs:?}"
        );

        // DeleteRecords moved the start, into the third row, while the topic still let it.
        set_start(&setup, partition, 1_250);
        compactor.retain().await.unwrap();
        assert_eq!(start(&setup, partition), 1_250, "{configs:?}");
        assert_eq!(
            ends(&setup, partition),
            [1_300],
            "the row that holds the start"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn retention_bytes_is_summed_over_the_rows_and_keeps_at_least_the_limit() {
    for (limit, moved) in [
        ("250", 1_100),
        ("200", 1_200),
        ("201", 1_100),
        ("400", 1_000),
    ] {
        let configs = [("retention.ms", "-1"), ("retention.bytes", limit)];
        let (setup, compactor, partition) = orders(&configs).await;
        let windows = (0..4).map(|n| sealed(1_100 + 100 * n, RECENT + n));
        rows(&setup, partition, &windows.collect::<Vec<_>>());
        // 200 more offsets are not split yet: no row counts them.
        setup.fake.put(&key(partition, "l"), &encode_counter(1_600));
        compactor.retain().await.unwrap();
        assert_eq!(start(&setup, partition), moved, "retention.bytes={limit}");
        let kept = ends(&setup, partition);
        assert_eq!(
            kept.first().copied(),
            Some(moved + 100),
            "retention.bytes={limit}"
        );
        let bytes = 100 * kept.len();
        assert!(
            bytes >= limit.parse().unwrap(),
            "{bytes} bytes are kept of {limit}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn retention_bytes_counts_a_row_once_while_a_swap_shows_it_twice() {
    let configs = [("retention.ms", "-1"), ("retention.bytes", "450")];
    let (setup, compactor, partition) = orders(&configs).await;
    // The seal of the second window has put its record over the last of three entries, and has
    // not deleted the other two yet: 400 bytes in all.
    let mut record = sealed(1_400, 1);
    (record.1.base, record.1.bytes) = (Some(1_100), 300);
    let half = [sealed(1_100, 0), entry(1_200, 1), entry(1_300, 1), record];
    rows(&setup, partition, &half);
    compactor.retain().await.unwrap();
    assert_eq!(start(&setup, partition), 1_000, "300 bytes would be left");
    assert_eq!(ends(&setup, partition).len(), 4);
}

#[tokio::test(start_paused = true)]
async fn a_pass_that_stopped_after_the_move_is_made_up_for_and_no_row_past_a_start_ever_goes() {
    let (setup, compactor, partition) = orders(&[]).await;
    let three = [sealed(1_100, 0), sealed(1_200, 1), sealed(1_300, RECENT)];
    rows(&setup, partition, &three);
    // The move is applied and its answer is lost.
    setup
        .fake
        .fault_writes_of(Some(b"d/17/3/s"), Fault::Unanswered);
    let stopped = compactor.retain().await;
    let Err(StoreError::OutcomeUnknown) = stopped else {
        panic!("expected OutcomeUnknown, got {stopped:?}");
    };
    setup.fake.fault_writes_of(None, Fault::Unanswered);
    assert_eq!(start(&setup, partition), 1_200);
    assert_eq!(ends(&setup, partition), [1_100, 1_200, 1_300]);

    let before = setup.fake.submits().len();
    compactor.retain().await.unwrap();
    let deleted = [
        "delete d/17/3/l/00000000000000001100",
        "delete d/17/3/l/00000000000000001200",
    ];
    assert_eq!(setup.submits_after(before), [deleted]);
    assert_eq!(
        (start(&setup, partition), ends(&setup, partition)),
        (1_200, vec![1_300])
    );
}

#[tokio::test(start_paused = true)]
async fn at_most_50_starts_move_and_100_rows_go_in_one_submit_the_oldest_first() {
    let setup = cluster();
    let wide = setup.topic("wide", 120, &[]).await;
    for partition in 0..120 {
        rows(
            &setup,
            at(wide, partition),
            &[sealed(100, 0), sealed(200, RECENT)],
        );
    }
    sleep(8 * DAY + WINDOW).await;
    let compactor = setup.compactor(0, Knobs::default());
    compactor.retain().await.unwrap();
    let submits = setup.submits_after(0);
    let submits: Vec<_> = submits
        .iter()
        .skip_while(|ops| ops[0] != "check t/17")
        .collect();
    let sizes: Vec<usize> = submits.iter().map(|ops| ops.len()).collect();
    // For each 50 partitions, the check of the topic and their starts, and then their rows.
    assert_eq!(sizes, [51, 50, 51, 50, 21, 20]);
    assert_eq!(submits[0][1], "put d/17/0/s");
    assert_eq!(submits[1][0], "delete d/17/0/l/00000000000000000100");
    assert_eq!(submits[5][19], "delete d/17/119/l/00000000000000000100");
    for partition in 0..120 {
        let partition = at(wide, partition);
        assert_eq!(
            (start(&setup, partition), ends(&setup, partition)),
            (100, vec![200])
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_rows_below_a_start_that_delete_records_moved_far_all_go_in_one_pass() {
    let (setup, compactor, partition) = orders(&[("retention.ms", "-1")]).await;
    let many: Vec<_> = (1..=251).map(|n| sealed(1_000 + 100 * n, RECENT)).collect();
    rows(&setup, partition, &many);
    set_start(&setup, partition, 26_000);
    let before = setup.fake.submits().len();
    compactor.retain().await.unwrap();
    assert_eq!(ends(&setup, partition), [26_100]);
    let submits = setup.submits_after(before);
    let sizes: Vec<usize> = submits.iter().map(Vec::len).collect();
    assert_eq!(sizes, [100, 100, 50]);
    let gone: Vec<&String> = submits.iter().flatten().collect();
    let oldest_first: Vec<String> = (1..=250)
        .map(|n| format!("delete d/17/3/l/{:020}", 1_000 + 100 * n))
        .collect();
    assert_eq!(gone, oldest_first.iter().collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn a_start_that_another_broker_moved_or_whose_topic_went_during_the_pass_is_not_written() {
    let moved_since = Reason::VersionMismatch(VersionMismatch { actual: None });
    let gone = Reason::KeyMissing(KeyMissing {});
    // The start is the second op of the move, after the check of the topic.
    for (failed_op, reason) in [(1, moved_since), (0, gone)] {
        let (setup, compactor, partition) = orders(&[]).await;
        rows(
            &setup,
            partition,
            &[sealed(1_100, 0), sealed(1_200, RECENT)],
        );
        setup.fake.abort_next(failed_op, reason);
        let before = setup.fake.submits().len();
        compactor.retain().await.unwrap();
        assert_eq!(setup.fake.submits().len() - before, 1, "no second move");
        assert_eq!(start(&setup, partition), 1_000);
        assert_eq!(
            ends(&setup, partition),
            [1_100, 1_200],
            "no row past the start"
        );
        // The next pass reads again.
        compactor.retain().await.unwrap();
        assert_eq!(
            (start(&setup, partition), ends(&setup, partition)),
            (1_100, vec![1_200])
        );
    }
}

#[tokio::test(start_paused = true)]
async fn two_planners_at_once_move_a_start_once_and_delete_its_row_once() {
    let (setup, first, partition) = orders(&[]).await;
    let second = setup.compactor(1, Knobs::default());
    rows(
        &setup,
        partition,
        &[sealed(1_100, 0), sealed(1_200, RECENT)],
    );
    let moved = setup.fake.version(b"d/17/3/s");
    let (one, other) = join(first.retain(), second.retain()).await;
    one.unwrap();
    other.unwrap();
    assert_eq!(
        (start(&setup, partition), ends(&setup, partition)),
        (1_100, vec![1_200])
    );
    let landed = setup.fake.version(b"d/17/3/s");
    assert_ne!(landed, moved);
    join(first.retain(), second.retain()).await.0.unwrap();
    let again = setup.fake.version(b"d/17/3/s");
    assert_eq!(again, landed, "the start is not written again");
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_is_passed_by_its_window_and_a_window_that_ends_after_now_is_not() {
    let (setup, compactor, partition) = orders(&[("retention.ms", "0")]).await;
    setup.fake.put(b"w/42/19", b"committed");
    // One file was left in place 8 days ago, and one in the window of now, which has not ended.
    let old_and_new = [left(1_100, 0), left(1_200, CURRENT), sealed(1_300, 0)];
    rows(&setup, partition, &old_and_new);
    // A planner whose clock is ahead sealed a window that ends after this clock.
    let other = at(partition.topic, 0);
    rows(&setup, other, &[sealed(100, CURRENT + 7), sealed(200, 0)]);
    compactor.retain().await.unwrap();
    assert_eq!(
        (start(&setup, partition), ends(&setup, partition)),
        (1_100, vec![1_200, 1_300])
    );
    assert_eq!(
        (start(&setup, other), ends(&setup, other)),
        (0, vec![100, 200])
    );
    // Nothing deletes the file or its record: a person does.
    assert_eq!(setup.fake.value(b"w/42/19").unwrap(), b"committed");
    assert_eq!(setup.fake.keys(b"gc/").len(), 0);
    assert_eq!(setup.bucket.deletes().len(), 0);

    // Once its window has ended the second file goes too, and the window after it.
    sleep(WINDOW).await;
    compactor.retain().await.unwrap();
    assert_eq!(
        (start(&setup, partition), ends(&setup, partition)),
        (1_300, vec![])
    );
}

#[tokio::test(start_paused = true)]
async fn a_partition_that_changed_its_lane_is_passed_through_the_rows_of_both_lanes() {
    let (setup, compactor, partition) = orders(&[]).await;
    let both = [
        sealed_in("bf0", 1_100, 0),
        sealed_in("af0", 1_200, 1),
        sealed_in("bf0", 1_300, 2),
        sealed_in("af0", 1_400, RECENT),
    ];
    rows(&setup, partition, &both);
    compactor.retain().await.unwrap();
    assert_eq!(
        (start(&setup, partition), ends(&setup, partition)),
        (1_300, vec![1_400])
    );
}

#[tokio::test(start_paused = true)]
async fn entries_deleted_below_a_start_before_their_seal_leave_a_seal_that_reads_the_same() {
    let mut setup = cluster();
    let orders = setup.topic("orders", 4, &[]).await;
    let partition = at(orders, 3);
    setup.ends.insert(partition, 1_000);
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    for _ in 0..3 {
        let hundred = [(partition, 100, batch(100, 2_000))];
        setup.split(&compactor, &mut planner, &hundred).await;
    }
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(ends(&setup, partition), [1_100, 1_200, 1_300]);
    let reader = reader(&setup);
    let kept = batches_from(&reader, partition, 1_150).await;
    assert_eq!(kept.len(), 2);

    // DeleteRecords to 1150: the first entry goes, and the one that holds the start stays.
    set_start(&setup, partition, 1_150);
    compactor.retain().await.unwrap();
    assert_eq!(ends(&setup, partition), [1_200, 1_300]);
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    let state = setup.lane_window("bf0", 0).state;
    assert_eq!(state, i32::from(LaneWindowState::Sealed));
    let sealed = entries(&setup, partition);
    let [(1_300, record)] = &sealed[..] else {
        panic!("expected one window record, got {sealed:?}");
    };
    // The run begins where its first range does, though the row of that range is gone.
    assert_eq!(
        (record.base, record.level),
        (Some(1_000), i32::from(RowLevel::Window))
    );
    assert_eq!(batches_from(&reader, partition, 1_150).await, kept);
}

#[tokio::test(start_paused = true)]
async fn a_partition_whose_rows_do_not_decode_is_counted_and_the_pass_goes_on_with_the_next() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let failures = || value(&metrics, "kafka_compaction_job_failures_total");
    let (setup, compactor, partition) = orders(&[]).await;
    let (before, bad) = (at(partition.topic, 0), at(partition.topic, 1));
    for at in [before, bad] {
        rows(&setup, at, &[sealed(100, 0), sealed(200, RECENT)]);
    }
    setup
        .fake
        .put(b"d/17/1/l/00000000000000000100", b"\xff not a row");
    rows(
        &setup,
        partition,
        &[sealed(1_100, 0), sealed(1_200, RECENT)],
    );
    let passed = compactor.retain().await;
    let Ok(()) = passed else {
        panic!("expected the pass to go on, got {passed:?}");
    };
    assert_eq!(start(&setup, bad), 0);
    assert_eq!(setup.fake.keys(b"d/17/1/l/").len(), 2);
    for (at, moved) in [(before, 100), (partition, 1_100)] {
        assert_eq!(
            (start(&setup, at), ends(&setup, at)),
            (moved, vec![moved + 100])
        );
    }
    assert!((failures() - 1.0).abs() < 0.5, "{} failures", failures());
}

#[tokio::test(start_paused = true)]
async fn a_planner_that_reads_between_the_move_and_the_delete_of_another_deletes_no_row_twice() {
    let (setup, first, partition) = orders(&[]).await;
    let second = setup.compactor(1, Knobs::default());
    rows(
        &setup,
        partition,
        &[sealed(1_100, 0), sealed(1_200, RECENT)],
    );
    // Each Submit is applied a second after it is sent. The second planner reads a second and
    // a half after the first began: the start has moved, and the row below it is still there.
    setup.fake.slow_commits(Duration::from_secs(1));
    let before = setup.fake.submits().len();
    let late = async {
        sleep(Duration::from_millis(1_500)).await;
        second.retain().await
    };
    let (one, other) = join(first.retain(), late).await;
    one.unwrap();
    other.unwrap();
    let row = "delete d/17/3/l/00000000000000001100";
    let sent = vec![vec!["check t/17", "put d/17/3/s"], vec![row], vec![row]];
    assert_eq!(setup.submits_after(before), sent);
    assert_eq!(
        (start(&setup, partition), ends(&setup, partition)),
        (1_100, vec![1_200])
    );
}

#[tokio::test(start_paused = true)]
async fn after_a_delete_of_rows_that_aborted_the_next_page_still_moves_its_starts() {
    let setup = cluster();
    let wide = setup.topic("wide", 60, &[]).await;
    // A request moved the start of partition 0, in the first page, to the end of its row.
    let first = at(wide, 0);
    rows(&setup, first, &[sealed(100, RECENT)]);
    set_start(&setup, first, 100);
    let last = at(wide, 59);
    rows(&setup, last, &[sealed(100, 0), sealed(200, RECENT)]);
    sleep(8 * DAY + WINDOW).await;
    let compactor = setup.compactor(0, Knobs::default());
    // The first Submit of the pass is the delete of that row, which changed since it was read.
    let changed = Reason::VersionMismatch(VersionMismatch { actual: None });
    setup.fake.abort_next(0, changed);
    compactor.retain().await.unwrap();
    assert_eq!(ends(&setup, first), [100], "the delete aborted");
    assert_eq!(
        (start(&setup, last), ends(&setup, last)),
        (100, vec![100, 200]),
        "the start moved, and no row went in this pass"
    );

    compactor.retain().await.unwrap();
    assert_eq!(ends(&setup, first), Vec::<u64>::new());
    assert_eq!(ends(&setup, last), [200]);
}

#[tokio::test(start_paused = true)]
async fn retention_of_0_ms_passes_each_window_that_has_ended_and_of_0_bytes_each_sealed_row() {
    let ms = [("retention.ms", "0"), ("retention.bytes", "-1")];
    let bytes = [("retention.ms", "-1"), ("retention.bytes", "0")];
    // With each, where the second partition starts afterwards and the rows it has left.
    for (configs, ahead) in [(ms, (100, vec![200, 300])), (bytes, (300, vec![]))] {
        let (setup, compactor, partition) = orders(&configs).await;
        // Two sealed windows, the second of which ended 5 minutes ago, then an entry, whose
        // window is not sealed, and a sealed window after it.
        let four = [
            sealed(1_100, 0),
            sealed(1_200, CURRENT - 2),
            entry(1_300, CURRENT),
            sealed(1_400, 1),
        ];
        rows(&setup, partition, &four);
        // A window that ends after now has no age; a limit of bytes asks for none.
        let other = at(partition.topic, 0);
        let three = [sealed(100, 0), sealed(200, CURRENT + 7), sealed(300, 0)];
        rows(&setup, other, &three);
        compactor.retain().await.unwrap();
        assert_eq!(
            (start(&setup, partition), ends(&setup, partition)),
            (1_200, vec![1_300, 1_400]),
            "{configs:?}"
        );
        assert_eq!(
            (start(&setup, other), ends(&setup, other)),
            ahead,
            "{configs:?}"
        );
    }
}
