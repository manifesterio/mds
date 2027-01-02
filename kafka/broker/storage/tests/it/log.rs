//! What a broker reads of the partitions' logs, after files were committed through `Commits`.
use crate::common::{EPOCH_MS, Fake, counting};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::commits::{Commits, FileCommit};
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::kv::{Cond, Consistency, StoreError, delete};
use mds_kafka_broker_storage::log::{Bounds, FileRecord, LogStart, Logs, SplitEntry};
use mds_kafka_broker_storage::values::{EntryValue, RowLevel, encode_counter};
use prost::Message as _;
use pulicat_proto::v1::Version;
use std::time::Duration;
use tokio::time::Instant;

const RETRY_FOR: Duration = Duration::from_secs(1);

fn at(topic: u64, partition: u32) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(topic),
        partition,
    }
}

fn slice(at: TopicPartition, start: u64, len: u64, records: u32) -> Slice {
    Slice {
        at,
        start,
        len,
        records,
    }
}

fn name(seq: u64) -> FileName {
    FileName { run: RunId(9), seq }
}

/// A fake with topics 17 and 18 and three files committed: 17-0 holds 5, then 3 and 4 records,
/// 17-1 holds 2 in the first.
async fn committed() -> (Fake, Logs, Vec<Vec<Slice>>) {
    let fake = Fake::default();
    fake.put(b"t/17", b"x");
    fake.put(b"t/18", b"x");
    let kv = fake.kv(RETRY_FOR, counting());
    let commits = Commits::new(kv.clone());
    let files = vec![
        vec![slice(at(17, 0), 0, 100, 5), slice(at(17, 1), 100, 40, 2)],
        vec![slice(at(17, 0), 0, 60, 3)],
        vec![slice(at(17, 0), 0, 80, 4), slice(at(18, 0), 80, 10, 1)],
    ];
    for (n, slices) in (1..).zip(&files) {
        let file = FileCommit {
            file: name(n),
            bytes: 200,
            taken: None,
            claims: Vec::new(),
            slices: slices.clone(),
            refused: Vec::new(),
        };
        commits.commit(&file).await.unwrap();
    }
    (fake, Logs::new(kv), files)
}

#[track_caller]
fn corrupt<T: std::fmt::Debug>(read: &Result<T, StoreError>) {
    let Err(StoreError::Corrupt { .. }) = read else {
        panic!("expected Corrupt, got {read:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn the_bounds_of_partitions_come_from_one_read_in_the_order_asked() {
    let (fake, logs, _) = committed().await;
    fake.put(b"d/17/1/s", &encode_counter(1));
    let asked = [at(17, 1), at(18, 0), at(17, 0), at(18, 7)];
    let bounds = logs.bounds(&asked, Consistency::Linearizable).await;
    let bounds_of = |start, end| Bounds {
        start,
        end,
        as_of: IngestSeq(3),
    };
    let expected = [
        bounds_of(1, 2),
        bounds_of(0, 1),
        bounds_of(0, 12),
        bounds_of(0, 0),
    ];
    assert_eq!(bounds.unwrap(), expected);
    let reads = fake.transact_reads();
    assert_eq!(reads.len(), 1, "TransactGets");
    assert_eq!(reads[0].len(), 9, "keys: i, then l and s of each partition");
    assert_eq!(reads[0][0], b"i");
}

#[tokio::test(start_paused = true)]
async fn the_bounds_of_a_log_nothing_was_committed_to_are_zero() {
    let fake = Fake::default();
    let logs = Logs::new(fake.kv(RETRY_FOR, counting()));
    let bounds = logs.bounds(&[at(1, 0)], Consistency::Stale).await.unwrap();
    let expected = Bounds {
        start: 0,
        end: 0,
        as_of: IngestSeq(0),
    };
    assert_eq!(bounds, [expected]);
}

#[tokio::test(start_paused = true)]
async fn more_than_49_partitions_are_read_in_more_than_one_transact_get() {
    let (fake, logs, _) = committed().await;
    let asked: Vec<TopicPartition> = (0..60).map(|n| at(17, n)).collect();
    let bounds = logs.bounds(&asked, Consistency::Stale).await.unwrap();
    assert_eq!(bounds.len(), 60);
    assert_eq!((bounds[0].end, bounds[1].end, bounds[59].end), (12, 2, 0));
    let mut sizes: Vec<usize> = fake.transact_reads().iter().map(Vec::len).collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [23, 99], "keys of the two reads");
}

#[tokio::test(start_paused = true)]
async fn a_counter_that_is_not_20_digits_is_corrupt() {
    for key in [&b"d/17/0/l"[..], b"d/17/0/s", b"i"] {
        let (fake, logs, _) = committed().await;
        fake.put(key, b"12");
        let read = logs.bounds(&[at(17, 0)], Consistency::Stale).await;
        corrupt(&read);
    }
}

fn entry(object: &str, start: u64, len: u64, records: u32) -> Vec<u8> {
    EntryValue {
        object: object.to_owned(),
        start,
        len,
        records,
        max_timestamp_ms: 77,
        ..Default::default()
    }
    .encode_to_vec()
}

/// The version of the row of 17-0 that ends at `end`.
#[track_caller]
fn row_version(fake: &Fake, end: u64) -> Version {
    let key = format!("d/17/0/l/{end:020}");
    let version = fake.version(key.as_bytes());
    version.unwrap_or_else(|| panic!("no key {key}"))
}

#[tokio::test(start_paused = true)]
async fn the_entry_after_an_offset_is_the_first_that_ends_past_it() {
    let (fake, logs, _) = committed().await;
    fake.put(b"d/17/0/l/00000000000000000100", &entry("a", 10, 5, 40));
    fake.put(b"d/17/0/l/00000000000000000200", &entry("b", 0, 9, 50));
    fake.put(b"d/17/1/l/00000000000000000150", &entry("other", 0, 9, 50));
    let after = |offset| logs.entry_after(at(17, 0), offset, Consistency::Linearizable);
    let expected = |base, end, object: &str, range: std::ops::Range<u64>| SplitEntry {
        base,
        end,
        object: object.to_owned(),
        bytes: range.end - range.start,
        range,
        max_timestamp_ms: 77,
        level: RowLevel::Range,
        version: row_version(&fake, end),
        period: 0,
        left: false,
    };
    assert_eq!(
        after(70).await.unwrap(),
        Some(expected(60, 100, "a", 10..15))
    );
    assert_eq!(
        after(99).await.unwrap(),
        Some(expected(60, 100, "a", 10..15))
    );
    assert_eq!(
        after(100).await.unwrap(),
        Some(expected(150, 200, "b", 0..9))
    );
    assert_eq!(
        after(199).await.unwrap(),
        Some(expected(150, 200, "b", 0..9))
    );
    assert_eq!(after(200).await.unwrap(), None);
    assert_eq!(
        after(0).await.unwrap(),
        Some(expected(60, 100, "a", 10..15))
    );
}

#[tokio::test(start_paused = true)]
async fn an_entry_that_cannot_be_read_is_corrupt() {
    for value in [
        b"\xff".to_vec(),
        entry("a", 0, 5, 101),
        entry("a", u64::MAX, 2, 1),
    ] {
        let (fake, logs, _) = committed().await;
        fake.put(b"d/17/0/l/00000000000000000100", &value);
        let read = logs.entry_after(at(17, 0), 5, Consistency::Stale).await;
        corrupt(&read);
    }
}

#[tokio::test(start_paused = true)]
async fn a_row_with_a_base_starts_there_and_a_window_record_says_its_level_and_its_block() {
    let (fake, logs, _) = committed().await;
    // A range that the split wrote, and a window record, which counts no records.
    let range = EntryValue {
        object: "ln/bf9/5907/812/0".to_owned(),
        len: 20_480,
        records: 40,
        max_timestamp_ms: 77,
        base: Some(1_200),
        ..Default::default()
    };
    let window = EntryValue {
        object: "ix/bf9/5907/830".to_owned(),
        start: 4_096,
        len: 120,
        max_timestamp_ms: 78,
        base: Some(1_250),
        level: RowLevel::Window.into(),
        period: 5_907,
        bytes: 20_480,
        ..Default::default()
    };
    fake.put(b"d/17/0/l/00000000000000001250", &range.encode_to_vec());
    fake.put(b"d/17/0/l/00000000000000001300", &window.encode_to_vec());
    let after = |offset| logs.entry_after(at(17, 0), offset, Consistency::Linearizable);
    let first = SplitEntry {
        base: 1_200,
        end: 1_250,
        object: "ln/bf9/5907/812/0".to_owned(),
        range: 0..20_480,
        max_timestamp_ms: 77,
        level: RowLevel::Range,
        version: row_version(&fake, 1_250),
        period: 0,
        bytes: 20_480,
        left: false,
    };
    assert_eq!(after(1_210).await.unwrap(), Some(first));
    let second = SplitEntry {
        base: 1_250,
        end: 1_300,
        object: "ix/bf9/5907/830".to_owned(),
        range: 4_096..4_216,
        max_timestamp_ms: 78,
        level: RowLevel::Window,
        version: row_version(&fake, 1_300),
        period: 5_907,
        bytes: 20_480,
        left: false,
    };
    assert_eq!(after(1_250).await.unwrap(), Some(second));
}

#[tokio::test(start_paused = true)]
async fn a_row_whose_base_is_past_its_end_or_whose_level_is_none_is_corrupt() {
    let past = EntryValue {
        base: Some(101),
        ..Default::default()
    };
    let no_level = EntryValue {
        base: Some(60),
        level: 9,
        ..Default::default()
    };
    for (step, value) in [("a base past the end", past), ("level 9", no_level)] {
        let (fake, logs, _) = committed().await;
        fake.put(b"d/17/0/l/00000000000000000100", &value.encode_to_vec());
        let read = logs.entry_after(at(17, 0), 5, Consistency::Stale).await;
        let Err(StoreError::Corrupt { .. }) = read else {
            panic!("{step}: expected Corrupt, got {read:?}");
        };
    }
}

#[tokio::test(start_paused = true)]
async fn the_rows_after_an_offset_come_in_the_order_of_their_keys_over_more_than_one_page() {
    let (fake, logs, _) = committed().await;
    // 1,200 rows of 10 offsets each, and a row of another partition.
    for n in 1..=1_200_u64 {
        let key = format!("d/17/0/l/{:020}", 10 * n);
        fake.put(key.as_bytes(), &entry("a", n, 5, 10));
    }
    fake.put(b"d/17/1/l/00000000000000000150", &entry("other", 0, 9, 50));
    let scans = fake.scans();
    let rows = logs.rows_after(at(17, 0), 25, Consistency::Linearizable);
    let rows = rows.await.unwrap();
    assert_eq!(fake.scans() - scans, 2, "pages");
    // The row that holds 25 is the first, and the last ends the log.
    let offsets: Vec<(u64, u64)> = rows.iter().map(|row| (row.base, row.end)).collect();
    let expected: Vec<(u64, u64)> = (3..=1_200).map(|n| (10 * n - 10, 10 * n)).collect();
    assert_eq!(offsets, expected);
    assert_eq!(rows[0].range, 3..8);
    assert_eq!(rows[0].object, "a");
    let none = logs.rows_after(at(17, 0), 12_000, Consistency::Stale);
    assert_eq!(none.await.unwrap(), []);
    fake.put(b"d/17/0/l/00000000000000012010", b"\xff");
    corrupt(&logs.rows_after(at(17, 0), 0, Consistency::Stale).await);
}

#[tokio::test(start_paused = true)]
async fn the_file_records_after_a_place_are_read_in_order() {
    let (_, logs, files) = committed().await;
    let record = |n: u64| FileRecord {
        seq: IngestSeq(n),
        file: name(n),
        created_ms: EPOCH_MS,
        slices: files[usize::try_from(n).unwrap() - 1].clone(),
    };
    let after = |n| logs.records_after(IngestSeq(n), Consistency::Linearizable);
    assert_eq!(after(0).await.unwrap(), [record(1), record(2), record(3)]);
    assert_eq!(after(1).await.unwrap(), [record(2), record(3)]);
    assert_eq!(after(3).await.unwrap(), []);
}

#[tokio::test(start_paused = true)]
async fn a_file_record_that_cannot_be_read_is_corrupt() {
    let (fake, logs, _) = committed().await;
    fake.put(b"i/00000000000000000004", b"\xff");
    let read = logs.records_after(IngestSeq(2), Consistency::Stale).await;
    corrupt(&read);
}

#[tokio::test(start_paused = true)]
async fn the_starts_are_the_bounds_with_the_version_of_each_start() {
    let (fake, logs, _) = committed().await;
    fake.put(b"d/17/1/s", &encode_counter(1));
    let asked = [at(17, 1), at(17, 0)];
    let bounds = logs.bounds(&asked, Consistency::Linearizable).await;
    let versions = [fake.version(b"d/17/1/s"), None];
    let expected: Vec<LogStart> = asked
        .into_iter()
        .zip(bounds.unwrap())
        .zip(versions)
        .map(|((at, bounds), version)| LogStart {
            at,
            bounds,
            version,
        })
        .collect();
    assert_eq!(logs.starts(&asked).await.unwrap(), expected);
}

#[tokio::test(start_paused = true)]
async fn the_starts_of_many_partitions_are_read_one_call_after_another() {
    let (fake, logs, _) = committed().await;
    let asked: Vec<TopicPartition> = (0..120).map(|n| at(17, n)).collect();
    fake.lag(Duration::from_millis(10));
    let began = Instant::now();
    let starts = logs.starts(&asked).await.unwrap();
    assert_eq!(began.elapsed(), Duration::from_millis(30), "3 reads");
    let read: Vec<TopicPartition> = starts.iter().map(|start| start.at).collect();
    assert_eq!(read, asked);
}

#[tokio::test(start_paused = true)]
async fn many_starts_move_in_one_submit() {
    let (fake, logs, _) = committed().await;
    fake.put(b"d/17/1/s", &encode_counter(1));
    let starts = logs.starts(&[at(17, 0), at(17, 1)]).await.unwrap();
    let submits = fake.submits().len();
    let moves = [(starts[0], 5), (starts[1], 2)];
    assert_eq!(logs.move_starts(&moves).await.unwrap(), [true, true]);
    assert_eq!(fake.submits().len() - submits, 1, "Submits");
    let after = logs.starts(&[at(17, 0), at(17, 1)]).await.unwrap();
    let ranges: Vec<(u64, u64)> = after
        .iter()
        .map(|start| (start.bounds.start, start.bounds.end))
        .collect();
    assert_eq!(ranges, [(5, 12), (2, 2)]);
}

#[tokio::test(start_paused = true)]
async fn a_start_another_broker_moved_is_left_and_the_others_still_move() {
    let (fake, logs, _) = committed().await;
    fake.put(b"d/17/2/s", &encode_counter(1));
    let asked = [at(17, 0), at(17, 1), at(17, 2), at(18, 0)];
    let starts = logs.starts(&asked).await.unwrap();
    // One start that was absent, and one that was there, move after they were read.
    fake.put(b"d/17/1/s", &encode_counter(2));
    fake.put(b"d/17/2/s", &encode_counter(3));
    let moves: Vec<(LogStart, u64)> = starts.into_iter().map(|start| (start, 1)).collect();
    let first = logs.move_starts(&moves).await.unwrap();
    assert_eq!(first, [true, false, false, true]);
    let after = logs.starts(&asked).await.unwrap();
    let starts: Vec<u64> = after.iter().map(|start| start.bounds.start).collect();
    assert_eq!(starts, [1, 2, 3, 1]);
    let again = logs.move_starts(&moves).await.unwrap();
    assert_eq!(again, [false; 4], "every start moved since it was read");
}

#[tokio::test(start_paused = true)]
async fn a_start_is_not_written_for_a_topic_that_is_gone_and_the_others_still_move() {
    let (fake, logs, _) = committed().await;
    fake.put(b"d/17/1/s", &encode_counter(1));
    let asked = [at(17, 0), at(18, 0), at(17, 1)];
    let starts = logs.starts(&asked).await.unwrap();
    // Topic 17 is deleted and cleared after its starts were read.
    fake.delete(b"t/17");
    for key in fake.keys(b"d/17/") {
        fake.delete(&key);
    }
    let moves = [(starts[0], 5), (starts[1], 1), (starts[2], 2)];
    let done = logs.move_starts(&moves).await.unwrap();
    assert_eq!(done, [false, true, false]);
    let after = logs.starts(&[at(18, 0)]).await.unwrap();
    assert_eq!(after[0].bounds.start, 1);
    let back = fake.keys(b"d/17/");
    assert!(back.is_empty(), "written after the clear: {back:?}");
}

#[tokio::test(start_paused = true)]
async fn the_first_record_is_the_oldest_left_and_the_last_is_the_last_committed() {
    let (fake, logs, _) = committed().await;
    let seq = |n| Some(IngestSeq(n));
    for (step, trimmed, first) in [
        ("all are there", None, seq(1)),
        ("the first is trimmed", Some(1), seq(2)),
        ("two are trimmed", Some(2), seq(3)),
        ("all are trimmed", Some(3), None),
    ] {
        if let Some(n) = trimmed {
            fake.delete(format!("i/{n:020}").as_bytes());
        }
        assert_eq!(logs.first_record().await.unwrap(), first, "{step}");
        assert_eq!(logs.last_record().await.unwrap(), IngestSeq(3), "{step}");
    }
    let empty = Logs::new(Fake::default().kv(RETRY_FOR, counting()));
    assert_eq!(empty.first_record().await.unwrap(), None);
    assert_eq!(empty.last_record().await.unwrap(), IngestSeq(0));
    fake.put(b"i", b"12");
    corrupt(&logs.last_record().await);
    fake.put(b"i/12", b"");
    corrupt(&logs.first_record().await);
}

/// An entry of 10 records that ends at `end` and points at `len` bytes of a lane file.
fn range_row(end: u64, len: u64) -> EntryValue {
    EntryValue {
        object: "ln/bf9/5907/812/0".to_owned(),
        len,
        records: 10,
        base: Some(end - 10),
        ..Default::default()
    }
}

#[tokio::test(start_paused = true)]
async fn a_row_says_its_version_its_window_its_bytes_and_whether_its_file_was_left_in_place() {
    let (fake, logs, _) = committed().await;
    let window = EntryValue {
        object: "ix/bf9/5907/830".to_owned(),
        start: 4_096,
        len: 120,
        base: Some(1_000),
        level: RowLevel::Window.into(),
        period: 5_907,
        bytes: 20_480,
        ..Default::default()
    };
    let left = EntryValue {
        object: "wal/42/19".to_owned(),
        start: 20_480,
        len: 12_288,
        records: 30,
        max_timestamp_ms: i64::MAX,
        base: Some(1_110),
        period: 5_908,
        left_in_lane: Some("bf9".to_owned()),
        ..Default::default()
    };
    fake.put(b"d/17/0/l/00000000000000001100", &window.encode_to_vec());
    fake.put(
        b"d/17/0/l/00000000000000001110",
        &range_row(1_110, 700).encode_to_vec(),
    );
    fake.put(b"d/17/0/l/00000000000000001140", &left.encode_to_vec());
    let rows = logs.rows_after(at(17, 0), 0, Consistency::Linearizable);
    let rows = rows.await.unwrap();
    let said: Vec<_> = rows
        .iter()
        .map(|row| (row.end, row.version, row.period, row.bytes, row.left))
        .collect();
    let expected = [
        (1_100, row_version(&fake, 1_100), 5_907, 20_480, false),
        (1_110, row_version(&fake, 1_110), 0, 700, false),
        (1_140, row_version(&fake, 1_140), 5_908, 12_288, true),
    ];
    assert_eq!(said, expected);
}

#[tokio::test(start_paused = true)]
async fn the_oldest_rows_come_first_and_no_more_than_asked_in_one_call() {
    let (fake, logs, _) = committed().await;
    for n in 1..=120_u64 {
        let key = format!("d/17/0/l/{:020}", 10 * n);
        fake.put(key.as_bytes(), &range_row(10 * n, n).encode_to_vec());
    }
    fake.put(
        b"d/17/1/l/00000000000000000005",
        &range_row(10, 9).encode_to_vec(),
    );
    let scans = fake.scans();
    let rows = logs.oldest_rows(at(17, 0), 100).await.unwrap();
    assert_eq!(fake.scans() - scans, 1, "pages");
    let ends: Vec<u64> = rows.iter().map(|row| row.end).collect();
    assert_eq!(ends, (1..=100).map(|n| 10 * n).collect::<Vec<u64>>());
    assert_eq!((rows[0].base, rows[0].bytes), (0, 1));
    assert_eq!(rows[99].version, row_version(&fake, 1_000));
    let three = logs.oldest_rows(at(17, 0), 3).await.unwrap();
    assert_eq!(three, rows[..3]);
    assert_eq!(logs.oldest_rows(at(17, 2), 100).await.unwrap(), []);
    fake.put(b"d/17/0/l/00000000000000000001", b"\xff");
    corrupt(&logs.oldest_rows(at(17, 0), 100).await);
}

/// The ends of the rows of `partition` of topic 17.
fn row_ends(fake: &Fake, partition: u32) -> Vec<u64> {
    let prefix = format!("d/17/{partition}/l/");
    let end = |key: &Vec<u8>| {
        std::str::from_utf8(&key[prefix.len()..])
            .unwrap()
            .parse()
            .unwrap()
    };
    fake.keys(prefix.as_bytes()).iter().map(end).collect()
}

#[tokio::test(start_paused = true)]
async fn rows_are_deleted_at_the_versions_read_in_one_submit_and_none_when_one_changed_since() {
    let (fake, logs, _) = committed().await;
    for end in [10, 20, 30] {
        let key = format!("d/17/0/l/{end:020}");
        fake.put(key.as_bytes(), &range_row(end, 100).encode_to_vec());
    }
    fake.put(
        b"d/17/1/l/00000000000000000010",
        &range_row(10, 9).encode_to_vec(),
    );
    let mut read = Vec::new();
    for partition in [0, 1] {
        let rows = logs.oldest_rows(at(17, partition), 2).await.unwrap();
        read.extend(
            rows.iter()
                .map(|row| (at(17, partition), row.end, row.version)),
        );
    }
    // A swap wrote the second row of 17-0 since.
    let moved = read.clone();
    fake.put(
        b"d/17/0/l/00000000000000000020",
        &range_row(20, 101).encode_to_vec(),
    );
    let before = fake.submits().len();
    assert!(!logs.delete_rows(&moved).await.unwrap());
    assert_eq!(fake.submits().len() - before, 1);
    assert_eq!(
        (row_ends(&fake, 0), row_ends(&fake, 1)),
        (vec![10, 20, 30], vec![10])
    );

    read[1].2 = row_version(&fake, 20);
    let before = fake.submits().len();
    assert!(logs.delete_rows(&read).await.unwrap());
    let sent = fake.submits().split_off(before);
    let gone = |key: &str, version| delete(key.into(), Cond::Version(version));
    let expected = vec![
        gone("d/17/0/l/00000000000000000010", read[0].2),
        gone("d/17/0/l/00000000000000000020", read[1].2),
        gone("d/17/1/l/00000000000000000010", read[2].2),
    ];
    assert_eq!(sent, [expected]);
    assert_eq!((row_ends(&fake, 0), row_ends(&fake, 1)), (vec![30], vec![]));
    // Sent again, as after an answer that was lost: the rows are gone, and nothing else goes.
    assert!(!logs.delete_rows(&read).await.unwrap());
    assert_eq!(row_ends(&fake, 0), [30]);
}
