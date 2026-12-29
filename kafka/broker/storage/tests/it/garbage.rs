//! The trim of file records: which go, in what order and how many at once, the queue their files are
//! put in, and that a file is queued once whatever fails and whoever trims beside.
use crate::common::{Fake, Step, counting};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::garbage::Garbage;
use mds_kafka_broker_storage::keys::dead_file_at;
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::log::Logs;
use mds_kafka_broker_storage::values::FileRecordValue;
use prost::Message as _;
use std::time::Duration;

const RETRY_FOR: Duration = Duration::from_secs(1);

/// The file of the record `seq`: runs 7 and 8 took turns.
fn file(seq: u64) -> FileName {
    FileName {
        run: RunId(7 + seq % 2),
        seq: 100 + seq,
    }
}

/// A fake with the file records 1 to `last`, of `slices` slices each.
fn with_records(last: u64, slices: usize) -> Fake {
    let fake = Fake::default();
    let at = TopicPartition {
        topic: TopicNum(17),
        partition: 0,
    };
    let slice = Slice {
        at,
        start: 1 << 40,
        len: 1 << 40,
        records: 1 << 20,
    };
    for seq in 1..=last {
        let value = FileRecordValue::from_slices(file(seq), 5, &vec![slice; slices]);
        fake.put(format!("i/{seq:020}").as_bytes(), &value.encode_to_vec());
    }
    fake
}

fn garbage(fake: &Fake) -> Garbage {
    Garbage::new(fake.kv(RETRY_FOR, counting()))
}

/// The numbers of the file records left.
fn left(fake: &Fake) -> Vec<u64> {
    let number = |key: &Vec<u8>| std::str::from_utf8(&key[2..]).unwrap().parse().unwrap();
    fake.keys(b"i/").iter().map(number).collect()
}

/// The files queued, by the number of their record, with the time each is due.
fn queued(fake: &Fake) -> Vec<(u64, u64)> {
    let mut found = Vec::new();
    for key in fake.keys(b"gc/") {
        let dead = dead_file_at(&key).unwrap();
        let seq = dead.file.seq - 100;
        assert_eq!(dead.file, file(seq), "the run of the file");
        assert_eq!(fake.value(&key), Some(Vec::new()), "the key says it all");
        found.push((seq, dead.due_ms));
    }
    found.sort_unstable();
    found
}

/// The rows of the files 1 to `last`, all due at `due_ms`.
fn all_due(last: u64, due_ms: u64) -> Vec<(u64, u64)> {
    (1..=last).map(|seq| (seq, due_ms)).collect()
}

#[tokio::test(start_paused = true)]
async fn the_oldest_records_before_the_point_go_50_a_submit_and_their_files_are_queued() {
    let fake = with_records(120, 1);
    let garbage = garbage(&fake);
    for (first_left, more) in [(51, true), (101, true), (111, false), (111, false)] {
        let trimmed = garbage.trim(IngestSeq(111), 900).await.unwrap();
        assert_eq!(trimmed, more, "whether some before 111 are left");
        assert_eq!(left(&fake), (first_left..=120).collect::<Vec<_>>());
        assert_eq!(queued(&fake), all_due(first_left - 1, 900));
    }
    let ops: Vec<usize> = fake.submits().iter().map(Vec::len).collect();
    assert_eq!(ops, [100, 100, 20], "a put and a delete for each file");
    let key = b"gc/8/00000000000000000900/101";
    assert!(fake.value(key).is_some(), "the file of record 1");
}

#[tokio::test(start_paused = true)]
async fn with_no_record_before_the_point_nothing_is_written() {
    let fake = with_records(3, 1);
    for key in [1, 2] {
        fake.delete(format!("i/{key:020}").as_bytes());
    }
    let garbage = garbage(&fake);
    assert!(!garbage.trim(IngestSeq(3), 900).await.unwrap());
    assert!(!garbage.trim(IngestSeq(4), 900).await.unwrap(), "3 goes");
    assert!(!garbage.trim(IngestSeq(9), 900).await.unwrap(), "none left");
    assert_eq!(fake.submits().len(), 1);
    assert_eq!(queued(&fake), [(3, 900)]);
}

#[tokio::test(start_paused = true)]
async fn exactly_50_records_before_the_point_are_all_gone_after_one_call() {
    let fake = with_records(50, 1);
    let more = garbage(&fake).trim(IngestSeq(51), 900).await.unwrap();
    assert!(!more, "none is left");
    assert_eq!(left(&fake), [0; 0]);
}

/// Pulicat ends a page of a scan before it holds a mebibyte.
#[tokio::test(start_paused = true)]
async fn large_records_that_come_in_shorter_pages_all_go() {
    let fake = with_records(60, 2_000);
    let garbage = garbage(&fake);
    let mut calls = 1;
    while garbage.trim(IngestSeq(60), 900).await.unwrap() {
        calls += 1;
    }
    assert!(calls > 2, "{calls} calls: a page held fewer than 50");
    assert_eq!(left(&fake), [60]);
    assert_eq!(queued(&fake), all_due(59, 900));
}

#[tokio::test(start_paused = true)]
async fn a_file_that_two_brokers_trim_at_once_is_queued_once() {
    // One Submit lands first. When it trims less, the other broker goes on after it.
    for (one, other) in [(71, 71), (31, 71), (71, 31)] {
        let fake = with_records(70, 1);
        // Both read the records before either has trimmed one.
        fake.slow_commits(Duration::from_millis(100));
        let trim = async |point, due_ms| {
            let garbage = garbage(&fake);
            while garbage.trim(IngestSeq(point), due_ms).await.unwrap() {}
        };
        tokio::join!(trim(one, 900), trim(other, 901));
        assert_eq!(left(&fake), [0; 0], "before {one} and before {other}");
        let files: Vec<u64> = queued(&fake).into_iter().map(|(seq, _)| seq).collect();
        assert_eq!(files, (1..=70).collect::<Vec<_>>());
    }
}

#[tokio::test(start_paused = true)]
async fn a_trim_whose_outcome_is_unknown_is_gone_on_with_by_the_next_call() {
    let fake = with_records(60, 1);
    let garbage = garbage(&fake);
    // The records are read, and the Submit is applied, but its answer is lost for good.
    fake.script([Step::Pass, Step::Forget]);
    let lost = garbage.trim(IngestSeq(61), 900).await;
    assert!(matches!(lost, Err(StoreError::OutcomeUnknown)), "{lost:?}");
    assert!(!garbage.trim(IngestSeq(61), 901).await.unwrap());
    let mut expected = all_due(50, 900);
    expected.extend((51..=60).map(|seq| (seq, 901)));
    assert_eq!(queued(&fake), expected, "each file once");
    let logs = Logs::new(fake.kv(RETRY_FOR, counting()));
    assert_eq!(logs.first_record().await.unwrap(), None);
}
