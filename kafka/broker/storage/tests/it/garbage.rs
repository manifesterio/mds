//! The trim of file records: which go, in what order and how many at once, the queue their files are
//! put in, and that a file is queued once whatever fails and whoever trims beside. Then the way off
//! the queue: which files are due, what a page of them takes with it, how `collected` rises, which
//! runs are fenced, and a file that its run gave up. Last the cleanup of a fenced run: the numbers it
//! never committed, what the sweep writes, whether a file is left, and the delete of its records.
use crate::common::{Fake, Step, counting};
use mds_kafka_broker_core::cluster::{Broker, LiveBrokers};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, NodeId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::garbage::{FencedRun, Garbage};
use mds_kafka_broker_storage::keys::{DeadFile, dead_file, dead_file_at};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::log::Logs;
use mds_kafka_broker_storage::registry::Registry;
use mds_kafka_broker_storage::values::{FenceValue, FileRecordValue, RunValue};
use prost::Message as _;
use std::time::Duration;
use tokio::time::sleep;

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

/// The run whose queue the tests below collect.
const RUN: RunId = RunId(7);

fn dead(run: RunId, seq: u64, due_ms: u64) -> DeadFile {
    let file = FileName { run, seq };
    DeadFile { file, due_ms }
}

/// Puts `dead` in the queue of its run, and its `w/` record.
fn queue(fake: &Fake, dead: DeadFile) {
    fake.put(&dead_file(dead), b"");
    fake.put(&written(dead.file), b"x");
}

fn written(file: FileName) -> Vec<u8> {
    format!("w/{}/{}", file.run.0, file.seq).into_bytes()
}

/// The record of `run`, which has reserved 200 numbers and is collected up to `collected`.
fn run_record(collected: u64) -> RunValue {
    RunValue {
        node_id: 3,
        host: "h".to_owned(),
        port: 9092,
        started_ms: 5,
        reserved: 200,
        collected,
        swept_ms: None,
    }
}

fn put_run(fake: &Fake, run: RunId, record: &RunValue) {
    fake.put(format!("r/{}", run.0).as_bytes(), &record.encode_to_vec());
}

/// The record of [`RUN`] as stored.
fn stored_run(fake: &Fake) -> RunValue {
    RunValue::decode(fake.value(b"r/7").unwrap().as_slice()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn the_due_files_of_a_run_come_first_due_first_49_at_a_time() {
    let fake = Fake::default();
    // Due in the order of their numbers, 1 to 60 at 101 to 160; and one of run 77, due long ago.
    for seq in 1..=60 {
        queue(&fake, dead(RUN, seq, 100 + seq));
    }
    queue(&fake, dead(RunId(77), 1, 1));
    let garbage = garbage(&fake);
    let due = async |now_ms| garbage.due(RUN, now_ms).await.unwrap();
    let up_to = |last: u64| (1..=last).map(|seq| dead(RUN, seq, 100 + seq));
    assert_eq!(due(100).await, [], "none is due yet");
    assert_eq!(due(110).await, up_to(10).collect::<Vec<_>>(), "110 is due");
    assert_eq!(due(999).await, up_to(49).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn collected_files_leave_the_queue_with_their_records_and_raise_collected_in_one_submit() {
    let fake = Fake::default();
    put_run(&fake, RUN, &run_record(3));
    let files: Vec<DeadFile> = (4..=52).map(|seq| dead(RUN, seq, 100)).collect();
    for &file in &files {
        queue(&fake, file);
    }
    let later = dead(RUN, 53, 101);
    queue(&fake, later);
    let garbage = garbage(&fake);
    garbage.collected(RUN, &files, None).await.unwrap();
    assert_eq!(fake.keys(b"gc/"), [dead_file(later)]);
    assert_eq!(fake.keys(b"w/"), [written(later.file)]);
    assert_eq!(stored_run(&fake), run_record(52), "and nothing else moved");
    let ops: Vec<usize> = fake.submits().iter().map(Vec::len).collect();
    assert_eq!(ops, [99], "one Submit");
    garbage.collected(RUN, &files, None).await.unwrap();
    assert_eq!(stored_run(&fake), run_record(52), "safe to repeat");
}

#[tokio::test(start_paused = true)]
async fn collected_never_falls_and_stays_below_a_file_in_doubt() {
    let fake = Fake::default();
    put_run(&fake, RUN, &run_record(9));
    let garbage = garbage(&fake);
    for (seq, in_doubt, expected) in [
        (8, None, 9),
        (12, Some(11), 10),
        (13, Some(11), 10),
        (14, Some(5), 10),
        (15, None, 15),
    ] {
        let file = dead(RUN, seq, 100);
        queue(&fake, file);
        garbage.collected(RUN, &[file], in_doubt).await.unwrap();
        let collected = stored_run(&fake).collected;
        assert_eq!(collected, expected, "{seq} below {in_doubt:?}");
        assert_eq!(fake.keys(b"gc/").len(), 0, "{seq} left the queue");
    }
}

#[tokio::test(start_paused = true)]
async fn collected_and_a_reservation_at_the_same_time_both_land() {
    let fake = Fake::default();
    put_run(&fake, RUN, &run_record(0));
    let file = dead(RUN, 4, 100);
    queue(&fake, file);
    // Both read the record of the run before either writes it.
    fake.slow_commits(Duration::from_millis(100));
    let registry = Registry::new(fake.kv(RETRY_FOR, counting()));
    let garbage = garbage(&fake);
    let files = [file];
    let (collected, reserved) = tokio::join!(
        garbage.collected(RUN, &files, None),
        registry.reserve(RUN, 64)
    );
    collected.unwrap();
    assert_eq!(reserved.unwrap(), 201..265);
    let both = RunValue {
        reserved: 264,
        ..run_record(4)
    };
    assert_eq!(stored_run(&fake), both);
    assert_eq!(fake.keys(b"gc/").len(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_files_of_a_run_that_was_cleaned_up_leave_the_queue_and_its_record_stays_gone() {
    let fake = Fake::default();
    let file = dead(RUN, 4, 100);
    queue(&fake, file);
    garbage(&fake).collected(RUN, &[file], None).await.unwrap();
    assert_eq!(fake.keys(b"").len(), 0, "nothing is left");
}

#[tokio::test(start_paused = true)]
async fn a_file_its_run_gave_up_is_queued_and_nothing_is_once_the_run_is_fenced() {
    let fake = Fake::default();
    let garbage = garbage(&fake);
    let (file, next) = (FileName { run: RUN, seq: 4 }, FileName { run: RUN, seq: 5 });
    let due_ms = fake.wall().now_ms() + 3_600_000;
    // The first answer is lost, and pulicat is away for longer than a Submit is sent again.
    fake.script([Step::Lose]);
    fake.cut_off_after_next_submit();
    let away = fake.clone();
    tokio::spawn(async move {
        sleep(Duration::from_mins(3)).await;
        away.cut_off(false);
    });
    let queued = garbage.discard(file, Duration::from_hours(1)).await;
    assert!(queued.unwrap());
    assert_eq!(fake.keys(b"gc/"), [dead_file(DeadFile { file, due_ms })]);
    fake.put(b"f/7", b"x");
    let queued = garbage.discard(next, Duration::from_hours(1)).await;
    assert!(!queued.unwrap(), "the sweep finds it");
    assert_eq!(fake.keys(b"gc/").len(), 1);
}

/// The live brokers of these runs.
fn live(runs: &[u64]) -> LiveBrokers {
    let broker = |(&run, node): (&u64, i32)| Broker {
        node_id: NodeId(node),
        run: RunId(run),
        host: "h".to_owned(),
        port: 9092,
        zone: None,
        heartbeat_ms: 0,
    };
    LiveBrokers::new(runs.iter().zip(0..).map(broker).collect())
}

#[tokio::test(start_paused = true)]
async fn the_fenced_runs_are_those_with_a_record_and_a_fence_that_are_not_live() {
    let fake = Fake::default();
    // Runs 1 to 120: every third is fenced. Run 200 is fenced and was cleaned up.
    let fence = |fenced_ms| FenceValue {
        fenced_ms,
        by_node: 3,
    };
    for run in 1..=120 {
        let record = RunValue {
            reserved: 64 * run,
            swept_ms: (run == 6).then_some(5),
            ..run_record(run)
        };
        put_run(&fake, RunId(run), &record);
        if run % 3 == 0 {
            let fence = fence(1_000 + run).encode_to_vec();
            fake.put(format!("f/{run}").as_bytes(), &fence);
        }
    }
    fake.put(b"f/200", &fence(9).encode_to_vec());
    // A broker may not know yet that run 9 is fenced.
    let found = garbage(&fake).fenced_runs(&live(&[1, 9])).await;
    let mut found = found.unwrap();
    found.sort_by_key(|fenced| fenced.run);
    let numbers = (1..=120).filter(|run| run % 3 == 0 && *run != 9);
    let expected = numbers.map(|run| FencedRun {
        run: RunId(run),
        fenced_ms: 1_000 + run,
        reserved: 64 * run,
        collected: run,
        swept: run == 6,
    });
    assert_eq!(found, expected.collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn the_uncommitted_numbers_of_a_run_are_those_without_a_record_of_it() {
    let fake = Fake::default();
    for (run, seq) in [(RUN, 1), (RUN, 42), (RUN, 100), (RUN, 101), (RunId(77), 2)] {
        fake.put(&written(FileName { run, seq }), b"x");
    }
    let found = garbage(&fake).uncommitted(RUN, 1..101).await.unwrap();
    let expected = (1..=100).filter(|seq| ![1, 42, 100].contains(seq));
    assert_eq!(found, expected.collect::<Vec<_>>());
    assert_eq!(fake.transact_reads().len(), 1, "at one log position");
}

#[tokio::test(start_paused = true)]
async fn the_end_of_a_sweep_is_written_once_and_beside_what_another_broker_writes() {
    let fake = Fake::default();
    put_run(&fake, RUN, &run_record(3));
    // Both read the record of the run before either writes it.
    fake.slow_commits(Duration::from_millis(100));
    let (one, other) = (garbage(&fake), garbage(&fake));
    let (swept, raised) = tokio::join!(one.swept(RUN), other.raise_collected(RUN, 90));
    swept.unwrap();
    raised.unwrap();
    let both = RunValue {
        swept_ms: Some(1_000),
        ..run_record(90)
    };
    assert_eq!(stored_run(&fake), both);
    one.swept(RUN).await.unwrap();
    one.raise_collected(RUN, 60).await.unwrap();
    assert_eq!(stored_run(&fake), both, "it was swept then, and up to 90");
}

#[tokio::test(start_paused = true)]
async fn nothing_is_written_of_a_sweep_once_the_run_was_cleaned_up() {
    let fake = Fake::default();
    let garbage = garbage(&fake);
    garbage.swept(RUN).await.unwrap();
    garbage.raise_collected(RUN, 9).await.unwrap();
    assert_eq!(fake.keys(b"").len(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_run_is_collected_once_it_has_neither_a_file_record_nor_a_file_in_its_queue() {
    let fake = Fake::default();
    let (file, other) = (dead(RUN, 4, 100), dead(RunId(77), 4, 100));
    queue(&fake, other);
    let garbage = garbage(&fake);
    let is_collected = async || garbage.is_collected(RUN).await.unwrap();
    assert!(is_collected().await, "the files of run 77 do not count");
    for key in [written(file.file), dead_file(file)] {
        fake.put(&key, b"");
        assert!(!is_collected().await);
        fake.delete(&key);
    }
    assert!(is_collected().await);
}

#[tokio::test(start_paused = true)]
async fn a_run_is_forgotten_in_one_submit_and_its_fence_stays() {
    let fake = Fake::default();
    for run in [7, 77] {
        put_run(&fake, RunId(run), &run_record(0));
        for kind in ["f", "pt"] {
            fake.put(format!("{kind}/{run}").as_bytes(), b"x");
        }
    }
    let garbage = garbage(&fake);
    garbage.forget_run(RUN).await.unwrap();
    let left = [&b"f/7"[..], b"f/77", b"pt/77", b"r/77"];
    assert_eq!(fake.keys(b""), left);
    assert_eq!(fake.submits().len(), 1);
    garbage.forget_run(RUN).await.unwrap();
    assert_eq!(fake.keys(b""), left, "safe to repeat");
}

#[tokio::test(start_paused = true)]
async fn a_page_with_two_entries_of_one_file_leaves_the_queue_in_one_submit() {
    let fake = Fake::default();
    put_run(&fake, RUN, &run_record(3));
    let twice = [dead(RUN, 4, 100), dead(RUN, 5, 100), dead(RUN, 4, 101)];
    for file in twice {
        queue(&fake, file);
    }
    garbage(&fake).collected(RUN, &twice, None).await.unwrap();
    assert_eq!(fake.keys(b"gc/"), Vec::<Vec<u8>>::new());
    assert_eq!(fake.keys(b"w/"), Vec::<Vec<u8>>::new());
    assert_eq!(stored_run(&fake), run_record(5));
    assert_eq!(fake.submits().len(), 1);
}
