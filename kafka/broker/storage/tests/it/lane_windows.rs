//! A lane-window in the tables once its window has closed: the closeout and the seal are planned
//! on its record, the rows of its partitions are swapped, and the record is merged and sealed.
use crate::common::{Fake, Fault};
use crate::compaction::{
    DUE_MS, LEASE_MS, ORDERS, SPLIT, compaction, done, fake, files as level0_files, lane,
    lane_file, lane_file_value, only_submit, plan_of, put_at, put_new, set, stored, version,
};
use mds_kafka_broker_core::ids::{IngestSeq, NodeId, TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::{JobId, Window};
use mds_kafka_broker_storage::compaction::{
    Compaction, Job, LaneWindow, LastJob, Output, Swap, Work,
};
use mds_kafka_broker_storage::kv::{Cond, StoreError, check, delete};
use mds_kafka_broker_storage::values::{
    EntryValue, JobKind, JobState, JobValue, LaneFileValue, LaneWindowState, LaneWindowValue,
    RowLevel, encode_counter,
};
use prost::Message as _;
use pulicat_proto::v1::abort_reason::Reason;
use pulicat_proto::v1::{Op, VersionMismatch};
use std::time::Duration;
use tokio::time::sleep;

const WINDOW: Window = Window(5907);

/// The slow lane-window of `audit`, and the fast one of `orders`.
const BS2: &str = "lw/bs2/5907";
const BF9: &str = "lw/bf9/5907";

/// `audit`-0.
const AUDIT: TopicPartition = TopicPartition {
    topic: TopicNum(21),
    partition: 0,
};

/// One lane file of 40 KiB from each of the jobs `jobs`.
fn files(jobs: std::ops::Range<u64>) -> Vec<LaneFileValue> {
    jobs.map(|job| lane_file_value(job, 40_960)).collect()
}

fn record(state: LaneWindowState, job: Option<u64>, files: Vec<LaneFileValue>) -> LaneWindowValue {
    LaneWindowValue {
        state: state.into(),
        job,
        files,
        ..LaneWindowValue::default()
    }
}

/// A fake as [`fake`] makes it, with `value` as the record at `key`.
fn fake_with(last: u64, key: &str, value: &LaneWindowValue) -> Fake {
    let fake = fake(last);
    fake.put(key.as_bytes(), &value.encode_to_vec());
    fake
}

/// The record of the lane-window of `name` in [`WINDOW`], as read.
async fn read(compaction: &Compaction, name: &str) -> LaneWindow {
    let wanted = [(lane(name), WINDOW)];
    only(&compaction.lane_windows(&wanted).await.unwrap())
}

#[track_caller]
fn only(found: &[LaneWindow]) -> LaneWindow {
    let [record] = found else {
        panic!("expected one record, read {found:?}");
    };
    record.clone()
}

/// Plans `work`, a closeout or a seal, on the lane-window of `name` for node 3.
async fn plan_on(compaction: &Compaction, work: Work, name: &str) -> Option<Job> {
    let last = compaction.jobs().await.unwrap().last;
    let held = read(compaction, name).await;
    let seal = matches!(work, Work::Seal { .. });
    let planned = compaction.plan_on(last, &held, seal, NodeId(3), LEASE_MS);
    planned.await.unwrap()
}

fn closeout() -> Work {
    Work::Closeout {
        lane: lane("bs2"),
        window: WINDOW,
    }
}

fn seal() -> Work {
    Work::Seal {
        lane: lane("bf9"),
        window: WINDOW,
    }
}

/// The record of a job on a lane-window of [`WINDOW`], held by node 3 and just planned.
fn planned(kind: JobKind, lane: &str) -> JobValue {
    JobValue {
        kind: kind.into(),
        lane: lane.to_owned(),
        window: WINDOW.0,
        node_id: 3,
        lease_ms: LEASE_MS,
        ..JobValue::default()
    }
}

fn key(at: TopicPartition, end: u64) -> String {
    format!("d/{}/{}/l/{end:020}", at.topic.0, at.partition)
}

/// The entry of the 10 records before `end` in a lane file of a split.
fn split_entry(end: u64) -> EntryValue {
    EntryValue {
        object: format!("ln/bs2/5907/{end}/0"),
        len: 40_960,
        records: 10,
        max_timestamp_ms: 7,
        base: Some(end - 10),
        ..EntryValue::default()
    }
}

/// Puts `count` entries of `at`, of 10 records each from offset 1000 on, and returns their ends.
fn rows(fake: &Fake, at: TopicPartition, count: u64) -> Vec<u64> {
    let ends: Vec<u64> = (1..=count).map(|n| 1000 + 10 * n).collect();
    for &end in &ends {
        fake.put(key(at, end).as_bytes(), &split_entry(end).encode_to_vec());
    }
    ends
}

/// The one entry of a closeout's file for the rows that end at `ends`.
fn merged_entry(ends: &[u64]) -> EntryValue {
    let count = ends.len() as u64;
    EntryValue {
        object: "ln/bs2/5907/820/0".to_owned(),
        len: 40_960 * count,
        records: 10 * u32::try_from(count).unwrap(),
        max_timestamp_ms: 7,
        base: Some(ends[0] - 10),
        ..EntryValue::default()
    }
}

/// The window record of a seal's index object for the rows that end at `ends`.
fn window_record(ends: &[u64]) -> EntryValue {
    EntryValue {
        object: "ix/bf9/5907/830".to_owned(),
        start: 0,
        len: 2_967,
        max_timestamp_ms: 7,
        base: Some(ends[0] - 10),
        level: RowLevel::Window.into(),
        period: WINDOW.0,
        bytes: 40_960 * ends.len() as u64,
        ..EntryValue::default()
    }
}

fn swap_of(at: TopicPartition, ends: &[u64], new: EntryValue) -> Swap {
    Swap {
        at,
        ends: ends.to_vec(),
        new,
    }
}

/// The deletes of the rows of `at` that end at `ends`, the newest first, each over its version.
fn deletes(fake: &Fake, at: TopicPartition, ends: &[u64]) -> Vec<Op> {
    let newest_first = ends.iter().rev();
    newest_first
        .map(|&end| {
            let key = key(at, end);
            let cond = Cond::Version(version(fake, &key));
            delete(key.into(), cond)
        })
        .collect()
}

/// The ends of the rows of `at` that are left.
fn left(fake: &Fake, at: TopicPartition) -> Vec<u64> {
    let prefix = format!("d/{}/{}/l/", at.topic.0, at.partition);
    let keys = fake.keys(prefix.as_bytes());
    let end = |key: &Vec<u8>| {
        String::from_utf8_lossy(&key[prefix.len()..])
            .parse()
            .unwrap()
    };
    keys.iter().map(end).collect()
}

/// A fake with the topics 17 and 21, and a closeout of `bs2` planned as job 820.
async fn with_closeout() -> (Fake, Compaction, Job) {
    let open = record(LaneWindowState::Open, None, files(700..775));
    let fake = fake_with(819, BS2, &open);
    fake.put(b"t/17", b"orders");
    fake.put(b"t/21", b"audit");
    let compaction = compaction(&fake);
    let job = plan_on(&compaction, closeout(), "bs2").await.unwrap();
    (fake, compaction, job)
}

#[tokio::test(start_paused = true)]
async fn a_finish_opens_a_lane_window_with_a_key_among_the_unsealed_in_window_order() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let job = plan_of(&compaction, SPLIT, &[]).await;
    let job = done(&compaction, &job.unwrap()).await;
    let lane_files = [
        (lane("bf9"), Window(5908), lane_file(812, 7)),
        (lane("bs2"), Window(5907), lane_file(812, 40_960)),
        (lane("bf9"), Window(5907), lane_file(812, 9)),
    ];
    let finished = compaction.finish_split(&job, &[], DUE_MS, &lane_files, Window(5908));
    assert!(finished.await.unwrap());
    let keys = [
        &b"lo/00000000000000005907/bf9"[..],
        b"lo/00000000000000005907/bs2",
        b"lo/00000000000000005908/bf9",
    ];
    assert_eq!(fake.keys(b"lo/"), keys);
    assert_eq!(fake.value(keys[0]), Some(Vec::new()));
    let unsealed = compaction.unsealed().await.unwrap();
    let expected = [
        (lane("bf9"), Window(5907)),
        (lane("bs2"), Window(5907)),
        (lane("bf9"), Window(5908)),
    ];
    assert_eq!(unsealed, expected);

    // More lane-windows than one read holds, most of them without a record.
    let mut wanted: Vec<_> = (0..100).map(|n| (lane("bf9"), Window(n))).collect();
    wanted.extend([(lane("bs2"), WINDOW), (lane("bf9"), WINDOW)]);
    let reads = fake.transact_reads().len();
    let found = compaction.lane_windows(&wanted).await.unwrap();
    assert_eq!(fake.transact_reads().len(), reads + 2);
    let slow = LaneWindow {
        lane: lane("bs2"),
        window: WINDOW,
        version: version(&fake, BS2),
        state: LaneWindowState::Open,
        job: None,
        files: vec![lane_file(812, 40_960)],
        index: None,
        index_bytes: 0,
        index_partitions: 0,
        freed: 0,
    };
    let fast = LaneWindow {
        lane: lane("bf9"),
        files: vec![lane_file(812, 9)],
        ..slow.clone()
    };
    assert_eq!(found, [slow, fast]);
}

#[tokio::test(start_paused = true)]
async fn a_finish_refuses_a_lane_file_of_a_window_that_has_closed() {
    let fake = fake(811);
    fake.put(b"pl/w", &encode_counter(5908));
    let compaction = compaction(&fake);
    let job = plan_of(&compaction, SPLIT, &[]).await;
    let job = done(&compaction, &job.unwrap()).await;
    let before = fake.submits().len();
    let lane_files = [
        (lane("bf9"), Window(5908), lane_file(812, 7)),
        (lane("bf9"), Window(5907), lane_file(812, 9)),
    ];
    let all = level0_files();
    let finished = compaction.finish_split(&job, &all, DUE_MS, &lane_files, Window(5908));
    let Err(StoreError::Corrupt { key, .. }) = finished.await else {
        panic!("expected the file of window 5907 to be refused");
    };
    assert_eq!(key, BF9);
    assert_eq!(fake.submits().len(), before, "before any Submit");
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(8700));

    // The window of the watermark itself has not closed.
    let finished = compaction.finish_split(&job, &all, DUE_MS, &lane_files[..1], Window(5908));
    assert!(finished.await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn a_finish_refuses_a_lane_file_whose_lane_window_is_not_open_or_is_named_by_a_job() {
    let closed = [
        record(LaneWindowState::Open, Some(820), files(700..701)),
        record(LaneWindowState::Merged, None, files(700..701)),
        record(LaneWindowState::Sealing, Some(830), files(700..701)),
        record(LaneWindowState::Sealed, None, Vec::new()),
    ];
    for value in closed {
        let fake = fake_with(811, BS2, &value);
        let compaction = compaction(&fake);
        let job = plan_of(&compaction, SPLIT, &[]).await;
        let job = done(&compaction, &job.unwrap()).await;
        let before = fake.submits().len();
        // The lane-window of the first file could take it.
        let lane_files = [
            (lane("bf9"), WINDOW, lane_file(812, 9)),
            (lane("bs2"), WINDOW, lane_file(812, 40_960)),
        ];
        let all = level0_files();
        let finished = compaction.finish_split(&job, &all, DUE_MS, &lane_files, WINDOW);
        let Err(StoreError::Corrupt { key, .. }) = finished.await else {
            panic!("expected a refusal for {value:?}");
        };
        assert_eq!(key, BS2);
        assert_eq!(fake.submits().len(), before, "before any Submit");
        assert_eq!(stored::<LaneWindowValue>(&fake, BS2), value);
        assert_eq!(fake.keys(b"gc/"), Vec::<Vec<u8>>::new());
    }
}

#[tokio::test(start_paused = true)]
async fn the_plan_of_a_closeout_names_its_job_in_the_lane_window() {
    let open = record(LaneWindowState::Open, None, files(700..775));
    let fake = fake_with(819, BS2, &open);
    let compaction = compaction(&fake);
    let (jobs_at, wm_at) = (version(&fake, "jobs"), version(&fake, "pl/wm"));
    let lw_at = version(&fake, BS2);
    let job = plan_on(&compaction, closeout(), "bs2").await.unwrap();

    let named = LaneWindowValue {
        job: Some(820),
        ..open
    };
    let created = planned(JobKind::Closeout, "bs2").encode_to_vec();
    let expected = [
        put_at("jobs", encode_counter(820), jobs_at),
        check("pl/wm".into(), Cond::Version(wm_at)),
        put_new("jb/820", created),
        put_at(BS2, named.encode_to_vec(), lw_at),
    ];
    assert_eq!(only_submit(&fake, 0), expected);
    assert_eq!((job.id, job.work), (JobId(820), closeout()));
    assert_eq!(job.state, JobState::Reserved);
    assert_eq!(compaction.jobs().await.unwrap().jobs, [job]);
    assert_eq!(read(&compaction, "bs2").await.job, Some(JobId(820)));
}

#[tokio::test(start_paused = true)]
async fn the_plan_of_a_seal_marks_its_lane_window_sealing() {
    for state in [LaneWindowState::Open, LaneWindowState::Merged] {
        let open = record(state, None, files(700..775));
        let fake = fake_with(829, BF9, &open);
        let compaction = compaction(&fake);
        let (jobs_at, wm_at) = (version(&fake, "jobs"), version(&fake, "pl/wm"));
        let lw_at = version(&fake, BF9);
        let job = plan_on(&compaction, seal(), "bf9").await.unwrap();

        let sealing = LaneWindowValue {
            state: LaneWindowState::Sealing.into(),
            job: Some(830),
            ..open
        };
        let created = planned(JobKind::Seal, "bf9").encode_to_vec();
        let expected = [
            put_at("jobs", encode_counter(830), jobs_at),
            check("pl/wm".into(), Cond::Version(wm_at)),
            put_new("jb/830", created),
            put_at(BF9, sealing.encode_to_vec(), lw_at),
        ];
        assert_eq!(only_submit(&fake, 0), expected);
        assert_eq!((job.id, job.work), (JobId(830), seal()));
        assert_eq!(compaction.jobs().await.unwrap().jobs, [job]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_split_a_closeout_and_a_seal_planned_one_after_the_other_do_not_abort_each_other() {
    let fake = fake_with(
        811,
        BS2,
        &record(LaneWindowState::Open, None, files(700..775)),
    );
    let open = record(LaneWindowState::Open, None, files(700..775));
    fake.put(BF9.as_bytes(), &open.encode_to_vec());
    let compaction = compaction(&fake);
    let (slow, fast) = (
        read(&compaction, "bs2").await,
        read(&compaction, "bf9").await,
    );
    let mut last = compaction.jobs().await.unwrap().last;
    let first = compaction.plan(last, SPLIT, NodeId(3), LEASE_MS, &[]).await;
    let first = first.unwrap().unwrap();
    (last.id, last.version) = (first.id.0, Some(first.version));
    let second = compaction.plan_on(last, &slow, false, NodeId(3), LEASE_MS);
    let second = second.await.unwrap().unwrap();
    (last.id, last.version) = (second.id.0, Some(second.version));
    let third = compaction.plan_on(last, &fast, true, NodeId(5), LEASE_MS);
    let third = third.await.unwrap().unwrap();
    let ids = [first.id, second.id, third.id];
    assert_eq!(ids, [JobId(812), JobId(813), JobId(814)]);
    assert_eq!(
        compaction.jobs().await.unwrap().jobs,
        [first, second, third]
    );

    // One more from what was read before them creates nothing.
    let stale = compaction.plan_on(last, &slow, false, NodeId(3), LEASE_MS);
    assert_eq!(stale.await.unwrap(), None);
    let fresh = compaction.jobs().await.unwrap().last;
    let stale = compaction.plan_on(fresh, &slow, false, NodeId(3), LEASE_MS);
    assert_eq!(stale.await.unwrap(), None, "the record changed");
    assert_eq!(fake.keys(b"jb/").len(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_swap_puts_the_new_row_over_the_last_and_deletes_the_others_newest_first() {
    let (fake, compaction, job) = with_closeout().await;
    let ends = rows(&fake, AUDIT, 75);
    let new = merged_entry(&ends);
    let job_at = version(&fake, "jb/820");
    let mut expected = vec![
        check("jb/820".into(), Cond::Version(job_at)),
        check("t/21".into(), Cond::Exists),
        put_at(
            &key(AUDIT, 1750),
            new.encode_to_vec(),
            version(&fake, &key(AUDIT, 1750)),
        ),
    ];
    expected.extend(deletes(&fake, AUDIT, &ends[..74]));
    let before = fake.submits().len();
    let swaps = [swap_of(AUDIT, &ends, new.clone())];
    assert_eq!(compaction.swap(&job, &swaps).await.unwrap(), Some(1));
    assert_eq!(only_submit(&fake, before), expected);
    assert_eq!(left(&fake, AUDIT), [1750]);
    assert_eq!(stored::<EntryValue>(&fake, &key(AUDIT, 1750)), new);
    // Sent again, as after a lost answer: nothing is left to do, and nothing is written.
    assert_eq!(compaction.swap(&job, &swaps).await.unwrap(), Some(1));
    assert_eq!(fake.submits().len(), before + 1);
}

#[tokio::test(start_paused = true)]
async fn the_swaps_of_several_partitions_share_a_submit_and_check_each_topic_once() {
    let (fake, compaction, job) = with_closeout().await;
    let other = TopicPartition {
        partition: 4,
        ..ORDERS
    };
    let (audit, orders, more) = (
        rows(&fake, AUDIT, 3),
        rows(&fake, ORDERS, 2),
        rows(&fake, other, 1),
    );
    let swaps = [
        swap_of(ORDERS, &orders, window_record(&orders)),
        swap_of(AUDIT, &audit, window_record(&audit)),
        swap_of(other, &more, window_record(&more)),
    ];
    let over = |at, end, new: &EntryValue| {
        let key = key(at, end);
        put_at(&key, new.encode_to_vec(), version(&fake, &key))
    };
    let mut expected = vec![
        check("jb/820".into(), Cond::Version(version(&fake, "jb/820"))),
        check("t/17".into(), Cond::Exists),
        check("t/21".into(), Cond::Exists),
        over(ORDERS, 1020, &swaps[0].new),
    ];
    expected.extend(deletes(&fake, ORDERS, &orders[..1]));
    expected.push(over(AUDIT, 1030, &swaps[1].new));
    expected.extend(deletes(&fake, AUDIT, &audit[..2]));
    expected.push(over(other, 1010, &swaps[2].new));
    let before = fake.submits().len();
    assert_eq!(compaction.swap(&job, &swaps).await.unwrap(), Some(3));
    assert_eq!(only_submit(&fake, before), expected);
    let record: EntryValue = stored(&fake, &key(ORDERS, 1020));
    assert_eq!(record.level, i32::from(RowLevel::Window));
    assert_eq!((record.base, record.records), (Some(1000), 0));
}

#[tokio::test(start_paused = true)]
async fn a_swap_of_more_rows_than_a_submit_holds_goes_on_where_it_stopped() {
    let (fake, compaction, job) = with_closeout().await;
    let ends = rows(&fake, AUDIT, 150);
    let small = rows(&fake, ORDERS, 2);
    let swaps = [
        swap_of(AUDIT, &ends, merged_entry(&ends)),
        swap_of(ORDERS, &small, merged_entry(&small)),
    ];
    let before = fake.submits().len();
    // The two checks, the new row and the 97 newest of the others.
    let oldest_left = deletes(&fake, AUDIT, &ends[..52]);
    assert_eq!(compaction.swap(&job, &swaps).await.unwrap(), Some(0));
    assert_eq!(only_submit(&fake, before).len(), 100);
    let mut kept = ends[..52].to_vec();
    kept.push(2500);
    assert_eq!(left(&fake, AUDIT), kept);
    assert_eq!(left(&fake, ORDERS), small);

    // The rest of the first, with no put of the row that is there. Its rows are more than one
    // read holds, so the next swap waits for a Submit of its own.
    let mut expected = vec![
        check("jb/820".into(), Cond::Version(job.version)),
        check("t/21".into(), Cond::Exists),
    ];
    expected.extend(oldest_left);
    assert_eq!(compaction.swap(&job, &swaps).await.unwrap(), Some(1));
    assert_eq!(only_submit(&fake, before + 1), expected);
    assert_eq!(left(&fake, AUDIT), [2500]);
    assert_eq!(left(&fake, ORDERS), small);
    let rest = &swaps[1..];
    assert_eq!(compaction.swap(&job, rest).await.unwrap(), Some(1));
    assert_eq!(only_submit(&fake, before + 2).len(), 4);
    assert_eq!(left(&fake, ORDERS), [1020]);
}

#[tokio::test(start_paused = true)]
async fn a_row_that_is_gone_is_left_out_and_a_swap_whose_last_row_is_gone_is_passed_over() {
    let (fake, compaction, job) = with_closeout().await;
    let (audit, orders) = (rows(&fake, AUDIT, 4), rows(&fake, ORDERS, 3));
    fake.delete(key(AUDIT, 1020).as_bytes());
    fake.delete(key(ORDERS, 1030).as_bytes());
    let swaps = [
        swap_of(ORDERS, &orders, merged_entry(&orders)),
        swap_of(AUDIT, &audit, merged_entry(&audit)),
    ];
    let last = key(AUDIT, 1040);
    let mut expected = vec![
        check("jb/820".into(), Cond::Version(job.version)),
        check("t/21".into(), Cond::Exists),
        put_at(&last, swaps[1].new.encode_to_vec(), version(&fake, &last)),
    ];
    expected.extend(deletes(&fake, AUDIT, &[1010, 1030]));
    let before = fake.submits().len();
    assert_eq!(compaction.swap(&job, &swaps).await.unwrap(), Some(2));
    assert_eq!(only_submit(&fake, before), expected);
    assert_eq!(left(&fake, AUDIT), [1040]);
    // The rows of the swap that was passed over stay as they are: nothing is put if absent.
    assert_eq!(left(&fake, ORDERS), [1010, 1020]);
    let kept: EntryValue = stored(&fake, &key(ORDERS, 1020));
    assert_eq!(kept, split_entry(1020));
}

#[tokio::test(start_paused = true)]
async fn a_swap_that_aborts_at_a_row_reads_its_rows_again() {
    let (fake, compaction, job) = with_closeout().await;
    let ends = rows(&fake, AUDIT, 3);
    let swaps = [swap_of(AUDIT, &ends, merged_entry(&ends))];
    let before = fake.submits().len();
    let reads = fake.transact_reads().len();
    // As when a row changed between the read and the Submit.
    let moved = Reason::VersionMismatch(VersionMismatch { actual: None });
    fake.abort_next(3, moved);
    assert_eq!(compaction.swap(&job, &swaps).await.unwrap(), Some(1));
    assert_eq!(fake.submits().len(), before + 2);
    assert_eq!(fake.transact_reads().len(), reads + 2);
    assert_eq!(left(&fake, AUDIT), [1030]);
}

#[tokio::test(start_paused = true)]
async fn the_rows_of_a_topic_that_is_gone_are_dropped_from_a_swap() {
    let (fake, compaction, job) = with_closeout().await;
    let (audit, orders) = (rows(&fake, AUDIT, 2), rows(&fake, ORDERS, 2));
    fake.delete(b"t/17");
    let swaps = [
        swap_of(ORDERS, &orders, merged_entry(&orders)),
        swap_of(AUDIT, &audit, merged_entry(&audit)),
    ];
    let before = fake.submits().len();
    assert_eq!(compaction.swap(&job, &swaps).await.unwrap(), Some(2));
    let submits = fake.submits().split_off(before);
    let sizes: Vec<_> = submits.iter().map(Vec::len).collect();
    // Refused at the check of `orders`, then sent without its rows.
    assert_eq!(sizes, [7, 4]);
    assert_eq!(submits[1][1], check("t/21".into(), Cond::Exists));
    assert_eq!(left(&fake, ORDERS), orders);
    assert_eq!(left(&fake, AUDIT), [1020]);
}

#[tokio::test(start_paused = true)]
async fn the_swap_of_a_holder_whose_job_was_taken_over_writes_nothing() {
    let (fake, compaction, job) = with_closeout().await;
    let ends = rows(&fake, AUDIT, 3);
    let swaps = [swap_of(AUDIT, &ends, merged_entry(&ends))];
    let written = compaction.written(&job).await.unwrap().unwrap();
    let taken = compaction
        .take_over(&written, NodeId(5), LEASE_MS + 1)
        .await;
    let taken = taken.unwrap().unwrap();
    assert_eq!((taken.lease.node, taken.lease.epoch), (NodeId(5), 1));

    assert_eq!(compaction.swap(&written, &swaps).await.unwrap(), None);
    assert_eq!(left(&fake, AUDIT), ends);
    assert_eq!(compaction.swap(&taken, &swaps).await.unwrap(), Some(1));
    assert_eq!(left(&fake, AUDIT), [1030]);
}

#[tokio::test(start_paused = true)]
async fn a_done_closeout_is_finished_with_its_inputs_queued_and_its_output_listed() {
    let (fake, compaction, job) = with_closeout().await;
    let output = Output {
        name: "ln/bs2/5907/820/0".to_owned(),
        upload_id: Some("upload-1".to_owned()),
        bytes: 3_072_000,
    };
    let job = compaction.reserve(&job, vec![output]).await.unwrap();
    let written = compaction.written(&job.unwrap()).await.unwrap().unwrap();
    assert!(
        !compaction.finish_closeout(&written, DUE_MS).await.unwrap(),
        "not done"
    );
    let job = compaction.done(&written).await.unwrap().unwrap();
    let (job_at, lw_at) = (version(&fake, "jb/820"), version(&fake, BS2));
    let before = fake.submits().len();
    assert!(compaction.finish_closeout(&job, DUE_MS).await.unwrap());

    let queued = |input| {
        set(
            &format!("gc/{DUE_MS:020}/ln/bs2/5907/{input}/0"),
            Vec::new(),
        )
    };
    let merged = LaneWindowValue {
        state: LaneWindowState::Merged.into(),
        files: vec![lane_file_value(820, 3_072_000)],
        ..LaneWindowValue::default()
    };
    let mut expected: Vec<Op> = (700..775).map(queued).collect();
    expected.extend([
        put_at(BS2, merged.encode_to_vec(), lw_at),
        delete("jb/820".into(), Cond::Version(job_at)),
    ]);
    assert_eq!(only_submit(&fake, before), expected);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
    assert_eq!(fake.keys(b"gc/").len(), 75);
    assert!(!compaction.finish_closeout(&job, DUE_MS).await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn a_closeout_of_200_inputs_is_finished_in_three_submits_that_can_be_sent_again() {
    let open = record(LaneWindowState::Open, None, files(500..700));
    let fake = fake_with(819, BS2, &open);
    let compaction = compaction(&fake);
    let job = plan_on(&compaction, closeout(), "bs2").await.unwrap();
    let job = done(&compaction, &job).await;
    // The last Submit, which writes the record, never arrives.
    fake.lose_writes_of(Some(BS2.as_bytes()));
    assert!(compaction.finish_closeout(&job, DUE_MS).await.is_err());
    fake.lose_writes_of(None);
    assert_eq!(fake.keys(b"gc/").len(), 198);
    assert_eq!(read(&compaction, "bs2").await.files.len(), 200);

    let before = fake.submits().len();
    assert!(compaction.finish_closeout(&job, DUE_MS + 1).await.unwrap());
    let submits = fake.submits().split_off(before);
    let sizes: Vec<_> = submits.iter().map(Vec::len).collect();
    assert_eq!(sizes, [100, 100, 4]);
    let held = check("jb/820".into(), Cond::Version(job.version));
    assert_eq!((&submits[0][0], &submits[1][0]), (&held, &held));
    assert_eq!(
        submits[2].last(),
        Some(&delete("jb/820".into(), Cond::Version(job.version)))
    );
    // A name that was queued twice is accepted.
    assert_eq!(fake.keys(b"gc/").len(), 398);
    let merged = read(&compaction, "bs2").await;
    assert_eq!((merged.state, merged.job), (LaneWindowState::Merged, None));
    assert_eq!(merged.files, [lane_file(820, 0)]);
}

/// A fake with the topic 17, and a seal of `bf9` planned as job 830.
async fn with_seal() -> (Fake, Compaction, Job) {
    let open = record(LaneWindowState::Open, None, files(700..775));
    let fake = fake_with(829, BF9, &open);
    fake.put(b"lo/00000000000000005907/bf9", b"");
    fake.put(b"t/17", b"orders");
    let compaction = compaction(&fake);
    let job = plan_on(&compaction, seal(), "bf9").await.unwrap();
    (fake, compaction, job)
}

fn index() -> Output {
    Output {
        name: "ix/bf9/5907/830".to_owned(),
        upload_id: None,
        bytes: 54_321,
    }
}

#[tokio::test(start_paused = true)]
async fn the_end_of_a_seal_marks_its_lane_window_sealed_and_takes_it_off_the_unsealed() {
    let (fake, compaction, job) = with_seal().await;
    let job = compaction.reserve(&job, vec![index()]).await.unwrap();
    let job = compaction.written(&job.unwrap()).await.unwrap().unwrap();
    let (job_at, lw_at) = (version(&fake, "jb/830"), version(&fake, BF9));
    let before = fake.submits().len();
    assert!(compaction.sealed(&job, 0).await.unwrap());

    let sealed = LaneWindowValue {
        state: LaneWindowState::Sealed.into(),
        index: Some("ix/bf9/5907/830".to_owned()),
        index_bytes: 54_321,
        ..LaneWindowValue::default()
    };
    let expected = [
        put_at(BF9, sealed.encode_to_vec(), lw_at),
        delete("lo/00000000000000005907/bf9".into(), Cond::Unconditional),
        delete("jb/830".into(), Cond::Version(job_at)),
    ];
    assert_eq!(only_submit(&fake, before), expected);
    assert_eq!(compaction.unsealed().await.unwrap(), []);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
    let read = read(&compaction, "bf9").await;
    assert_eq!(read.index.as_deref(), Some("ix/bf9/5907/830"));
    assert_eq!((read.index_bytes, read.files.len()), (54_321, 0));
    assert!(
        !compaction.sealed(&job, 0).await.unwrap(),
        "the job is gone"
    );
}

#[tokio::test(start_paused = true)]
async fn a_seal_replaced_before_it_is_written_gives_its_lane_window_to_the_new_job() {
    let (fake, compaction, job) = with_seal().await;
    let old = compaction.reserve(&job, vec![index()]).await.unwrap();
    let old = old.unwrap();
    let mut abandoned: JobValue = stored(&fake, "jb/830");
    abandoned.state = JobState::Abandoned.into();
    let (counter_at, job_at) = (version(&fake, "jobs"), version(&fake, "jb/830"));
    let lw_at = version(&fake, BF9);
    let before = fake.submits().len();
    let new = compaction.replace(&old, NodeId(5), LEASE_MS + 1);
    let new = new.await.unwrap().unwrap();

    let value = JobValue {
        node_id: 5,
        lease_ms: LEASE_MS + 1,
        ..planned(JobKind::Seal, "bf9")
    };
    let sealing = LaneWindowValue {
        state: LaneWindowState::Sealing.into(),
        job: Some(831),
        files: files(700..775),
        ..LaneWindowValue::default()
    };
    let expected = [
        put_at("jobs", encode_counter(831), counter_at),
        put_at("jb/830", abandoned.encode_to_vec(), job_at),
        put_new("jb/831", value.encode_to_vec()),
        put_at(BF9, sealing.encode_to_vec(), lw_at),
    ];
    assert_eq!(only_submit(&fake, before), expected);
    assert_eq!(
        (new.id, new.work, new.outputs),
        (JobId(831), seal(), vec![])
    );
    // The first holder's writes are refused, and it cannot end the seal.
    assert_eq!(compaction.written(&old).await.unwrap(), None);
    assert!(!compaction.sealed(&old, 0).await.unwrap());

    // The old name is queued when the abandoned job is cleared.
    let left = compaction.jobs().await.unwrap().jobs.remove(0);
    assert_eq!((left.id, left.state), (JobId(830), JobState::Abandoned));
    assert!(compaction.clear(&left, DUE_MS).await.unwrap());
    let queued = format!("gc/{DUE_MS:020}/ix/bf9/5907/830").into_bytes();
    assert_eq!(fake.keys(b"gc/"), [queued]);
    assert_eq!(fake.keys(b"jb/"), [b"jb/831"]);
}

#[tokio::test(start_paused = true)]
async fn a_closeout_replaced_before_it_is_written_gives_its_lane_window_to_the_new_job() {
    let (fake, compaction, job) = with_closeout().await;
    let new = compaction.replace(&job, NodeId(5), LEASE_MS + 1);
    let new = new.await.unwrap().unwrap();
    assert_eq!((new.id, new.work), (JobId(821), closeout()));
    let named = read(&compaction, "bs2").await;
    assert_eq!(
        (named.state, named.job),
        (LaneWindowState::Open, Some(new.id))
    );
    assert_eq!(named.files.len(), 75);
    assert_eq!(only_submit(&fake, 1).len(), 4);
}

#[tokio::test(start_paused = true)]
async fn the_window_of_a_quiet_cluster_is_raised_if_the_watermark_is_as_read() {
    let fake = fake(811);
    fake.put(b"pl/w", &encode_counter(5907));
    let compaction = compaction(&fake);
    let read = compaction.jobs().await.unwrap();
    let (watermark_at, window_at) = (version(&fake, "pl/wm"), version(&fake, "pl/w"));
    let jobs_at = version(&fake, "jobs");
    let raised = compaction.raise_window(&read, Window(5909)).await.unwrap();
    // The watermark is written again as it is, so that its version moves.
    let expected = [
        put_at("pl/wm", encode_counter(8700), watermark_at),
        check("jobs".into(), Cond::Version(jobs_at)),
        put_at("pl/w", encode_counter(5909), window_at),
    ];
    assert_eq!(only_submit(&fake, 0), expected);
    // What the Submits after it in the same plan check.
    let after = LastJob {
        watermark: fake.version(b"pl/wm"),
        ..read.last
    };
    assert_eq!(raised, Some(after));
    assert_ne!(after.watermark, Some(watermark_at));
    let now = compaction.jobs().await.unwrap();
    assert_eq!(now.last, after);
    assert_eq!(
        (now.window, now.watermark),
        (Some(Window(5909)), IngestSeq(8700))
    );

    // From an older read: the window moved, or the watermark did.
    let late = compaction.raise_window(&read, Window(5910)).await.unwrap();
    assert_eq!(late, None);
    let read = compaction.jobs().await.unwrap();
    fake.put(b"pl/wm", &encode_counter(8701));
    let late = compaction.raise_window(&read, Window(5910)).await.unwrap();
    assert_eq!(late, None);
    assert_eq!(fake.value(b"pl/w"), Some(encode_counter(5909)));
}

#[tokio::test(start_paused = true)]
async fn the_window_of_a_cluster_that_never_split_a_file_is_put_if_absent() {
    let fake = Fake::default();
    let compaction = compaction(&fake);
    let read = compaction.jobs().await.unwrap();
    let raised = compaction.raise_window(&read, Window(3)).await.unwrap();
    // The watermark is written too, at 0, so that a split planned from a read before this
    // finds that it moved.
    let expected = [
        put_new("pl/wm", encode_counter(0)),
        check("jobs".into(), Cond::Absent),
        put_new("pl/w", encode_counter(3)),
    ];
    assert_eq!(only_submit(&fake, 0), expected);
    assert!(raised.is_some());
    let stale = compaction.plan(read.last, SPLIT, NodeId(3), LEASE_MS, &[]);
    assert_eq!(stale.await.unwrap(), None);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());

    // A read after it sees the watermark at 0, as before, and plans the first job.
    let now = compaction.jobs().await.unwrap();
    assert_eq!((now.watermark, now.last.id), (IngestSeq(0), 0));
    let job = compaction.plan(now.last, SPLIT, NodeId(3), LEASE_MS, &[]);
    assert_eq!(job.await.unwrap().unwrap().id, JobId(1));
}

#[tokio::test(start_paused = true)]
async fn a_split_planned_from_a_read_before_a_raise_is_not_created() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let before = compaction.jobs().await.unwrap();
    let raised = compaction.raise_window(&before, Window(5909)).await;
    assert!(raised.unwrap().is_some());
    let stale = compaction.plan(before.last, SPLIT, NodeId(3), LEASE_MS, &[]);
    assert_eq!(stale.await.unwrap(), None);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
    assert_eq!(fake.value(b"jobs"), Some(encode_counter(811)));
}

#[tokio::test(start_paused = true)]
async fn a_raise_from_a_read_before_a_split_was_planned_raises_nothing() {
    let fake = fake(811);
    fake.put(b"pl/w", &encode_counter(5907));
    let compaction = compaction(&fake);
    let before = compaction.jobs().await.unwrap();
    plan_of(&compaction, SPLIT, &[]).await.unwrap();
    let (watermark_at, submits) = (version(&fake, "pl/wm"), fake.submits().len());
    let raised = compaction.raise_window(&before, Window(5909)).await;
    assert_eq!(raised.unwrap(), None);
    assert_eq!(fake.submits().len(), submits + 1);
    assert_eq!(fake.value(b"pl/w"), Some(encode_counter(5907)));
    assert_eq!(version(&fake, "pl/wm"), watermark_at);
}

#[tokio::test(start_paused = true)]
async fn a_job_planned_on_a_lane_window_from_a_read_before_a_raise_is_not_created() {
    let open = record(LaneWindowState::Open, None, files(700..775));
    let fake = fake_with(819, BS2, &open);
    let compaction = compaction(&fake);
    let before = compaction.jobs().await.unwrap();
    let held = read(&compaction, "bs2").await;
    let raised = compaction.raise_window(&before, Window(5909)).await;
    let raised = raised.unwrap().unwrap();
    let stale = compaction.plan_on(before.last, &held, false, NodeId(3), LEASE_MS);
    assert_eq!(stale.await.unwrap(), None);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
    assert_eq!(stored::<LaneWindowValue>(&fake, BS2), open);

    // With what the raise returned, the plan that raised goes on.
    let job = compaction.plan_on(raised, &held, false, NodeId(3), LEASE_MS);
    assert_eq!(job.await.unwrap().unwrap().id, JobId(820));
}

#[tokio::test(start_paused = true)]
async fn a_finish_that_a_raise_crosses_between_its_read_and_its_submit_is_not_finished() {
    let fake = fake(811);
    fake.put(b"pl/w", &encode_counter(5907));
    let compaction = compaction(&fake);
    let job = plan_of(&compaction, SPLIT, &[]).await;
    let job = done(&compaction, &job.unwrap()).await;
    let read = compaction.jobs().await.unwrap();
    // Each Submit is applied 200 ms after it arrives. The raise is sent first, and the finish
    // reads 100 ms later, before the raise is applied, and is applied after it.
    fake.slow_commits(Duration::from_millis(200));
    let lane_files = [(lane("bf9"), Window(5908), lane_file(812, 7))];
    let finish = async {
        sleep(Duration::from_millis(100)).await;
        let finished = compaction.finish_split(&job, &[], DUE_MS, &lane_files, Window(5908));
        finished.await
    };
    let raise = compaction.raise_window(&read, Window(5909));
    let (raised, finished) = tokio::join!(raise, finish);
    assert!(raised.unwrap().is_some());
    assert!(!finished.unwrap());
    assert_eq!(fake.value(b"pl/w"), Some(encode_counter(5909)));
    assert_eq!(fake.value(b"pl/wm"), Some(encode_counter(8700)));
    assert_eq!(fake.keys(b"jb/"), [b"jb/812"]);
    assert_eq!(fake.keys(b"lw/"), Vec::<Vec<u8>>::new());
}

#[tokio::test(start_paused = true)]
async fn a_job_is_marked_failing_once_while_its_node_holds_it_and_it_is_not_done() {
    let (fake, compaction, job) = with_closeout().await;
    assert!(!job.failing, "a new job");
    let (job_at, before) = (version(&fake, "jb/820"), fake.submits().len());
    compaction.mark_failing(job.id, NodeId(3)).await.unwrap();
    let marked = JobValue {
        failing: true,
        ..planned(JobKind::Closeout, "bs2")
    };
    let expected = [put_at("jb/820", marked.encode_to_vec(), job_at)];
    assert_eq!(only_submit(&fake, before), expected);
    let read = compaction.jobs().await.unwrap().jobs.remove(0);
    let failing = Job {
        failing: true,
        version: version(&fake, "jb/820"),
        ..job.clone()
    };
    assert_eq!(read, failing);
    // Marked already: it is read, and not written again.
    compaction.mark_failing(job.id, NodeId(3)).await.unwrap();
    assert_eq!(fake.submits().len(), before + 1);
    let late = compaction.written(&job).await.unwrap();
    assert_eq!(late, None, "the mark is a write of the job");

    // The flag stays through the writes of its holder. Taken over, the job is not failing.
    let written = compaction.written(&read).await.unwrap().unwrap();
    assert!(written.failing && stored::<JobValue>(&fake, "jb/820").failing);
    let taken = compaction.take_over(&written, NodeId(5), LEASE_MS).await;
    let taken = taken.unwrap().unwrap();
    assert!(!taken.failing && !stored::<JobValue>(&fake, "jb/820").failing);

    // Not by a node that does not hold it, not once it is done, and not a job that is gone.
    let before = fake.submits().len();
    compaction.mark_failing(job.id, NodeId(3)).await.unwrap();
    let done = compaction.done(&taken).await.unwrap().unwrap();
    compaction.mark_failing(job.id, NodeId(5)).await.unwrap();
    let gone = JobId(999);
    compaction.mark_failing(gone, NodeId(5)).await.unwrap();
    assert_eq!(fake.submits().len(), before + 1, "the done only");
    assert_eq!(compaction.jobs().await.unwrap().jobs, [done]);
}

#[tokio::test(start_paused = true)]
async fn a_job_that_replaces_a_failing_one_is_not_failing() {
    let (fake, compaction, job) = with_closeout().await;
    compaction.mark_failing(job.id, NodeId(3)).await.unwrap();
    let failing = compaction.jobs().await.unwrap().jobs.remove(0);
    assert!(failing.failing);
    let new = compaction.replace(&failing, NodeId(3), LEASE_MS + 1);
    let new = new.await.unwrap().unwrap();
    assert!(!new.failing);
    assert!(!stored::<JobValue>(&fake, "jb/821").failing);
    let old: JobValue = stored(&fake, "jb/820");
    assert_eq!(old.state, i32::from(JobState::Abandoned));
}

#[tokio::test(start_paused = true)]
async fn two_planners_that_plan_on_one_lane_window_from_the_same_read_create_one_job() {
    let open = record(LaneWindowState::Open, None, files(700..775));
    let fake = fake_with(819, BS2, &open);
    let (first, second) = (compaction(&fake), compaction(&fake));
    let (a, b) = (first.jobs().await.unwrap(), second.jobs().await.unwrap());
    let (held_a, held_b) = (read(&first, "bs2").await, read(&second, "bs2").await);
    let job = first.plan_on(a.last, &held_a, false, NodeId(3), LEASE_MS);
    let job = job.await.unwrap().unwrap();
    let late = second.plan_on(b.last, &held_b, false, NodeId(5), LEASE_MS);
    assert_eq!(late.await.unwrap(), None);
    assert_eq!(fake.keys(b"jb/"), [b"jb/820"]);
    assert_eq!(second.jobs().await.unwrap().jobs, [job]);
    assert_eq!(read(&second, "bs2").await.job, Some(JobId(820)));
    assert_eq!(fake.value(b"jobs"), Some(encode_counter(820)));
}

/// Makes every Submit that writes `key` applied and not answered, for the call `lost`, which
/// must fail.
async fn unanswered<T>(fake: &Fake, key: &str, lost: impl Future<Output = Result<T, StoreError>>) {
    fake.fault_writes_of(Some(key.as_bytes()), Fault::Unanswered);
    let Err(StoreError::OutcomeUnknown) = lost.await else {
        panic!("expected the answer of the Submit that writes {key} to be lost");
    };
    fake.fault_writes_of(None, Fault::Unanswered);
}

#[tokio::test(start_paused = true)]
async fn a_plan_on_a_lane_window_and_a_raise_sent_again_after_a_lost_answer_change_nothing_more() {
    let open = record(LaneWindowState::Open, None, files(700..775));
    let fake = fake_with(819, BS2, &open);
    let compaction = compaction(&fake);
    let before = compaction.jobs().await.unwrap();
    let held = read(&compaction, "bs2").await;
    let plan = || compaction.plan_on(before.last, &held, false, NodeId(3), LEASE_MS);
    unanswered(&fake, "jb/820", plan()).await;
    assert_eq!(plan().await.unwrap(), None);
    // One job, which the lane-window names.
    assert_eq!(fake.keys(b"jb/"), [b"jb/820"]);
    assert_eq!(fake.value(b"jobs"), Some(encode_counter(820)));
    let named = LaneWindowValue {
        job: Some(820),
        ..open
    };
    assert_eq!(stored::<LaneWindowValue>(&fake, BS2), named);

    let read = compaction.jobs().await.unwrap();
    let raise = || compaction.raise_window(&read, Window(5909));
    unanswered(&fake, "pl/w", raise()).await;
    let (watermark_at, window_at) = (version(&fake, "pl/wm"), version(&fake, "pl/w"));
    assert_eq!(raise().await.unwrap(), None);
    assert_eq!(fake.value(b"pl/w"), Some(encode_counter(5909)));
    assert_eq!(fake.value(b"pl/wm"), Some(encode_counter(8700)));
    let now = (version(&fake, "pl/wm"), version(&fake, "pl/w"));
    assert_eq!(now, (watermark_at, window_at));
}

#[tokio::test(start_paused = true)]
async fn the_writes_of_a_closeout_sent_again_after_a_lost_answer_change_nothing_more() {
    let (fake, compaction, job) = with_closeout().await;
    let output = Output {
        name: "ln/bs2/5907/820/0".to_owned(),
        upload_id: Some("upload-1".to_owned()),
        bytes: 3_072_000,
    };
    let reserve = || compaction.reserve(&job, vec![output.clone()]);
    unanswered(&fake, "jb/820", reserve()).await;
    // The names are in the record, and the holder that did not hear so is refused.
    assert_eq!(reserve().await.unwrap(), None);
    assert_eq!(stored::<JobValue>(&fake, "jb/820").outputs.len(), 1);
    let job = compaction.jobs().await.unwrap().jobs.remove(0);
    let job = compaction.written(&job).await.unwrap().unwrap();

    let ends = rows(&fake, AUDIT, 75);
    let new = merged_entry(&ends);
    let swaps = [swap_of(AUDIT, &ends, new.clone())];
    unanswered(&fake, &key(AUDIT, 1750), compaction.swap(&job, &swaps)).await;
    let before = fake.submits().len();
    assert_eq!(compaction.swap(&job, &swaps).await.unwrap(), Some(1));
    assert_eq!(fake.submits().len(), before, "nothing is left to write");
    assert_eq!(left(&fake, AUDIT), [1750]);
    assert_eq!(stored::<EntryValue>(&fake, &key(AUDIT, 1750)), new);

    let job = compaction.done(&job).await.unwrap().unwrap();
    unanswered(&fake, BS2, compaction.finish_closeout(&job, DUE_MS)).await;
    assert!(!compaction.finish_closeout(&job, DUE_MS).await.unwrap());
    // Each input is queued once, and the lane-window names no job.
    assert_eq!(fake.keys(b"gc/").len(), 75);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
    let merged = LaneWindowValue {
        state: LaneWindowState::Merged.into(),
        files: vec![lane_file_value(820, 3_072_000)],
        ..LaneWindowValue::default()
    };
    assert_eq!(stored::<LaneWindowValue>(&fake, BS2), merged);
}

#[tokio::test(start_paused = true)]
async fn the_end_of_a_seal_sent_again_after_a_lost_answer_changes_nothing_more() {
    let (fake, compaction, job) = with_seal().await;
    let job = compaction.reserve(&job, vec![index()]).await.unwrap();
    let job = compaction.written(&job.unwrap()).await.unwrap().unwrap();
    unanswered(&fake, BF9, compaction.sealed(&job, 0)).await;
    let (lw_at, before) = (version(&fake, BF9), fake.submits().len());
    assert!(!compaction.sealed(&job, 0).await.unwrap());
    assert_eq!(fake.submits().len(), before, "the record names no job");
    assert_eq!(version(&fake, BF9), lw_at);
    let sealed = LaneWindowValue {
        state: LaneWindowState::Sealed.into(),
        index: Some("ix/bf9/5907/830".to_owned()),
        index_bytes: 54_321,
        ..LaneWindowValue::default()
    };
    assert_eq!(stored::<LaneWindowValue>(&fake, BF9), sealed);
    assert_eq!(fake.keys(b"lo/"), Vec::<Vec<u8>>::new());
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
}

#[tokio::test(start_paused = true)]
async fn the_end_of_a_seal_writes_how_many_partitions_the_directory_of_its_index_object_lists() {
    let (fake, compaction, job) = with_seal().await;
    let job = compaction.reserve(&job, vec![index()]).await.unwrap();
    let job = compaction.written(&job.unwrap()).await.unwrap().unwrap();
    assert!(compaction.sealed(&job, 37).await.unwrap());
    let stored = stored::<LaneWindowValue>(&fake, BF9);
    assert_eq!(stored.index_partitions, 37);
    assert_eq!(read(&compaction, "bf9").await.index_partitions, 37);
}
