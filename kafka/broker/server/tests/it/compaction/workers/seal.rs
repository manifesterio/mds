//! The seal of a lane-window once its window has closed: one index object, and each partition's
//! entries swapped for one window record.
use super::split::{batches_from, entries, reader};
use crate::compaction::{Setup, WINDOW, at, batch, each_file, fast, lane_name, plan_when_due};
use bytes::Bytes;
use mds_kafka_broker_core::ids::{NodeId, TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::{JobId, Knobs, RateClass, RetentionClass, Window};
use mds_kafka_broker_server::compaction::{Compactor, JobError, Planner};
use mds_kafka_broker_storage::compaction::{Output, Work};
use mds_kafka_broker_storage::files::{index_block, index_directory};
use mds_kafka_broker_storage::values::{
    EntryValue, IndexPartitionValue, JobState, JobValue, LaneFileValue, LaneWindowState,
    LaneWindowValue, OutputValue, RangesValue, RowLevel,
};
use prost::Message as _;
use pulicat_proto::v1::op;
use std::time::Duration;
use tokio::time::sleep;

const SEALED: i32 = LaneWindowState::Sealed as i32;

/// The block at the bytes `start..start + len` of the index object `object`.
#[track_caller]
fn block_at(object: &Bytes, start: u64, len: u64) -> RangesValue {
    let within = |bytes: u64| usize::try_from(bytes).unwrap();
    index_block(&object[within(start)..within(start + len)]).unwrap()
}

/// A cluster whose only live broker is `node`, where `files` files of 10 records of `orders`-0
/// were split into the fast lane `bf0`, all in window 0, which has closed: the seal is planned,
/// for `node`. Its job has the number after the splits.
async fn with_seal_planned(node: i32, files: usize) -> (Setup, Compactor, TopicPartition) {
    let mut setup = Setup::start();
    setup.alive(&[node]);
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(node, fast());
    let mut planner = Planner::default();
    for _ in 0..files {
        let batches = [(partition, 10, batch(10, 300))];
        setup.split(&compactor, &mut planner, &batches).await;
    }
    compactor.plan(&mut planner).await.unwrap();
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    (setup, compactor, partition)
}

fn ends(setup: &Setup, partition: TopicPartition) -> Vec<u64> {
    let found = entries(setup, partition);
    found.iter().map(|&(end, _)| end).collect()
}

/// Five files, each with 10 records of `orders`-0 and 5 of `orders`-1, split into the fast lane
/// `bf0` in window 0, which has closed by the planner's clock: the seal is planned as job 6.
/// Returns the topic, the files of the lane-window, and how many Submits there were before
/// that plan.
async fn two_partitions(
    setup: &mut Setup,
    compactor: &Compactor,
) -> (TopicNum, Vec<LaneFileValue>, usize) {
    let orders = setup.topic("orders", 2, &[]).await;
    let mut planner = Planner::default();
    for _ in 0..5 {
        let first = (at(orders, 0), 10, batch(10, 300));
        let batches = [first, (at(orders, 1), 5, batch(5, 300))];
        setup.split(compactor, &mut planner, &batches).await;
    }
    compactor.plan(&mut planner).await.unwrap();
    let files = setup.lane_window("bf0", 0).files;
    assert_eq!(files.len(), 5);
    assert_eq!(setup.fake.keys(b"lo/"), [b"lo/00000000000000000000/bf0"]);
    sleep(WINDOW).await;
    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    (orders, files, before)
}

#[tokio::test(start_paused = true)]
async fn a_closed_lane_window_becomes_one_index_object_and_a_window_record_a_partition() {
    let mut setup = Setup::start();
    let compactor = setup.compactor(0, fast());
    let (orders, files, before) = two_partitions(&mut setup, &compactor).await;
    // No more files came: the window closed by the planner's clock, and the seal was planned.
    let created = [
        vec!["put pl/wm", "check jobs", "put pl/w"],
        vec!["put jobs", "check pl/wm", "put jb/6", "put lw/bf0/0"],
    ];
    assert_eq!(setup.submits_after(before), created);
    let record = setup.lane_window("bf0", 0);
    let sealing = i32::from(LaneWindowState::Sealing);
    assert_eq!((record.state, record.job), (sealing, Some(6)));
    assert_eq!(record.files, files);
    let job = setup.jobs().await.remove(0);
    let work = Work::Seal {
        lane: "bf0".parse().unwrap(),
        window: Window(0),
    };
    assert_eq!(
        (job.id, job.work, job.lease.node),
        (JobId(6), work, NodeId(0))
    );

    compactor.work().await.unwrap();
    // The index object: the files, and a block of ranges for each partition.
    let name = "ix/bf0/0/6";
    let object = setup.bucket.object("c1/ix/bf0/0/6").await.unwrap();
    assert_eq!(object[object.len() - 1], 3, "the format byte");
    let whole = setup.files.whole_object(name).await.unwrap();
    let directory = index_directory(&whole).unwrap();
    assert_eq!(directory.files, files);
    let [one, two] = &directory.partitions[..] else {
        panic!("expected two partitions, got {directory:?}");
    };
    let covers = |place: &IndexPartitionValue| {
        let offsets = (place.partition, place.base, place.end);
        (place.topic, offsets, place.bytes, place.max_timestamp_ms)
    };
    assert_eq!(covers(one), (orders.0, (0, 0, 50), 1_500, 7));
    assert_eq!(covers(two), (orders.0, (1, 0, 25), 1_500, 7));
    assert_eq!((one.start, two.start), (0, one.len));
    let block = block_at(&whole, two.start, two.len);
    let ranges: Vec<_> = block
        .ranges
        .iter()
        .map(|r| (r.file, r.start, r.len, r.base, r.end, r.records))
        .collect();
    let expected: Vec<_> = (0..5)
        .map(|n| (n, 300, 300, 5 * u64::from(n), 5 * u64::from(n) + 5, 5))
        .collect();
    assert_eq!(ranges, expected);

    // One row a partition, at the key of its last entry.
    let record_of = |place: &IndexPartitionValue| EntryValue {
        object: name.to_owned(),
        start: place.start,
        len: place.len,
        max_timestamp_ms: 7,
        base: Some(0),
        level: RowLevel::Window.into(),
        period: 0,
        bytes: place.bytes,
        ..EntryValue::default()
    };
    assert_eq!(entries(&setup, at(orders, 0)), [(50, record_of(one))]);
    assert_eq!(entries(&setup, at(orders, 1)), [(25, record_of(two))]);
}

#[tokio::test(start_paused = true)]
async fn a_seal_marks_its_job_written_swaps_the_rows_newest_first_and_ends_with_the_record() {
    let mut setup = Setup::start();
    let compactor = setup.compactor(0, fast());
    let (orders, ..) = two_partitions(&mut setup, &compactor).await;
    let before = setup.fake.submits().len();
    compactor.work().await.unwrap();
    let object = setup.bucket.object("c1/ix/bf0/0/6").await.unwrap();

    // Its lease, its name, the object written, the rows, and the end.
    let key = |partition: u32, end: u64| format!("d/{}/{partition}/l/{end:020}", orders.0);
    let mut swap = vec!["check jb/6".to_owned(), format!("check t/{}", orders.0)];
    swap.push(format!("put {}", key(0, 50)));
    swap.extend([40, 30, 20, 10].map(|end| format!("delete {}", key(0, end))));
    swap.push(format!("put {}", key(1, 25)));
    swap.extend([20, 15, 10, 5].map(|end| format!("delete {}", key(1, end))));
    let end = [
        "put lw/bf0/0",
        "delete lo/00000000000000000000/bf0",
        "delete jb/6",
    ];
    let submits = setup.submits_after(before);
    assert_eq!(submits.len(), 5);
    assert_eq!(submits[3], swap);
    assert_eq!(submits[4], end);
    let written = &setup.fake.submits()[before + 2][0];
    let Some(op::Op::Put(written)) = &written.op else {
        panic!("expected a put of the job, got {written:?}");
    };
    let written = JobValue::decode(written.value.as_slice()).unwrap();
    let output = OutputValue {
        name: "ix/bf0/0/6".to_owned(),
        upload_id: None,
        bytes: object.len() as u64,
    };
    assert_eq!(written.state, i32::from(JobState::Written));
    assert_eq!(written.outputs, [output]);

    let sealed = LaneWindowValue {
        state: SEALED,
        index: Some("ix/bf0/0/6".to_owned()),
        index_bytes: object.len() as u64,
        index_partitions: 2,
        ..LaneWindowValue::default()
    };
    assert_eq!(setup.lane_window("bf0", 0), sealed);
    assert_eq!(setup.fake.keys(b"lo/"), Vec::<Vec<u8>>::new());
    assert_eq!(setup.jobs().await, []);
    assert_eq!(setup.fake.keys(b"gc/0"), Vec::<Vec<u8>>::new());
    // A sealed lane-window is planned on no more.
    compactor.plan(&mut Planner::default()).await.unwrap();
    assert_eq!(setup.jobs().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_seal_whose_holder_stopped_before_it_was_written_is_replaced_under_a_new_name() {
    let (setup, first, partition) = with_seal_planned(3, 3).await;
    let held = setup.jobs().await.remove(0);
    assert_eq!((held.id, held.lease.node), (JobId(4), NodeId(3)));
    // The first planner put the object and stopped before it marked the job written.
    let output = Output {
        name: "ix/bf0/0/4".to_owned(),
        upload_id: None,
        bytes: 0,
    };
    let held = setup.compaction.reserve(&held, vec![output]).await;
    let held = held.unwrap().unwrap();
    let left = Bytes::from_static(b"the first holder's");
    setup
        .files
        .put_index("ix/bf0/0/4", left.clone())
        .await
        .unwrap();
    first.work().await.unwrap();
    assert_eq!(
        setup.jobs().await,
        std::slice::from_ref(&held),
        "not run again"
    );

    setup.alive(&[5]);
    let second = setup.compactor(5, fast());
    let mut planner = Planner::default();
    second.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    let before = setup.fake.submits().len();
    second.plan(&mut planner).await.unwrap();
    // The old name is queued for the deletion of dead objects, 15 minutes on.
    let due_ms = setup.fake.wall().now_ms() + 900_000;
    let queued = format!("put gc/{due_ms:020}/ix/bf0/0/4");
    let replaced = [
        vec!["put jobs", "put jb/4", "put jb/5", "put lw/bf0/0"],
        vec![queued.as_str(), "delete jb/4"],
    ];
    assert_eq!(setup.submits_after(before), replaced);
    let jobs = setup.jobs().await;
    let [new] = &jobs[..] else {
        panic!("expected the new seal, got {jobs:?}");
    };
    assert_eq!((new.id, new.work), (JobId(5), held.work));
    assert_eq!((new.lease.node, new.outputs.len()), (NodeId(5), 0));
    assert_eq!(setup.lane_window("bf0", 0).job, Some(5));

    let late = first.seal(held).await;
    let Err(JobError::Taken) = late else {
        panic!("expected Taken, got {late:?}");
    };
    second.work().await.unwrap();
    let record = setup.lane_window("bf0", 0);
    assert_eq!(record.state, SEALED);
    assert_eq!(record.index.as_deref(), Some("ix/bf0/0/5"));
    let found = entries(&setup, partition);
    let [(30, row)] = &found[..] else {
        panic!("expected one row, got {found:?}");
    };
    assert_eq!(row.object, "ix/bf0/0/5");
    assert_eq!(setup.bucket.object("c1/ix/bf0/0/4").await, Some(left));
}

#[tokio::test(start_paused = true)]
async fn a_written_seal_is_taken_over_and_a_run_swapped_half_ends_as_one_window_record() {
    let (setup, first, partition) = with_seal_planned(3, 100).await;
    // The second Submit of the swap, with the deletes of the two oldest entries, never arrives.
    let oldest = format!("d/{}/0/l/{:020}", partition.topic.0, 10);
    setup.fake.lose_writes_of(Some(oldest.as_bytes()));
    let failed = first.work().await;
    let Err(JobError::Store(_)) = failed else {
        panic!("expected Store, got {failed:?}");
    };
    setup.fake.lose_writes_of(None);
    let held = setup.jobs().await.remove(0);
    assert_eq!((held.id, held.state), (JobId(101), JobState::Written));
    assert_eq!(ends(&setup, partition), [10, 20, 1_000]);

    setup.alive(&[5, 7]);
    let second = setup.compactor(7, fast());
    let mut planner = Planner::default();
    second.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    let before = setup.fake.submits().len();
    second.plan(&mut planner).await.unwrap();
    assert_eq!(setup.submits_after(before), [["put jb/101"]]);
    let taken = setup.jobs().await.remove(0);
    // To the planner's own node, where another job would go to the lower one.
    assert_eq!((taken.id, taken.lease.node), (held.id, NodeId(7)));
    assert_eq!(taken.lease.epoch, 1);

    let (reads, puts) = (setup.bucket.reads().len(), setup.bucket.attempts().len());
    second.work().await.unwrap();
    // The stored object, whole, in one read: nothing is built or put again.
    let read = setup.bucket.reads().split_off(reads);
    let whole = 0..taken.outputs[0].bytes;
    assert_eq!(read, [("c1/ix/bf0/0/101".to_owned(), whole)]);
    assert_eq!(setup.bucket.attempts().len(), puts);
    let found = entries(&setup, partition);
    let [(1_000, row)] = &found[..] else {
        panic!("expected one row, got {found:?}");
    };
    assert_eq!(
        (row.level, row.base),
        (i32::from(RowLevel::Window), Some(0))
    );
    assert_eq!(row.object, "ix/bf0/0/101");
    assert_eq!(setup.lane_window("bf0", 0).state, SEALED);
    assert_eq!(setup.jobs().await, []);
    let late = first.seal(held).await;
    let Err(JobError::Taken) = late else {
        panic!("expected Taken, got {late:?}");
    };
}

/// Runs the job that `compactor` holds with each Submit applied a second after it is sent, and
/// looks at the rows of `partition` in between: a scan from each offset below `end` must find a
/// row that holds it. Returns how many rows each state had that was seen.
async fn rows_through(
    setup: &Setup,
    compactor: &Compactor,
    partition: TopicPartition,
    end: u64,
) -> Vec<usize> {
    setup.fake.slow_commits(Duration::from_secs(1));
    let mut seen: Vec<Vec<u64>> = Vec::new();
    let looking = async {
        loop {
            sleep(Duration::from_millis(400)).await;
            let rows = entries(setup, partition);
            for offset in 0..end {
                // As the scan of a fetch: the first row whose key is past the offset.
                let row = rows.iter().find(|(end, _)| *end > offset);
                let base = row.and_then(|(_, row)| row.base);
                assert!(
                    base.is_some_and(|base| base <= offset),
                    "offset {offset} is not in the row after it: {row:?}"
                );
            }
            let keys: Vec<u64> = rows.iter().map(|&(end, _)| end).collect();
            if seen.last() != Some(&keys) {
                seen.push(keys);
            }
        }
    };
    tokio::select! {
        ended = compactor.work() => ended.unwrap(),
        () = looking => unreachable!("it looks for ever"),
    }
    setup.fake.slow_commits(Duration::ZERO);
    seen.iter().map(Vec::len).collect()
}

#[tokio::test(start_paused = true)]
async fn a_scan_from_any_offset_finds_a_row_that_holds_it_after_each_submit_of_a_swap() {
    // In a slow lane the closeout swaps the entries, and in a fast lane the seal does.
    for knobs in [each_file(), fast()] {
        let mut setup = Setup::start();
        let topic = setup.topic("audit", 1, &[]).await;
        let partition = at(topic, 0);
        let compactor = setup.compactor(0, knobs);
        let mut planner = Planner::default();
        for _ in 0..120 {
            let batches = [(partition, 3, batch(3, 200))];
            setup.split(&compactor, &mut planner, &batches).await;
        }
        compactor.plan(&mut planner).await.unwrap();
        sleep(WINDOW).await;
        compactor.plan(&mut planner).await.unwrap();
        let job = setup.jobs().await.remove(0);
        let seen = rows_through(&setup, &compactor, partition, 360).await;
        // Before the swap; after its first Submit, which leaves the 22 oldest entries beside
        // the new row; and after its second.
        assert_eq!(seen, [120, 23, 1], "{:?}", job.work);
        assert_eq!(entries(&setup, partition)[0].1.base, Some(0));
    }
}

#[tokio::test(start_paused = true)]
async fn each_run_of_a_partition_gets_a_window_record_and_a_file_left_in_place_keeps_its_entry() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    for records in [10_i32, 5, 10] {
        let batches = [(partition, records.unsigned_abs(), batch(records, 300))];
        setup.commit(&batches).await;
    }
    // The second file is gone: its 5 offsets stay where they lie, between two runs.
    setup.delete(2).await;
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    let before = entries(&setup, partition);
    assert_eq!(ends(&setup, partition), [10, 15, 25, 35]);
    let left = before[1].clone();
    assert_eq!(left.1.object, "wal/42/2");

    // The closeout joins the two entries of the second run, and not across the file.
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    compactor.work().await.unwrap();
    let merged = entries(&setup, partition);
    assert_eq!(ends(&setup, partition), [10, 15, 35]);
    assert_eq!(merged[1], left);
    let runs = [&merged[0].1, &merged[2].1].map(|row| (row.base, row.records, row.len));
    assert_eq!(runs, [(Some(0), 10, 300), (Some(15), 20, 600)]);

    // The seal gives each run its window record, both in the partition's one block.
    compactor.plan(&mut planner).await.unwrap();
    compactor.work().await.unwrap();
    let sealed = entries(&setup, partition);
    assert_eq!(ends(&setup, partition), [10, 15, 35]);
    assert_eq!(sealed[1], left);
    let (first, second) = (&sealed[0].1, &sealed[2].1);
    let window = i32::from(RowLevel::Window);
    assert_eq!(
        (first.level, first.base, first.bytes),
        (window, Some(0), 300)
    );
    assert_eq!(
        (second.level, second.base, second.bytes),
        (window, Some(15), 600)
    );
    let place = |row: &EntryValue| (row.object.clone(), row.start, row.len);
    assert_eq!(place(first), place(second));
    let record = setup.lane_window(&left.1.left_in_lane.clone().unwrap(), 0);
    assert_eq!(record.state, SEALED);
    // The index object lists the two ranges of the lane file, and not the file left in place.
    let name = record.index.unwrap();
    let whole = setup.files.whole_object(&name).await.unwrap();
    let directory = index_directory(&whole).unwrap();
    let covered = &directory.partitions[0];
    assert_eq!((covered.base, covered.end, covered.bytes), (0, 35, 900));
    let ranges = block_at(&whole, first.start, first.len).ranges;
    let listed: Vec<_> = ranges.iter().map(|r| (r.base, r.end, &r.object)).collect();
    assert_eq!(listed, [(0, 10, &None), (15, 35, &None)]);
}

#[tokio::test(start_paused = true)]
async fn an_entry_that_is_gone_under_a_swap_is_left_out_and_the_seal_still_ends() {
    let (setup, compactor, partition) = with_seal_planned(0, 4).await;
    assert_eq!(ends(&setup, partition), [10, 20, 30, 40]);
    setup
        .fake
        .delete(format!("d/{}/0/l/{:020}", partition.topic.0, 20).as_bytes());
    compactor.work().await.unwrap();
    let found = entries(&setup, partition);
    let [(40, row)] = &found[..] else {
        panic!("expected one row, got {found:?}");
    };
    assert_eq!(
        (row.level, row.base),
        (i32::from(RowLevel::Window), Some(0))
    );
    assert_eq!(setup.lane_window("bf0", 0).state, SEALED);
}

/// Panics unless a scan from each offset below `end` finds a row of `partition` that holds it:
/// the first row whose key is past the offset starts at or before it.
#[track_caller]
fn assert_every_offset_is_held(setup: &Setup, partition: TopicPartition, end: u64) {
    let rows = entries(setup, partition);
    for offset in 0..end {
        let row = rows.iter().find(|(end, _)| *end > offset);
        let base = row.and_then(|(_, row)| row.base);
        assert!(
            base.is_some_and(|base| base <= offset),
            "offset {offset} is not in the row after it: {row:?}"
        );
    }
}

/// The bytes that the rows of `partition` point at, in the order of the offsets. A window record
/// is followed through its block of the index object to the lane files of `lane`.
async fn bytes_of_rows(setup: &Setup, partition: TopicPartition, lane: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    for (end, row) in entries(setup, partition) {
        let mut places = vec![(row.object.clone(), row.start, row.len)];
        if row.level == i32::from(RowLevel::Window) {
            let whole = setup.files.whole_object(&row.object).await.unwrap();
            let files = index_directory(&whole).unwrap().files;
            // The ranges of this row's run.
            let ranges = block_at(&whole, row.start, row.len).ranges.into_iter();
            let run = ranges.filter(|range| Some(range.base) >= row.base && range.end <= end);
            places = run
                .map(|range| {
                    let file = &files[usize::try_from(range.file).unwrap()];
                    let name = format!("ln/{lane}/{}/{}/{}", row.period, file.job, file.number);
                    (name, range.start, range.len)
                })
                .collect();
        }
        for (object, start, len) in places {
            let stored = setup.bucket.object(&format!("c1/{object}")).await.unwrap();
            let start = usize::try_from(start).unwrap();
            let end = start + usize::try_from(len).unwrap();
            bytes.extend_from_slice(&stored[start..end]);
        }
    }
    bytes
}

#[tokio::test(start_paused = true)]
async fn a_merged_lane_window_is_sealed_from_the_closeouts_file_and_holds_the_same_bytes() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    let lane = lane_name(RetentionClass::B, RateClass::Slow, partition);
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    for n in 0..4 {
        let batches = [(partition, 10, batch(10, 300 + n))];
        setup.split(&compactor, &mut planner, &batches).await;
    }
    compactor.plan(&mut planner).await.unwrap();
    // As the trim does once the files are split, so that a fetch reads the entries.
    for key in setup.fake.keys(b"i/") {
        setup.fake.delete(&key);
    }
    let sent = batches_from(&reader(&setup), partition, 0).await;
    let split = bytes_of_rows(&setup, partition, &lane).await;
    assert_eq!((sent.len(), split.len()), (4, 300 + 301 + 302 + 303));
    assert_eq!(entries(&setup, partition).len(), 4);
    assert_every_offset_is_held(&setup, partition, 40);

    // The closeout: one entry in its one file.
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    compactor.work().await.unwrap();
    let merged = format!("ln/{lane}/0/5/0");
    let found = entries(&setup, partition);
    let objects: Vec<&str> = found.iter().map(|(_, row)| row.object.as_str()).collect();
    assert_eq!(objects, [merged.as_str()]);
    assert_every_offset_is_held(&setup, partition, 40);
    assert_eq!(bytes_of_rows(&setup, partition, &lane).await, split);
    assert_eq!(batches_from(&reader(&setup), partition, 0).await, sent);

    // Its finish, which lists that file alone, and the plan of the seal.
    compactor.plan(&mut planner).await.unwrap();
    let record = setup.lane_window(&lane, 0);
    let state = LaneWindowState::try_from(record.state).unwrap();
    assert_eq!((state, record.job), (LaneWindowState::Sealing, Some(6)));
    let stored = setup.bucket.object(&format!("c1/{merged}")).await.unwrap();
    let listed = LaneFileValue {
        job: 5,
        number: 0,
        bytes: stored.len() as u64,
    };
    assert_eq!(record.files, std::slice::from_ref(&listed));
    assert_eq!(batches_from(&reader(&setup), partition, 0).await, sent);

    // The seal: the index object lists the closeout's file, and the one window record leads
    // through it to the same bytes.
    compactor.work().await.unwrap();
    let record = setup.lane_window(&lane, 0);
    assert_eq!(record.state, SEALED);
    let name = format!("ix/{lane}/0/6");
    assert_eq!(record.index.as_deref(), Some(name.as_str()));
    let whole = setup.files.whole_object(&name).await.unwrap();
    let directory = index_directory(&whole).unwrap();
    assert_eq!(directory.files, [listed]);
    let covered = &directory.partitions[0];
    assert_eq!((covered.base, covered.end, covered.bytes), (0, 40, 1_206));
    let found = entries(&setup, partition);
    let [(40, row)] = &found[..] else {
        panic!("expected one row, got {found:?}");
    };
    assert_eq!((row.object.as_str(), row.base), (name.as_str(), Some(0)));
    assert_eq!(row.level, i32::from(RowLevel::Window));
    assert_every_offset_is_held(&setup, partition, 40);
    assert_eq!(bytes_of_rows(&setup, partition, &lane).await, split);
    assert_eq!(setup.jobs().await, []);
}

#[tokio::test(start_paused = true)]
async fn a_seal_swaps_no_row_of_a_topic_that_is_gone_and_still_ends() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let gone = setup.topic("gone", 1, &[]).await;
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    for _ in 0..2 {
        let batches = [
            (at(orders, 0), 10, batch(10, 300)),
            (at(gone, 0), 10, batch(10, 300)),
        ];
        setup.split(&compactor, &mut planner, &batches).await;
    }
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.lane_window("bf0", 0).files.len(), 2);
    setup.catalog.delete(gone).await.unwrap();
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    let left = entries(&setup, at(gone, 0));
    compactor.work().await.unwrap();

    let record = setup.lane_window("bf0", 0);
    assert_eq!(record.state, SEALED);
    assert_eq!(setup.jobs().await, []);
    let found = entries(&setup, at(orders, 0));
    let [(20, row)] = &found[..] else {
        panic!("expected one row, got {found:?}");
    };
    assert_eq!(row.level, i32::from(RowLevel::Window));
    assert_eq!(entries(&setup, at(gone, 0)), left, "left as they are");
    assert_eq!(left.len(), 2);
    // The index object is built from the footers, so it lists the ranges of both.
    let name = record.index.unwrap();
    let directory = index_directory(&setup.files.whole_object(&name).await.unwrap());
    let topics: Vec<u64> = directory
        .unwrap()
        .partitions
        .iter()
        .map(|place| place.topic)
        .collect();
    assert_eq!(topics, [orders.0, gone.0]);
}
