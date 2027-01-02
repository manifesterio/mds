//! The closeout of a slow lane's window once it has closed: its files become one, with each
//! partition's ranges joined, and the entries are swapped for those of the new file.
use super::split::{batches_from, entries, reader};
use crate::compaction::{Setup, WINDOW, at, batch, each_file, lane_name};
use mds_kafka_broker_core::ids::{NodeId, TopicPartition};
use mds_kafka_broker_core::lanes::{JobId, Knobs, RateClass, RetentionClass, Window};
use mds_kafka_broker_server::compaction::{Compactor, JobError, Planner};
use mds_kafka_broker_storage::compaction::Work;
use mds_kafka_broker_storage::files::index_directory;
use mds_kafka_broker_storage::values::{
    EntryValue, JobState, LaneFileValue, LaneWindowState, RangeValue,
};
use std::time::Duration;
use tokio::time::sleep;

/// 40 KiB: what a partition at 10 KiB a second has in one split.
const SLICE: usize = 40_960;

fn slow_lane(partition: TopicPartition) -> String {
    lane_name(RetentionClass::B, RateClass::Slow, partition)
}

/// Commits `files` files, each with a slice of 10 records and `len` bytes of each of
/// `partitions`, and splits each by itself.
async fn split_each(
    setup: &mut Setup,
    compactor: &Compactor,
    planner: &mut Planner,
    partitions: &[TopicPartition],
    files: usize,
    len: usize,
) {
    for _ in 0..files {
        let batches: Vec<_> = partitions
            .iter()
            .map(|&at| (at, 10, batch(10, len)))
            .collect();
        setup.split(compactor, planner, &batches).await;
    }
    compactor.plan(planner).await.unwrap();
}

/// Lets the window pass on a cluster that gets no more files, and plans once: the window
/// closes, and the first job on it is planned.
async fn close(compactor: &Compactor, planner: &mut Planner) {
    sleep(WINDOW).await;
    compactor.plan(planner).await.unwrap();
}

/// As the trim does once the files are split, so that a fetch reads the entries.
fn trim(setup: &Setup) {
    for key in setup.fake.keys(b"i/") {
        setup.fake.delete(&key);
    }
}

/// `audit`-0 at 10 KiB a second: 75 slices of 40 KiB in window 0 of its slow lane, each a file
/// of its own, and the watermark past a file of window 1. Returns the batches of window 0 as a
/// fetch reads them.
async fn audit_window(
    setup: &mut Setup,
    compactor: &Compactor,
    planner: &mut Planner,
) -> (TopicPartition, Vec<(i64, bytes::Bytes)>) {
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    split_each(setup, compactor, planner, &[partition], 75, SLICE).await;
    assert_eq!(entries(setup, partition).len(), 75);
    assert_eq!(setup.jobs().await, [], "the window is open");
    trim(setup);
    let sent = batches_from(&reader(setup), partition, 0).await;
    assert_eq!(sent.len(), 75);
    sleep(WINDOW).await;
    let next = [(partition, 10, batch(10, SLICE))];
    setup.split(compactor, planner, &next).await;
    (partition, sent)
}

#[tokio::test(start_paused = true)]
async fn the_files_of_a_slow_lanes_closed_window_become_one_with_the_ranges_joined() {
    let mut setup = Setup::start();
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    let (partition, sent) = audit_window(&mut setup, &compactor, &mut planner).await;
    let (audit, lane) = (partition.topic, slow_lane(partition));
    assert_eq!(setup.lane_window(&lane, 0).files.len(), 75);

    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    let jobs = setup.jobs().await;
    let [job] = &jobs[..] else {
        panic!("expected the closeout, got {jobs:?}");
    };
    let work = Work::Closeout {
        lane: lane.parse().unwrap(),
        window: Window(0),
    };
    assert_eq!((job.id, job.work), (JobId(77), work));
    assert_eq!((job.lease.node, job.state), (NodeId(0), JobState::Reserved));
    let record = format!("put lw/{lane}/0");
    let created = ["put jobs", "check pl/wm", "put jb/77", &record];
    assert_eq!(setup.submits_after(before).last().unwrap(), &created);
    assert_eq!(setup.lane_window(&lane, 0).job, Some(77));

    let before = setup.fake.submits().len();
    compactor.work().await.unwrap();
    let job = setup.jobs().await.remove(0);
    assert_eq!(job.state, JobState::Done);
    // One file, with the partition as one range of 3 MiB.
    let output = format!("ln/{lane}/0/77/0");
    let stored = setup.bucket.object(&format!("c1/{output}")).await.unwrap();
    assert_eq!(job.outputs[0].name, output);
    assert_eq!(job.outputs[0].bytes, stored.len() as u64);
    let footer = setup.files.lane_footer(&output, stored.len() as u64);
    let joined = RangeValue {
        topic: audit.0,
        len: 75 * SLICE as u64,
        end: 750,
        records: 750,
        max_timestamp_ms: 7,
        ..RangeValue::default()
    };
    assert_eq!(footer.await.unwrap().ranges, [joined]);
    // One entry for the window, at the key of the last of the 75 and with the first one's base.
    let merged = EntryValue {
        object: output.clone(),
        len: 75 * SLICE as u64,
        records: 750,
        max_timestamp_ms: 7,
        base: Some(0),
        ..EntryValue::default()
    };
    let found = entries(&setup, partition);
    assert_eq!(found.len(), 2);
    assert_eq!(found[0], (750, merged));
    assert_eq!(found[1].1.object, format!("ln/{lane}/1/76/0"));
    // It went over the last entry, and the 74 others went after it, the newest first.
    let key = |end: u64| format!("d/{}/0/l/{end:020}", audit.0);
    let mut swap = vec![
        "check jb/77".to_owned(),
        format!("check t/{}", audit.0),
        format!("put {}", key(750)),
    ];
    swap.extend((1..75).rev().map(|n| format!("delete {}", key(10 * n))));
    let submits = setup.submits_after(before);
    assert_eq!(submits[submits.len() - 2], swap);
    assert_eq!(
        batches_from(&reader(&setup), partition, 0).await[..75],
        sent
    );
}

#[tokio::test(start_paused = true)]
async fn a_done_closeout_is_finished_with_its_inputs_queued_and_its_window_is_not_closed_again() {
    let mut setup = Setup::start();
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    let (partition, _) = audit_window(&mut setup, &compactor, &mut planner).await;
    let lane = slow_lane(partition);
    compactor.plan(&mut planner).await.unwrap();
    compactor.work().await.unwrap();
    let output = setup.jobs().await.remove(0).outputs.remove(0);

    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    let finish = &setup.submits_after(before)[0];
    let due_ms = setup.fake.wall().now_ms() + 600_000;
    let mut finished: Vec<String> = (1..=75)
        .map(|input| format!("put gc/{due_ms:020}/ln/{lane}/0/{input}/0"))
        .collect();
    finished.extend([format!("put lw/{lane}/0"), "delete jb/77".to_owned()]);
    assert_eq!(finish, &finished);
    let jobs = setup.jobs().await;
    let kinds: Vec<_> = jobs.iter().map(|job| (job.id, job.work)).collect();
    let seal = Work::Seal {
        lane: lane.parse().unwrap(),
        window: Window(0),
    };
    assert_eq!(kinds, [(JobId(78), seal)], "no second closeout");
    let listed = LaneFileValue {
        job: 77,
        number: 0,
        bytes: output.bytes,
    };
    assert_eq!(setup.lane_window(&lane, 0).files, [listed]);
    let input = setup.bucket.object(&format!("c1/ln/{lane}/0/1/0")).await;
    assert!(input.is_some(), "queued, not deleted");
}

#[tokio::test(start_paused = true)]
async fn a_closeout_takes_all_200_files_of_its_lane_window() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    let lane = slow_lane(partition);
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    split_each(&mut setup, &compactor, &mut planner, &[partition], 200, 300).await;
    close(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    let found = entries(&setup, partition);
    let [(end, entry)] = &found[..] else {
        panic!("expected one entry, got {found:?}");
    };
    assert_eq!((*end, entry.base, entry.records), (2_000, Some(0), 2_000));
    assert_eq!(entry.len, 200 * 300);

    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    // The inputs are queued over three Submits, and the last one lists the output.
    let sizes: Vec<_> = setup.submits_after(before).iter().map(Vec::len).collect();
    assert_eq!(sizes[..3], [100, 100, 4]);
    assert_eq!(setup.fake.keys(b"gc/0").len(), 200);
    let record = setup.lane_window(&lane, 0);
    assert_eq!(record.files.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_closeout_starts_a_new_file_at_the_most_bytes_and_reads_in_spans_of_a_part() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 2, &[]).await;
    let (first, second) = (at(audit, 0), at(audit, 1));
    // Both partitions in the one slow lane; a part is 32 KiB and a file at most 100 KiB.
    let knobs = Knobs {
        slow_lanes: 1,
        part_bytes: 32 * 1024,
        file_bytes: 100 * 1024,
        ..each_file()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    let both = [first, second];
    split_each(&mut setup, &compactor, &mut planner, &both, 3, SLICE).await;
    close(&compactor, &mut planner).await;
    let (reads, parts) = (setup.bucket.reads().len(), setup.bucket.parts_put());
    compactor.work().await.unwrap();

    // Two slices of 40 KiB fit in a file, and the third would pass 100 KiB.
    let job = setup.jobs().await.remove(0);
    let names: Vec<&str> = job.outputs.iter().map(|o| o.name.as_str()).collect();
    let file = |k| format!("ln/bs0/0/4/{k}");
    assert_eq!(names, [file(0), file(1), file(2)]);
    let two = 2 * SLICE as u64;
    let rows = |at| -> Vec<_> {
        let found = entries(&setup, at).into_iter();
        found
            .map(|(end, e)| (end, e.object, e.start, e.len, e.base))
            .collect()
    };
    let one = SLICE as u64;
    assert_eq!(
        rows(first),
        [
            (20, file(0), 0, two, Some(0)),
            (30, file(1), 0, one, Some(20))
        ]
    );
    assert_eq!(
        rows(second),
        [
            (10, file(1), one, one, Some(0)),
            (30, file(2), 0, two, Some(10))
        ]
    );
    // No read of an input is longer than a part, and every part but a file's last is one part.
    let read = setup.bucket.reads().split_off(reads);
    let longest = read.iter().map(|(_, range)| range.end - range.start).max();
    assert_eq!(longest, Some(32 * 1024));
    // The footers of the 3 inputs, and 10 reads of their ranges where each of the 6 slices
    // was read in two spans: a read takes a part from an input, and two spans were in what an
    // earlier read of their input had left.
    assert_eq!(read.len(), 3 + 10);
    assert_eq!(setup.bucket.parts_put() - parts, 3 + 3 + 3);
    trim(&setup);
    let fetched = batches_from(&reader(&setup), second, 0).await;
    let bases: Vec<i64> = fetched.iter().map(|(base, _)| *base).collect();
    assert_eq!(bases, [0, 10, 20]);
}

#[tokio::test(start_paused = true)]
async fn ranges_are_joined_up_to_the_most_bytes_of_a_range_and_a_part_may_end_with_the_data() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    // Two slices of 40 KiB are a range, and also exactly two parts.
    let knobs = Knobs {
        range_bytes: 100_000,
        part_bytes: SLICE as u64,
        ..each_file()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    split_each(&mut setup, &compactor, &mut planner, &[partition], 4, SLICE).await;
    close(&compactor, &mut planner).await;
    let parts = setup.bucket.parts_put();
    compactor.work().await.unwrap();
    let found = entries(&setup, partition);
    let rows: Vec<_> = found
        .iter()
        .map(|(end, e)| (*end, e.start, e.len, e.base, e.records))
        .collect();
    let two = 2 * SLICE as u64;
    assert_eq!(
        rows,
        [(20, 0, two, Some(0), 20), (40, two, two, Some(20), 20)]
    );
    assert_eq!(found[0].1.object, found[1].1.object);
    // Four parts of data, and the footer in a part of its own.
    assert_eq!(setup.bucket.parts_put() - parts, 5);
    trim(&setup);
    assert_eq!(batches_from(&reader(&setup), partition, 0).await.len(), 4);
}

#[tokio::test(start_paused = true)]
async fn a_written_closeout_is_taken_over_and_swaps_from_the_footers_of_its_files() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    setup.alive(&[5]);
    let first = setup.compactor(3, each_file());
    let second = setup.compactor(5, each_file());
    let mut planner = Planner::default();
    split_each(&mut setup, &second, &mut planner, &[partition], 3, 300).await;
    setup.alive(&[3]);
    close(&second, &mut planner).await;
    let held = setup.jobs().await.remove(0);
    assert_eq!(held.lease.node, NodeId(3));
    // The swap never arrives.
    let last = format!("d/{}/0/l/{:020}", audit.0, 30);
    setup.fake.lose_writes_of(Some(last.as_bytes()));
    let failed = first.work().await;
    let Err(JobError::Store(_)) = failed else {
        panic!("expected Store, got {failed:?}");
    };
    setup.fake.lose_writes_of(None);
    let held = setup.jobs().await.remove(0);
    assert_eq!(held.state, JobState::Written);
    assert_eq!(entries(&setup, partition).len(), 3);

    setup.alive(&[5]);
    second.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    second.plan(&mut planner).await.unwrap();
    let taken = setup.jobs().await.remove(0);
    assert_eq!((taken.id, taken.lease.node), (held.id, NodeId(5)));
    assert_eq!(taken.lease.epoch, 1);
    let (reads, parts) = (setup.bucket.reads().len(), setup.bucket.parts_put());
    second.work().await.unwrap();
    // The footers of the three inputs and of the output; no byte is copied again.
    assert_eq!(setup.bucket.reads().len(), reads + 4);
    assert_eq!(setup.bucket.parts_put(), parts);
    let found = entries(&setup, partition);
    let [(30, entry)] = &found[..] else {
        panic!("expected one entry, got {found:?}");
    };
    assert_eq!(entry.object, held.outputs[0].name);
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
    let late = first.close_out(held).await;
    let Err(JobError::Taken) = late else {
        panic!("expected Taken, got {late:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn a_closeout_that_stopped_with_names_reserved_is_replaced_in_its_lane_window() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    let lane = slow_lane(partition);
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    split_each(&mut setup, &compactor, &mut planner, &[partition], 2, 300).await;
    close(&compactor, &mut planner).await;
    // The part takes longer than a call to S3 may.
    setup.bucket.slow_puts([Duration::from_secs(10)]);
    let failed = compactor.work().await;
    let Err(JobError::File(_)) = failed else {
        panic!("expected File, got {failed:?}");
    };
    let held = setup.jobs().await.remove(0);
    assert_eq!((held.state, held.outputs.len()), (JobState::Reserved, 1));
    compactor.work().await.unwrap();
    assert_eq!(
        setup.jobs().await,
        std::slice::from_ref(&held),
        "not run again"
    );

    compactor.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    compactor.plan(&mut planner).await.unwrap();
    let jobs = setup.jobs().await;
    let [new] = &jobs[..] else {
        panic!("expected the new closeout, got {jobs:?}");
    };
    assert_eq!((new.id, new.work), (JobId(held.id.0 + 1), held.work));
    let record = setup.lane_window(&lane, 0);
    assert_eq!(record.job, Some(new.id.0));
    assert_eq!(record.state, i32::from(LaneWindowState::Open));
    assert_eq!(record.files.len(), 2);
    // The name of the first with its upload, for the deletion of dead objects.
    let queued = setup.fake.keys(b"gc/0");
    assert_eq!(queued.len(), 1);
    assert!(queued[0].ends_with(held.outputs[0].name.as_bytes()));
    compactor.work().await.unwrap();
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
    assert_eq!(entries(&setup, partition).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_closeout_copies_no_range_of_a_topic_that_is_gone() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let gone = setup.topic("gone", 1, &[]).await;
    let knobs = Knobs {
        slow_lanes: 1,
        ..each_file()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    let both = [at(audit, 0), at(gone, 0)];
    split_each(&mut setup, &compactor, &mut planner, &both, 2, 300).await;
    setup.catalog.delete(gone).await.unwrap();
    close(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    let job = setup.jobs().await.remove(0);
    assert_eq!(job.state, JobState::Done);
    let output = &job.outputs[0];
    let footer = setup.files.lane_footer(&output.name, output.bytes).await;
    let topics: Vec<u64> = footer.unwrap().ranges.iter().map(|r| r.topic).collect();
    assert_eq!(topics, [audit.0]);
    assert_eq!(entries(&setup, at(audit, 0)).len(), 1);
    assert_eq!(entries(&setup, at(gone, 0)).len(), 2, "left as they are");
}

#[tokio::test(start_paused = true)]
async fn a_slow_closeout_is_paced_and_renews_its_lease() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    // Compaction may use a quarter of the NIC: 10,000 bytes a second, each way.
    let knobs = Knobs {
        nic_bytes_per_sec: 40_000,
        lease: Duration::from_secs(8),
        ..each_file()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    split_each(
        &mut setup,
        &compactor,
        &mut planner,
        &[partition],
        4,
        25_000,
    )
    .await;
    close(&compactor, &mut planner).await;
    let leased = setup.jobs().await[0].lease.until_ms;
    let started = tokio::time::Instant::now();
    compactor.work().await.unwrap();
    // The ends of the four files for their footers, 16 KiB each, and 100 KB of ranges are
    // read, and then 100 KB are put.
    let took = started.elapsed();
    assert!(took >= Duration::from_secs(26), "took {took:?}");
    assert!(took < Duration::from_secs(28), "took {took:?}");
    let job = &setup.jobs().await[0];
    assert_eq!(job.state, JobState::Done);
    assert!(job.lease.until_ms >= leased + 20_000, "{job:?}");
}

#[tokio::test(start_paused = true)]
async fn a_closeout_reads_ahead_in_each_input_and_not_once_for_each_range() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 40, &[]).await;
    let partitions: Vec<TopicPartition> = (0..40).map(|n| at(audit, n)).collect();
    // All of them in the one slow lane. A part is 16 KiB, and so is what one read takes from
    // an input: 16 ranges of 1 KiB.
    let knobs = Knobs {
        slow_lanes: 1,
        part_bytes: 16 * 1024,
        ..each_file()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    split_each(&mut setup, &compactor, &mut planner, &partitions, 5, 1024).await;
    trim(&setup);
    let mut sent = Vec::new();
    for &partition in &partitions {
        sent.push(batches_from(&reader(&setup), partition, 0).await);
    }
    close(&compactor, &mut planner).await;
    let reads = setup.bucket.reads().len();
    compactor.work().await.unwrap();
    assert_eq!(setup.jobs().await[0].state, JobState::Done);

    // The footers of the 5 inputs, and the 40 KiB of ranges of each in three reads: 15 reads of
    // 200 KiB, where one for each range of each input would be 200.
    let read = setup.bucket.reads().split_off(reads);
    assert_eq!(read.len(), 5 + 15);
    let longest = read.iter().map(|(_, range)| range.end - range.start).max();
    assert_eq!(longest, Some(16 * 1024), "no read is longer than a part");
    let first = read.iter().filter(|(name, _)| name == "c1/ln/bs0/0/1/0");
    let first: Vec<_> = first.map(|(_, range)| range.clone()).collect();
    let tail = first[0].clone();
    let expected = [tail, 0..16_384, 16_384..32_768, 32_768..40_960];
    assert_eq!(first, expected, "never past the end of its ranges");
    for (&partition, sent) in partitions.iter().zip(&sent) {
        assert_eq!(entries(&setup, partition).len(), 1);
        let fetched = batches_from(&reader(&setup), partition, 0).await;
        assert_eq!(&fetched, sent, "{partition:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_written_closeout_taken_over_with_a_range_swapped_half_ends_with_one_entry() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    setup.alive(&[3]);
    let first = setup.compactor(3, each_file());
    let mut planner = Planner::default();
    split_each(&mut setup, &first, &mut planner, &[partition], 120, 300).await;
    close(&first, &mut planner).await;
    // The second Submit of the swap, with the deletes of the 22 oldest entries, never arrives.
    let oldest = format!("d/{}/0/l/{:020}", audit.0, 10);
    setup.fake.lose_writes_of(Some(oldest.as_bytes()));
    let failed = first.work().await;
    let Err(JobError::Store(_)) = failed else {
        panic!("expected Store, got {failed:?}");
    };
    setup.fake.lose_writes_of(None);
    let held = setup.jobs().await.remove(0);
    assert_eq!((held.id, held.state), (JobId(121), JobState::Written));
    let ends: Vec<u64> = entries(&setup, partition).iter().map(|row| row.0).collect();
    let mut half: Vec<u64> = (1..=22).map(|n| 10 * n).collect();
    half.push(1_200);
    assert_eq!(ends, half);

    setup.alive(&[5]);
    let second = setup.compactor(5, each_file());
    let mut planner = Planner::default();
    second.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    second.plan(&mut planner).await.unwrap();
    let taken = setup.jobs().await.remove(0);
    assert_eq!((taken.id, taken.lease.node), (held.id, NodeId(5)));
    let (parts, before) = (setup.bucket.parts_put(), setup.fake.submits().len());
    second.work().await.unwrap();
    // The new entry is there, so the swap only deletes what is left of the old ones.
    let key = |end: u64| format!("d/{}/0/l/{end:020}", audit.0);
    let mut rest = vec!["check jb/121".to_owned(), format!("check t/{}", audit.0)];
    rest.extend((1..=22).rev().map(|n| format!("delete {}", key(10 * n))));
    let submits = setup.submits_after(before);
    assert_eq!(submits[submits.len() - 2], rest);
    assert_eq!(setup.bucket.parts_put(), parts, "no byte is copied again");
    let found = entries(&setup, partition);
    let [(1_200, entry)] = &found[..] else {
        panic!("expected one entry, got {found:?}");
    };
    assert_eq!((entry.base, entry.records), (Some(0), 1_200));
    assert_eq!(entry.object, held.outputs[0].name);
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
}

#[tokio::test(start_paused = true)]
async fn a_closeout_whose_read_fails_in_the_middle_of_its_copy_is_replaced_and_the_new_one_ends() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    let lane = slow_lane(partition);
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    split_each(&mut setup, &compactor, &mut planner, &[partition], 2, 300).await;
    close(&compactor, &mut planner).await;
    // A read takes a second: the two footers, then the ranges of the first input, and S3
    // stops answering before those of the second are asked for.
    setup.bucket.slow_reads(Duration::from_secs(1));
    let breaks = async {
        sleep(Duration::from_millis(2_500)).await;
        setup.bucket.unreadable(true);
    };
    let (failed, ()) = tokio::join!(compactor.work(), breaks);
    let Err(JobError::File(_)) = failed else {
        panic!("expected File, got {failed:?}");
    };
    setup.bucket.unreadable(false);
    setup.bucket.slow_reads(Duration::ZERO);
    let held = setup.jobs().await.remove(0);
    assert_eq!((held.state, held.outputs.len()), (JobState::Reserved, 1));
    assert_eq!(setup.bucket.parts_put(), 2, "those of the two splits");
    let reads = setup.bucket.reads().len();
    compactor.work().await.unwrap();
    assert_eq!(setup.bucket.reads().len(), reads, "not run again");
    assert_eq!(setup.jobs().await, std::slice::from_ref(&held));

    compactor.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    compactor.plan(&mut planner).await.unwrap();
    let jobs = setup.jobs().await;
    let [new] = &jobs[..] else {
        panic!("expected the new closeout, got {jobs:?}");
    };
    assert_eq!((new.id, new.work), (JobId(held.id.0 + 1), held.work));
    assert_eq!(setup.lane_window(&lane, 0).job, Some(new.id.0));
    // The name of the first with its upload, for the deletion of dead objects.
    let queued = setup.fake.keys(b"gc/0");
    assert_eq!(queued.len(), 1);
    assert!(queued[0].ends_with(held.outputs[0].name.as_bytes()));
    let upload = held.outputs[0].upload_id.clone().unwrap();
    assert_eq!(setup.fake.value(&queued[0]), Some(upload.into_bytes()));
    compactor.work().await.unwrap();
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
    let found = entries(&setup, partition);
    let [(20, entry)] = &found[..] else {
        panic!("expected one entry, got {found:?}");
    };
    assert_eq!(entry.object, format!("ln/{lane}/0/{}/0", new.id.0));
}

#[tokio::test(start_paused = true)]
async fn a_closeout_whose_topics_are_all_gone_writes_no_file_and_its_lane_window_is_sealed() {
    let mut setup = Setup::start();
    let gone = setup.topic("gone", 1, &[]).await;
    let partition = at(gone, 0);
    let lane = slow_lane(partition);
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    split_each(&mut setup, &compactor, &mut planner, &[partition], 2, 300).await;
    setup.catalog.delete(gone).await.unwrap();
    close(&compactor, &mut planner).await;
    let (parts, objects) = (setup.bucket.parts_put(), setup.bucket.attempts().len());
    compactor.work().await.unwrap();
    let job = setup.jobs().await.remove(0);
    assert_eq!((job.state, job.outputs.len()), (JobState::Done, 0));
    assert_eq!(setup.bucket.parts_put(), parts);
    assert_eq!(setup.bucket.attempts().len(), objects, "nothing is put");

    // The finish: the two inputs are queued, and the lane-window is merged with no file.
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.keys(b"gc/0").len(), 2);
    let record = setup.lane_window(&lane, 0);
    assert_eq!(record.files, []);
    assert_eq!(record.state, i32::from(LaneWindowState::Sealing));
    // Its seal: an index object that lists nothing.
    compactor.work().await.unwrap();
    let record = setup.lane_window(&lane, 0);
    assert_eq!(record.state, i32::from(LaneWindowState::Sealed));
    let name = record.index.unwrap();
    let whole = setup.files.whole_object(&name).await.unwrap();
    let directory = index_directory(&whole).unwrap();
    assert_eq!((directory.files.len(), directory.partitions.len()), (0, 0));
    assert_eq!(setup.fake.keys(b"lo/"), Vec::<Vec<u8>>::new());
    assert_eq!(setup.jobs().await, []);
    assert_eq!(entries(&setup, partition).len(), 2, "left as they are");
}
