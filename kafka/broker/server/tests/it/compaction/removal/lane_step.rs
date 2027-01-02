//! The lane step: a sealed lane-window that every partition in it has let go of has its lane
//! files and its index object queued to be deleted, and its record deleted.
use super::retention::{cluster, set_start};
use crate::common::{recorder, value};
use crate::compaction::reads::rows::settle;
use crate::compaction::{Setup, WINDOW, at, batch, fast};
use futures::future::join;
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_server::compaction::Planner;
use mds_kafka_broker_storage::files::index_object;
use mds_kafka_broker_storage::keys::dead_object_at;
use mds_kafka_broker_storage::kv::{Cond, delete, put};
use mds_kafka_broker_storage::values::{
    LaneFileValue, LaneWindowState, LaneWindowValue, RangeValue, RangesValue, encode_counter,
};
use prost::Message as _;
use pulicat_proto::v1::Op;
use std::time::Duration;
use tokio::time::sleep;

/// A partition of a sealed lane-window, with the first and the last offset of each of its
/// ranges there.
type Block<'a> = (TopicPartition, &'a [(u64, u64)]);

/// Seals by hand the window `window` of the lane `lane`: its index object `ix/{lane}/{window}/830`
/// lists `files` lane files of job 812 and a block for each of `blocks`, and its record says
/// so, with the number of those blocks. The lane files themselves are not put.
pub async fn seal(setup: &Setup, lane: &str, window: u64, files: u32, blocks: &[Block<'_>]) {
    let files: Vec<LaneFileValue> = (0..files)
        .map(|number| LaneFileValue {
            job: 812,
            number,
            bytes: 100,
        })
        .collect();
    let block = |&(at, ranges): &Block<'_>| {
        let ranges = ranges.iter().map(|&(base, end)| RangeValue {
            len: 100,
            base,
            end,
            ..RangeValue::default()
        });
        let ranges = ranges.collect();
        (at, RangesValue { ranges })
    };
    let blocks: Vec<_> = blocks.iter().map(block).collect();
    let (object, _) = index_object(&files, &blocks);
    let index = format!("ix/{lane}/{window}/830");
    let record = LaneWindowValue {
        state: LaneWindowState::Sealed.into(),
        index: Some(index.clone()),
        index_bytes: object.len() as u64,
        index_partitions: u32::try_from(blocks.len()).unwrap(),
        ..LaneWindowValue::default()
    };
    setup.files.put_index(&index, object).await.unwrap();
    let key = format!("lw/{lane}/{window}");
    setup.fake.put(key.as_bytes(), &record.encode_to_vec());
}

/// The lane-windows that have a record.
fn records(setup: &Setup) -> Vec<String> {
    let keys = setup.fake.keys(b"lw/").into_iter();
    keys.map(|key| String::from_utf8(key).unwrap()).collect()
}

/// The names of the lane files and index objects queued to be deleted, in the order of the
/// queue. The level-0 files in the queues of the runs are not among them.
pub fn queued(setup: &Setup) -> Vec<String> {
    let keys = setup.fake.keys(b"gc/").into_iter();
    let named = keys.filter_map(|key| dead_object_at(&key));
    named.map(|(_, name)| name).collect()
}

/// `orders`-3 and `payments`-0, topics 17 and 19, in the sealed window 5907 of the lane `bf9`,
/// where they end at 1100 and 700.
async fn two_topics() -> (Setup, TopicPartition, TopicPartition) {
    let setup = cluster();
    let orders = at(setup.topic("orders", 4, &[]).await, 3);
    setup.fake.put(b"topics", &encode_counter(18));
    let payments = at(setup.topic("payments", 1, &[]).await, 0);
    assert_eq!((orders.topic, payments.topic), (TopicNum(17), TopicNum(19)));
    let blocks: [Block; 2] = [(orders, &[(1_000, 1_100)]), (payments, &[(600, 700)])];
    seal(&setup, "bf9", 5907, 75, &blocks).await;
    (setup, orders, payments)
}

#[tokio::test(start_paused = true)]
async fn a_lane_window_that_every_partition_has_passed_is_queued_and_its_record_deleted() {
    let (setup, orders, payments) = two_topics().await;
    set_start(&setup, orders, 1_100);
    set_start(&setup, payments, 700);
    let compactor = setup.compactor(0, Knobs::default());
    let read = setup.fake.version(b"lw/bf9/5907").unwrap();
    let before = setup.fake.submits().len();
    compactor.lane_step().await.unwrap();
    // Due one GC delay, 10 minutes, after the step.
    let due_ms = setup.fake.wall().now_ms() + 600_000;
    let queued = |name: String| {
        let key = format!("gc/{due_ms:020}/{name}").into_bytes();
        put(key, Vec::new(), Cond::Unconditional)
    };
    let files = (0..75).map(|number| format!("ln/bf9/5907/812/{number}"));
    let mut expected: Vec<Op> = files.map(queued).collect();
    expected.push(queued("ix/bf9/5907/830".to_owned()));
    expected.push(delete(b"lw/bf9/5907".to_vec(), Cond::Version(read)));
    assert_eq!(expected.len(), 77);
    assert_eq!(setup.fake.submits().split_off(before), [expected]);
    assert_eq!(records(&setup), Vec::<String>::new());
    // Nothing is deleted from S3 by the step.
    assert_eq!(setup.bucket.deletes().len(), 0);

    let before = setup.fake.submits().len();
    compactor.lane_step().await.unwrap();
    assert_eq!(
        setup.fake.submits().len(),
        before,
        "nothing is left to free"
    );
}

#[tokio::test(start_paused = true)]
async fn a_window_that_a_partition_holds_is_passed_over_and_later_ones_of_its_lane_are_freed() {
    let (setup, orders, payments) = two_topics().await;
    seal(&setup, "bf9", 5908, 2, &[(orders, &[(1_100, 1_200)])]).await;
    seal(&setup, "bf9", 5909, 2, &[(orders, &[(1_200, 1_300)])]).await;
    set_start(&setup, orders, 1_300);
    set_start(&setup, payments, 650);
    let compactor = setup.compactor(0, Knobs::default());
    compactor.lane_step().await.unwrap();
    assert_eq!(
        records(&setup),
        ["lw/bf9/5907"],
        "held by payments-0, at 650"
    );
    let freed = [
        "ix/bf9/5908/830",
        "ix/bf9/5909/830",
        "ln/bf9/5908/812/0",
        "ln/bf9/5908/812/1",
        "ln/bf9/5909/812/0",
        "ln/bf9/5909/812/1",
    ];
    assert_eq!(queued(&setup), freed);

    // Once the last partition lets go, it is freed too.
    set_start(&setup, payments, 700);
    compactor.lane_step().await.unwrap();
    assert_eq!(records(&setup), Vec::<String>::new());
    assert_eq!(queued(&setup).len(), 6 + 76);
}

#[tokio::test(start_paused = true)]
async fn a_lane_window_is_held_until_the_start_is_at_the_end_of_the_partitions_block() {
    let setup = cluster();
    let orders = at(setup.topic("orders", 4, &[]).await, 3);
    // Two runs of the partition in the window share one block, which ends at 1150.
    let runs: [Block; 1] = [(orders, &[(1_000, 1_050), (1_060, 1_150)])];
    seal(&setup, "bf9", 5907, 1, &runs).await;
    let compactor = setup.compactor(0, Knobs::default());
    // No start yet, the end of the first run, whose row retention deleted, and an offset
    // inside the second, as DeleteRecords leaves it.
    for start in [None, Some(1_050), Some(1_120)] {
        if let Some(start) = start {
            set_start(&setup, orders, start);
        }
        compactor.lane_step().await.unwrap();
        assert_eq!(records(&setup), ["lw/bf9/5907"], "the start is {start:?}");
        assert_eq!(queued(&setup), Vec::<String>::new());
    }
    set_start(&setup, orders, 1_150);
    compactor.lane_step().await.unwrap();
    assert_eq!(records(&setup), Vec::<String>::new());
    assert_eq!(queued(&setup), ["ix/bf9/5907/830", "ln/bf9/5907/812/0"]);
}

#[tokio::test(start_paused = true)]
async fn a_partition_of_a_deleted_topic_holds_nothing_and_an_empty_lane_window_is_freed() {
    let setup = cluster();
    let orders = at(setup.topic("orders", 4, &[]).await, 3);
    set_start(&setup, orders, 1_100);
    // Topic 99 is gone: nothing lists it. Every topic of the second window was gone when it
    // was closed out, so it has no file and no partition.
    let gone = at(TopicNum(99), 0);
    let blocks: [Block; 2] = [(orders, &[(1_000, 1_100)]), (gone, &[(0, 500)])];
    seal(&setup, "bf9", 5907, 1, &blocks).await;
    seal(&setup, "bs2", 5907, 0, &[]).await;
    let compactor = setup.compactor(0, Knobs::default());
    compactor.lane_step().await.unwrap();
    assert_eq!(records(&setup), Vec::<String>::new());
    let freed = ["ix/bf9/5907/830", "ix/bs2/5907/830", "ln/bf9/5907/812/0"];
    assert_eq!(queued(&setup), freed);
}

#[tokio::test(start_paused = true)]
async fn a_lane_window_that_is_not_sealed_is_never_freed_and_the_topics_are_read_after_it() {
    let setup = cluster();
    let states = [
        LaneWindowState::Open,
        LaneWindowState::Merged,
        LaneWindowState::Sealing,
    ];
    for (window, state) in (5907..).zip(states) {
        let record = LaneWindowValue {
            state: state.into(),
            index: Some(format!("ix/bf9/{window}/830")),
            ..LaneWindowValue::default()
        };
        let key = format!("lw/bf9/{window}");
        setup.fake.put(key.as_bytes(), &record.encode_to_vec());
    }
    let compactor = setup.compactor(0, Knobs::default());
    let before = setup.fake.scanned().len();
    compactor.lane_step().await.unwrap();
    assert_eq!(records(&setup).len(), 3);
    assert_eq!(setup.fake.keys(b"gc/").len(), 0);
    assert_eq!(setup.bucket.reads().len(), 0);
    // A topic that is listed after the lane-windows cannot be missing from one of them: one
    // that is created later is in no window sealed before.
    let scanned = setup.fake.scanned().split_off(before);
    assert_eq!(scanned, [b"lw/".to_vec(), b"t/".to_vec()]);
}

/// The GETs of the bucket after its first `before`, by the name of the object.
fn gets(setup: &Setup, before: usize) -> Vec<String> {
    let reads = setup.bucket.reads().split_off(before).into_iter();
    reads.map(|(name, _)| name).collect()
}

#[tokio::test(start_paused = true)]
async fn a_directory_is_read_with_one_get_and_kept_and_one_that_cannot_be_read_is_tried_again() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let failures = || value(&metrics, "kafka_compaction_job_failures_total");
    let setup = cluster();
    let orders = at(setup.topic("orders", 4, &[]).await, 3);
    for (window, end) in [(5907, 1_100), (5908, 1_200), (5909, 1_300)] {
        seal(&setup, "bf9", window, 1, &[(orders, &[(end - 100, end)])]).await;
    }
    setup.bucket.unreadable_object("c1/ix/bf9/5908/830", true);
    let compactor = setup.compactor(0, Knobs::default());
    compactor.lane_step().await.unwrap();
    let all = [5907, 5908, 5909].map(|window| format!("c1/ix/bf9/{window}/830"));
    assert_eq!(gets(&setup, 0), all, "one whole GET each, the oldest first");
    let sizes = setup.bucket.reads().into_iter().map(|(_, range)| range);
    let stored = setup.bucket.object(&all[0]).await.unwrap().len() as u64;
    assert_eq!(sizes.collect::<Vec<_>>()[0], 0..stored);
    assert_eq!(
        records(&setup).len(),
        3,
        "all are held: the log starts at 0"
    );
    assert!((failures() - 1.0).abs() < 0.5, "{} failures", failures());

    // The next step reads only the one it does not hold, and frees the others past it.
    set_start(&setup, orders, 1_300);
    let before = setup.bucket.reads().len();
    compactor.lane_step().await.unwrap();
    assert_eq!(gets(&setup, before), [all[1].clone()]);
    assert_eq!(records(&setup), ["lw/bf9/5908"]);
    assert!((failures() - 2.0).abs() < 0.5, "{} failures", failures());

    setup.bucket.unreadable_object("c1/ix/bf9/5908/830", false);
    let before = setup.bucket.reads().len();
    compactor.lane_step().await.unwrap();
    assert_eq!(gets(&setup, before), [all[1].clone()]);
    assert_eq!(records(&setup), Vec::<String>::new());
    assert!((failures() - 2.0).abs() < 0.5, "{} failures", failures());
}

#[tokio::test(start_paused = true)]
async fn a_step_reads_256_directories_the_oldest_windows_first_and_the_rest_in_the_next() {
    let setup = cluster();
    for window in 0..300 {
        seal(&setup, "bf9", window, 0, &[]).await;
    }
    let compactor = setup.compactor(0, Knobs::default());
    compactor.lane_step().await.unwrap();
    let read = gets(&setup, 0);
    let oldest: Vec<String> = (0..256)
        .map(|window| format!("c1/ix/bf9/{window}/830"))
        .collect();
    assert_eq!(read, oldest);
    let mut left: Vec<String> = (256..300)
        .map(|window| format!("lw/bf9/{window}"))
        .collect();
    left.sort();
    assert_eq!(records(&setup), left);

    compactor.lane_step().await.unwrap();
    assert_eq!(gets(&setup, 256).len(), 44);
    assert_eq!(records(&setup), Vec::<String>::new());
    assert_eq!(setup.fake.keys(b"gc/").len(), 300);
}

/// Writes into the record of the window `window` of the lane `bf9` that the directory its seal
/// wrote lists `partitions` partitions.
fn said(setup: &Setup, window: u64, partitions: u32) {
    let mut record = setup.lane_window("bf9", window);
    record.index_partitions = partitions;
    let key = format!("lw/bf9/{window}");
    setup.fake.put(key.as_bytes(), &record.encode_to_vec());
}

#[tokio::test(start_paused = true)]
async fn a_lane_window_whose_directory_is_not_the_one_its_seal_wrote_is_counted_and_not_freed() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let failures = || value(&metrics, "kafka_compaction_job_failures_total");
    let (setup, orders, payments) = two_topics().await;
    set_start(&setup, orders, 1_100);
    set_start(&setup, payments, 700);
    // The seals of two later windows each wrote a directory of two partitions. The index object
    // of one now reads as a directory of none, and that of the other as one partition of a
    // topic that no topic has the number of.
    let gone = at(TopicNum(99), 0);
    seal(&setup, "bf9", 5908, 3, &[]).await;
    seal(&setup, "bf9", 5909, 3, &[(gone, &[(0, 500)])]).await;
    said(&setup, 5908, 2);
    said(&setup, 5909, 2);
    // Every topic of the last window was gone at its closeout: it has no file and no partition.
    seal(&setup, "bs2", 5910, 0, &[]).await;
    let compactor = setup.compactor(0, Knobs::default());
    compactor.lane_step().await.unwrap();
    assert_eq!(records(&setup), ["lw/bf9/5908", "lw/bf9/5909"]);
    assert_eq!(
        queued(&setup).len(),
        76 + 1,
        "the first window, and the empty one"
    );
    assert!((failures() - 2.0).abs() < 0.5, "{} failures", failures());

    // The two are read again at each step, and one is freed once its directory is the one that
    // its record says.
    let before = setup.bucket.reads().len();
    compactor.lane_step().await.unwrap();
    assert_eq!(gets(&setup, before).len(), 2);
    assert_eq!(records(&setup).len(), 2);
    assert!((failures() - 4.0).abs() < 0.5, "{} failures", failures());
    said(&setup, 5908, 0);
    compactor.lane_step().await.unwrap();
    assert_eq!(records(&setup), ["lw/bf9/5909"]);
    assert_eq!(setup.bucket.deletes().len(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_window_that_a_seal_ended_says_the_partitions_of_its_directory_and_is_freed() {
    let mut setup = cluster();
    let orders = setup.topic("orders", 4, &[]).await;
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    let both = [0, 3].map(|partition| (at(orders, partition), 10, batch(10, 300)));
    setup.split(&compactor, &mut planner, &both).await;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    let sealed = setup.lane_window("bf0", 0);
    assert_eq!(sealed.state, i32::from(LaneWindowState::Sealed));
    assert_eq!(sealed.index_partitions, 2);

    for partition in [0, 3] {
        set_start(&setup, at(orders, partition), 10);
    }
    compactor.lane_step().await.unwrap();
    assert_eq!(records(&setup), Vec::<String>::new());
    assert_eq!(
        queued(&setup).len(),
        2,
        "its lane file and its index object"
    );
}

#[tokio::test(start_paused = true)]
async fn a_record_that_does_not_decode_is_counted_and_the_other_lane_windows_are_still_freed() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let failures = || value(&metrics, "kafka_compaction_job_failures_total");
    let (setup, orders, payments) = two_topics().await;
    set_start(&setup, orders, 1_100);
    set_start(&setup, payments, 700);
    setup.fake.put(b"lw/bf9/5906", b"\xff not a record");
    let compactor = setup.compactor(0, Knobs::default());
    let stepped = compactor.lane_step().await;
    let Ok(()) = stepped else {
        panic!("expected the step to go on, got {stepped:?}");
    };
    assert_eq!(records(&setup), ["lw/bf9/5906"]);
    assert_eq!(queued(&setup).len(), 76);
    assert!((failures() - 1.0).abs() < 0.5, "{} failures", failures());
}

/// The index objects of the windows `windows` of the lane `bf9`, as the bucket names them.
fn indexes(windows: std::ops::Range<u64>) -> Vec<String> {
    let named = windows.map(|window| format!("c1/ix/bf9/{window}/830"));
    named.collect()
}

#[tokio::test(start_paused = true)]
async fn a_step_makes_256_reads_and_tries_what_it_never_read_before_what_failed_before() {
    let setup = cluster();
    for window in 0..600 {
        seal(&setup, "bf9", window, 0, &[]).await;
    }
    // The index objects of the 300 oldest windows cannot be read.
    for name in indexes(0..300) {
        setup.bucket.unreadable_object(&name, true);
    }
    let compactor = setup.compactor(0, Knobs::default());
    compactor.lane_step().await.unwrap();
    assert_eq!(
        gets(&setup, 0),
        indexes(0..256),
        "256 reads, which all fail"
    );
    assert_eq!(records(&setup).len(), 600);

    // The next step reads those it has not tried: 44 that fail, and 212 that it frees.
    compactor.lane_step().await.unwrap();
    assert_eq!(gets(&setup, 256), indexes(256..512));
    assert_eq!(records(&setup).len(), 600 - 212);

    // Then the last 88, and after them the oldest of those that failed before.
    compactor.lane_step().await.unwrap();
    let third = [indexes(512..600), indexes(0..168)].concat();
    assert_eq!(gets(&setup, 512), third);
    let mut left: Vec<String> = (0..300).map(|window| format!("lw/bf9/{window}")).collect();
    left.sort();
    assert_eq!(records(&setup), left);
}

#[tokio::test(start_paused = true)]
async fn while_s3_gives_no_object_a_step_makes_256_reads_and_no_more() {
    let setup = cluster();
    for window in 0..300 {
        seal(&setup, "bf9", window, 0, &[]).await;
    }
    setup.bucket.unreadable(true);
    let compactor = setup.compactor(0, Knobs::default());
    compactor.lane_step().await.unwrap();
    assert_eq!(gets(&setup, 0), indexes(0..256));
    // The 44 that it has not tried, and then the oldest 212 again.
    compactor.lane_step().await.unwrap();
    let second = [indexes(256..300), indexes(0..212)].concat();
    assert_eq!(gets(&setup, 256), second);
    assert_eq!(records(&setup).len(), 300);

    // Once S3 answers, every lane-window is read and freed within two steps.
    setup.bucket.unreadable(false);
    compactor.lane_step().await.unwrap();
    assert_eq!(gets(&setup, 512), indexes(0..256));
    compactor.lane_step().await.unwrap();
    assert_eq!(gets(&setup, 768), indexes(256..300));
    assert_eq!(records(&setup), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn two_planners_that_free_a_lane_window_of_150_objects_both_pass_its_first_page_and_one_ends()
{
    let setup = cluster();
    let orders = at(setup.topic("orders", 4, &[]).await, 3);
    seal(&setup, "bf9", 5907, 149, &[(orders, &[(1_000, 1_100)])]).await;
    set_start(&setup, orders, 1_100);
    let first = setup.compactor(0, Knobs::default());
    let second = setup.compactor(1, Knobs::default());
    // Each Submit is applied a second after it is sent, and the second planner starts half a
    // second after the first: its first page finds the record, and its last does not.
    setup.fake.slow_commits(Duration::from_secs(1));
    let before = setup.fake.submits().len();
    let late = async {
        sleep(Duration::from_millis(500)).await;
        second.lane_step().await
    };
    let (one, other) = join(first.lane_step(), late).await;
    one.unwrap();
    other.unwrap();
    let submits = setup.submits_after(before);
    let sizes: Vec<usize> = submits.iter().map(Vec::len).collect();
    assert_eq!(sizes, [100, 100, 52, 52]);
    assert_eq!(submits[0][99], "check lw/bf9/5907");
    assert_eq!(submits[2][51], "delete lw/bf9/5907");
    assert_eq!(records(&setup), Vec::<String>::new());
    // The 99 objects of the first page are queued by both, due half a second apart, and the
    // other 51 by the planner whose last Submit found the record.
    assert_eq!(setup.fake.keys(b"gc/").len(), 99 + 99 + 51);
}
