//! The jobs of compaction in the tables: the plan of a split, the writes of the worker that holds
//! it, its entries, the finish in the order of the ingest sequence, and the takeover of a job whose
//! holder is gone.
use crate::common::{EPOCH_MS, Fake, Fault, counting};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, NodeId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::{JobId, Lane, Window};
use mds_kafka_broker_storage::compaction::{
    Compaction, Job, LaneFile, LastJob, Output, PartitionLane, Work, entries_in_one_submit,
};
use mds_kafka_broker_storage::garbage::Garbage;
use mds_kafka_broker_storage::kv::{Cond, StoreError, check, delete, put};
use mds_kafka_broker_storage::values::{
    EntryValue, JobKind, JobState, JobValue, LaneFileValue, LaneValue, LaneWindowState,
    LaneWindowValue, OutputValue, UnreadValue, encode_counter,
};
use prost::Message as _;
use pulicat_proto::v1::{Op, Version};
use std::time::Duration;

pub const LEASE_MS: u64 = EPOCH_MS + 30_000;

/// Ten minutes after the start.
pub const DUE_MS: u64 = EPOCH_MS + 600_000;

const OUTPUT: &str = "ln/bf9/5907/812/0";

pub const SPLIT: Work = Work::Split {
    first: IngestSeq(8701),
    last: IngestSeq(8900),
    floor: Window(0),
    ceiling: Window(0),
};

/// `orders`-3.
pub const ORDERS: TopicPartition = TopicPartition {
    topic: TopicNum(17),
    partition: 3,
};

pub fn compaction(fake: &Fake) -> Compaction {
    Compaction::new(fake.kv(Duration::from_secs(1), counting()))
}

#[track_caller]
pub fn lane(name: &str) -> Lane {
    name.parse().unwrap()
}

/// A fake with the watermark at 8700 and `last` as the last job number given out.
pub fn fake(last: u64) -> Fake {
    let fake = Fake::default();
    fake.put(b"pl/wm", &encode_counter(8700));
    fake.put(b"jobs", &encode_counter(last));
    fake
}

#[track_caller]
pub fn version(fake: &Fake, key: &str) -> Version {
    let version = fake.version(key.as_bytes());
    version.unwrap_or_else(|| panic!("no key {key}"))
}

#[track_caller]
pub fn stored<T: prost::Message + Default>(fake: &Fake, key: &str) -> T {
    let value = fake.value(key.as_bytes());
    let value = value.unwrap_or_else(|| panic!("no key {key}"));
    T::decode(value.as_slice()).unwrap()
}

/// The ops of a submit attempted after the first `before`, which must be the only one.
#[track_caller]
pub fn only_submit(fake: &Fake, before: usize) -> Vec<Op> {
    let mut submits = fake.submits().split_off(before);
    assert_eq!(submits.len(), 1, "submits");
    submits.remove(0)
}

pub fn put_at(key: &str, value: Vec<u8>, version: Version) -> Op {
    put(key.into(), value, Cond::Version(version))
}

pub fn put_new(key: &str, value: Vec<u8>) -> Op {
    put(key.into(), value, Cond::Absent)
}

/// A put whatever the key holds.
pub fn set(key: &str, value: Vec<u8>) -> Op {
    put(key.into(), value, Cond::Unconditional)
}

/// The record of the split of records 8701 to 8900, held by node 3 and just planned.
fn planned() -> JobValue {
    JobValue {
        kind: JobKind::Split.into(),
        first_seq: 8701,
        last_seq: 8900,
        node_id: 3,
        lease_ms: LEASE_MS,
        state: JobState::Reserved.into(),
        ..JobValue::default()
    }
}

/// Plans the split of `work` for node 3, with the lanes given.
pub async fn plan_of(compaction: &Compaction, work: Work, lanes: &[PartitionLane]) -> Option<Job> {
    let last = compaction.jobs().await.unwrap().last;
    let planned = compaction.plan(last, work, NodeId(3), LEASE_MS, lanes);
    planned.await.unwrap()
}

async fn plan_split(compaction: &Compaction) -> Job {
    plan_of(compaction, SPLIT, &[]).await.unwrap()
}

fn output() -> Output {
    Output {
        name: OUTPUT.to_owned(),
        upload_id: Some("upload-1".to_owned()),
        bytes: 0,
    }
}

/// Reserves [`OUTPUT`] for `job` and marks it written.
async fn written(compaction: &Compaction, job: &Job) -> Job {
    let reserved = compaction.reserve(job, vec![output()]).await.unwrap();
    let written = compaction.written(&reserved.unwrap()).await.unwrap();
    written.unwrap()
}

pub async fn done(compaction: &Compaction, job: &Job) -> Job {
    let written = written(compaction, job).await;
    compaction.done(&written).await.unwrap().unwrap()
}

/// The 200 level-0 files of run 42 that a split copied.
pub fn files() -> Vec<FileName> {
    let file = |seq| FileName {
        run: RunId(42),
        seq,
    };
    (1..=200).map(file).collect()
}

fn queued(file: FileName) -> Op {
    let key = format!("gc/{}/{DUE_MS:020}/{}", file.run.0, file.seq);
    set(&key, Vec::new())
}

pub fn lane_file(job: u64, bytes: u64) -> LaneFile {
    LaneFile {
        job: JobId(job),
        number: 0,
        bytes,
    }
}

pub fn lane_file_value(job: u64, bytes: u64) -> LaneFileValue {
    LaneFileValue {
        job,
        number: 0,
        bytes,
    }
}

#[tokio::test(start_paused = true)]
async fn a_plan_puts_the_new_lanes_record_before_the_submit_that_creates_the_job() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(8700));
    assert_eq!(compaction.lanes(&[ORDERS]).await.unwrap(), []);
    let (jobs_at, wm_at) = (version(&fake, "jobs"), version(&fake, "pl/wm"));
    let new_lane = PartitionLane {
        at: ORDERS,
        lane: lane("bf9"),
        rate: 3_145_728,
        before: None,
        since: IngestSeq(0),
        version: None,
    };
    let job = plan_of(&compaction, SPLIT, &[new_lane]).await.unwrap();

    let lane_value = LaneValue {
        lane: "bf9".to_owned(),
        rate: 3_145_728,
        ..LaneValue::default()
    };
    let expected = [
        vec![put_new("la/17/3", lane_value.encode_to_vec())],
        vec![
            put_at("jobs", encode_counter(812), jobs_at),
            put_new("jb/812", planned().encode_to_vec()),
            check("pl/wm".into(), Cond::Version(wm_at)),
        ],
    ];
    assert_eq!(fake.submits(), expected);
    assert_eq!((job.id, job.work), (JobId(812), SPLIT));
    assert_eq!(job.version, version(&fake, "jb/812"));
    assert_eq!(compaction.jobs().await.unwrap().jobs, [job]);
    let written = PartitionLane {
        version: fake.version(b"la/17/3"),
        ..new_lane
    };
    assert_eq!(compaction.lanes(&[ORDERS]).await.unwrap(), [written]);
}

#[tokio::test(start_paused = true)]
async fn the_second_of_two_planners_writes_nothing_and_finds_the_job_of_the_first() {
    let fake = fake(811);
    let (first, second) = (compaction(&fake), compaction(&fake));
    let read = |compaction: Compaction| async move { compaction.jobs().await.unwrap().last };
    let (a, b) = (read(first.clone()).await, read(second.clone()).await);
    let job = first.plan(a, SPLIT, NodeId(3), LEASE_MS, &[]).await;
    let job = job.unwrap().unwrap();
    let jobs_at = version(&fake, "jobs");
    let late = second.plan(b, SPLIT, NodeId(5), LEASE_MS, &[]).await;
    assert_eq!(late.unwrap(), None);
    assert_eq!(version(&fake, "jobs"), jobs_at);
    assert_eq!(fake.keys(b"jb/"), [b"jb/812"]);
    let again = second.jobs().await.unwrap();
    let last = LastJob {
        id: 812,
        version: Some(jobs_at),
        watermark: fake.version(b"pl/wm"),
    };
    assert_eq!((again.last, again.jobs), (last, vec![job]));
}

#[tokio::test(start_paused = true)]
async fn the_first_job_ever_is_number_1() {
    let fake = Fake::default();
    let compaction = compaction(&fake);
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(0));
    let job = plan_split(&compaction).await;
    assert_eq!(job.id, JobId(1));
    assert_eq!(only_submit(&fake, 0)[0], put_new("jobs", encode_counter(1)));
}

#[tokio::test(start_paused = true)]
async fn the_worker_reserves_its_outputs_marks_them_written_and_the_job_done() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let job = plan_split(&compaction).await;
    let output_value = OutputValue {
        name: OUTPUT.to_owned(),
        upload_id: Some("upload-1".to_owned()),
        bytes: 0,
    };
    let reserved_value = JobValue {
        outputs: vec![output_value],
        ..planned()
    };

    let (at, before) = (version(&fake, "jb/812"), fake.submits().len());
    let reserved = compaction.reserve(&job, vec![output()]).await.unwrap();
    let reserved = reserved.unwrap();
    let expected = put_at("jb/812", reserved_value.encode_to_vec(), at);
    assert_eq!(only_submit(&fake, before), [expected]);
    assert_eq!(reserved.version, version(&fake, "jb/812"));

    let after = compaction.written(&reserved).await.unwrap().unwrap();
    let value: JobValue = stored(&fake, "jb/812");
    assert_eq!(value.state, i32::from(JobState::Written));

    let after = compaction.done(&after).await.unwrap().unwrap();
    let done = JobValue {
        state: JobState::Done.into(),
        ..reserved_value
    };
    assert_eq!(stored::<JobValue>(&fake, "jb/812"), done);
    assert_eq!(compaction.jobs().await.unwrap().jobs, [after]);
}

#[tokio::test(start_paused = true)]
async fn a_renewed_lease_ends_later() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let job = plan_split(&compaction).await;
    let renewed = compaction.renew(&job, LEASE_MS + 10_000).await.unwrap();
    assert_eq!(renewed.unwrap().lease.until_ms, LEASE_MS + 10_000);
    let value: JobValue = stored(&fake, "jb/812");
    assert_eq!(value.lease_ms, LEASE_MS + 10_000);
    assert_eq!(compaction.renew(&job, LEASE_MS).await.unwrap(), None);
}

/// The entry of `orders`-3 in the split's lane file.
fn range_entry() -> EntryValue {
    EntryValue {
        object: OUTPUT.to_owned(),
        start: 14_680_064,
        len: 12_582_912,
        records: 12_000,
        max_timestamp_ms: 1_764_979_261_234,
        base: Some(1_188_000),
        ..EntryValue::default()
    }
}

#[tokio::test(start_paused = true)]
async fn entries_are_put_after_a_check_that_the_job_is_still_held() {
    let fake = fake(811);
    fake.put(b"t/17", b"orders");
    let compaction = compaction(&fake);
    let job = plan_split(&compaction).await;
    let entry = (ORDERS, 1_200_000, range_entry());
    let (at, before) = (version(&fake, "jb/812"), fake.submits().len());
    let put = compaction.put_entries(&job, std::slice::from_ref(&entry));
    assert!(put.await.unwrap());
    let key = "d/17/3/l/00000000000001200000";
    let expected = [
        check("jb/812".into(), Cond::Version(at)),
        check("t/17".into(), Cond::Exists),
        set(key, range_entry().encode_to_vec()),
    ];
    assert_eq!(only_submit(&fake, before), expected);

    // 98 entries of one topic and the two checks are the 100 ops of one Submit.
    let most: Vec<_> = (1..=99).map(|end| (ORDERS, end, range_entry())).collect();
    assert_eq!(entries_in_one_submit(&most), 98);
    let most = &most[..98];
    assert!(compaction.put_entries(&job, most).await.unwrap());

    compaction.renew(&job, LEASE_MS).await.unwrap().unwrap();
    let late = (ORDERS, 1_212_000, range_entry());
    let late = [late];
    assert!(!compaction.put_entries(&job, &late).await.unwrap());
    assert_eq!(fake.value(b"d/17/3/l/00000000000001212000"), None);
}

#[tokio::test(start_paused = true)]
async fn a_done_split_is_finished_in_three_submits_and_the_last_moves_the_watermark() {
    let fake = fake(811);
    let file = LaneWindowValue {
        files: vec![lane_file_value(700, 5)],
        ..LaneWindowValue::default()
    };
    fake.put(b"lw/bs2/5907", &file.encode_to_vec());
    fake.put(b"w/42/17", b"as committed");
    let committed = version(&fake, "w/42/17");
    let compaction = compaction(&fake);
    let first = plan_split(&compaction).await;
    let job = done(&compaction, &first).await;
    let (job_at, wm_at) = (version(&fake, "jb/812"), version(&fake, "pl/wm"));
    let lw_at = version(&fake, "lw/bs2/5907");
    let before = fake.submits().len();
    let lane_files = [
        (lane("bs2"), Window(5907), lane_file(812, 40_960)),
        (lane("bf9"), Window(5907), lane_file(812, 12_582_912)),
    ];
    let all = files();
    let finished = compaction.finish_split(&job, &all, DUE_MS, &lane_files, Window(5907));
    assert!(finished.await.unwrap());

    let new = LaneWindowValue {
        state: LaneWindowState::Open.into(),
        files: vec![lane_file_value(812, 12_582_912)],
        ..LaneWindowValue::default()
    };
    let grown = LaneWindowValue {
        files: vec![lane_file_value(700, 5), lane_file_value(812, 40_960)],
        ..LaneWindowValue::default()
    };
    let held = || check("jb/812".into(), Cond::Version(job_at));
    let page = |files: &[FileName]| {
        let queued = files.iter().map(|&file| queued(file));
        std::iter::once(held()).chain(queued).collect::<Vec<_>>()
    };
    // The lane-windows go first, a new one with its key among those that are not sealed.
    let mut first = page(&all[..96]);
    first.splice(
        1..1,
        [
            put_new("lw/bf9/5907", new.encode_to_vec()),
            set("lo/00000000000000005907/bf9", Vec::new()),
            put_at("lw/bs2/5907", grown.encode_to_vec(), lw_at),
        ],
    );
    // Pulicat refuses a Submit that names one key twice, so the delete of the job is its check.
    let mut last: Vec<Op> = all[195..].iter().map(|&file| queued(file)).collect();
    last.extend([
        put_at("pl/wm", encode_counter(8900), wm_at),
        set("pl/w", encode_counter(5907)),
        delete("jb/812".into(), Cond::Version(job_at)),
    ]);
    let submits = fake.submits().split_off(before);
    assert_eq!(submits, [first, page(&all[96..195]), last]);
    assert_eq!(fake.keys(b"gc/42/").len(), 200);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(8900));
    assert_eq!(fake.keys(b"w/"), [b"w/42/17"]);
    assert_eq!(version(&fake, "w/42/17"), committed);
}

#[tokio::test(start_paused = true)]
async fn a_split_that_is_done_waits_for_the_splits_before_it() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let first = plan_split(&compaction).await;
    let second = Work::Split {
        first: IngestSeq(8901),
        last: IngestSeq(9100),
        floor: Window(0),
        ceiling: Window(0),
    };
    let second = plan_of(&compaction, second, &[]).await.unwrap();
    let second = done(&compaction, &second).await;
    let finish = |job: Job| {
        let compaction = compaction.clone();
        async move {
            let finished = compaction.finish_split(&job, &[], DUE_MS, &[], Window(0));
            finished.await.unwrap()
        }
    };
    let before = fake.submits().len();
    assert!(!finish(second.clone()).await, "813 before 812");
    let value: JobValue = stored(&fake, "jb/813");
    assert_eq!(value.state, i32::from(JobState::Done));
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(8700));
    assert!(!finish(first.clone()).await, "812 is not done");
    assert_eq!(fake.submits().len(), before);

    let first = done(&compaction, &first).await;
    assert!(finish(first).await);
    assert!(finish(second).await);
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(9100));
}

#[tokio::test(start_paused = true)]
async fn a_job_not_yet_written_is_abandoned_for_a_new_one_and_then_cleared() {
    let fake = fake(812);
    let compaction = compaction(&fake);
    let job = plan_split(&compaction).await;
    let bare = Output {
        name: "ln/bf9/5907/813/1".to_owned(),
        upload_id: None,
        bytes: 0,
    };
    let old = compaction.reserve(&job, vec![output(), bare]).await;
    let old = old.unwrap().unwrap();
    let mut abandoned: JobValue = stored(&fake, "jb/813");
    abandoned.state = JobState::Abandoned.into();
    // The last number given out is 813, and the job replaced is 813.
    let (counter_at, job_at) = (version(&fake, "jobs"), version(&fake, "jb/813"));
    let before = fake.submits().len();
    let new = compaction.replace(&old, NodeId(5), LEASE_MS + 1);
    let new = new.await.unwrap().unwrap();
    let value = JobValue {
        node_id: 5,
        lease_ms: LEASE_MS + 1,
        ..planned()
    };
    let expected = [
        put_at("jobs", encode_counter(814), counter_at),
        put_at("jb/813", abandoned.encode_to_vec(), job_at),
        put_new("jb/814", value.encode_to_vec()),
    ];
    assert_eq!(only_submit(&fake, before), expected);
    assert_eq!((new.id, new.work, new.outputs), (JobId(814), SPLIT, vec![]));
    assert_eq!(compaction.written(&old).await.unwrap(), None);
    let again = compaction.replace(&old, NodeId(6), LEASE_MS);
    assert_eq!(again.await.unwrap(), None);
    assert_eq!(fake.keys(b"gc/"), Vec::<Vec<u8>>::new());

    let left = compaction.jobs().await.unwrap().jobs.remove(0);
    assert_eq!((left.id, left.state), (JobId(813), JobState::Abandoned));
    let before = fake.submits().len();
    assert!(compaction.clear(&left, DUE_MS).await.unwrap());
    let expected = [
        set(&format!("gc/{DUE_MS:020}/{OUTPUT}"), b"upload-1".to_vec()),
        set(&format!("gc/{DUE_MS:020}/ln/bf9/5907/813/1"), Vec::new()),
        delete("jb/813".into(), Cond::Version(left.version)),
    ];
    assert_eq!(only_submit(&fake, before), expected);
    assert_eq!(fake.keys(b"jb/"), [b"jb/814"]);
    assert!(!compaction.clear(&left, DUE_MS).await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn a_written_job_is_taken_over_with_a_higher_epoch() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let first = plan_split(&compaction).await;
    let job = written(&compaction, &first).await;
    let (at, before) = (version(&fake, "jb/812"), fake.submits().len());
    let taken = compaction.take_over(&job, NodeId(5), LEASE_MS + 1).await;
    let taken = taken.unwrap().unwrap();
    assert_eq!((taken.lease.node, taken.lease.epoch), (NodeId(5), 1));
    assert_eq!(taken.outputs, [output()]);
    let mut value: JobValue = stored(&fake, "jb/812");
    assert_eq!(
        only_submit(&fake, before),
        [put_at("jb/812", value.encode_to_vec(), at)]
    );
    assert_eq!((value.node_id, value.epoch), (5, 1));
    value.outputs.clear();
    let unchanged = JobValue {
        node_id: 5,
        epoch: 1,
        lease_ms: LEASE_MS + 1,
        state: JobState::Written.into(),
        ..planned()
    };
    assert_eq!(value, unchanged);
    assert_eq!(compaction.done(&job).await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn each_failed_read_of_a_file_is_counted_in_the_job() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let mut job = plan_split(&compaction).await;
    for attempts in 1..=3 {
        let failed = compaction.failed_read(&job, IngestSeq(8703)).await;
        job = failed.unwrap().unwrap();
        assert_eq!(job.unread, [(IngestSeq(8703), attempts)]);
        let value: JobValue = stored(&fake, "jb/812");
        let unread = UnreadValue {
            seq: 8703,
            attempts,
        };
        assert_eq!(value.unread, [unread]);
    }
    let failed = compaction.failed_read(&job, IngestSeq(8710)).await;
    let job = failed.unwrap().unwrap();
    let both = [(IngestSeq(8703), 3), (IngestSeq(8710), 1)];
    assert_eq!(job.unread, both);
    // A job that replaces it does not start the count again.
    let new = compaction.replace(&job, NodeId(5), LEASE_MS).await;
    assert_eq!(new.unwrap().unwrap().unread, both);
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_has_entries_that_point_at_it_and_is_not_queued() {
    let fake = fake(811);
    fake.put(b"t/17", b"orders");
    let compaction = compaction(&fake);
    let job = plan_split(&compaction).await;
    let entry = EntryValue {
        object: "wal/42/19".to_owned(),
        start: 20_480,
        len: 12_288,
        records: 30,
        base: Some(1200),
        period: 5907,
        left_in_lane: Some("bf9".to_owned()),
        ..EntryValue::default()
    };
    let entries = [(ORDERS, 1230, entry.clone())];
    let put = compaction.put_entries(&job, &entries);
    assert!(put.await.unwrap());
    let key = "d/17/3/l/00000000000000001230";
    assert_eq!(stored::<EntryValue>(&fake, key), entry);

    let job = done(&compaction, &job).await;
    let copied = [18, 20].map(|seq| FileName {
        run: RunId(42),
        seq,
    });
    let finished = compaction.finish_split(&job, &copied, DUE_MS, &[], Window(0));
    assert!(finished.await.unwrap());
    let queued = [18, 20].map(|seq| format!("gc/42/{DUE_MS:020}/{seq}").into_bytes());
    assert_eq!(fake.keys(b"gc/"), queued);
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(8900));
}

#[tokio::test(start_paused = true)]
async fn the_next_plan_puts_a_changed_lane_over_the_version_read() {
    let fake = fake(811);
    let old = LaneValue {
        lane: "bf9".to_owned(),
        rate: 3_145_728,
        ..LaneValue::default()
    };
    fake.put(b"la/17/3", &old.encode_to_vec());
    let compaction = compaction(&fake);
    // More partitions than one read holds.
    let asked: Vec<_> = (0..=100)
        .map(|partition| TopicPartition {
            partition,
            ..ORDERS
        })
        .collect();
    let read = compaction.lanes(&asked).await.unwrap();
    let [was] = read[..] else {
        panic!("expected one lane, read {read:?}");
    };
    assert_eq!((was.at, was.lane), (ORDERS, lane("bf9")));
    let changed = PartitionLane {
        lane: lane("af9"),
        ..was
    };
    let at = version(&fake, "la/17/3");
    plan_of(&compaction, SPLIT, &[changed]).await.unwrap();
    let new = LaneValue {
        lane: "af9".to_owned(),
        ..old
    };
    assert_eq!(
        only_submit(&fake, 0)[2],
        put_at("la/17/3", new.encode_to_vec(), at)
    );
    assert_eq!(stored::<LaneValue>(&fake, "la/17/3"), new);
}

#[tokio::test(start_paused = true)]
async fn the_jobs_of_a_lane_window_are_read_back_as_planned() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let (lane, window) = (lane("bs2"), Window(5907));
    for work in [Work::Closeout { lane, window }, Work::Seal { lane, window }] {
        let job = plan_of(&compaction, work, &[]).await.unwrap();
        let read = compaction.jobs().await.unwrap().jobs;
        assert!(read.contains(&job), "{read:?} has no {job:?}");
        assert_eq!(job.work, work);
    }
}

/// A partition of `orders` with no lane record yet.
fn unplaced(partition: u32) -> PartitionLane {
    PartitionLane {
        at: TopicPartition {
            partition,
            ..ORDERS
        },
        lane: lane("bs2"),
        rate: 1,
        before: None,
        since: IngestSeq(0),
        version: None,
    }
}

#[tokio::test(start_paused = true)]
async fn the_288_new_partitions_of_a_first_split_are_put_in_three_submits_before_the_job() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let lanes: Vec<_> = (0..288).map(unplaced).collect();
    let job = plan_of(&compaction, SPLIT, &lanes).await.unwrap();
    let submits = fake.submits();
    let sizes: Vec<_> = submits.iter().map(Vec::len).collect();
    assert_eq!(sizes, [100, 100, 88, 3]);
    assert_eq!(fake.keys(b"la/").len(), 288);
    assert_eq!(compaction.jobs().await.unwrap().jobs, [job]);
}

#[tokio::test(start_paused = true)]
async fn a_plan_cut_off_between_its_submits_writes_the_same_records_when_planned_again() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let lanes: Vec<_> = (0..288).map(unplaced).collect();
    let asked: Vec<_> = lanes.iter().map(|lane| lane.at).collect();
    // The second Submit of lane records holds partition 100, and is refused.
    fake.fault_writes_of(Some(b"la/17/100"), Fault::Refused);
    let last = compaction.jobs().await.unwrap().last;
    let planned = compaction.plan(last, SPLIT, NodeId(3), LEASE_MS, &lanes);
    let Err(StoreError::Rejected(_)) = planned.await else {
        panic!("expected the second submit to be refused");
    };
    fake.fault_writes_of(None, Fault::Refused);
    assert_eq!(fake.keys(b"la/").len(), 100);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());

    // The same lanes, as if none were written: nothing changes, and there is no job.
    assert_eq!(plan_of(&compaction, SPLIT, &lanes).await, None);
    assert_eq!(fake.keys(b"la/").len(), 100);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());

    let written = compaction.lanes(&asked).await.unwrap();
    assert_eq!(written.len(), 100);
    let rest = &lanes[100..];
    plan_of(&compaction, SPLIT, rest).await.unwrap();
    let read = compaction.lanes(&asked).await.unwrap();
    let records = |lanes: &[PartitionLane]| -> Vec<_> {
        lanes.iter().map(|l| (l.at, l.lane, l.rate)).collect()
    };
    assert_eq!(records(&read), records(&lanes));
    assert_eq!(fake.keys(b"jb/"), [b"jb/812"]);
}

#[tokio::test(start_paused = true)]
async fn a_plan_takes_97_changed_lanes_and_leaves_the_rest_to_the_next() {
    let fake = fake(811);
    let old = LaneValue {
        lane: "bf9".to_owned(),
        rate: 3_145_728,
        ..LaneValue::default()
    };
    let asked: Vec<_> = (0..99).map(|partition| unplaced(partition).at).collect();
    for partition in 0..99 {
        fake.put(
            format!("la/17/{partition}").as_bytes(),
            &old.encode_to_vec(),
        );
    }
    let compaction = compaction(&fake);
    let read = compaction.lanes(&asked).await.unwrap();
    let slower = |was: PartitionLane| PartitionLane { rate: 1, ..was };
    let changed: Vec<_> = read.into_iter().map(slower).collect();
    plan_of(&compaction, SPLIT, &changed).await.unwrap();
    assert_eq!(only_submit(&fake, 0).len(), 100);
    assert_eq!(stored::<LaneValue>(&fake, "la/17/96").rate, 1);
    assert_eq!(stored::<LaneValue>(&fake, "la/17/97"), old);
}

/// The lane-windows `bs2`/0 to `bs2`/119, each with one file of job 812.
fn many_lane_files() -> Vec<(Lane, Window, LaneFile)> {
    let file = |window| (lane("bs2"), Window(window), lane_file(812, 40_960));
    (1_000..1_120).map(file).collect()
}

#[track_caller]
fn assert_each_lists_the_file_once(fake: &Fake) {
    let keys = fake.keys(b"lw/");
    assert_eq!(keys.len(), 120);
    for key in keys {
        let key = String::from_utf8(key).unwrap();
        let value: LaneWindowValue = stored(fake, &key);
        assert_eq!(value.files, [lane_file_value(812, 40_960)], "{key}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_lane_windows_that_do_not_fit_beside_the_watermark_are_listed_before_it_moves() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let first = plan_split(&compaction).await;
    let job = done(&compaction, &first).await;
    let job_at = version(&fake, "jb/812");
    let before = fake.submits().len();
    let lane_files = many_lane_files();
    let finished = compaction.finish_split(&job, &[], DUE_MS, &lane_files, Window(1_119));
    assert!(finished.await.unwrap());
    let submits = fake.submits().split_off(before);
    let sizes: Vec<_> = submits.iter().map(Vec::len).collect();
    // A new lane-window is two ops, its record and its key among the unsealed, in one Submit.
    assert_eq!(sizes, [99, 99, 47]);
    let held = check("jb/812".into(), Cond::Version(job_at));
    assert_eq!(submits[0][0], held);
    assert_eq!(
        submits[2].last(),
        Some(&delete("jb/812".into(), Cond::Version(job_at)))
    );
    assert_eq!(fake.keys(b"lo/").len(), 120);
    assert_each_lists_the_file_once(&fake);
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(8900));
}

#[tokio::test(start_paused = true)]
async fn a_finish_sent_again_after_a_crash_lists_each_file_once() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let first = plan_split(&compaction).await;
    let job = done(&compaction, &first).await;
    let lane_files = many_lane_files();
    // The last Submit, which moves the watermark, never arrives.
    fake.lose_writes_of(Some(b"pl/wm"));
    let cut = compaction.finish_split(&job, &[], DUE_MS, &lane_files, Window(1_119));
    assert!(cut.await.is_err());
    fake.lose_writes_of(None);
    assert_eq!(fake.keys(b"lw/").len(), 98);
    assert_eq!(fake.keys(b"lo/").len(), 98);
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(8700));

    let before = fake.submits().len();
    let again = compaction.finish_split(&job, &[], DUE_MS, &lane_files, Window(1_119));
    assert!(again.await.unwrap());
    // Only the 22 lane-windows not listed yet, the watermark, its window and the job.
    assert_eq!(only_submit(&fake, before).len(), 47);
    assert_each_lists_the_file_once(&fake);
    assert_eq!(fake.keys(b"lo/").len(), 120);
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(8900));
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
}

#[tokio::test(start_paused = true)]
async fn a_replaced_job_with_250_outputs_is_cleared_in_three_submits_and_the_last_deletes_it() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let job = plan_split(&compaction).await;
    let named = |k| Output {
        name: format!("ln/bs2/5907/812/{k}"),
        upload_id: None,
        bytes: 0,
    };
    let outputs = (0..250).map(named).collect();
    let job = compaction.reserve(&job, outputs).await.unwrap().unwrap();
    let new = compaction.replace(&job, NodeId(5), LEASE_MS).await;
    new.unwrap().unwrap();
    let left = compaction.jobs().await.unwrap().jobs;
    let left = left.into_iter().find(|job| job.id == JobId(812)).unwrap();
    let before = fake.submits().len();
    assert!(compaction.clear(&left, DUE_MS).await.unwrap());

    let queued = |k| set(&format!("gc/{DUE_MS:020}/ln/bs2/5907/812/{k}"), Vec::new());
    let held = || check("jb/812".into(), Cond::Version(left.version));
    let page = |ks: std::ops::Range<u32>| -> Vec<Op> {
        std::iter::once(held()).chain(ks.map(queued)).collect()
    };
    let mut last: Vec<Op> = (198..250).map(queued).collect();
    last.push(delete("jb/812".into(), Cond::Version(left.version)));
    let submits = fake.submits().split_off(before);
    assert_eq!(submits, [page(0..99), page(99..198), last]);
    assert_eq!(fake.keys(b"gc/").len(), 250);
}

#[tokio::test(start_paused = true)]
async fn a_job_keeps_the_floor_of_its_split_and_the_bytes_of_its_outputs() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let work = Work::Split {
        first: IngestSeq(8701),
        last: IngestSeq(8900),
        floor: Window(5906),
        ceiling: Window(0),
    };
    let job = plan_of(&compaction, work, &[]).await.unwrap();
    assert_eq!(stored::<JobValue>(&fake, "jb/812").window, 5906);
    let mut job = compaction
        .reserve(&job, vec![output()])
        .await
        .unwrap()
        .unwrap();
    job.outputs[0].bytes = 40_960;
    let written = compaction.written(&job).await.unwrap().unwrap();
    assert_eq!(stored::<JobValue>(&fake, "jb/812").outputs[0].bytes, 40_960);
    assert_eq!(compaction.jobs().await.unwrap().jobs, [written]);
}

#[tokio::test(start_paused = true)]
async fn a_job_with_120_outputs_and_long_upload_ids_fits_in_one_record() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let job = plan_split(&compaction).await;
    let named = |k| Output {
        name: format!("ln/bs23/5907123/812345/{k}"),
        upload_id: Some("u".repeat(400)),
        bytes: 0,
    };
    let outputs = (0..120).map(named).collect();
    assert!(compaction.reserve(&job, outputs).await.unwrap().is_some());
}

#[tokio::test(start_paused = true)]
async fn a_plan_creates_nothing_over_records_that_were_finished_since_it_read() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let first = plan_split(&compaction).await;
    let job = done(&compaction, &first).await;
    let read = compaction.jobs().await.unwrap().last;
    assert!(
        compaction
            .finish_split(&job, &[], DUE_MS, &[], Window(0))
            .await
            .unwrap()
    );
    let again = compaction.plan(read, SPLIT, NodeId(3), LEASE_MS, &[]).await;
    assert_eq!(again.unwrap(), None);
    assert_eq!(fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
}

#[tokio::test(start_paused = true)]
async fn the_files_of_a_finish_sent_again_are_collected_by_their_run() {
    let fake = fake(811);
    let compaction = compaction(&fake);
    let first = plan_split(&compaction).await;
    let job = done(&compaction, &first).await;
    let (files, lane_files) = (files(), many_lane_files());
    // The first Submit holds the 30 new lane-windows, two ops each, and 39 of the files.
    let (files, lane_files) = (&files[..40], &lane_files[..30]);
    // The first Submit lands, and the one that moves the watermark never arrives.
    fake.lose_writes_of(Some(b"pl/wm"));
    let cut = compaction.finish_split(&job, files, DUE_MS, lane_files, Window(1_029));
    assert!(cut.await.is_err());
    fake.lose_writes_of(None);
    let again = compaction.finish_split(&job, files, DUE_MS + 1, lane_files, Window(1_029));
    assert!(again.await.unwrap());
    assert_eq!(fake.keys(b"gc/42/").len(), 79);

    let garbage = Garbage::new(fake.kv(Duration::from_secs(1), counting()));
    loop {
        let due = garbage.due(RunId(42), DUE_MS + 2).await.unwrap();
        if due.is_empty() {
            break;
        }
        garbage.collected(RunId(42), &due, None).await.unwrap();
    }
    assert_eq!(fake.keys(b"gc/42/"), Vec::<Vec<u8>>::new());
}

#[tokio::test(start_paused = true)]
async fn a_finish_whose_lane_window_is_refused_has_queued_no_file() {
    let fake = fake(811);
    // So many files that one more does not fit in a value.
    let full = LaneWindowValue {
        files: (10_000..18_000)
            .map(|job| lane_file_value(job, 40_960))
            .collect(),
        ..LaneWindowValue::default()
    };
    assert!(full.encoded_len() > 64 * 1024);
    fake.put(b"lw/bs2/5907", &full.encode_to_vec());
    let compaction = compaction(&fake);
    let first = plan_split(&compaction).await;
    let job = done(&compaction, &first).await;
    let lane_files = [(lane("bs2"), Window(5907), lane_file(812, 40_960))];
    let all = files();
    let finished = compaction.finish_split(&job, &all, DUE_MS, &lane_files, Window(5907));
    let Err(StoreError::Rejected(_)) = finished.await else {
        panic!("expected the lane-window to be refused");
    };
    assert_eq!(fake.keys(b"gc/"), Vec::<Vec<u8>>::new());
    assert_eq!(compaction.jobs().await.unwrap().watermark, IngestSeq(8700));
}
