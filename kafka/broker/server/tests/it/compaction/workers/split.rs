//! A split: what it writes, what the next plan does with it, and what a reader sees.
use crate::compaction::{MIB, Setup, at, batch, lane_name, plan_when_due};
use bytes::Bytes;
use mds_kafka_broker_core::fetch::pick;
use mds_kafka_broker_core::ids::{IngestSeq, TopicPartition};
use mds_kafka_broker_core::lanes::{Knobs, RateClass, RetentionClass};
use mds_kafka_broker_server::compaction::Planner;
use mds_kafka_broker_server::ranges::Ranges;
use mds_kafka_broker_server::reader::Reader;
use mds_kafka_broker_server::watermarks::Watermarks;
use mds_kafka_broker_storage::values::{EntryValue, JobState, encode_counter};
use prost::Message as _;
use std::time::Duration;
use tokio::time::Instant;

/// The entries of `at`, each with the offset its key holds.
#[track_caller]
pub fn entries(setup: &Setup, at: TopicPartition) -> Vec<(u64, EntryValue)> {
    let prefix = format!("d/{}/{}/l/", at.topic.0, at.partition);
    let keys = setup.fake.keys(prefix.as_bytes());
    keys.iter()
        .map(|key| {
            let value = setup.fake.value(key).unwrap();
            let end = String::from_utf8(key[prefix.len()..].to_vec()).unwrap();
            let entry = EntryValue::decode(value.as_slice()).unwrap();
            (end.parse().unwrap(), entry)
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn two_hundred_files_become_one_range_and_their_files_are_queued() {
    let mut setup = Setup::start();
    setup.fake.put(b"topics", &encode_counter(16));
    setup.fake.put(b"pl/wm", &encode_counter(8700));
    setup.committed = 8700;
    let orders = setup.topic("orders", 4, &[]).await;
    let partition = at(orders, 3);
    setup.ends.insert(partition, 1_188_000);
    let each = 12 * MIB / 200;
    for _ in 0..199 {
        setup.commit(&[(partition, 60, batch(60, each))]).await;
    }
    let last = 12 * MIB - 199 * each;
    setup.commit(&[(partition, 60, batch(60, last))]).await;

    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
    compactor.plan(&mut planner).await.unwrap();

    let lane = lane_name(RetentionClass::B, RateClass::Fast, partition);
    let object = format!("ln/{lane}/0/1/0");
    let range = EntryValue {
        object: object.clone(),
        len: 12 * MIB as u64,
        records: 12_000,
        max_timestamp_ms: 7,
        base: Some(1_188_000),
        ..EntryValue::default()
    };
    assert_eq!(entries(&setup, partition), [(1_200_000, range)]);
    assert_eq!(setup.jobs().await, []);
    let watermark = setup.compaction.jobs().await.unwrap().watermark;
    assert_eq!(watermark, IngestSeq(8900));
    assert_eq!(setup.fake.keys(b"gc/42/").len(), 200);
    let stored = setup.bucket.object(&format!("c1/{object}")).await.unwrap();
    let footer = setup.files.lane_footer(&object, stored.len() as u64);
    assert_eq!(footer.await.unwrap().ranges.len(), 1);
    assert_eq!(
        setup.fake.keys(b"lw/"),
        [format!("lw/{lane}/0").into_bytes()]
    );
}

#[tokio::test(start_paused = true)]
async fn a_later_split_that_is_done_first_waits_for_the_earlier_one() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let knobs = Knobs {
        split_files: 1,
        ..Knobs::default()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    for _ in 0..2 {
        setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
        compactor.plan(&mut planner).await.unwrap();
    }
    let jobs = setup.jobs().await;
    compactor.split(jobs[1].clone()).await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.value(b"pl/wm"), None);
    assert_eq!(setup.jobs().await.len(), 2);

    compactor.split(jobs[0].clone()).await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.value(b"pl/wm"), Some(encode_counter(2)));
    assert_eq!(setup.jobs().await, []);
    // The first split counted back from an end that the later file had moved.
    let found = entries(&setup, at(orders, 0));
    let bases: Vec<_> = found.iter().map(|(end, e)| (*end, e.base)).collect();
    assert_eq!(bases, [(1, Some(0)), (2, Some(1))]);
}

#[tokio::test(start_paused = true)]
async fn data_written_before_a_change_of_class_stays_in_its_lane() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    setup.commit(&[(partition, 1, batch(1, 2 * MIB))]).await;
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    let name = mds_kafka_broker_core::ids::TopicName::parse("orders").unwrap();
    let day = |_: &_| {
        let entry = ("retention.ms".to_owned(), "86400000".to_owned());
        mds_kafka_broker_core::configs::ConfigOverrides::from_entries([entry])
    };
    setup
        .catalog
        .alter_configs(&name, day, false)
        .await
        .unwrap();
    setup.commit(&[(partition, 1, batch(1, 2 * MIB))]).await;
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();

    let objects: Vec<String> = entries(&setup, partition)
        .into_iter()
        .map(|(_, entry)| entry.object)
        .collect();
    let old = lane_name(RetentionClass::B, RateClass::Fast, partition);
    let new = lane_name(RetentionClass::A, RateClass::Fast, partition);
    assert_eq!(
        objects,
        [format!("ln/{old}/0/1/0"), format!("ln/{new}/0/2/0")]
    );
}

/// The batches from `offset` to the end of `at`, each with its base offset.
pub async fn batches_from(
    reader: &Reader,
    at: TopicPartition,
    mut offset: u64,
) -> Vec<(i64, Bytes)> {
    let bounds = reader.fresh(at).await.unwrap();
    let mut batches = Vec::new();
    while offset < bounds.end {
        let stretch = reader.read(at, offset, bounds).await.unwrap();
        let picked = pick(&stretch.bytes, stretch.base, offset, usize::MAX, true).unwrap();
        let read = picked.batches.iter();
        batches.extend(read.map(|batch| (batch.base_offset, batch.record_data.clone())));
        offset = picked.next_offset;
    }
    batches
}

pub fn reader(setup: &Setup) -> Reader {
    let (watermarks, polling) = Watermarks::new(setup.logs.clone());
    tokio::spawn(polling);
    let (logs, segments) = (setup.logs.clone(), setup.segments.clone());
    Reader::new(
        watermarks,
        logs,
        segments,
        Ranges::new(setup.files.clone(), 32 * MIB),
    )
}

#[tokio::test(start_paused = true)]
async fn a_fetch_returns_the_same_batches_after_the_split() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 2, &[]).await;
    let (partition, other) = (at(orders, 0), at(orders, 1));
    for n in 0..3 {
        let batches = [
            (partition, 10, batch(10, 300 + n)),
            (other, 1, batch(1, 200)),
            (partition, 10, batch(10, 400 + n)),
        ];
        setup.commit(&batches).await;
    }
    // The first offset, one in the middle of a batch, and the last.
    let offsets = [0, 25, 59];
    let before = reader(&setup);
    let mut expected = Vec::new();
    for offset in offsets {
        expected.push(batches_from(&before, partition, offset).await);
    }
    let counts: Vec<usize> = expected.iter().map(Vec::len).collect();
    assert_eq!(counts, [6, 4, 1]);

    let compactor = setup.compactor(0, Knobs::default());
    plan_when_due(&compactor, &mut Planner::default()).await;
    compactor.work().await.unwrap();
    // As the trim does once the files are split.
    for seq in 1..=3 {
        setup.fake.delete(format!("i/{seq:020}").as_bytes());
    }
    assert_eq!(entries(&setup, partition).len(), 1);
    let after = reader(&setup);
    for (offset, expected) in offsets.into_iter().zip(expected) {
        let read = batches_from(&after, partition, offset).await;
        assert_eq!(read, expected, "from offset {offset}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_split_is_paced_and_renews_its_lease() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    for _ in 0..4 {
        setup.commit(&[(at(orders, 0), 1, batch(1, 25_000))]).await;
    }
    // Compaction may use a quarter of the NIC: 10,000 bytes a second, each way.
    let knobs = Knobs {
        nic_bytes_per_sec: 40_000,
        lease: Duration::from_secs(8),
        ..Knobs::default()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    let leased = setup.jobs().await[0].lease.until_ms;
    let started = Instant::now();
    compactor.work().await.unwrap();
    // 100 KB of files read and as much put.
    let took = started.elapsed();
    assert!(took >= Duration::from_secs(20), "took {took:?}");
    assert!(took < Duration::from_secs(22), "took {took:?}");
    let job = &setup.jobs().await[0];
    assert_eq!(job.state, JobState::Done);
    assert!(job.lease.until_ms >= leased + 12_000, "{job:?}");
}

#[tokio::test(start_paused = true)]
async fn a_split_writes_nothing_while_the_broker_is_full_and_goes_on_after() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    let knobs = Knobs {
        part_bytes: 100,
        ..Knobs::default()
    };
    let compactor = setup.compactor(0, knobs);
    plan_when_due(&compactor, &mut Planner::default()).await;
    let job = setup.jobs().await.remove(0);
    let (submits, reads) = (setup.fake.submits().len(), setup.bucket.reads().len());
    // The renewal on entry is under way when the broker fills up.
    setup.fake.slow_commits(Duration::from_secs(2));
    let mut split = std::pin::pin!(compactor.split(job));
    let waited = tokio::time::timeout(Duration::from_secs(1), &mut split).await;
    assert!(waited.is_err(), "the renewal takes 2 s");
    setup.fake.slow_commits(Duration::ZERO);
    let full = setup.gate.admit(MIB).await;
    let waited = tokio::time::timeout(Duration::from_secs(9), &mut split).await;
    assert!(waited.is_err(), "the split ran");
    assert_eq!(setup.fake.submits().len(), submits + 1, "the renewal only");
    assert_eq!(setup.bucket.parts_put(), 0);
    assert_eq!(setup.bucket.reads().len(), reads + 1, "reads do not wait");

    // Full again while the first part is under way.
    setup.bucket.slow_puts([Duration::from_secs(2)]);
    drop(full);
    let waited = tokio::time::timeout(Duration::from_secs(1), &mut split).await;
    assert!(waited.is_err(), "the first part takes 2 s");
    let full = setup.gate.admit(MIB).await;
    let submits = setup.fake.submits().len();
    let waited = tokio::time::timeout(Duration::from_secs(5), &mut split).await;
    assert!(waited.is_err(), "the split ran");
    assert_eq!(setup.bucket.parts_put(), 1);
    assert_eq!(setup.fake.submits().len(), submits);
    drop(full);
    split.await.unwrap();
    assert!(setup.bucket.parts_put() > 1);
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
}

#[tokio::test(start_paused = true)]
async fn a_split_over_120_lane_windows_is_reserved_written_and_finished() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    // Each file is in a window of its own, so each is a lane-window.
    let knobs = Knobs {
        window: Duration::from_secs(1),
        ..Knobs::default()
    };
    for _ in 0..120 {
        setup.commit(&[(partition, 1, batch(1, 200))]).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    assert_eq!(setup.jobs().await.len(), 1);
    compactor.work().await.unwrap();
    let job = setup.jobs().await.remove(0);
    assert_eq!((job.state, job.outputs.len()), (JobState::Done, 120));
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.splits().await, []);
    assert_eq!(setup.fake.value(b"pl/wm"), Some(encode_counter(120)));
    assert_eq!(setup.fake.keys(b"lw/").len(), 120);
    assert_eq!(setup.fake.keys(b"gc/42/").len(), 120);
    assert_eq!(entries(&setup, partition).len(), 120);
}

#[tokio::test(start_paused = true)]
async fn a_split_puts_no_row_for_a_topic_deleted_while_it_waited() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let payments = setup.topic("payments", 1, &[]).await;
    let (gone, kept) = (at(orders, 0), at(payments, 0));
    let batches = [(gone, 1, batch(1, 200)), (kept, 1, batch(1, 200))];
    setup.commit(&batches).await;
    let compactor = setup.compactor(0, Knobs::default());
    plan_when_due(&compactor, &mut Planner::default()).await;
    let job = setup.jobs().await.remove(0);

    let full = setup.gate.admit(MIB).await;
    let mut split = std::pin::pin!(compactor.split(job));
    let waited = tokio::time::timeout(Duration::from_secs(1), &mut split).await;
    assert!(waited.is_err(), "the split ran");
    setup.catalog.delete(orders).await.unwrap();
    while setup.catalog.clear_deleted(orders).await.unwrap() {}
    drop(full);
    split.await.unwrap();

    assert_eq!(entries(&setup, gone), []);
    assert_eq!(entries(&setup, kept).len(), 1);
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
}
