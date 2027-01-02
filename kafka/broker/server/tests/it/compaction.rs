//! Compaction on the fake pulicat and an in-memory bucket: the planner's loop and the workers of
//! a split, a closeout and a seal, driven one call at a time.
pub mod closed;
pub mod closeout;
pub mod failing;
pub mod gc;
pub mod lane_change;
pub mod lane_windows;
pub mod lease;
pub mod one_read;
pub mod plan;
pub mod rate;
pub mod read;
pub mod seal;
pub mod split;
pub mod throttle;
pub mod unread;

use crate::common::{Bucket, Fake, broker, counting};
use bytes::Bytes;
use mds_kafka_broker_core::batch::CheckedBatch;
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::{FileName, NodeId, RunId, TopicName, TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::{Knobs, Lane, RateClass, RetentionClass};
use mds_kafka_broker_server::compaction::{Compactor, Planner, Tools};
use mds_kafka_broker_server::gate::ReadGate;
use mds_kafka_broker_server::segments::Segments;
use mds_kafka_broker_storage::catalog::{Catalog, NewTopic};
use mds_kafka_broker_storage::compaction::{Compaction, Job, Work};
use mds_kafka_broker_storage::files::{FileBody, Files, Slice};
use mds_kafka_broker_storage::kv::WallClock;
use mds_kafka_broker_storage::log::Logs;
use mds_kafka_broker_storage::values::{
    FileRecordValue, LaneValue, LaneWindowValue, encode_counter,
};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use prost::Message as _;
use pulicat_proto::v1::{Op, op};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::sleep;

const RETRY_FOR: Duration = Duration::from_secs(1);

/// The run whose files the tests commit.
pub const RUN: RunId = RunId(42);

pub const MIB: usize = 1 << 20;

/// How long the planner waits for more files before it plans a split, by default.
pub const SPLIT_DELAY: Duration = Duration::from_secs(4);

/// The tables and the bucket of a cluster, with the files committed to it.
#[derive(Debug)]
pub struct Setup {
    pub fake: Fake,
    pub bucket: Bucket,
    pub live: watch::Sender<Arc<LiveBrokers>>,
    pub gate: ReadGate,
    pub catalog: Catalog,
    pub logs: Logs,
    pub compaction: Compaction,
    pub files: Files,
    pub segments: Segments,
    /// The place of the last file committed.
    pub committed: u64,
    /// Where each partition ends.
    pub ends: BTreeMap<TopicPartition, u64>,
}

impl Setup {
    /// A cluster whose only live broker is 0.
    pub fn start() -> Self {
        Self::on(Fake::default(), Bucket::default(), "c1")
    }

    /// The tables of `fake` and the files of the cluster `cluster_id` in `bucket`.
    pub fn on(fake: Fake, bucket: Bucket, cluster_id: &str) -> Self {
        let kv = || fake.kv(RETRY_FOR, counting());
        let files = Files::new(bucket.store(), bucket.parts(), cluster_id);
        let (live, _) = watch::channel(Arc::new(LiveBrokers::new(vec![broker(0, None)])));
        Self {
            catalog: Catalog::new(kv()),
            logs: Logs::new(kv()),
            compaction: Compaction::new(kv()),
            segments: Segments::new(files.clone(), 64 * MIB),
            gate: ReadGate::new(MIB, "requests_limit", "requests_held"),
            files,
            fake,
            bucket,
            live,
            committed: 0,
            ends: BTreeMap::new(),
        }
    }

    /// The live brokers are those of `nodes`.
    pub fn alive(&self, nodes: &[i32]) {
        let brokers = nodes.iter().map(|&node| broker(node, None)).collect();
        self.live.send_replace(Arc::new(LiveBrokers::new(brokers)));
    }

    /// The compaction of broker `node`, with `knobs`.
    pub fn compactor(&self, node: i32, knobs: Knobs) -> Compactor {
        self.compactor_at(node, knobs, self.fake.wall())
    }

    /// As [`Setup::compactor`], on a broker whose wall clock is `wall`.
    pub fn compactor_at(&self, node: i32, knobs: Knobs, wall: WallClock) -> Compactor {
        Compactor::new(Tools {
            node: NodeId(node),
            live: self.live.subscribe(),
            catalog: self.catalog.clone(),
            wall,
            compaction: self.compaction.clone(),
            logs: self.logs.clone(),
            files: self.files.clone(),
            gate: self.gate.clone(),
            fetch_gate: ReadGate::new(MIB, "fetched_limit", "fetched_held"),
            gc_delay: Duration::from_mins(10),
            knobs,
        })
    }

    /// Creates a topic of `partitions` partitions with these configs.
    pub async fn topic(&self, name: &str, partitions: u32, configs: &[(&str, &str)]) -> TopicNum {
        let entries = configs
            .iter()
            .map(|&(name, value)| (name.to_owned(), value.to_owned()));
        let new = NewTopic {
            name: TopicName::parse(name).unwrap(),
            partitions,
            replication_factor: 1,
            configs: ConfigOverrides::from_entries(entries).unwrap(),
        };
        self.catalog.create(new, false).await.unwrap().num
    }

    /// Writes the file record of `slices`, each a partition with its records and its bytes, as a
    /// commit now by [`RUN`] does. The object is not put. Returns the record's place.
    pub fn record(&mut self, slices: &[(TopicPartition, u32, usize)]) -> u64 {
        let mut start = 0;
        let slices: Vec<Slice> = slices
            .iter()
            .map(|&(at, records, len)| {
                let len = len as u64;
                let slice = Slice {
                    at,
                    start,
                    len,
                    records,
                };
                start += len;
                slice
            })
            .collect();
        self.write_record(&slices)
    }

    fn write_record(&mut self, slices: &[Slice]) -> u64 {
        self.committed += 1;
        let seq = self.committed;
        let file = FileName { run: RUN, seq };
        let created_ms = self.fake.wall().now_ms();
        let record = FileRecordValue::from_slices(file, created_ms, slices);
        self.fake
            .put(format!("i/{seq:020}").as_bytes(), &record.encode_to_vec());
        self.fake.put(b"i", &encode_counter(seq));
        for slice in slices {
            let end = self.ends.entry(slice.at).or_default();
            *end += u64::from(slice.records);
            let (topic, partition) = (slice.at.topic.0, slice.at.partition);
            let key = format!("d/{topic}/{partition}/l");
            self.fake.put(key.as_bytes(), &encode_counter(*end));
        }
        seq
    }

    /// Writes that the file of record `seq` was committed at `created_ms`, as a broker with
    /// another clock would have.
    pub fn committed_at(&self, seq: u64, created_ms: u64) {
        let key = format!("i/{seq:020}");
        let value = self.fake.value(key.as_bytes()).unwrap();
        let mut record = FileRecordValue::decode(value.as_slice()).unwrap();
        record.created_ms = created_ms;
        self.fake.put(key.as_bytes(), &record.encode_to_vec());
    }

    /// Puts a level-0 file that holds `batches`, each a partition's with its records, and commits
    /// it. Returns the record's place.
    pub async fn commit(&mut self, batches: &[(TopicPartition, u32, Bytes)]) -> u64 {
        let batches: Vec<(TopicPartition, CheckedBatch)> = batches
            .iter()
            .map(|(at, records, bytes)| {
                let batch = CheckedBatch {
                    bytes: bytes.clone(),
                    records: *records,
                    max_timestamp_ms: 7,
                    sequenced: None,
                    log_append_ms: None,
                };
                (*at, batch)
            })
            .collect();
        let body = FileBody::of(&batches);
        let file = FileName {
            run: RUN,
            seq: self.committed + 1,
        };
        self.files.put(file, &body).await.unwrap();
        self.write_record(&body.places)
    }

    /// Deletes the object of file `seq` of [`RUN`], and returns its bytes.
    pub async fn delete(&self, seq: u64) -> Bytes {
        let stored = self.bucket.object(&format!("c1/wal/42/{seq}")).await;
        let file = FileName { run: RUN, seq };
        self.files.delete(file).await.unwrap();
        stored.unwrap()
    }

    /// Commits a file of `batches` and splits it at once, on a compactor whose settings make
    /// each file a split. Its plan finishes the split before, and the next plan finishes this.
    pub async fn split(
        &mut self,
        compactor: &Compactor,
        planner: &mut Planner,
        batches: &[(TopicPartition, u32, Bytes)],
    ) {
        self.commit(batches).await;
        compactor.plan(planner).await.unwrap();
        compactor.work().await.unwrap();
    }

    /// The record of the window `window` of the lane `lane`.
    #[track_caller]
    pub fn lane_window(&self, lane: &str, window: u64) -> LaneWindowValue {
        let key = format!("lw/{lane}/{window}");
        let value = self.fake.value(key.as_bytes());
        let value = value.unwrap_or_else(|| panic!("no key {key}"));
        LaneWindowValue::decode(value.as_slice()).unwrap()
    }

    /// What each op of each Submit after the first `before` does, and to which key.
    pub fn submits_after(&self, before: usize) -> Vec<Vec<String>> {
        let submits = self.fake.submits().split_off(before);
        let named = |ops: &Vec<Op>| ops.iter().map(named).collect();
        submits.iter().map(named).collect()
    }

    /// The jobs that are splits.
    pub async fn splits(&self) -> Vec<Job> {
        let mut jobs = self.jobs().await;
        jobs.retain(|job| matches!(job.work, Work::Split { .. }));
        jobs
    }

    pub async fn jobs(&self) -> Vec<Job> {
        let mut jobs = self.compaction.jobs().await.unwrap().jobs;
        jobs.sort_by_key(|job| job.id);
        jobs
    }

    /// The lane record of `at`.
    #[track_caller]
    pub fn lane(&self, at: TopicPartition) -> LaneValue {
        let key = format!("la/{}/{}", at.topic.0, at.partition);
        let value = self.fake.value(key.as_bytes());
        let value = value.unwrap_or_else(|| panic!("no key {key}"));
        LaneValue::decode(value.as_slice()).unwrap()
    }
}

/// A batch of `records` records of exactly `len` bytes whose largest timestamp is 7, as a
/// producer sends it, with base offset 0.
pub fn batch(records: i32, len: usize) -> Bytes {
    let encoded = |filler: usize| {
        let mut builder = inflated::Batch::builder()
            .base_timestamp(7)
            .max_timestamp(7)
            .last_offset_delta(records - 1);
        for delta in 0..records {
            let value = if delta == 0 { filler } else { 1 };
            let value = Some(Bytes::from(vec![b'v'; value]));
            builder = builder.record(Record::builder().offset_delta(delta).value(value));
        }
        Bytes::from(deflated::Batch::try_from(builder.build().unwrap()).unwrap())
    };
    let guess = len - usize::try_from(records).unwrap() * 10 - 100;
    let batch = encoded(guess + len - encoded(guess).len());
    assert_eq!(batch.len(), len, "the batch of the test");
    batch
}

pub fn at(topic: TopicNum, partition: u32) -> TopicPartition {
    TopicPartition { topic, partition }
}

/// The name of the lane of `at` in these classes, with the default settings.
pub fn lane_name(class: RetentionClass, rate: RateClass, at: TopicPartition) -> String {
    Lane::of(class, rate, at, &Knobs::default()).to_string()
}

/// What `op` does and to which key: `put jb/7`.
pub fn named(op: &Op) -> String {
    let (what, key) = match op.op.as_ref().unwrap() {
        op::Op::Put(put) => ("put", &put.key),
        op::Op::Delete(delete) => ("delete", &delete.key),
        op::Op::Check(check) => ("check", &check.key),
        op::Op::Append(append) => ("append", &append.key),
    };
    format!("{what} {}", String::from_utf8_lossy(key))
}

/// Settings with which each file is a split of its own, planned at once.
pub fn each_file() -> Knobs {
    Knobs {
        split_files: 1,
        ..Knobs::default()
    }
}

/// As [`each_file`], with one fast lane, `bf0` for a topic of 7 days, and every slice of 100
/// bytes or more fast.
pub fn fast() -> Knobs {
    Knobs {
        fast_slice_bytes: 100,
        fast_lanes: 1,
        ..each_file()
    }
}

/// How long a window is, by default.
pub const WINDOW: Duration = Duration::from_mins(5);

/// Waits the split delay and plans once on `compactor`.
pub async fn plan_when_due(compactor: &Compactor, planner: &mut Planner) {
    sleep(SPLIT_DELAY).await;
    compactor.plan(planner).await.unwrap();
}
