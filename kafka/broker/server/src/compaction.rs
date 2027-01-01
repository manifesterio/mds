//! The planner of compaction and the workers that split, close out and seal, retention over
//! windows, the lane step and the deletion of dead lane files and index objects.
mod planner;
mod split;
mod throttle;

pub use throttle::Throttle;

use crate::gate::{ReadGate, room};
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::{IngestSeq, NodeId, TopicPartition};
use mds_kafka_broker_core::lanes::{JobId, Knobs, RateClass, Window};
use mds_kafka_broker_storage::catalog::Catalog;
use mds_kafka_broker_storage::compaction::{Compaction, Job};
use mds_kafka_broker_storage::files::{FileError, Files};
use mds_kafka_broker_storage::kv::{StoreError, WallClock};
use mds_kafka_broker_storage::log::Logs;
use pulicat_proto::v1::Version;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// How many times a split finds a level-0 file missing or unfit before it leaves it in place.
const READ_ATTEMPTS: u32 = 3;

/// What the planner counts between two plans. All of it may be lost: a planner that did not
/// count a whole window changes no partition's rate class at the next window's start, and one
/// that has seen no job waits a whole lease before it takes one.
#[derive(Debug, Default)]
pub struct Planner {
    /// Each partition's bytes in the window being counted.
    pub counted: BTreeMap<TopicPartition, u64>,
    pub window: Window,
    /// The last file record counted.
    pub through: IngestSeq,
    /// The window of the last record of the splits planned.
    pub planned: Window,
    /// The partitions whose rate class changes, with the bytes a second that decided it and the
    /// first file record of the window after, until their lane records say so.
    pub rates: BTreeMap<TopicPartition, (RateClass, u64, IngestSeq)>,
    /// The version of each open job's record, and when this planner first saw it.
    pub seen: BTreeMap<JobId, (Version, Instant)>,
    /// Whether the count began at or before the window's first file.
    pub whole: bool,
}

/// Whether the split of `job` leaves the file of record `seq` where it lies.
fn left_in_place(job: &Job, seq: IngestSeq) -> bool {
    let mut unread = job.unread.iter();
    unread.any(|&(unread, attempts)| unread == seq && attempts >= READ_ATTEMPTS)
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Why a job stopped.
#[derive(Debug)]
pub enum JobError {
    Store(StoreError),
    File(FileError),
    /// Another broker holds the job now.
    Taken,
}

impl From<StoreError> for JobError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<FileError> for JobError {
    fn from(error: FileError) -> Self {
        Self::File(error)
    }
}

/// What the planner and the workers of one run work with.
#[derive(Debug)]
pub struct Tools {
    /// The node of this broker.
    pub node: NodeId,
    /// The live brokers as last read.
    pub live: watch::Receiver<Arc<LiveBrokers>>,
    pub catalog: Catalog,
    pub wall: WallClock,
    pub compaction: Compaction,
    pub logs: Logs,
    pub files: Files,
    /// The room of the requests held.
    pub gate: ReadGate,
    /// The room of the fetched records of answers not yet sent.
    pub fetch_gate: ReadGate,
    /// How long after it died a file is deleted.
    pub gc_delay: Duration,
    pub knobs: Knobs,
}

/// The planner and the workers of one run.
#[derive(Debug)]
pub struct Compactor {
    tools: Tools,
    throttle: Throttle,
}

impl Compactor {
    pub fn new(tools: Tools) -> Self {
        let throttle = Throttle::new(tools.knobs.nic_bytes_per_sec);
        Self { tools, throttle }
    }

    fn now_ms(&self) -> u64 {
        self.tools.wall.now_ms()
    }

    /// Returns once there is room for the next write of a plan or of a split.
    async fn room(&self) {
        room([&self.tools.gate, &self.tools.fetch_gate]).await;
    }

    /// When a lease taken or renewed now ends.
    fn lease_until_ms(&self) -> u64 {
        self.now_ms().saturating_add(millis(self.tools.knobs.lease))
    }

    /// Merges the files of a slow lane's closed window into one, each partition's ranges joined,
    /// and swaps the entries.
    ///
    /// # Errors
    /// A call to pulicat or to S3 failed, or another broker holds the job now.
    pub async fn close_out(&self, job: Job) -> Result<(), JobError> {
        unimplemented!("merge the files of a slow lane's window and swap its entries")
    }

    /// Writes the index object of a lane-window and then swaps each partition's entries for one
    /// window record, the newest first.
    ///
    /// # Errors
    /// A call to pulicat or to S3 failed, or another broker holds the job now.
    pub async fn seal(&self, job: Job) -> Result<(), JobError> {
        unimplemented!("write a window's index object and swap its rows")
    }

    /// Retention over windows, for every partition.
    ///
    /// # Errors
    /// A call to pulicat failed.
    pub async fn retain(&self) -> Result<(), StoreError> {
        unimplemented!("move log starts past expired windows and delete the rows below them")
    }

    /// Frees the lane-windows that every partition in them has let go of, and sets the gauges
    /// `kafka_lane_bytes_{a|b|c|n|k}` and `kafka_lane_dead_bytes_{a|b|c|n|k}`.
    ///
    /// # Errors
    /// A call to pulicat failed.
    pub async fn lane_step(&self) -> Result<(), StoreError> {
        unimplemented!("queue the objects of lane-windows that no partition holds")
    }

    /// Deletes the lane files and index objects that are due, and aborts the uploads recorded.
    ///
    /// # Errors
    /// A call to pulicat failed.
    pub async fn collect_objects(&self) -> Result<(), StoreError> {
        unimplemented!("delete the due objects and abort their recorded uploads")
    }
}
