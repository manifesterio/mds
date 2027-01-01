//! The planner of compaction and the workers that split, close out and seal, retention over
//! windows, the lane step and the deletion of dead lane files and index objects.
use crate::segments::Segments;
use crate::state::BrokerState;
use mds_kafka_broker_core::ids::{IngestSeq, TopicPartition};
use mds_kafka_broker_core::lanes::{Knobs, Window};
use mds_kafka_broker_storage::compaction::{Compaction, Job};
use mds_kafka_broker_storage::files::{FileError, Files};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::log::Logs;
use std::collections::BTreeMap;
use std::sync::Arc;

/// What the planner counts between two plans. All of it may be lost: a planner that did not
/// count a whole window changes no partition's rate class at the next window's start.
#[derive(Debug, Default)]
pub struct Planner {
    /// Each partition's bytes in the window being counted.
    pub counted: BTreeMap<TopicPartition, u64>,
    pub window: Window,
    /// The last file record counted.
    pub through: IngestSeq,
    /// Whether the count began at or before the window's first file.
    pub whole: bool,
}

/// Why a job stopped.
#[derive(Debug)]
pub enum JobError {
    Store(StoreError),
    File(FileError),
    /// Another broker holds the job now.
    Taken,
}

/// The planner and the workers of one run.
#[derive(Debug)]
#[expect(dead_code, reason = "the jobs that use them are not built yet")]
pub struct Compactor {
    state: Arc<BrokerState>,
    compaction: Compaction,
    logs: Logs,
    files: Files,
    segments: Segments,
    knobs: Knobs,
}

impl Compactor {
    /// One plan, on the planner: reads the watermark, the file records after it and the jobs,
    /// measures each partition's rate and sets its lane, chooses the next jobs and reassigns
    /// expired leases. Finishes the done splits in the order of the ingest sequence: moves the
    /// watermark, queues their level-0 files and lists their lane files in the lane-windows.
    ///
    /// # Errors
    /// A call to pulicat failed.
    pub async fn plan(&self, planner: &mut Planner) -> Result<(), StoreError> {
        unimplemented!("plan the next jobs and finish the done splits")
    }

    /// Reads each level-0 file of the split once, regroups it by partition, writes one lane file
    /// per lane and window, and then the entries. A file that cannot be read in three attempts is
    /// left in place.
    ///
    /// # Errors
    /// A call to pulicat or to S3 failed, or another broker holds the job now.
    pub async fn split(&self, job: Job) -> Result<(), JobError> {
        unimplemented!("split a run of level-0 files into lane files and entries")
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
