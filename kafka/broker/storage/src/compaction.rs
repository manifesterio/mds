//! The jobs of compaction and the lane-windows, as the tables hold them.
use crate::kv::Kv;
use crate::values::{JobState, LaneWindowState};
use mds_kafka_broker_core::ids::{IngestSeq, NodeId};
use mds_kafka_broker_core::lanes::{JobId, Lane, Window};
use pulicat_proto::v1::Version;

/// What a job does, and on what.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Work {
    /// Splits the file records from `first` to `last`, both included.
    Split { first: IngestSeq, last: IngestSeq },
    /// Merges the files of a slow lane's window.
    Closeout { lane: Lane, window: Window },
    /// Writes a window's index object and swaps its rows.
    Seal { lane: Lane, window: Window },
}

/// Who holds a job, and until when.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lease {
    pub node: NodeId,
    /// How many times the job was taken over once written.
    pub epoch: u64,
    pub until_ms: u64,
}

/// A name a job reserved, with the upload id when it is a multipart upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    pub name: String,
    pub upload_id: Option<String>,
}

/// A job as read: its record and the version that every write of the job checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Job {
    pub id: JobId,
    pub version: Version,
    pub work: Work,
    pub lease: Lease,
    pub state: JobState,
    pub outputs: Vec<Output>,
    /// The level-0 files a split could not read, each with the attempts so far.
    pub unread: Vec<(IngestSeq, u32)>,
}

/// One lane file of a window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneFile {
    pub job: JobId,
    pub number: u32,
    pub bytes: u64,
}

/// A lane-window as read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaneWindow {
    pub lane: Lane,
    pub window: Window,
    pub version: Version,
    pub state: LaneWindowState,
    /// The closeout or the seal that holds it.
    pub job: Option<JobId>,
    /// Its lane files, until it is sealed.
    pub files: Vec<LaneFile>,
    /// Its index object, once sealed.
    pub index: Option<String>,
    /// How many of its objects are queued to be deleted.
    pub freed: u32,
}

/// The jobs and lane-windows of one cluster, in pulicat. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Compaction {
    kv: Kv,
}

impl Compaction {
    pub fn new(kv: Kv) -> Self {
        Self { kv }
    }
}
