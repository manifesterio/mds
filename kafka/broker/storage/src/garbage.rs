//! The files that nothing reads any more, from the trim of their records to the delete of their
//! objects, and what is left to clean up of the runs that were fenced.
//!
//! A file is dead once its record `i/{seq}` is trimmed: it then waits in the queue of the run that
//! wrote it, `gc/{run}/{due}/{seq}`, until its object is due to be deleted. Its `w/{run}/{seq}`
//! stays until the object is gone, so that no commit of it sent again can apply. Every call that
//! writes is one Submit, so that its caller can pause between two.
use crate::keys::{self, DeadFile};
use crate::kv::{Cond, Consistency, Kv, StoreError, Submitted, delete, put};
use crate::log::file_record;
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::{IngestSeq, RunId};
use std::ops::Range;

/// The most files trimmed in one Submit: a put and a delete for each, of the 100 ops it holds.
pub const TRIMMED_AT_ONCE: u32 = 50;

/// The most files taken off a queue in one Submit: two deletes for each and a put of the run
/// record, of the 100 ops it holds.
pub const COLLECTED_AT_ONCE: usize = 49;

/// A fenced run that is not cleaned up yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FencedRun {
    pub run: RunId,
    pub fenced_ms: u64,
    /// The file numbers it may have used: 1 to this one.
    pub reserved: u64,
    /// The highest of them that was collected, or 0.
    pub collected: u64,
    /// Whether the objects it never committed are deleted.
    pub swept: bool,
}

/// The dead files and fenced runs of one cluster. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Garbage {
    kv: Kv,
}

impl Garbage {
    pub fn new(kv: Kv) -> Self {
        Self { kv }
    }

    /// Trims the oldest file records before `point`, up to [`TRIMMED_AT_ONCE`]: each file goes into
    /// the queue of its run, due at `due_ms`, in the Submit that deletes its record. The delete is
    /// the claim: when another broker trimmed one of them first, nothing is written, and the next
    /// call reads what is left. So a file is queued once. Whether records before `point` may be
    /// left; the caller calls again until none are.
    pub async fn trim(&self, point: IngestSeq, due_ms: u64) -> Result<bool, StoreError> {
        let newest = Consistency::Linearizable;
        let oldest = self.kv.first(keys::INGEST_PREFIX, TRIMMED_AT_ONCE, newest);
        let oldest = oldest.await?;
        let oldest: Vec<_> = oldest.iter().map(file_record).collect::<Result<_, _>>()?;
        let dead = &oldest[..oldest.partition_point(|record| record.seq < point)];
        let Some(last) = dead.last() else {
            return Ok(false);
        };
        let ops = dead.iter().flat_map(|record| {
            let queued = DeadFile {
                file: record.file,
                due_ms,
            };
            [
                put(keys::dead_file(queued), Vec::new(), Cond::Unconditional),
                delete(keys::file_record(record.seq), Cond::Exists),
            ]
        });
        let submitted = self.kv.submit(ops.collect()).await?;
        // Records are numbered without gaps, so `last` tells whether some before `point` are left.
        Ok(matches!(submitted, Submitted::Aborted { .. }) || last.seq.0 + 1 < point.0)
    }

    /// Queues a file that its run put to S3 and will never commit.
    pub async fn discard(&self, dead: DeadFile) -> Result<(), StoreError> {
        unimplemented!("a put of gc/")
    }

    /// The files in the queue of `run` that are due at `now_ms`, the first due first. Files due
    /// at the same time come in no useful order.
    pub async fn due(&self, run: RunId, now_ms: u64) -> Result<Vec<DeadFile>, StoreError> {
        unimplemented!("a scan of the queue up to now")
    }

    /// Takes files whose objects were deleted off the queue of their run, `run`, up to
    /// [`COLLECTED_AT_ONCE`]: one Submit deletes their `gc/` and `w/` records and raises
    /// `collected` in the run record, at the version read. Safe to repeat.
    pub async fn collected(&self, run: RunId, files: &[DeadFile]) -> Result<(), StoreError> {
        unimplemented!("the deletes of gc/ and w/ and the put of r/")
    }

    /// The runs that are fenced and not cleaned up yet: those with a run record and a fence that
    /// are not in `live`.
    pub async fn fenced_runs(&self, live: &LiveBrokers) -> Result<Vec<FencedRun>, StoreError> {
        unimplemented!("a scan of r/ and a read of f/ for each run not live")
    }

    /// The numbers among `numbers`, at most 100, that have no `w/` record: for a fenced run, the
    /// files that will never be committed, whose objects may have been put all the same.
    pub async fn uncommitted(
        &self,
        run: RunId,
        numbers: Range<u64>,
    ) -> Result<Vec<u64>, StoreError> {
        unimplemented!("a read of w/ for each number")
    }

    /// Writes that every object `run` never committed is deleted, at the version of its record
    /// read.
    pub async fn swept(&self, run: RunId) -> Result<(), StoreError> {
        unimplemented!("a put of r/ with the time of the sweep")
    }

    /// Whether no file of `run` is left to collect: nothing is under `w/{run}/` or `gc/{run}/`.
    pub async fn is_collected(&self, run: RunId) -> Result<bool, StoreError> {
        unimplemented!("the first key under w/ and gc/ of the run")
    }

    /// Forgets a run that is swept, is collected and owns no producer: one Submit deletes `r/{run}`
    /// and `pt/{run}`. `f/{run}` stays for ever, because it is what refuses a commit of the run if
    /// its process wakes from a long pause.
    pub async fn forget_run(&self, run: RunId) -> Result<(), StoreError> {
        unimplemented!("the deletes of r/ and pt/")
    }
}
