//! The background jobs of one run: they move the log starts by retention, find the files that are
//! dead, delete them from S3, and clear what deleted topics and fenced runs left behind.
//!
//! One task does them all, one step after another, and keeps nothing between two passes: each step
//! reads from the tables what is left to do. So a pass that fails is made up for by the next, and a
//! broker that takes over a job goes on where the last one stopped. Which broker does what is asked
//! of the live brokers at each step; two that both think a job is theirs for a while do no harm.
#![expect(dead_code, reason = "no run starts its jobs yet")]
use crate::gate::ReadGate;
use crate::state::BrokerState;
use crate::watermarks::Watermarks;
use mds_kafka_broker_core::ids::RunId;
use mds_kafka_broker_storage::files::Files;
use mds_kafka_broker_storage::garbage::{FencedRun, Garbage};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::log::Logs;
use mds_kafka_broker_storage::owners::Owners;
use std::sync::Arc;
use std::time::Duration;

/// How many objects are deleted from S3 at once.
const DELETES_AT_ONCE: usize = 8;

/// What the background jobs of one run work with. The tables are those whose calls wait for the
/// slots of client calls.
#[derive(Debug)]
pub(crate) struct Jobs {
    /// The run: its live brokers, its catalog, its writer and the room of its fetched records.
    pub(crate) state: Arc<BrokerState>,
    /// The room of the requests held.
    pub(crate) gate: ReadGate,
    /// The file records held in memory, which retention counts in.
    pub(crate) watermarks: Watermarks,
    pub(crate) logs: Logs,
    pub(crate) garbage: Garbage,
    pub(crate) owners: Owners,
    pub(crate) files: Files,
    /// The time between two passes.
    pub(crate) interval: Duration,
    pub(crate) gc_delay: Duration,
    pub(crate) orphan_sweep_delay: Duration,
}

impl Jobs {
    /// Makes a pass every interval, the first one interval from now, for ever. The run drops it
    /// when it ends.
    pub(crate) async fn run(self) {
        unimplemented!("a pass at each tick")
    }

    /// One pass, its steps in this order: retention and trim, if this broker is the planner; the
    /// deleted topics it owns; the dead files of this run and of the fenced runs it owns; and the
    /// cleanup of those fenced runs. After the first step every broker drops the trimmed file
    /// records from memory. A step that fails is logged and the next one is made.
    async fn pass(&self) {
        unimplemented!("the steps")
    }

    /// Moves the start of every partition its topic's retention lets move, then trims the file
    /// records that no partition needs any more.
    ///
    /// The last file record is read before the topics are listed, so that a slice up to it whose
    /// topic is not listed is known to belong to a deleted one. A partition whose start another
    /// broker moved meanwhile counts with the start read, and waits for the next pass.
    async fn retain(&self) -> Result<(), StoreError> {
        unimplemented!("the new starts, then the trim point")
    }

    /// Clears the data of the topics this broker owns that were deleted longer than the GC delay
    /// ago. A broker that does not know yet that a topic is gone would read a cleared counter as
    /// an empty partition.
    async fn clear_topics(&self) -> Result<(), StoreError> {
        unimplemented!("each deleted topic, a page at a time")
    }

    /// Deletes the objects of the files of `run` that are due, [`DELETES_AT_ONCE`] at once, and
    /// takes them off its queue. Stops at the first delete that fails: that file and those after it
    /// wait for the next pass. This run's own files wait until their commits are over
    /// ([`Writer::settled`](crate::writer::Writer::settled)); a fenced run can commit nothing.
    async fn collect(&self, run: RunId) -> Result<(), StoreError> {
        unimplemented!("the due files of a queue")
    }

    /// Cleans up after a fenced run. Once, the orphan sweep delay after its fence, the objects it
    /// put without committing them are deleted: every number after the last collected that it
    /// reserved and that has no `w/` record. When it is swept and has no file left to collect, the
    /// producers it still owns are forgotten, and then the run.
    async fn clean_up(&self, run: FencedRun) -> Result<(), StoreError> {
        unimplemented!("the sweep, then the records of the run")
    }

    /// Returns once both gates are open at the same time. Every Submit and every group of deletes
    /// waits here first, so that the jobs stand back while clients fill the broker.
    async fn room(&self) {
        unimplemented!("a wait for each gate until neither is closed")
    }
}
