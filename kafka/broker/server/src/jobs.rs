//! The background jobs of one run: they move the log starts by retention, find the files that are
//! dead, delete them from S3, and clear what deleted topics and fenced runs left behind.
//!
//! One task does them all, one step after another, and keeps nothing between two passes: each step
//! reads from the tables what is left to do. So a pass that fails is made up for by the next, and a
//! broker that takes over a job goes on where the last one stopped. Which broker does what is asked
//! of the live brokers at each step; two that both think a job is theirs for a while do no harm.
#![expect(
    dead_code,
    reason = "the steps that delete files and clean up runs are not built yet"
)]
use crate::gate::ReadGate;
use crate::state::BrokerState;
use crate::watermarks::Watermarks;
use mds_kafka_broker_core::ids::{RunId, TopicPartition};
use mds_kafka_broker_core::retention::Retention;
use mds_kafka_broker_storage::files::Files;
use mds_kafka_broker_storage::garbage::{FencedRun, Garbage};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::log::{Logs, STARTS_AT_ONCE};
use mds_kafka_broker_storage::owners::Owners;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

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
        let mut ticks = interval_at(Instant::now() + self.interval, self.interval);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            self.pass().await;
        }
    }

    /// One pass, its steps in this order: retention, if this broker is the planner; and the deleted
    /// topics it owns. A step that fails is logged and left to the next pass, and the next step is
    /// made.
    async fn pass(&self) {
        let live = self.state.live();
        let planner = live.planner().map(|broker| broker.node_id);
        if planner == Some(self.state.node_id())
            && let Err(error) = self.retain().await
        {
            tracing::warn!(%error, "could not move the log starts by retention");
        }
        if let Err(error) = self.clear_topics().await {
            tracing::warn!(%error, "could not clear the deleted topics");
        }
    }

    /// Moves the start of every partition its topic's retention lets move. A partition whose start
    /// another broker moved meanwhile waits for the next pass.
    async fn retain(&self) -> Result<(), StoreError> {
        let (mut at, mut retentions) = (Vec::new(), Vec::new());
        for topic in self.state.catalog().all().await? {
            let Some(retention) = Retention::of(&topic.configs) else {
                continue;
            };
            for partition in 0..topic.partitions {
                at.push(TopicPartition {
                    topic: topic.num,
                    partition,
                });
                retentions.push(retention);
            }
        }
        let starts = self.logs.starts(&at).await?;
        if let Some(newest) = starts.iter().map(|start| start.bounds.as_of).max() {
            self.watermarks.catch_up(newest).await?;
        }
        let now_ms = self.state.wall().now_ms();
        let mut moves = Vec::new();
        for (read, retention) in starts.into_iter().zip(retentions) {
            let slices = self.watermarks.slices(read.at, read.bounds);
            let start = retention.new_start(&slices, read.bounds.start, now_ms);
            if start > read.bounds.start {
                moves.push((read, start));
            }
        }
        for page in moves.chunks(STARTS_AT_ONCE) {
            self.logs.move_starts(page).await?;
        }
        Ok(())
    }

    /// Clears the data of the topics this broker owns that were deleted longer than the GC delay
    /// ago. A broker that does not know yet that a topic is gone would read a cleared counter as
    /// an empty partition.
    async fn clear_topics(&self) -> Result<(), StoreError> {
        let delay_ms = u64::try_from(self.gc_delay.as_millis()).unwrap_or(u64::MAX);
        let before_ms = self.state.wall().now_ms().saturating_sub(delay_ms);
        let catalog = self.state.catalog();
        for num in catalog.deleted(before_ms).await? {
            let live = self.state.live();
            let owner = live.topic_owner(num).map(|broker| broker.node_id);
            if owner == Some(self.state.node_id()) {
                while catalog.clear_deleted(num).await? {}
            }
        }
        Ok(())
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
