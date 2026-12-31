//! The background jobs of one run: they move the log starts by retention, find the files that are
//! dead, delete them from S3, and clear what deleted topics and fenced runs left behind.
//!
//! One task does them all, one step after another, and keeps nothing between two passes: each step
//! reads from the tables what is left to do. So a pass that fails is made up for by the next, and a
//! broker that takes over a job goes on where the last one stopped. Which broker does what is asked
//! of the live brokers at each step; two that both think a job is theirs for a while do no harm.
use crate::gate::ReadGate;
use crate::state::BrokerState;
use crate::watermarks::Watermarks;
use crate::writer::Settled;
use futures::future::join_all;
use mds_kafka_broker_core::ids::{FileName, RunId, TopicPartition};
use mds_kafka_broker_core::retention::{Retention, trim_point};
use mds_kafka_broker_storage::files::Files;
use mds_kafka_broker_storage::garbage::{FencedRun, Garbage, SWEPT_AT_ONCE};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::log::{Logs, STARTS_AT_ONCE};
use mds_kafka_broker_storage::owners::{OWNERS_AT_ONCE, Owners};
use std::collections::BTreeMap;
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

    /// One pass, its steps in this order: retention and the trim, if this broker is the planner;
    /// the trimmed file records it holds in memory; the deleted topics it owns; the dead files of
    /// its own run; and for each fenced run it owns, its dead files and then what else is left of
    /// it. A step that fails is logged and left to the next pass, and the next step is made.
    async fn pass(&self) {
        let live = self.state.live();
        let planner = live.planner().map(|broker| broker.node_id);
        if planner == Some(self.state.node_id())
            && let Err(error) = self.retain().await
        {
            tracing::warn!(%error, "could not apply retention and trim the file records");
        }
        if let Err(error) = self.watermarks.drop_trimmed().await {
            tracing::warn!(%error, "could not drop the trimmed file records from memory");
        }
        if let Err(error) = self.clear_topics().await {
            tracing::warn!(%error, "could not clear the deleted topics");
        }
        if let Err(error) = self.collect_due().await {
            tracing::warn!(%error, "could not delete the dead files or clean up after a run");
        }
    }

    /// Moves the start of every partition its topic's retention lets move, and then trims the file
    /// records before the first one that a partition still needs. A partition whose start another
    /// broker moved meanwhile waits for the next pass, and counts with the start read.
    ///
    /// The last file record is read before the topics are listed. So a slice up to it whose topic is
    /// not listed belongs to a deleted topic and counts as dead, and no record after it is taken for
    /// dead.
    async fn retain(&self) -> Result<(), StoreError> {
        let last = self.logs.last_record().await?;
        let (mut at, mut retentions) = (Vec::new(), Vec::new());
        for topic in self.state.catalog().all().await? {
            let retention = Retention::of(&topic.configs);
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
        let now_ms = self.now_ms();
        // Each partition's slices, and where its log starts.
        let (mut logs, mut moves) = (BTreeMap::new(), Vec::new());
        for (read, retention) in starts.into_iter().zip(retentions) {
            let slices = self.watermarks.slices(read.at, read.bounds);
            let start = read.bounds.start;
            let new_start = retention.map_or(start, |r| r.new_start(&slices, start, now_ms));
            if new_start > start {
                moves.push((read, new_start));
            }
            logs.insert(read.at, (slices, start));
        }
        for page in moves.chunks(STARTS_AT_ONCE) {
            self.room().await;
            let done = self.logs.move_starts(page).await?;
            for ((read, new_start), done) in page.iter().zip(done) {
                if let Some((_, start)) = logs.get_mut(&read.at).filter(|_| done) {
                    *start = *new_start;
                }
            }
        }
        let logs = logs.values().map(|(slices, start)| (&slices[..], *start));
        let point = trim_point(logs, last);
        loop {
            self.room().await;
            // Taken after the wait, which can be long, so that a file is kept for the whole delay.
            let due_ms = self.now_ms().saturating_add(millis(self.gc_delay));
            if !self.garbage.trim(point, due_ms).await? {
                return Ok(());
            }
        }
    }

    fn now_ms(&self) -> u64 {
        self.state.wall().now_ms()
    }

    /// Clears the data of the topics this broker owns that were deleted longer than the GC delay
    /// ago. A broker that does not know yet that a topic is gone would read a cleared counter as
    /// an empty partition.
    async fn clear_topics(&self) -> Result<(), StoreError> {
        let before_ms = self.now_ms().saturating_sub(millis(self.gc_delay));
        let catalog = self.state.catalog();
        for num in catalog.deleted(before_ms).await? {
            let live = self.state.live();
            let owner = live.topic_owner(num).map(|broker| broker.node_id);
            if owner == Some(self.state.node_id()) {
                loop {
                    self.room().await;
                    if !catalog.clear_deleted(num).await? {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// Collects the dead files of this run, and those of the fenced runs this broker owns, and
    /// cleans up after each of those. A fenced run can commit nothing, so all its files are settled.
    /// Until it is swept only the sweep raises its `collected`: any number above may be a file that
    /// it put and that nothing points at.
    async fn collect_due(&self) -> Result<(), StoreError> {
        let settled = self.state.writer().settled();
        self.collect(self.state.this().run, settled).await?;
        for fenced in self.garbage.fenced_runs(&self.state.live()).await? {
            let live = self.state.live();
            let owner = live.run_owner(fenced.run).map(|broker| broker.node_id);
            if owner == Some(self.state.node_id()) {
                let settled = Settled {
                    through: u64::MAX,
                    in_doubt: (!fenced.swept).then_some(fenced.collected + 1),
                };
                self.collect(fenced.run, settled).await?;
                self.clean_up(fenced).await?;
            }
        }
        Ok(())
    }

    /// Deletes the objects of the files of `run` that are due and `settled`, and then takes them off
    /// its queue. Stops at the first delete that fails: that file and those after it wait for the
    /// next pass.
    async fn collect(&self, run: RunId, settled: Settled) -> Result<(), StoreError> {
        loop {
            let mut due = self.garbage.due(run, self.now_ms()).await?;
            due.retain(|dead| dead.file.seq <= settled.through);
            if due.is_empty() {
                return Ok(());
            }
            let files = due.iter().map(|dead| dead.file);
            let deleted = self.delete(files.collect()).await;
            if deleted > 0 {
                let done = &due[..deleted];
                self.room().await;
                self.garbage.collected(run, done, settled.in_doubt).await?;
            }
            if deleted < due.len() {
                return Ok(());
            }
        }
    }

    /// Deletes the objects of `files` in groups of [`DELETES_AT_ONCE`], up to the first delete that
    /// fails: no group follows it. How many of them are deleted, counted from the first.
    async fn delete(&self, files: Vec<FileName>) -> usize {
        let mut deleted = 0;
        for group in files.chunks(DELETES_AT_ONCE) {
            self.room().await;
            let answers = join_all(group.iter().map(|&file| self.files.delete(file))).await;
            for (file, answer) in group.iter().zip(answers) {
                if let Err(error) = answer {
                    tracing::warn!(?error, ?file, "S3 did not delete a file");
                    return deleted;
                }
                deleted += 1;
            }
        }
        deleted
    }

    /// Cleans up after a fenced run. Once, the orphan sweep delay after its fence, the objects it
    /// put without committing them are deleted: every number after the last collected that it
    /// reserved and that has no `w/` record. When it is swept and has no file left to collect, the
    /// producers it still owns are forgotten, and then the run.
    async fn clean_up(&self, fenced: FencedRun) -> Result<(), StoreError> {
        let run = fenced.run;
        let due_ms = fenced
            .fenced_ms
            .saturating_add(millis(self.orphan_sweep_delay));
        let swept = fenced.swept || (due_ms <= self.now_ms() && self.sweep(fenced).await?);
        if !swept || !self.garbage.is_collected(run).await? {
            return Ok(());
        }
        for page in self.owners.of_run(run).await?.chunks(OWNERS_AT_ONCE) {
            self.room().await;
            self.owners.forget(page).await?;
        }
        self.room().await;
        self.garbage.forget_run(run).await
    }

    /// Sweeps a fenced run, [`SWEPT_AT_ONCE`] numbers at a time. Whether it got to the end: `false`
    /// once S3 did not delete an object. The next pass then starts after `collected`, which rises
    /// here until the first number that still has a `w/` record.
    async fn sweep(&self, fenced: FencedRun) -> Result<bool, StoreError> {
        let (run, end) = (fenced.run, fenced.reserved + 1);
        let mut next = fenced.collected + 1;
        // Whether no number before `next` has a `w/` record.
        let mut none_left = true;
        while next < end {
            let numbers = next..end.min(next + SWEPT_AT_ONCE);
            next = numbers.end;
            let looked_up = numbers.clone().count();
            let orphans = self.garbage.uncommitted(run, numbers).await?;
            let files = orphans.iter().map(|&seq| FileName { run, seq });
            if self.delete(files.collect()).await < orphans.len() {
                return Ok(false);
            }
            none_left &= orphans.len() == looked_up;
            if none_left {
                self.room().await;
                self.garbage.raise_collected(run, next - 1).await?;
            }
        }
        self.room().await;
        self.garbage.swept(run).await?;
        Ok(true)
    }

    /// Returns once both gates are open at the same time. Each batch, a Submit or a group of
    /// deletes, waits here first, so that the jobs stand back while clients fill the broker. A batch
    /// under way goes on when a gate closes, and reads do not wait.
    async fn room(&self) {
        let gates = [&self.gate, self.state.fetch_gate()];
        while gates.iter().any(|gate| gate.closed()) {
            for gate in gates {
                gate.wait().await;
            }
        }
    }
}

fn millis(delay: Duration) -> u64 {
    u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)
}
