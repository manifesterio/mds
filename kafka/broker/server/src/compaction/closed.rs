//! What a plan does once a window has closed: the closeout of a slow lane's window and the seal
//! of each lane-window are planned, and the done closeouts are finished. The lane-windows that
//! are not sealed are read from the tables at every plan.
use super::{Compactor, millis};
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_broker_core::lanes::RateClass;
use mds_kafka_broker_storage::compaction::{Jobs, LaneWindow, LastJob, Work};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::values::{JobState, LaneWindowState};

impl Compactor {
    /// Finishes the closeouts that are done. On a cluster where no file is left to split and no
    /// split is open, which `quiet` says, moves the window of the watermark on to that of this
    /// clock, so that the last window closes too. Then, on the lane-windows whose window has
    /// closed, plans at most one closeout, for a broker that holds none, and at most one seal,
    /// for this node while it holds none. A failing job does not count as held, so that it
    /// stops no other. `last` is what the Submit that creates a job checks.
    pub(super) async fn plan_closed(
        &self,
        jobs: &Jobs,
        mut last: LastJob,
        quiet: bool,
    ) -> Result<(), StoreError> {
        let compaction = &self.tools.compaction;
        for job in &jobs.jobs {
            if job.state == JobState::Done && matches!(job.work, Work::Closeout { .. }) {
                self.room().await;
                let due_ms = self.now_ms().saturating_add(millis(self.tools.gc_delay));
                compaction.finish_closeout(job, due_ms).await?;
            }
        }
        // A window has closed once that of the watermark is past it.
        let (mut closed, own) = (jobs.window.unwrap_or_default(), self.own_window());
        if quiet && own > closed {
            self.room().await;
            // What the raise wrote is what the Submits after it in this plan check.
            if let Some(raised) = compaction.raise_window(jobs, own).await? {
                (closed, last) = (own, raised);
            }
        }
        let mut before = compaction.unsealed().await?;
        before.retain(|&(_, window)| window < closed);
        let records = compaction.lane_windows(&before).await?;
        let free = records.iter().filter(|record| record.job.is_none());
        let holds = |node: NodeId, seal: bool| {
            let open = jobs
                .jobs
                .iter()
                .filter(|job| matches!(job.state, JobState::Reserved | JobState::Written));
            let mut held = open.filter(|job| job.lease.node == node && !job.failing);
            held.any(|job| match job.work {
                Work::Split { .. } => false,
                Work::Closeout { .. } => !seal,
                Work::Seal { .. } => seal,
            })
        };
        // Whether a lane-window that no job holds waits for its seal, or else for its closeout.
        let next = |record: &LaneWindow| match (record.state, record.lane.rate) {
            (LaneWindowState::Open, RateClass::Slow) => Some(false),
            (LaneWindowState::Open, RateClass::Fast) | (LaneWindowState::Merged, _) => Some(true),
            (LaneWindowState::Sealing | LaneWindowState::Sealed, _) => None,
        };
        let first = |seal| free.clone().find(|record| next(record) == Some(seal));
        let own = (!holds(self.tools.node, true)).then_some(self.tools.node);
        let worker = self.place(&jobs.jobs, |node| !holds(node, false));
        for (record, node, seal) in [(first(false), worker, false), (first(true), own, true)] {
            let (Some(record), Some(node)) = (record, node) else {
                continue;
            };
            self.room().await;
            let until = self.lease_until_ms();
            let planned = compaction.plan_on(last, record, seal, node, until);
            last = planned.await?.map_or(last, |job| last.after(&job));
        }
        Ok(())
    }
}
