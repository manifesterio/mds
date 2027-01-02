//! A broker's round of work: it renews the jobs that wait and runs one job, a split, a closeout
//! or a seal.
use super::{Compactor, JobError};
use mds_kafka_broker_storage::compaction::{Job, Work};
use mds_kafka_broker_storage::values::JobState;
use std::sync::atomic::Ordering;

impl Compactor {
    /// One round of a broker. First it renews the jobs that it holds and that wait behind
    /// another, when half a lease has passed since it last did, so that the planner takes none
    /// from a broker that is alive; the job that runs goes on renewing them between its steps.
    /// Then it runs one job: the split with the first records, or when it holds no split its
    /// oldest closeout or seal that is not failing, or else its oldest failing one. A closeout
    /// or a seal that is not failing waits behind one split at most: after a round that ran a
    /// split while it waited, it comes before the next split, so that a broker that always
    /// holds a split still closes out and seals. A closeout or a seal that fails, but not
    /// because another broker holds it, is counted in `kafka_compaction_job_failures_total`
    /// and marked failing in its record.
    ///
    /// # Errors
    /// As for [`Compactor::split`].
    pub async fn work(&self) -> Result<(), JobError> {
        let jobs = self.tools.compaction.jobs().await?.jobs.into_iter();
        let mut mine: Vec<Job> = jobs
            .filter(|job| job.lease.node == self.tools.node)
            // A job that stopped with names reserved is not run again: its lease ends, and it
            // is replaced, so that they are queued.
            .filter(|job| match job.state {
                JobState::Reserved => job.outputs.is_empty(),
                JobState::Written => true,
                JobState::Done | JobState::Abandoned => false,
            })
            .collect();
        // A closeout or a seal that is not failing and waited behind the split of the round
        // before has its turn.
        let turn = u8::from(!self.waited.load(Ordering::Relaxed));
        mine.sort_by_key(|job| match job.work {
            Work::Split { first, .. } => (1, first.0),
            Work::Closeout { .. } | Work::Seal { .. } if job.failing => (3, job.id.0),
            Work::Closeout { .. } | Work::Seal { .. } => (2 * turn, job.id.0),
        });
        self.waiting().1 = mine.get(1..).unwrap_or_default().to_vec();
        let Some(next) = mine.first() else {
            return Ok(());
        };
        let split = |job: &Job| matches!(job.work, Work::Split { .. });
        let waits = mine.iter().any(|job| !split(job) && !job.failing);
        self.renew_waiting().await?;
        self.waited.store(split(next) && waits, Ordering::Relaxed);
        // Each of these is large, so it is kept off the stack of the round.
        let ran = match next.work {
            // A split is not marked: the rules of files that cannot be read cover it.
            Work::Split { .. } => return Box::pin(self.split(next.clone())).await,
            Work::Closeout { .. } => Box::pin(self.close_out(next.clone())).await,
            Work::Seal { .. } => Box::pin(self.seal(next.clone())).await,
        };
        if let Err(JobError::Store(_) | JobError::File(_)) = &ran {
            metrics::counter!("kafka_compaction_job_failures_total").increment(1);
            self.room().await;
            let marked = self.tools.compaction.mark_failing(next.id, self.tools.node);
            if let Err(error) = marked.await {
                tracing::warn!(%error, job = next.id.0, "could not mark a job failing");
            }
        }
        ran
    }
}
