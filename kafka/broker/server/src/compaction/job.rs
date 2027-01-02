//! What the worker of every job does while it holds it: it renews its lease and the leases of
//! the jobs that wait behind it, reserves the names of its uploads, and turns the ranges of a
//! lane file into rows.
use super::{Compactor, JobError};
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use mds_kafka_broker_storage::compaction::{Job, Output};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::values::{EntryValue, RangeValue};
use std::sync::{MutexGuard, PoisonError};
use tokio::time::Instant;

/// A partition's entry and the offset just after its last record.
pub(super) type Row = (TopicPartition, u64, EntryValue);

impl Compactor {
    pub(super) fn waiting(&self) -> MutexGuard<'_, (Instant, Vec<Job>)> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Renews the jobs that wait behind the one this round runs, when half a lease has passed
    /// since they last were, and keeps them as the renewals return them: the next renewal
    /// needs their versions. One that another broker took is dropped.
    pub(super) async fn renew_waiting(&self) -> Result<(), StoreError> {
        if self.waiting().0.elapsed() < self.tools.knobs.lease / 2 {
            return Ok(());
        }
        let (jobs, mut kept) = (std::mem::take(&mut self.waiting().1), Vec::new());
        for job in jobs {
            self.room().await;
            let until = self.lease_until_ms();
            kept.extend(self.tools.compaction.renew(&job, until).await?);
        }
        *self.waiting() = (Instant::now(), kept);
        Ok(())
    }

    /// Starts an upload for each of `names` and writes them into the job with their upload
    /// ids, before any part is put. When that fails, the uploads that were started are dropped.
    pub(super) async fn reserve_uploads(
        &self,
        mut job: Job,
        names: Vec<String>,
        since: &mut Instant,
    ) -> Result<Job, JobError> {
        let (files, mut outputs) = (&self.tools.files, Vec::new());
        let reserved = async {
            for name in names {
                job = self.renewed(job, since).await?;
                let upload_id = Some(files.start_upload(&name).await?);
                let bytes = 0;
                outputs.push(Output {
                    name,
                    upload_id,
                    bytes,
                });
            }
            self.room().await;
            held(self.tools.compaction.reserve(&job, outputs.clone()).await?)
        };
        let reserved = reserved.await;
        if reserved.is_err() {
            // The job's record names none of them, so nothing else can drop them.
            for output in outputs {
                let id = output.upload_id.unwrap_or_default();
                if let Err(error) = files.abort_upload(&output.name, &id).await {
                    tracing::warn!(%error, name = output.name, "could not abort an upload");
                }
            }
        }
        reserved
    }

    /// `job`, with its lease renewed when half a lease has passed `since` it last was here, and
    /// the jobs that wait behind it renewed likewise. No clock but this one's is asked: the
    /// planner judges a lease by its own, whatever time the record holds.
    pub(super) async fn renewed(&self, job: Job, since: &mut Instant) -> Result<Job, JobError> {
        self.renew_waiting().await?;
        if since.elapsed() < self.tools.knobs.lease / 2 {
            return Ok(job);
        }
        self.renew(job, since).await
    }

    pub(super) async fn renew(&self, job: Job, since: &mut Instant) -> Result<Job, JobError> {
        self.room().await;
        let until = self.lease_until_ms();
        let job = held(self.tools.compaction.renew(&job, until).await?)?;
        *since = Instant::now();
        Ok(job)
    }
}

/// The job after a write of it, unless it was taken.
pub(super) fn held(job: Option<Job>) -> Result<Job, JobError> {
    job.ok_or(JobError::Taken)
}

/// The entry of each range of the lane file `object`, with the key it goes to.
pub(super) fn range_rows(object: &str, ranges: &[RangeValue]) -> impl Iterator<Item = Row> {
    ranges.iter().map(|range| {
        let at = TopicPartition {
            topic: TopicNum(range.topic),
            partition: range.partition,
        };
        let entry = EntryValue {
            object: object.to_owned(),
            start: range.start,
            len: range.len,
            records: range.records,
            max_timestamp_ms: range.max_timestamp_ms,
            base: Some(range.base),
            ..EntryValue::default()
        };
        (at, range.end, entry)
    })
}
