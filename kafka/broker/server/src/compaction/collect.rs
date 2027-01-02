//! The deletion of dead objects: the lane files and index objects of the planner's queue that
//! are due are deleted from S3 by their names, and then taken off the queue. Nothing is listed.
use super::Compactor;
use futures::future::join_all;
use mds_kafka_broker_storage::compaction::DeadObject;
use mds_kafka_broker_storage::files::FileError;
use mds_kafka_broker_storage::kv::StoreError;

/// How many objects are deleted from S3 at once.
const DELETES_AT_ONCE: usize = 8;

impl Compactor {
    /// Deletes the lane files and index objects that are due, 8 at once, and takes those
    /// deleted off the queue, a page of the queue at a time, until a page has none that S3
    /// deleted. One that S3 did not delete is counted in
    /// `kafka_compaction_job_failures_total` and keeps its key: it is asked for again with the
    /// next page, and in the next pass.
    ///
    /// Its caller runs it only after the file records up to the watermark are gone, and after
    /// the level-0 files of its run that are due, in the same pass, so that no record a
    /// broker may still follow points at an object that this pass deletes.
    ///
    /// # Errors
    /// A call to pulicat failed.
    pub async fn collect_objects(&self) -> Result<(), StoreError> {
        loop {
            let due = self.tools.compaction.due_objects(self.now_ms()).await?;
            let mut deleted = Vec::new();
            for group in due.chunks(DELETES_AT_ONCE) {
                self.room().await;
                let answers = join_all(group.iter().map(|dead| self.delete(dead)));
                for (dead, answer) in group.iter().zip(answers.await) {
                    if let Err(error) = answer {
                        tracing::warn!(?error, ?dead, "S3 did not delete an object");
                        metrics::counter!("kafka_compaction_job_failures_total").increment(1);
                    } else {
                        deleted.push(dead.clone());
                    }
                }
            }
            if deleted.is_empty() {
                return Ok(());
            }
            self.room().await;
            self.tools.compaction.collected(&deleted).await?;
        }
    }

    /// Aborts the upload recorded with a dead object, if one is, and then deletes the object by
    /// its name. An upload or an object that is not there counts as gone.
    async fn delete(&self, dead: &DeadObject) -> Result<(), FileError> {
        if let Some(upload_id) = &dead.upload_id {
            let files = &self.tools.files;
            files.abort_upload(&dead.name, upload_id).await?;
        }
        self.tools.files.delete_object(&dead.name).await
    }
}
