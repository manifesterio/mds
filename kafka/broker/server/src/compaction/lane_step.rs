//! The lane step: a sealed lane-window that every partition in it has let go of has its lane
//! files and its index object queued to be deleted, and its record deleted.
use super::{Compactor, Directories, decoded, millis};
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::JobId;
use mds_kafka_broker_storage::compaction::LaneWindow;
use mds_kafka_broker_storage::files::{FileError, index_directory};
use mds_kafka_broker_storage::keys;
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::values::IndexDirectoryValue;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{MutexGuard, PoisonError};

/// The most reads of index objects one step makes, whether they succeed or not, so that the
/// first steps of a new planner, which holds no directory, and the steps of a time when S3
/// gives no object do not outlast a pass.
const DIRECTORIES_A_STEP: usize = 256;

impl Compactor {
    /// Frees the sealed lane-windows that every partition in them has let go of: each one's
    /// lane files and index object are queued, due one GC delay from now, and its record is
    /// deleted. A lane-window is free when, for each partition in the directory of its index
    /// object, the log starts at or past where the partition ends there, or the topic is gone.
    /// One that is still held is passed over, and the step goes on. One that is not sealed is
    /// left to its seal, and one whose record does not decode is logged and counted.
    ///
    /// The directories are kept while this broker is the planner. A step makes at most 256
    /// reads of index objects, one GET each, for lane-windows whose directory it does not
    /// hold: first those it has never tried, the oldest windows first, and then those whose
    /// read failed before, the oldest first, so that these keep no other waiting. The rest
    /// wait for the next step. One that cannot be read, or whose directory is not the one that
    /// its seal wrote, is logged, counted in `kafka_compaction_job_failures_total` and
    /// remembered as failed for as long as the directories are kept.
    ///
    /// # Errors
    /// A call to pulicat failed.
    pub async fn lane_step(&self) -> Result<(), StoreError> {
        let sealed = self.tools.compaction.sealed_windows().await?.into_iter();
        let sealed = sealed.filter_map(|record| decoded(record).transpose());
        let mut sealed = sealed.collect::<Result<Vec<_>, _>>()?;
        sealed.sort_by_key(|record| (record.window, record.lane));
        // Read after the lane-windows, so that a partition of one of them that has no start is
        // of a deleted topic: a topic created since is in no window sealed before.
        let mut partitions = Vec::new();
        for found in self.tools.catalog.all().await? {
            let topic = found.num;
            let at = |partition| TopicPartition { topic, partition };
            partitions.extend((0..found.partitions).map(at));
        }
        let starts = self.tools.logs.starts(&partitions).await?;
        let starts = starts.iter().map(|start| (start.at, start.bounds.start));
        let starts: BTreeMap<_, _> = starts.collect();
        let listed = sealed.iter().map(|record| (record.lane, record.window));
        let listed: BTreeSet<_> = listed.collect();
        self.directories().retain(|at, _| listed.contains(at));
        // Whether its directory is held, and `None` for one that was never tried.
        let held = |record: &LaneWindow| {
            let at = (record.lane, record.window);
            self.directories().get(&at).map(Option::is_some)
        };
        let unread = sealed.iter().filter(|record| held(record) != Some(true));
        let mut unread: Vec<_> = unread.collect();
        unread.sort_by_key(|record| held(record));
        for record in unread.into_iter().take(DIRECTORIES_A_STEP) {
            let read = self.directory(record).await;
            if let Err(error) = &read {
                let index = &record.index;
                tracing::error!(?error, ?index, "could not read an index object");
                metrics::counter!("kafka_compaction_job_failures_total").increment(1);
            }
            let at = (record.lane, record.window);
            self.directories().insert(at, read.ok());
        }
        // The names of the objects of a lane-window that no partition holds.
        let free = |record: &LaneWindow| {
            let directories = self.directories();
            let directory = directories.get(&(record.lane, record.window))?.as_ref()?;
            let holds = directory.partitions.iter().any(|place| {
                let (topic, partition) = (TopicNum(place.topic), place.partition);
                let start = starts.get(&TopicPartition { topic, partition });
                start.is_some_and(|&start| start < place.end)
            });
            let files = directory.files.iter().map(|file| {
                keys::lane_file(record.lane, record.window, JobId(file.job), file.number)
            });
            (!holds).then(|| files.chain(record.index.clone()).collect::<Vec<_>>())
        };
        for record in &sealed {
            let Some(objects) = free(record) else {
                continue;
            };
            self.room().await;
            let due_ms = self.now_ms().saturating_add(millis(self.tools.gc_delay));
            let compaction = &self.tools.compaction;
            compaction.free(record, &objects, due_ms).await?;
        }
        Ok(())
    }

    /// The directory of the index object of a sealed lane-window, which is small and is read
    /// whole, in one GET. An index object has no checksum, so a directory that lists another
    /// number of partitions than its seal wrote into the record is refused: one that lists too
    /// few would free the lane-window under a partition that holds it.
    async fn directory(&self, record: &LaneWindow) -> Result<IndexDirectoryValue, FileError> {
        let no_index = || FileError::Refused("a sealed lane-window with no index".into());
        let index = record.index.as_deref().ok_or_else(no_index)?;
        self.throttle.read(record.index_bytes).await;
        let object = self.tools.files.range(index, 0..record.index_bytes);
        let directory = index_directory(&object.await?)?;
        let sealed = directory.partitions.len() as u64 == u64::from(record.index_partitions);
        let other = || FileError::Refused("a directory that its seal did not write".into());
        sealed.then_some(directory).ok_or_else(other)
    }

    /// The directories of the index objects, by lane-window.
    pub(super) fn directories(&self) -> MutexGuard<'_, Directories> {
        let directories = self.directories.lock();
        directories.unwrap_or_else(PoisonError::into_inner)
    }
}
