//! The worker of a seal: it writes one index object for a lane-window whose window has closed,
//! from the footers of its files, and swaps each partition's entries for window records. Every
//! write of the job checks that it still holds it.
use super::closeout::lane_files;
use super::job::held;
use super::{Compactor, JobError};
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::Window;
use mds_kafka_broker_storage::compaction::{Job, Output, Swap, Work};
use mds_kafka_broker_storage::files::{FileError, index_block, index_directory, index_object};
use mds_kafka_broker_storage::keys;
use mds_kafka_broker_storage::values::{
    EntryValue, IndexDirectoryValue, IndexPartitionValue, JobState, LaneFileValue, RangeValue,
    RangesValue, RowLevel,
};
use std::collections::BTreeMap;
use tokio::time::Instant;

/// The directory of an index object and the blocks it lists, in its order.
type Index = (IndexDirectoryValue, Vec<RangesValue>);

impl Compactor {
    /// Writes the index object of a lane-window and then swaps each partition's entries for one
    /// window record a run, the newest first. A seal that was written already goes on from the
    /// object it wrote.
    ///
    /// # Errors
    /// A call to pulicat or to S3 failed, or another broker holds the job now.
    pub async fn seal(&self, job: Job) -> Result<(), JobError> {
        let Work::Seal { window, .. } = job.work else {
            return Ok(());
        };
        let mut since = Instant::now();
        let job = self.renew(job, &mut since).await?;
        let (job, index) = if job.state == JobState::Written {
            self.stored_index(job).await?
        } else {
            self.write_index(job, &mut since).await?
        };
        let object = job.outputs.first().ok_or(JobError::Taken)?;
        let swaps = window_swaps(&object.name, window, &index);
        let job = self.swap_all(job, &swaps, &mut since).await?;
        self.room().await;
        let partitions = u32::try_from(index.0.partitions.len()).unwrap_or(u32::MAX);
        let sealed = self.tools.compaction.sealed(&job, partitions).await?;
        sealed.then_some(()).ok_or(JobError::Taken)
    }

    /// Reserves the name of the index object, builds it from the footers of the lane-window's
    /// files, puts it and marks the job written.
    async fn write_index(&self, job: Job, since: &mut Instant) -> Result<(Job, Index), JobError> {
        let record = self.tools.compaction.held(&job).await?;
        let record = record.ok_or(JobError::Taken)?;
        let (job, footers) = self.footers(job, &lane_files(&record), since).await?;
        let output = Output {
            name: keys::index_object(record.lane, record.window, job.id),
            upload_id: None,
            bytes: 0,
        };
        self.room().await;
        let reserved = self.tools.compaction.reserve(&job, vec![output]);
        let mut job = held(reserved.await?)?;
        // Each partition's ranges in offset order, each with the number of its file.
        let mut ranges: BTreeMap<TopicPartition, Vec<RangeValue>> = BTreeMap::new();
        for (file, footer) in (0..).zip(&footers) {
            for range in &footer.ranges {
                let at = TopicPartition {
                    topic: TopicNum(range.topic),
                    partition: range.partition,
                };
                // The partition is the block's, in the directory.
                let mut range = range.clone();
                (range.topic, range.partition, range.file) = (0, 0, file);
                ranges.entry(at).or_default().push(range);
            }
        }
        let block = |(at, mut ranges): (TopicPartition, Vec<RangeValue>)| {
            ranges.sort_by_key(|range| range.base);
            (at, RangesValue { ranges })
        };
        let blocks: Vec<_> = ranges.into_iter().map(block).collect();
        let files: Vec<LaneFileValue> = record.files.iter().map(Into::into).collect();
        let (object, directory) = index_object(&files, &blocks);
        self.room().await;
        job = self.renewed(job, since).await?;
        let bytes = object.len() as u64;
        self.throttle.put(bytes).await;
        let name = &job.outputs[0].name;
        self.tools.files.put_index(name, object).await?;
        job.outputs[0].bytes = bytes;
        self.room().await;
        let job = held(self.tools.compaction.written(&job).await?)?;
        let blocks = blocks.into_iter().map(|(_, block)| block).collect();
        Ok((job, (directory, blocks)))
    }

    /// The directory and the blocks of the index object that the job wrote, which is small and
    /// is read whole, in one GET.
    async fn stored_index(&self, job: Job) -> Result<(Job, Index), JobError> {
        let index = job.outputs.first().cloned().ok_or(JobError::Taken)?;
        self.throttle.read(index.bytes).await;
        let object = self.tools.files.range(&index.name, 0..index.bytes).await?;
        let directory = index_directory(&object)?;
        let short = || FileError::Refused(format!("{} is shorter than it says", index.name));
        let block = |place: &IndexPartitionValue| {
            let within = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
            let block = object.get(within(place.start)..within(place.start + place.len));
            index_block(block.ok_or_else(short)?)
        };
        let blocks = directory.partitions.iter().map(block);
        let blocks = blocks.collect::<Result<_, FileError>>()?;
        Ok((job, (directory, blocks)))
    }
}

/// The swaps of a seal: the entries of each unbroken run of a partition's ranges become one
/// window record, which points at the partition's block in the index object `object`.
fn window_swaps(object: &str, window: Window, (directory, blocks): &Index) -> Vec<Swap> {
    let mut swaps = Vec::new();
    for (place, block) in directory.partitions.iter().zip(blocks) {
        let at = TopicPartition {
            topic: TopicNum(place.topic),
            partition: place.partition,
        };
        // A run ends where the next range does not start at the end before it.
        let runs = block
            .ranges
            .chunk_by(|before, next| before.end == next.base);
        for run in runs {
            let newest = run.iter().map(|range| range.max_timestamp_ms).max();
            let new = EntryValue {
                object: object.to_owned(),
                start: place.start,
                len: place.len,
                max_timestamp_ms: newest.unwrap_or(i64::MIN),
                base: run.first().map(|range| range.base),
                level: RowLevel::Window.into(),
                period: window.0,
                bytes: run.iter().map(|range| range.len).sum(),
                ..EntryValue::default()
            };
            let ends = run.iter().map(|range| range.end).collect();
            swaps.push(Swap { at, ends, new });
        }
    }
    swaps
}
