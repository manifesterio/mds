//! The worker of a closeout: it reads the footers of the files of a slow lane's window, lays them
//! out again with each partition's ranges joined, copies the bytes span by span, and swaps the
//! entries. Every write of the job checks that it still holds it.
use super::split::{held, range_rows};
use super::{Compactor, JobError};
use bytes::{Buf, Bytes};
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_storage::compaction::{Job, LaneFile, LaneWindow, Swap};
use mds_kafka_broker_storage::files::{FOOTER_READ, FileError, lane_tail};
use mds_kafka_broker_storage::keys;
use mds_kafka_broker_storage::values::{JobState, RangeValue, RangesValue};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Range;
use tokio::time::Instant;

/// The least that one read takes from an input of a closeout, unless a part is smaller.
const READ_AHEAD: u64 = 256 * 1024;

/// A lane file: its name and its size.
pub(super) type Named = (String, u64);

/// A file of a closeout before it is written: its footer, and where the bytes of its ranges
/// come from, in order, each the number of an input and the bytes there.
type Laid = (RangesValue, Vec<(usize, Range<u64>)>);

impl Compactor {
    /// Merges the files of a slow lane's closed window into one, each partition's ranges joined,
    /// and swaps the entries. A closeout that was written already is taken up from the footers
    /// of its files.
    ///
    /// # Errors
    /// A call to pulicat or to S3 failed, or another broker holds the job now.
    pub async fn close_out(&self, job: Job) -> Result<(), JobError> {
        let mut since = Instant::now();
        let job = self.renew(job, &mut since).await?;
        let record = self.tools.compaction.held(&job).await?;
        let record = record.ok_or(JobError::Taken)?;
        let inputs = lane_files(&record);
        let (job, footers) = self.footers(job, &inputs, &mut since).await?;
        let (job, merged) = if job.state == JobState::Written {
            let outputs = job.outputs.iter();
            let outputs: Vec<Named> = outputs.map(|o| (o.name.clone(), o.bytes)).collect();
            self.footers(job, &outputs, &mut since).await?
        } else {
            let merge = self.merge(job, &record, &inputs, &footers, &mut since);
            merge.await?
        };
        let swaps = joined_swaps(&job, &merged, &footers);
        let job = self.swap_all(job, &swaps, &mut since).await?;
        self.room().await;
        held(self.tools.compaction.done(&job).await?)?;
        Ok(())
    }

    /// The footer of each of `files`, with a read of its end.
    pub(super) async fn footers(
        &self,
        mut job: Job,
        files: &[Named],
        since: &mut Instant,
    ) -> Result<(Job, Vec<RangesValue>), JobError> {
        let mut footers = Vec::new();
        for (name, bytes) in files {
            job = self.renewed(job, since).await?;
            self.throttle.read((*bytes).min(FOOTER_READ)).await;
            footers.push(self.tools.files.lane_footer(name, *bytes).await?);
        }
        Ok((job, footers))
    }

    /// Writes the files of a closeout, copied from `inputs` as [`lay_out`] places their ranges.
    /// An input is laid out in the order of the output, so its ranges are asked for in the
    /// order of its bytes, and each read of it takes what comes next too: a part divided by the
    /// number of inputs, at least 256 KiB, at most a part, and never past the end of its
    /// ranges. So the bytes read ahead are about one part together, or 256 KiB an input when
    /// there are more than 256, and with the part being gathered a closeout holds about two
    /// parts. Marks the job written, and returns it with the footers of its files.
    async fn merge(
        &self,
        job: Job,
        record: &LaneWindow,
        inputs: &[Named],
        footers: &[RangesValue],
        since: &mut Instant,
    ) -> Result<(Job, Vec<RangesValue>), JobError> {
        let (files, knobs) = (&self.tools.files, &self.tools.knobs);
        let topics = self.tools.catalog.all().await?;
        let topics = topics.iter().map(|topic| topic.num.0).collect();
        let laid = lay_out(footers, &topics, knobs);
        let name = |k| keys::lane_file(record.lane, record.window, job.id, k);
        let names = (0..).zip(&laid).map(|(k, _)| name(k)).collect();
        let mut job = self.reserve_uploads(job, names, since).await?;
        let (part_bytes, mut merged) = (knobs.part_bytes.max(1), Vec::new());
        let ahead = part_bytes / (inputs.len() as u64).max(1);
        let ahead = ahead.clamp(READ_AHEAD.min(part_bytes), part_bytes);
        // Of each input, the bytes of its last read that are not copied yet, and where they
        // start.
        let mut read = vec![(0, Bytes::new()); inputs.len()];
        let within = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
        for (n, (footer, spans)) in laid.into_iter().enumerate() {
            let output = job.outputs[n].clone();
            let id = output.upload_id.unwrap_or_default();
            // After the ranges comes the end of the file, which is not read.
            let mut rest: VecDeque<_> = spans.into_iter().map(Some).chain([None]).collect();
            let (mut parts, mut part, mut gathered, mut total) = (Vec::new(), Vec::new(), 0, 0);
            while let Some(next) = rest.pop_front() {
                if let Some((input, span)) = next {
                    let cut = span.end.min(span.start + part_bytes - gathered);
                    job = self.renewed(job, since).await?;
                    let (at, unread) = &mut read[input];
                    if span.start < *at || cut > *at + unread.len() as u64 {
                        let ranges = footers[input].ranges.iter();
                        let end = ranges.map(|range| range.start + range.len).max();
                        let to = cut.max((span.start + ahead).min(end.unwrap_or(cut)));
                        self.throttle.read(to - span.start).await;
                        let from = &inputs[input].0;
                        (*at, *unread) = (span.start, files.range(from, span.start..to).await?);
                        if unread.len() as u64 != to - span.start {
                            let problem = format!("{from} is shorter than its footer says");
                            return Err(FileError::Refused(problem).into());
                        }
                    }
                    // What lies before the span is of a topic that is gone.
                    unread.advance(within(span.start - *at));
                    part.push(unread.split_to(within(cut - span.start)));
                    (*at, gathered) = (cut, gathered + cut - span.start);
                    if cut < span.end {
                        rest.push_front(Some((input, cut..span.end)));
                    }
                } else {
                    let tail = lane_tail(&footer);
                    gathered += tail.len() as u64;
                    part.push(tail);
                }
                if gathered >= part_bytes || rest.is_empty() {
                    self.room().await;
                    job = self.renewed(job, since).await?;
                    self.throttle.put(gathered).await;
                    let full = part.drain(..).collect();
                    let put = files.put_part(&output.name, &id, parts.len(), full);
                    parts.push(put.await?);
                    (total, gathered) = (total + gathered, 0);
                }
            }
            files.complete_upload(&output.name, &id, parts).await?;
            job.outputs[n].bytes = total;
            merged.push(footer);
        }
        self.room().await;
        let job = held(self.tools.compaction.written(&job).await?)?;
        Ok((job, merged))
    }

    /// Swaps the rows of `swaps`, one Submit after another.
    pub(super) async fn swap_all(
        &self,
        mut job: Job,
        mut swaps: &[Swap],
        since: &mut Instant,
    ) -> Result<Job, JobError> {
        while !swaps.is_empty() {
            self.room().await;
            job = self.renewed(job, since).await?;
            let through = self.tools.compaction.swap(&job, swaps).await?;
            swaps = &swaps[through.ok_or(JobError::Taken)?..];
        }
        Ok(job)
    }
}

/// The lane files of a lane-window.
pub(super) fn lane_files(record: &LaneWindow) -> Vec<Named> {
    let named = |file: &LaneFile| {
        let name = keys::lane_file(record.lane, record.window, file.job, file.number);
        (name, file.bytes)
    };
    record.files.iter().map(named).collect()
}

/// Lays out the files of a closeout from the footers of its inputs alone: the partitions in
/// order, each one's ranges in offset order, joined while they follow on and stay within the
/// most bytes of a range. A new file starts before one would pass the most bytes of a file. The
/// ranges of a topic that is not among `topics` are left out.
fn lay_out(footers: &[RangesValue], topics: &BTreeSet<u64>, knobs: &Knobs) -> Vec<Laid> {
    let numbered = footers.iter().enumerate();
    let ranges = numbered.flat_map(|(input, footer)| footer.ranges.iter().map(move |r| (input, r)));
    let mut ranges: Vec<_> = ranges.filter(|(_, r)| topics.contains(&r.topic)).collect();
    ranges.sort_by_key(|(_, r)| (r.topic, r.partition, r.base));
    // Where the next range starts in the file being laid out.
    let (mut files, mut start) = (Vec::<Laid>::new(), 0);
    for (input, range) in ranges {
        if files.is_empty() || (start > 0 && start + range.len > knobs.file_bytes) {
            files.push(Laid::default());
            start = 0;
        }
        let Some((footer, spans)) = files.last_mut() else {
            break;
        };
        let follows = |last: &&mut RangeValue| {
            (last.topic, last.partition, last.end) == (range.topic, range.partition, range.base)
                && last.len + range.len <= knobs.range_bytes
        };
        if let Some(last) = footer.ranges.last_mut().filter(follows) {
            last.len += range.len;
            last.end = range.end;
            last.records += range.records;
            last.max_timestamp_ms = last.max_timestamp_ms.max(range.max_timestamp_ms);
        } else {
            footer.ranges.push(RangeValue {
                start,
                ..range.clone()
            });
        }
        spans.push((input, range.start..range.start + range.len));
        start += range.len;
    }
    files
}

/// The swaps of a closeout: the entries of the ranges of its `inputs` that each range of its
/// files joins become the one entry of that range.
fn joined_swaps(job: &Job, merged: &[RangesValue], inputs: &[RangesValue]) -> Vec<Swap> {
    let ranges = inputs.iter().flat_map(|footer| &footer.ranges);
    let old: BTreeMap<_, _> = ranges
        .map(|range| ((range.topic, range.partition, range.base), range.end))
        .collect();
    let mut swaps = Vec::new();
    for (output, footer) in job.outputs.iter().zip(merged) {
        for (at, end, new) in range_rows(&output.name, &footer.ranges) {
            let (topic, base) = (at.topic.0, new.base.unwrap_or(end));
            let joined = old.range((topic, at.partition, base)..(topic, at.partition, end));
            let ends = joined.map(|(_, &end)| end).collect();
            swaps.push(Swap { at, ends, new });
        }
    }
    swaps
}
