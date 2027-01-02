//! A broker's round of work, and the worker of a split: it reads the level-0 files once, writes
//! their records again by partition into a lane file for each lane and window, and then puts the
//! entries. Every write of the job checks that it still holds it.
use super::{Compactor, JobError, left_in_place};
use bytes::Bytes;
use mds_kafka_broker_core::ids::{IngestSeq, TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::{Lane, RateClass, RetentionClass, Window};
use mds_kafka_broker_storage::compaction::{
    Job, Output, PartitionLane, Work, entries_in_one_submit,
};
use mds_kafka_broker_storage::files::{FOOTER_READ, FileError, LaneBody, Slice, SliceBytes};
use mds_kafka_broker_storage::keys;
use mds_kafka_broker_storage::kv::{Consistency, StoreError};
use mds_kafka_broker_storage::log::FileRecord;
use mds_kafka_broker_storage::values::{EntryValue, JobState, RangeValue};
use object_store::PutPayload;
use std::collections::BTreeMap;
use std::sync::{MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// The waits after the first and after the second attempt at a level-0 file that counts: the
/// file is not there, or its bytes do not fit its record.
const READ_PAUSES: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(30)];

/// The wait before a level-0 file is read again when S3 did not answer, which counts nothing.
const UNANSWERED_PAUSE: Duration = Duration::from_secs(30);

/// A partition's entry and the offset just after its last record.
type Row = (TopicPartition, u64, EntryValue);

/// A level-0 file of a split, with the window it counts in and its slices of topics that exist,
/// each with its first offset.
struct Source {
    record: FileRecord,
    window: Window,
    slices: Vec<(Slice, u64)>,
}

/// The slices of a split, and where each of their partitions goes.
struct Sources {
    files: Vec<Source>,
    lanes: BTreeMap<TopicPartition, PartitionLane>,
}

impl Compactor {
    /// One round of a broker. First it renews the jobs that it holds and that wait behind
    /// another, when half a lease has passed since it last did, so that the planner takes none
    /// from a broker that is alive; the job that runs goes on renewing them between its steps.
    /// Then it runs one job: the split with the first records, or when it holds no split its
    /// oldest closeout or seal that is not failing, or else its oldest failing one. A closeout
    /// or a seal that fails, but not because another broker holds it, is counted in
    /// `kafka_compaction_job_failures_total` and marked failing in its record.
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
        mine.sort_by_key(|job| match job.work {
            Work::Split { first, .. } => (0, first.0),
            Work::Closeout { .. } | Work::Seal { .. } => (1 + u8::from(job.failing), job.id.0),
        });
        self.waiting().1 = mine.get(1..).unwrap_or_default().to_vec();
        let Some(next) = mine.first() else {
            return Ok(());
        };
        self.renew_waiting().await?;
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

    fn waiting(&self) -> MutexGuard<'_, (Instant, Vec<Job>)> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Renews the jobs that wait behind the one this round runs, when half a lease has passed
    /// since they last were, and keeps them as the renewals return them: the next renewal
    /// needs their versions. One that another broker took is dropped.
    async fn renew_waiting(&self) -> Result<(), StoreError> {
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

    /// Reads each level-0 file of the split once, regroups it by partition, writes one lane file
    /// per lane and window, and then the entries. A file that is not there, or whose bytes do not
    /// fit its record, in three attempts is left in place. While S3 does not answer, the split
    /// waits and reads again. A job that was written already is taken up from its lane files.
    ///
    /// # Errors
    /// A call to pulicat or to S3 failed, or another broker holds the job now.
    pub async fn split(&self, job: Job) -> Result<(), JobError> {
        let Work::Split {
            first,
            last,
            floor,
            ceiling,
        } = job.work
        else {
            return Ok(());
        };
        // Before anything is read: the job may have waited for its holder most of a lease.
        // `since` is when this broker last renewed it.
        let mut since = Instant::now();
        let job = self.renew(job, &mut since).await?;
        let sources = self.sources(first, last, floor, ceiling).await?;
        let job = self.renewed(job, &mut since).await?;
        let (mut job, mut rows) = if job.state == JobState::Written {
            self.written_rows(job, &mut since).await?
        } else {
            self.write(job, &sources, &mut since).await?
        };
        for source in &sources.files {
            if left_in_place(&job, source.record.seq) {
                rows.extend(left_rows(source, &sources.lanes));
            }
        }
        let mut rest = rows.as_slice();
        while !rest.is_empty() {
            let (page, left) = rest.split_at(entries_in_one_submit(rest));
            rest = left;
            self.room().await;
            job = self.renewed(job, &mut since).await?;
            if !self.tools.compaction.put_entries(&job, page).await? {
                return Err(JobError::Taken);
            }
        }
        self.room().await;
        held(self.tools.compaction.done(&job).await?)?;
        Ok(())
    }

    /// The file records from `first` to `last`, each slice with its window and first offset:
    /// where its partition ends, less the records of that slice and of every later one, up to the
    /// record the end was read at.
    async fn sources(
        &self,
        first: IngestSeq,
        last: IngestSeq,
        floor: Window,
        ceiling: Window,
    ) -> Result<Sources, StoreError> {
        let (logs, newest) = (&self.tools.logs, Consistency::Linearizable);
        let before = IngestSeq(first.0.saturating_sub(1));
        let mut records = logs.records_after(before, newest).await?;
        let topics = self.tools.catalog.all().await?.into_iter();
        let classes: BTreeMap<_, _> = topics
            .map(|topic| (topic.num, RetentionClass::of(&topic.configs)))
            .collect();
        for record in &mut records {
            record.slices.retain(|s| classes.contains_key(&s.at.topic));
        }
        let split = records.iter().take_while(|record| record.seq <= last);
        let slices = split.flat_map(|record| record.slices.iter().map(|s| s.at));
        let mut partitions: Vec<TopicPartition> = slices.collect();
        partitions.sort_unstable();
        partitions.dedup();
        let bounds = logs.bounds(&partitions, newest).await?;
        let read_to = records.last().map_or(before, |record| record.seq);
        records.extend(logs.records_after(read_to, newest).await?);
        // Each partition's offset just after the record being looked at, going back.
        let mut ends: BTreeMap<_, _> = partitions.iter().copied().zip(bounds).collect();
        let mut files = Vec::new();
        for mut record in records.into_iter().rev() {
            let mut slices = Vec::new();
            for &slice in record.slices.iter().rev() {
                let Some(bounds) = ends.get_mut(&slice.at) else {
                    continue;
                };
                if record.seq > bounds.as_of {
                    continue;
                }
                let end = bounds.end.checked_sub(u64::from(slice.records));
                bounds.end = end.ok_or_else(|| StoreError::Corrupt {
                    key: format!("d/{}/{}/l", slice.at.topic.0, slice.at.partition),
                    problem: "ends before the records of its file records".to_owned(),
                })?;
                slices.push((slice, bounds.end));
            }
            if record.seq <= last {
                slices.reverse();
                record.slices.clear();
                let window = floor;
                files.push(Source {
                    record,
                    window,
                    slices,
                });
            }
        }
        files.reverse();
        let mut window = floor;
        for file in &mut files {
            window = Window::capped(file.record.created_ms, window, ceiling, &self.tools.knobs);
            file.window = window;
        }
        let had = self.tools.compaction.lanes(&partitions).await?;
        let had: BTreeMap<_, _> = had.into_iter().map(|lane| (lane.at, lane)).collect();
        let lanes = partitions.into_iter().filter_map(|at| {
            let class = *classes.get(&at.topic)?;
            let slow = || PartitionLane {
                at,
                lane: Lane::of(class, RateClass::Slow, at, &self.tools.knobs),
                rate: 0,
                before: None,
                since: IngestSeq(0),
                version: None,
            };
            Some((at, had.get(&at).copied().unwrap_or_else(slow)))
        });
        let lanes = lanes.collect();
        Ok(Sources { files, lanes })
    }

    /// Writes the lane files of the split and marks the job written. Returns it with the rows of
    /// their ranges.
    async fn write(
        &self,
        mut job: Job,
        sources: &Sources,
        since: &mut Instant,
    ) -> Result<(Job, Vec<Row>), JobError> {
        let (files, knobs) = (&self.tools.files, &self.tools.knobs);
        let mut groups: BTreeMap<(Lane, Window), Vec<SliceBytes>> = BTreeMap::new();
        for source in &sources.files {
            let seq = source.record.seq;
            while !left_in_place(&job, seq) {
                job = self.renewed(job, since).await?;
                match self.slices(source).await {
                    Ok(slices) => {
                        for slice in slices {
                            let lane = sources.lanes[&slice.at].lane_at(seq);
                            let group = groups.entry((lane, source.window)).or_default();
                            group.push(slice);
                        }
                        break;
                    }
                    Err(error @ FileError::Unavailable(_)) => {
                        tracing::warn!(%error, file = ?source.record.file, "could not read a file");
                        job = self.pause(job, since, UNANSWERED_PAUSE).await?;
                    }
                    Err(error) => {
                        tracing::warn!(%error, file = ?source.record.file, "could not split a file");
                        self.room().await;
                        job = held(self.tools.compaction.failed_read(&job, seq).await?)?;
                        let mut unread = job.unread.iter();
                        let attempts = unread.find(|unread| unread.0 == seq).map_or(0, |u| u.1);
                        let after = usize::try_from(attempts).unwrap_or(0).checked_sub(1);
                        if let Some(&pause) = after.and_then(|n| READ_PAUSES.get(n)) {
                            job = self.pause(job, since, pause).await?;
                        }
                    }
                }
            }
        }
        let (mut names, mut bodies) = (Vec::new(), Vec::new());
        for ((lane, window), slices) in groups {
            names.push(keys::lane_file(lane, window, job.id, 0));
            bodies.push(LaneBody::of(&slices, knobs.range_bytes)?);
        }
        let mut job = self.reserve_uploads(job, names, since).await?;
        let mut rows = Vec::new();
        for (n, body) in bodies.into_iter().enumerate() {
            let output = job.outputs[n].clone();
            let id = output.upload_id.unwrap_or_default();
            let (mut parts, mut total) = (Vec::new(), 0);
            for part in parts_of(body.payload, knobs.part_bytes) {
                self.room().await;
                job = self.renewed(job, since).await?;
                let len = part.content_length() as u64;
                self.throttle.put(len).await;
                parts.push(files.put_part(&output.name, &id, parts.len(), part).await?);
                total += len;
            }
            files.complete_upload(&output.name, &id, parts).await?;
            job.outputs[n].bytes = total;
            rows.extend(range_rows(&output.name, &body.ranges.ranges));
        }
        self.room().await;
        let job = held(self.tools.compaction.written(&job).await?)?;
        Ok((job, rows))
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

    /// The slices of `source`, out of its file, which is read whole.
    ///
    /// # Errors
    /// The file could not be read, or its bytes are not the whole batches its record lists.
    async fn slices(&self, source: &Source) -> Result<Vec<SliceBytes>, FileError> {
        let file = source.record.file;
        let bytes = self.tools.files.whole(file).await?;
        self.throttle.read(bytes.len() as u64).await;
        let cut = |&(slice, base): &(Slice, u64)| {
            let start = usize::try_from(slice.start).ok()?;
            let end = start.checked_add(usize::try_from(slice.len).ok()?)?;
            let bytes: Bytes = (end <= bytes.len()).then(|| bytes.slice(start..end))?;
            let at = slice.at;
            Some(SliceBytes { at, base, bytes })
        };
        let slices: Option<Vec<SliceBytes>> = source.slices.iter().map(cut).collect();
        let slices = slices.ok_or_else(|| {
            FileError::Refused(format!("{file:?} is shorter than its record says"))
        })?;
        // Laid out on their own, so that a file whose bytes do not fit is known by itself.
        for (&(slice, _), cut) in source.slices.iter().zip(&slices) {
            let body = LaneBody::of(std::slice::from_ref(cut), self.tools.knobs.range_bytes)?;
            let held: u32 = body.ranges.ranges.iter().map(|range| range.records).sum();
            if held != slice.records {
                let problem = format!("{file:?} holds other records than its record says");
                return Err(FileError::Refused(problem));
            }
        }
        Ok(slices)
    }

    /// The rows of a written job, from the footers of its lane files.
    async fn written_rows(
        &self,
        mut job: Job,
        since: &mut Instant,
    ) -> Result<(Job, Vec<Row>), JobError> {
        let mut rows = Vec::new();
        for output in job.outputs.clone() {
            job = self.renewed(job, since).await?;
            self.throttle.read(output.bytes.min(FOOTER_READ)).await;
            let footer = self.tools.files.lane_footer(&output.name, output.bytes);
            rows.extend(range_rows(&output.name, &footer.await?.ranges));
        }
        Ok((job, rows))
    }

    /// Waits for `pause`, renewing the lease before and while, so that it never ends under the
    /// wait.
    async fn pause(
        &self,
        mut job: Job,
        since: &mut Instant,
        pause: Duration,
    ) -> Result<Job, JobError> {
        let until = Instant::now() + pause;
        loop {
            job = self.renewed(job, since).await?;
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(job);
            }
            sleep(left.min(self.tools.knobs.lease / 4)).await;
        }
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

/// The rows of a file left in place: each slice points at the level-0 object itself.
fn left_rows<'a>(
    source: &'a Source,
    lanes: &'a BTreeMap<TopicPartition, PartitionLane>,
) -> impl Iterator<Item = Row> + 'a {
    let file = source.record.file;
    source.slices.iter().map(move |&(slice, base)| {
        let entry = EntryValue {
            object: format!("wal/{}/{}", file.run.0, file.seq),
            start: slice.start,
            len: slice.len,
            records: slice.records,
            base: Some(base),
            period: source.window.0,
            // Its newest timestamp is not known, so no search by time may skip it.
            max_timestamp_ms: i64::MAX,
            left_in_lane: Some(lanes[&slice.at].lane_at(source.record.seq).to_string()),
            ..EntryValue::default()
        };
        (slice.at, base + u64::from(slice.records), entry)
    })
}

/// `payload` cut into parts of `size` bytes, the last one what is left. No byte is copied.
fn parts_of(payload: PutPayload, size: u64) -> Vec<PutPayload> {
    let size = usize::try_from(size).unwrap_or(usize::MAX).max(1);
    let (mut parts, mut part, mut room) = (Vec::new(), Vec::new(), size);
    for mut chunk in payload {
        while !chunk.is_empty() {
            let cut = chunk.split_to(chunk.len().min(room));
            room -= cut.len();
            part.push(cut);
            if room == 0 {
                parts.push(part.drain(..).collect());
                room = size;
            }
        }
    }
    if !part.is_empty() {
        parts.push(part.into_iter().collect());
    }
    parts
}
