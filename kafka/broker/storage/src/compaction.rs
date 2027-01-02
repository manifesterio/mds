//! The jobs of compaction and the lane-windows, as the tables hold them. Each call that writes
//! commits one Submit, but for a plan with new lanes, the finish of a job with many files or
//! lane-windows and the clearing of a job with many names, and every write of a job checks the
//! version of its record, so that a holder whose job was taken writes nothing.
mod dead;

pub use dead::DeadObject;

use crate::keys::{self, DeadFile};
use crate::kv::{Cond, Consistency, Entry, Kv, StoreError, Submitted, check, corrupt, delete, put};
use crate::log::counter;
use crate::values::{
    EntryValue, JobKind, JobState, JobValue, LaneFileValue, LaneValue, LaneWindowState,
    LaneWindowValue, OutputValue, UnreadValue, encode_counter,
};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, NodeId, TopicPartition};
use mds_kafka_broker_core::lanes::{JobId, Lane, Window};
use prost::Message as _;
use pulicat_proto::v1::{Op, Version};
use std::collections::{BTreeMap, BTreeSet};

/// The most ops of one Submit.
const OPS_AT_ONCE: usize = 100;

/// The most puts of one Submit beside the check of the job.
const PUTS_AT_ONCE: usize = OPS_AT_ONCE - 1;

/// The most changed lanes one plan writes, beside the number of the job, its record and the
/// check of the watermark.
pub const CHANGED_LANES_AT_ONCE: usize = OPS_AT_ONCE - 3;

/// The most keys read in one `TransactGet`.
const KEYS_AT_ONCE: usize = 100;

/// How many of `entries`, from the first on, one Submit of [`Compaction::put_entries`] holds:
/// beside the check of the job, each entry and a check of each topic among them.
pub fn entries_in_one_submit(entries: &[(TopicPartition, u64, EntryValue)]) -> usize {
    let mut topics = BTreeSet::new();
    let fits = entries.iter().enumerate().take_while(|(n, (at, ..))| {
        topics.insert(at.topic);
        n + topics.len() < PUTS_AT_ONCE
    });
    fits.count()
}

/// What a job does, and on what.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Work {
    /// Splits the file records from `first` to `last`, both included. No file of the split
    /// falls in a window below `floor`, the window of the record just before `first`, and none
    /// by its own commit time in a window past `ceiling`, that of the planner's clock.
    Split {
        first: IngestSeq,
        last: IngestSeq,
        floor: Window,
        ceiling: Window,
    },
    /// Merges the files of a slow lane's window.
    Closeout { lane: Lane, window: Window },
    /// Writes a window's index object and swaps its rows.
    Seal { lane: Lane, window: Window },
}

/// Who holds a job, and until when.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lease {
    pub node: NodeId,
    /// How many times the job was taken over once written.
    pub epoch: u64,
    pub until_ms: u64,
}

/// A name a job reserved, with the upload id when it is a multipart upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    pub name: String,
    pub upload_id: Option<String>,
    /// The size of the object, once the job is written.
    pub bytes: u64,
}

/// A job as read: its record and the version that every write of the job checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Job {
    pub id: JobId,
    pub version: Version,
    pub work: Work,
    pub lease: Lease,
    pub state: JobState,
    pub outputs: Vec<Output>,
    /// The level-0 files a split could not read, each with the attempts so far.
    pub unread: Vec<(IngestSeq, u32)>,
    /// Whether a round of its holder failed: it runs after the holder's other jobs, and the
    /// planner does not count it as the one closeout or seal its holder may have.
    pub failing: bool,
}

/// What a plan checks: the number of the last job given out and its version, `None` while no job
/// ever was, and the version of the watermark, `None` while no split was ever finished and no
/// window was raised.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LastJob {
    pub id: u64,
    pub version: Option<Version>,
    pub watermark: Option<Version>,
}

impl LastJob {
    /// What the next Submit that creates a job checks, after the one that created `job`.
    #[must_use]
    pub fn after(self, job: &Job) -> Self {
        Self {
            id: job.id.0,
            version: Some(job.version),
            ..self
        }
    }
}

/// Every job, the last number given out as it was before they were read, and the watermark and
/// the window of its last file as they were after. The watermark is the last file record that is
/// split, with every record before it; 0 before the first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Jobs {
    pub last: LastJob,
    pub jobs: Vec<Job>,
    pub watermark: IngestSeq,
    pub window: Option<Window>,
    /// The version of the window's key, which a raise of the window checks.
    pub window_at: Option<Version>,
}

/// The lane a partition's data goes to, as its record holds it: `lane` from the file record
/// `since` on, and `before` for earlier ones. `version` is `None` for a record that is not written
/// yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionLane {
    pub at: TopicPartition,
    pub lane: Lane,
    /// The bytes a second that decided it.
    pub rate: u64,
    pub before: Option<Lane>,
    pub since: IngestSeq,
    pub version: Option<Version>,
}

impl PartitionLane {
    /// The lane of the records of the file record `seq`.
    pub fn lane_at(&self, seq: IngestSeq) -> Lane {
        let before = self.before.filter(|_| seq < self.since);
        before.unwrap_or(self.lane)
    }
}

/// One lane file of a window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneFile {
    pub job: JobId,
    pub number: u32,
    pub bytes: u64,
}

impl From<&LaneFile> for LaneFileValue {
    fn from(file: &LaneFile) -> Self {
        Self {
            job: file.job.0,
            number: file.number,
            bytes: file.bytes,
        }
    }
}

/// A lane-window as read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaneWindow {
    pub lane: Lane,
    pub window: Window,
    pub version: Version,
    pub state: LaneWindowState,
    /// The closeout or the seal that holds it.
    pub job: Option<JobId>,
    /// Its lane files, until it is sealed.
    pub files: Vec<LaneFile>,
    /// Its index object, its size and the partitions in its directory, once sealed.
    pub index: Option<String>,
    pub index_bytes: u64,
    pub index_partitions: u32,
    /// How many of its objects are queued to be deleted.
    pub freed: u32,
}

/// The rows of one partition that become one: those at the keys `ends`, in offset order, each
/// the offset just after its last record. `new` goes to the last of them, and the others go.
#[derive(Clone, Debug, PartialEq)]
pub struct Swap {
    pub at: TopicPartition,
    pub ends: Vec<u64>,
    pub new: EntryValue,
}

/// The jobs and lane-windows of one cluster, in pulicat. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Compaction {
    kv: Kv,
}

impl Compaction {
    pub fn new(kv: Kv) -> Self {
        Self { kv }
    }

    /// Every job. The last number given out is read first and the watermark last, so that a plan
    /// that checks both aborts when a job was created that these may miss, and when one that they
    /// miss was finished.
    pub async fn jobs(&self) -> Result<Jobs, StoreError> {
        let mut last = self.last_job().await?;
        let newest = Consistency::Linearizable;
        let found = self.kv.scan_all(keys::JOBS_PREFIX, newest).await?;
        let jobs = found.iter().map(read_job).collect::<Result<_, _>>()?;
        let wanted = [keys::watermark(), keys::watermark_window()];
        let found = self.kv.transact_get(&wanted, newest).await?;
        let [watermark, window] = [0, 1].map(|n| found.get(n).and_then(Option::as_ref));
        last.watermark = watermark.map(|entry| entry.version);
        let window_at = window.map(|entry| entry.version);
        let window = window.map(|entry| counter(Some(entry))).transpose()?;
        Ok(Jobs {
            last,
            jobs,
            watermark: IngestSeq(counter(watermark)?),
            window: window.map(Window),
            window_at,
        })
    }

    /// The lane-windows that are not sealed, in the order of their windows.
    pub async fn unsealed(&self) -> Result<Vec<(Lane, Window)>, StoreError> {
        let newest = Consistency::Linearizable;
        let found = self.kv.scan_all(keys::UNSEALED_PREFIX, newest).await?;
        let read = |entry: &Entry| {
            let unsealed = keys::unsealed_at(&entry.key).map(|(window, lane)| (lane, window));
            unsealed.ok_or_else(|| corrupt(&entry.key, "not the key of a lane-window"))
        };
        found.iter().map(read).collect()
    }

    /// The records of those of `wanted` that have one, in the order asked.
    pub async fn lane_windows(
        &self,
        wanted: &[(Lane, Window)],
    ) -> Result<Vec<LaneWindow>, StoreError> {
        let records = wanted
            .iter()
            .map(|&(lane, window)| keys::lane_window(lane, window));
        let found = self.get_all(&records.collect::<Vec<_>>()).await?;
        let read = |(&(lane, window), entry): (&(Lane, Window), Option<Entry>)| {
            Some(lane_window(lane, window, &entry?))
        };
        wanted.iter().zip(found).filter_map(read).collect()
    }

    /// The lane-window of a closeout or a seal, if its record names `job`.
    pub async fn held(&self, job: &Job) -> Result<Option<LaneWindow>, StoreError> {
        let (Work::Closeout { lane, window } | Work::Seal { lane, window }) = job.work else {
            return Ok(None);
        };
        let held = self.lane_windows(&[(lane, window)]).await?.pop();
        Ok(held.filter(|held| held.job == Some(job.id)))
    }

    /// Moves the window of the watermark on to `window`, with no file: for a cluster that gets
    /// no more files, whose last window would never close. The watermark is written again as
    /// it was read, at 0 while there is none, so that its version moves: a split or a job on a
    /// lane-window that was planned from a read before this aborts at its check of the
    /// watermark, and cannot write into a window that this closed. Returns what the next Submit
    /// of the same plan checks. `None`, and nothing written, when a job was created or the
    /// watermark or its window changed since `read`.
    pub async fn raise_window(
        &self,
        read: &Jobs,
        window: Window,
    ) -> Result<Option<LastJob>, StoreError> {
        let at = |version: Option<Version>| version.map_or(Cond::Absent, Cond::Version);
        let (mut last, seq) = (read.last, encode_counter(read.watermark.0));
        let again = put(keys::watermark(), seq, at(last.watermark));
        let to = encode_counter(window.0);
        let raised = put(keys::watermark_window(), to, at(read.window_at));
        let ops = vec![again, check(keys::jobs(), at(last.version)), raised];
        let Submitted::Committed { version, .. } = self.kv.submit(ops).await? else {
            return Ok(None);
        };
        last.watermark = Some(version);
        Ok(Some(last))
    }

    /// Creates the closeout of the lane-window `held`, or its seal when `seal` says so, for
    /// `node`. The record names the job from then on, and is sealing when it is a seal. `None`,
    /// and no job, when a job was created, the watermark moved or the record changed since they
    /// were read.
    pub async fn plan_on(
        &self,
        last: LastJob,
        held: &LaneWindow,
        seal: bool,
        node: NodeId,
        lease_until_ms: u64,
    ) -> Result<Option<Job>, StoreError> {
        let (lane, window) = (held.lane, held.window);
        let (work, state) = if seal {
            (Work::Seal { lane, window }, LaneWindowState::Sealing)
        } else {
            (Work::Closeout { lane, window }, held.state)
        };
        let job = new_job(JobId(last.id + 1), work, node, lease_until_ms);
        let mut named = held.clone();
        (named.state, named.job) = (state, Some(job.id));
        let named = record_put(&named);
        let ops = vec![number(last, job.id), unmoved(last), created(&job), named];
        self.commit(job, ops).await
    }

    /// One Submit of `swaps`, from the first on, as far as it holds them: for each, its new row
    /// over the last of its rows, then deletes of the others, the newest first, each over the
    /// version read. It checks that `job` is held and that each topic exists. A row that is gone
    /// is left out, swaps whose last row is gone or whose topic is gone are passed over, and a
    /// last row that holds the new one already is not put again. How many of `swaps`, from the
    /// first on, are through; `None` when the job was taken.
    pub async fn swap(&self, job: &Job, swaps: &[Swap]) -> Result<Option<usize>, StoreError> {
        let mut gone = BTreeSet::new();
        loop {
            // The swaps whose rows one read holds, and the first whatever it has.
            let mut wanted = Vec::new();
            let front = swaps.iter().take_while(|swap| {
                let fits = wanted.is_empty() || wanted.len() + swap.ends.len() <= KEYS_AT_ONCE;
                let keys = swap.ends.iter().map(|&end| keys::entry(swap.at, end));
                wanted.extend(keys.filter(|_| fits));
                fits
            });
            let front = front.count();
            let mut rows = self.get_all(&wanted).await?.into_iter();
            let (mut ops, mut topics, mut through) = (Vec::new(), BTreeSet::new(), 0);
            for swap in &swaps[..front] {
                let topic = swap.at.topic;
                let mut found: Vec<_> = rows.by_ref().take(swap.ends.len()).collect();
                let last = found.pop().flatten().filter(|_| !gone.contains(&topic));
                let mut its = Vec::new();
                if let Some(last) = last {
                    let new = swap.new.encode_to_vec();
                    if last.value != new {
                        its.push(put(last.key, new, Cond::Version(last.version)));
                    }
                    let others = found.into_iter().rev().flatten();
                    its.extend(others.map(|row| delete(row.key, Cond::Version(row.version))));
                }
                // Beside the check of the job and one of each topic.
                let checks = 1 + topics.len() + usize::from(!topics.contains(&topic));
                let room = OPS_AT_ONCE.saturating_sub(checks + ops.len());
                let whole = its.len() <= room;
                its.truncate(room);
                if !its.is_empty() {
                    topics.insert(topic);
                    ops.append(&mut its);
                }
                if !whole {
                    break;
                }
                through += 1;
            }
            if ops.is_empty() {
                return Ok(Some(through));
            }
            let held = check(keys::job(job.id), Cond::Version(job.version));
            let exist = topics
                .iter()
                .map(|&num| check(keys::topic(num), Cond::Exists));
            let ops = std::iter::once(held).chain(exist).chain(ops).collect();
            match self.kv.submit(ops).await? {
                Submitted::Committed { .. } => return Ok(Some(through)),
                Submitted::Aborted { failed_op: 0, .. } => return Ok(None),
                // A topic that is gone; at a row, all of them are read again.
                Submitted::Aborted { failed_op, .. } => {
                    gone.extend(topics.iter().nth(failed_op - 1).copied());
                }
            }
        }
    }

    /// Finishes a closeout that is done: queues the files it merged, due at `due_ms`, and in the
    /// last Submit, with the delete of the job, makes its outputs the files of its lane-window,
    /// which is merged and names no job. Whether it was finished.
    pub async fn finish_closeout(&self, job: &Job, due_ms: u64) -> Result<bool, StoreError> {
        let held = self.held(job).await?;
        let Some(held) = held.filter(|_| job.state == JobState::Done) else {
            return Ok(false);
        };
        let queued = held.files.iter().map(|file| {
            let name = keys::lane_file(held.lane, held.window, file.job, file.number);
            let key = keys::dead_object(due_ms, &name);
            vec![put(key, Vec::new(), Cond::Unconditional)]
        });
        let outputs = (0..).zip(&job.outputs).map(|(number, output)| LaneFile {
            job: job.id,
            number,
            bytes: output.bytes,
        });
        let mut merged = held.clone();
        (merged.state, merged.job) = (LaneWindowState::Merged, None);
        merged.files = outputs.collect();
        let gone = delete(keys::job(job.id), Cond::Version(job.version));
        let end = vec![record_put(&merged), gone];
        self.submit_held(job, queued.collect(), end).await
    }

    /// Ends the seal `job`, whose rows are in: its lane-window is sealed, names the index
    /// object with its size and the `partitions` that its directory lists, lists no files, is
    /// not among the unsealed any more, and the job is deleted. Whether it did: not when the
    /// job was taken.
    pub async fn sealed(&self, job: &Job, partitions: u32) -> Result<bool, StoreError> {
        let (Some(mut sealed), Some(index)) = (self.held(job).await?, job.outputs.first()) else {
            return Ok(false);
        };
        let unsealed = keys::unsealed(sealed.window, sealed.lane);
        (sealed.state, sealed.job) = (LaneWindowState::Sealed, None);
        (sealed.index, sealed.index_bytes) = (Some(index.name.clone()), index.bytes);
        (sealed.index_partitions, sealed.files) = (partitions, Vec::new());
        let ops = vec![
            record_put(&sealed),
            delete(unsealed, Cond::Unconditional),
            delete(keys::job(job.id), Cond::Version(job.version)),
        ];
        self.submitted(ops).await
    }

    /// The lanes of those partitions that have a record, in the order asked.
    pub async fn lanes(
        &self,
        partitions: &[TopicPartition],
    ) -> Result<Vec<PartitionLane>, StoreError> {
        let wanted: Vec<_> = partitions.iter().map(|&at| keys::lane_of(at)).collect();
        let mut lanes = Vec::new();
        for (&at, entry) in partitions.iter().zip(self.get_all(&wanted).await?) {
            let Some(entry) = entry else { continue };
            let value: LaneValue = decode(&entry)?;
            let named = |name: &str| name.parse().map_err(|e| corrupt(&entry.key, e));
            let before = Some(value.before.as_str()).filter(|name| !name.is_empty());
            lanes.push(PartitionLane {
                at,
                lane: named(&value.lane)?,
                rate: value.rate,
                before: before.map(named).transpose()?,
                since: IngestSeq(value.since),
                version: Some(entry.version),
            });
        }
        Ok(lanes)
    }

    /// Creates the job of `work`, held by `node`. The `lanes` that have no record yet are put
    /// first, each if absent, in as many Submits as they need, so that they are safe to put
    /// again. The changed ones are written with the job, the first 97: the rest are left to the
    /// next plan. `None`, and no job, when a job was created or the watermark moved since `last`
    /// was read, or a new lane's record is there by now: read again.
    pub async fn plan(
        &self,
        last: LastJob,
        work: Work,
        node: NodeId,
        lease_until_ms: u64,
        lanes: &[PartitionLane],
    ) -> Result<Option<Job>, StoreError> {
        let (new, changed): (Vec<_>, Vec<_>) = lanes
            .iter()
            .copied()
            .partition(|lane| lane.version.is_none());
        for page in new.chunks(OPS_AT_ONCE) {
            let puts = page.iter().map(lane_put).collect();
            if let Submitted::Aborted { .. } = self.kv.submit(puts).await? {
                return Ok(None);
            }
        }
        let job = new_job(JobId(last.id + 1), work, node, lease_until_ms);
        let changed = changed.into_iter().take(CHANGED_LANES_AT_ONCE);
        let changed = changed.map(|lane| lane_put(&lane));
        let ops = [number(last, job.id), created(&job)]
            .into_iter()
            .chain(changed);
        let ops = ops.chain(std::iter::once(unmoved(last)));
        self.commit(job, ops.collect()).await
    }

    /// Writes the names `job` will write, before any object. `None` when the job was taken, as
    /// for each write of a job below.
    pub async fn reserve(
        &self,
        job: &Job,
        outputs: Vec<Output>,
    ) -> Result<Option<Job>, StoreError> {
        let job = job.clone();
        self.rewrite(Job { outputs, ..job }).await
    }

    /// Writes that every object of `job` is complete in S3.
    pub async fn written(&self, job: &Job) -> Result<Option<Job>, StoreError> {
        let state = JobState::Written;
        self.rewrite(Job {
            state,
            ..job.clone()
        })
        .await
    }

    /// Writes that the rows of `job` are in.
    pub async fn done(&self, job: &Job) -> Result<Option<Job>, StoreError> {
        let state = JobState::Done;
        self.rewrite(Job {
            state,
            ..job.clone()
        })
        .await
    }

    /// Counts one more attempt that could not read the level-0 file of record `seq`.
    pub async fn failed_read(&self, job: &Job, seq: IngestSeq) -> Result<Option<Job>, StoreError> {
        let mut job = job.clone();
        match job.unread.iter_mut().find(|(unread, _)| *unread == seq) {
            Some((_, attempts)) => *attempts += 1,
            None => job.unread.push((seq, 1)),
        }
        self.rewrite(job).await
    }

    /// Marks the job `id` failing, if `node` still holds it, it is not done and it is not marked
    /// yet: one read, and a write the first time only.
    pub async fn mark_failing(&self, id: JobId, node: NodeId) -> Result<(), StoreError> {
        let Some(entry) = self.get(&keys::job(id)).await? else {
            return Ok(());
        };
        let mut job = read_job(&entry)?;
        let open = matches!(job.state, JobState::Reserved | JobState::Written);
        if job.lease.node == node && open && !job.failing {
            job.failing = true;
            self.rewrite(job).await?;
        }
        Ok(())
    }

    pub async fn renew(&self, job: &Job, lease_until_ms: u64) -> Result<Option<Job>, StoreError> {
        let mut job = job.clone();
        job.lease.until_ms = lease_until_ms;
        self.rewrite(job).await
    }

    /// Puts the entries, as many as [`entries_in_one_submit`] counts at most, each at the offset
    /// just after its last record, if `job` is still held. Those of a topic that is gone are left
    /// out. Whether the job was held.
    pub async fn put_entries(
        &self,
        job: &Job,
        entries: &[(TopicPartition, u64, EntryValue)],
    ) -> Result<bool, StoreError> {
        let mut entries: Vec<_> = entries.iter().collect();
        loop {
            let topics: BTreeSet<_> = entries.iter().map(|(at, ..)| at.topic).collect();
            let held = check(keys::job(job.id), Cond::Version(job.version));
            let exist = topics
                .iter()
                .map(|&num| check(keys::topic(num), Cond::Exists));
            let puts = entries.iter().map(|(at, end, value)| {
                let key = keys::entry(*at, *end);
                put(key, value.encode_to_vec(), Cond::Unconditional)
            });
            let ops = std::iter::once(held).chain(exist).chain(puts).collect();
            let Submitted::Aborted { failed_op, .. } = self.kv.submit(ops).await? else {
                return Ok(true);
            };
            // Op 0 is the check of the job, and the checks of the topics follow it.
            let Some(&gone) = failed_op.checked_sub(1).and_then(|n| topics.iter().nth(n)) else {
                return Ok(false);
            };
            entries.retain(|(at, ..)| at.topic != gone);
        }
    }

    /// Finishes a split that is done and whose first record follows the watermark: queues its
    /// level-0 `files`, due at `due_ms`, lists its `lane_files` in their lane-windows, moves the
    /// watermark to its last record, writes `end`, the window of that record, beside it and
    /// deletes the job. Files and lane-windows that do not fit
    /// beside the watermark and the job go in Submits before, and a lane file that is listed
    /// already is not listed again, so that a finish can be sent again. Whether it was finished:
    /// not when the split is not done or not next,
    /// or when the job was taken or the watermark or a lane-window moved meanwhile.
    ///
    /// # Errors
    /// Also, before any Submit, when a lane file is of a window that has closed, below that of
    /// the watermark, or of a lane-window that is not open or that a job holds.
    pub async fn finish_split(
        &self,
        job: &Job,
        files: &[FileName],
        due_ms: u64,
        lane_files: &[(Lane, Window, LaneFile)],
        end: Window,
    ) -> Result<bool, StoreError> {
        let Work::Split { first, last, .. } = job.work else {
            return Ok(false);
        };
        let read = [keys::watermark(), keys::watermark_window()];
        let mut read = self.get_all(&read).await?.into_iter();
        let (watermark, closed) = (read.next().flatten(), read.next().flatten());
        if job.state != JobState::Done || counter(watermark.as_ref())? + 1 != first.0 {
            return Ok(false);
        }
        let closed = Window(counter(closed.as_ref())?);
        let read = watermark.map_or(Cond::Absent, |entry| Cond::Version(entry.version));
        let end = vec![
            put(keys::watermark(), encode_counter(last.0), read),
            put(
                keys::watermark_window(),
                encode_counter(end.0),
                Cond::Unconditional,
            ),
            // The check of the job, in the one op that a Submit may have on its key.
            delete(keys::job(job.id), Cond::Version(job.version)),
        ];
        let queued = files.iter().map(|&file| {
            let key = keys::dead_file(DeadFile { file, due_ms });
            put(key, Vec::new(), Cond::Unconditional)
        });
        // The lane-windows first: one that cannot take its files stops the finish before any
        // level-0 file is queued.
        let mut puts = self.listed(lane_files, closed).await?;
        puts.extend(queued.map(|queued| vec![queued]));
        self.submit_held(job, puts, end).await
    }

    /// Replaces a job that was not written by a new one with a new number, held by `node`, which
    /// is not failing, and marks the old one abandoned, for [`Compaction::clear`]. The
    /// lane-window of a closeout or a
    /// seal names the new job from then on. `None` when the old job was taken or another job was
    /// created meanwhile.
    pub async fn replace(
        &self,
        job: &Job,
        node: NodeId,
        lease_until_ms: u64,
    ) -> Result<Option<Job>, StoreError> {
        let last = self.last_job().await?;
        let mut new = new_job(JobId(last.id + 1), job.work, node, lease_until_ms);
        new.unread.clone_from(&job.unread);
        let abandoned = Job {
            state: JobState::Abandoned,
            ..job.clone()
        };
        let old = job_value(&abandoned).encode_to_vec();
        let old = put(keys::job(job.id), old, Cond::Version(job.version));
        let mut ops = vec![number(last, new.id), old, created(&new)];
        if !matches!(job.work, Work::Split { .. }) {
            let Some(held) = self.held(job).await? else {
                return Ok(None);
            };
            let named = Some(new.id);
            ops.push(record_put(&LaneWindow { job: named, ..held }));
        }
        self.commit(new, ops).await
    }

    /// Queues the names an abandoned job reserved, with their upload ids, due at `due_ms`, and
    /// deletes it. Names that do not fit beside the delete go in Submits before it, so that a
    /// clearing can be sent again. Whether it was cleared: not when the job is gone or changed.
    pub async fn clear(&self, job: &Job, due_ms: u64) -> Result<bool, StoreError> {
        let queued = job.outputs.iter().map(|output| {
            let key = keys::dead_object(due_ms, &output.name);
            let upload = output.upload_id.clone().unwrap_or_default();
            vec![put(key, upload.into_bytes(), Cond::Unconditional)]
        });
        let end = delete(keys::job(job.id), Cond::Version(job.version));
        self.submit_held(job, queued.collect(), vec![end]).await
    }

    /// Submits `puts` and then `end`, which writes the record of `job`, in as many Submits as
    /// they need, the last one with `end`. Each one before it checks that `job` is as it was.
    /// The ops of one of `puts` stay in one Submit. Whether all of them committed.
    async fn submit_held(
        &self,
        job: &Job,
        puts: Vec<Vec<Op>>,
        mut end: Vec<Op>,
    ) -> Result<bool, StoreError> {
        let mut puts = puts.into_iter().peekable();
        loop {
            let mut page = Vec::new();
            // With the check of the job, a Submit holds as many of these as it holds entries.
            while let Some(ops) = puts.next_if(|ops| page.len() + ops.len() <= PUTS_AT_ONCE) {
                page.extend(ops);
            }
            if puts.peek().is_none() && page.len() + end.len() <= OPS_AT_ONCE {
                page.append(&mut end);
                return self.submitted(page).await;
            }
            page.insert(0, check(keys::job(job.id), Cond::Version(job.version)));
            if !self.submitted(page).await? {
                return Ok(false);
            }
        }
    }

    /// Whether one Submit of `ops` committed.
    async fn submitted(&self, ops: Vec<Op>) -> Result<bool, StoreError> {
        let submitted = self.kv.submit(ops).await?;
        Ok(matches!(submitted, Submitted::Committed { .. }))
    }

    /// The keys as they are now, in the order asked, read 100 at a time.
    async fn get_all(&self, keys: &[Vec<u8>]) -> Result<Vec<Option<Entry>>, StoreError> {
        let mut found = Vec::with_capacity(keys.len());
        for page in keys.chunks(KEYS_AT_ONCE) {
            let newest = Consistency::Linearizable;
            found.extend(self.kv.transact_get(page, newest).await?);
        }
        Ok(found)
    }

    /// Gives a written job to `node`, which goes on with its rows under a higher epoch. It is
    /// not failing for its new holder.
    pub async fn take_over(
        &self,
        job: &Job,
        node: NodeId,
        lease_until_ms: u64,
    ) -> Result<Option<Job>, StoreError> {
        let lease = Lease {
            node,
            epoch: job.lease.epoch + 1,
            until_ms: lease_until_ms,
        };
        self.rewrite(Job {
            lease,
            failing: false,
            ..job.clone()
        })
        .await
    }

    async fn get(&self, key: &[u8]) -> Result<Option<Entry>, StoreError> {
        self.kv.get(key, Consistency::Linearizable).await
    }

    async fn last_job(&self) -> Result<LastJob, StoreError> {
        let found = self.get(&keys::jobs()).await?;
        Ok(LastJob {
            id: counter(found.as_ref())?,
            version: found.map(|entry| entry.version),
            watermark: None,
        })
    }

    async fn rewrite(&self, job: Job) -> Result<Option<Job>, StoreError> {
        let value = job_value(&job).encode_to_vec();
        let op = put(keys::job(job.id), value, Cond::Version(job.version));
        self.commit(job, vec![op]).await
    }

    /// One Submit that writes `job`: the job at its new version, or `None` when it aborted.
    async fn commit(&self, mut job: Job, ops: Vec<Op>) -> Result<Option<Job>, StoreError> {
        match self.kv.submit(ops).await? {
            Submitted::Committed { version, .. } => {
                job.version = version;
                Ok(Some(job))
            }
            Submitted::Aborted { .. } => Ok(None),
        }
    }

    /// The puts that add to their lane-windows those of `lane_files` that are not listed there,
    /// each over the version read, and that open a lane-window that has no record, with its key
    /// among those that are not sealed. None of them may be of a window below `closed`, or of a
    /// lane-window that is not open or that a job holds.
    async fn listed(
        &self,
        lane_files: &[(Lane, Window, LaneFile)],
        closed: Window,
    ) -> Result<Vec<Vec<Op>>, StoreError> {
        let mut added: BTreeMap<(Lane, Window), Vec<LaneFileValue>> = BTreeMap::new();
        for (lane, window, file) in lane_files {
            let files = added.entry((*lane, *window)).or_default();
            files.push(file.into());
        }
        let wanted = added
            .keys()
            .map(|&(lane, window)| keys::lane_window(lane, window));
        let wanted: Vec<_> = wanted.collect();
        let found = self.get_all(&wanted).await?;
        let mut puts = Vec::new();
        for ((((lane, window), mut files), key), entry) in added.into_iter().zip(wanted).zip(found)
        {
            let read = entry.as_ref().map(decode::<LaneWindowValue>).transpose()?;
            // A record that is not there yet is open.
            let mut value = read.unwrap_or_default();
            let open = value.state == i32::from(LaneWindowState::Open) && value.job.is_none();
            if window < closed || !open {
                return Err(corrupt(&key, "a lane-window that takes no more files"));
            }
            files.retain(|file| !value.files.contains(file));
            if files.is_empty() {
                continue;
            }
            value.files.extend(files);
            let cond = entry.map_or(Cond::Absent, |entry| Cond::Version(entry.version));
            let mut ops = vec![put(key, value.encode_to_vec(), cond)];
            if cond == Cond::Absent {
                let unsealed = keys::unsealed(window, lane);
                ops.push(put(unsealed, Vec::new(), Cond::Unconditional));
            }
            puts.push(ops);
        }
        Ok(puts)
    }
}

/// A job that was just planned; its version is set by the Submit that creates it.
fn new_job(id: JobId, work: Work, node: NodeId, lease_until_ms: u64) -> Job {
    Job {
        id,
        version: Version::default(),
        work,
        lease: Lease {
            node,
            epoch: 0,
            until_ms: lease_until_ms,
        },
        state: JobState::Reserved,
        outputs: Vec::new(),
        unread: Vec::new(),
        failing: false,
    }
}

/// The put of a partition's lane record, over the version it was read at, or if it is absent.
fn lane_put(lane: &PartitionLane) -> Op {
    let value = LaneValue {
        lane: lane.lane.to_string(),
        rate: lane.rate,
        before: lane
            .before
            .map(|before| before.to_string())
            .unwrap_or_default(),
        since: lane.since.0,
    };
    let cond = lane.version.map_or(Cond::Absent, Cond::Version);
    put(keys::lane_of(lane.at), value.encode_to_vec(), cond)
}

/// The put of the record of `job`, which was just planned, if there is none.
fn created(job: &Job) -> Op {
    let value = job_value(job).encode_to_vec();
    put(keys::job(job.id), value, Cond::Absent)
}

/// The check that the watermark is as `last` was read with it.
fn unmoved(last: LastJob) -> Op {
    let cond = last.watermark.map_or(Cond::Absent, Cond::Version);
    check(keys::watermark(), cond)
}

fn lane_window(lane: Lane, window: Window, entry: &Entry) -> Result<LaneWindow, StoreError> {
    let value: LaneWindowValue = decode(entry)?;
    let state = LaneWindowState::try_from(value.state).map_err(|e| corrupt(&entry.key, e))?;
    let files = value.files.iter().map(|file| LaneFile {
        job: JobId(file.job),
        number: file.number,
        bytes: file.bytes,
    });
    Ok(LaneWindow {
        lane,
        window,
        version: entry.version,
        state,
        job: value.job.map(JobId),
        files: files.collect(),
        index: value.index,
        index_bytes: value.index_bytes,
        index_partitions: value.index_partitions,
        freed: value.freed,
    })
}

/// The put of a lane-window's record over the version it was read at.
fn record_put(record: &LaneWindow) -> Op {
    let value = LaneWindowValue {
        state: record.state.into(),
        job: record.job.map(|job| job.0),
        files: record.files.iter().map(Into::into).collect(),
        index: record.index.clone(),
        freed: record.freed,
        index_bytes: record.index_bytes,
        index_partitions: record.index_partitions,
    };
    let key = keys::lane_window(record.lane, record.window);
    put(key, value.encode_to_vec(), Cond::Version(record.version))
}

/// The put of `job` as the last number given out, if `last` still is.
fn number(last: LastJob, job: JobId) -> Op {
    let cond = last.version.map_or(Cond::Absent, Cond::Version);
    put(keys::jobs(), encode_counter(job.0), cond)
}

fn decode<T: prost::Message + Default>(entry: &Entry) -> Result<T, StoreError> {
    T::decode(entry.value.as_slice()).map_err(|e| corrupt(&entry.key, e))
}

fn job_value(job: &Job) -> JobValue {
    let outputs = job.outputs.iter().map(|output| OutputValue {
        name: output.name.clone(),
        upload_id: output.upload_id.clone(),
        bytes: output.bytes,
    });
    let unread = job.unread.iter().map(|&(seq, attempts)| UnreadValue {
        seq: seq.0,
        attempts,
    });
    let mut value = JobValue {
        node_id: job.lease.node.0,
        epoch: job.lease.epoch,
        lease_ms: job.lease.until_ms,
        state: job.state.into(),
        outputs: outputs.collect(),
        unread: unread.collect(),
        failing: job.failing,
        ..JobValue::default()
    };
    let (kind, lane_window) = match job.work {
        Work::Split {
            first,
            last,
            floor,
            ceiling,
        } => {
            (value.first_seq, value.last_seq) = (first.0, last.0);
            (value.window, value.ceiling) = (floor.0, ceiling.0);
            (JobKind::Split, None)
        }
        Work::Closeout { lane, window } => (JobKind::Closeout, Some((lane, window))),
        Work::Seal { lane, window } => (JobKind::Seal, Some((lane, window))),
    };
    value.kind = kind.into();
    if let Some((lane, window)) = lane_window {
        (value.lane, value.window) = (lane.to_string(), window.0);
    }
    value
}

fn read_job(entry: &Entry) -> Result<Job, StoreError> {
    let key = &entry.key;
    let id = keys::job_id(key).ok_or_else(|| corrupt(key, "not the key of a job"))?;
    let value: JobValue = decode(entry)?;
    let lane = || value.lane.parse::<Lane>().map_err(|e| corrupt(key, e));
    let window = Window(value.window);
    let work = match JobKind::try_from(value.kind).map_err(|e| corrupt(key, e))? {
        JobKind::Split => Work::Split {
            first: IngestSeq(value.first_seq),
            last: IngestSeq(value.last_seq),
            floor: window,
            ceiling: Window(value.ceiling),
        },
        JobKind::Closeout => Work::Closeout {
            lane: lane()?,
            window,
        },
        JobKind::Seal => Work::Seal {
            lane: lane()?,
            window,
        },
    };
    let outputs = value.outputs.into_iter().map(|output| Output {
        name: output.name,
        upload_id: output.upload_id,
        bytes: output.bytes,
    });
    let unread = value.unread.iter();
    Ok(Job {
        id,
        version: entry.version,
        work,
        lease: Lease {
            node: NodeId(value.node_id),
            epoch: value.epoch,
            until_ms: value.lease_ms,
        },
        state: JobState::try_from(value.state).map_err(|e| corrupt(key, e))?,
        outputs: outputs.collect(),
        unread: unread.map(|u| (IngestSeq(u.seq), u.attempts)).collect(),
        failing: value.failing,
    })
}
