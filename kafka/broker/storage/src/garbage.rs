//! The files that nothing reads any more, from the trim of their records to the delete of their
//! objects, and what is left to clean up of the runs that were fenced.
//!
//! A file is dead once its record `i/{seq}` is trimmed: it then waits in the queue of the run that
//! wrote it, `gc/{run}/{due}/{seq}`, until its object is due to be deleted. Its `w/{run}/{seq}`
//! stays until the object is gone, so that no commit of it sent again can apply. Every call that
//! writes commits one Submit at most, so that its caller can pause between two. A Submit that
//! aborts wrote nothing, and a change of a run record is then sent again at once.
use crate::keys::{self, DeadFile};
use crate::kv::{Cond, Consistency, Kv, StoreError, Submitted, check, corrupt, delete, put};
use crate::log::file_record;
use crate::values::{FenceValue, RunValue};
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::{FileName, IngestSeq, RunId};
use prost::Message as _;
use pulicat_proto::v1::Op;
use std::ops::Range;
use std::time::Duration;

/// The most files trimmed in one Submit: a put and a delete for each, of the 100 ops it holds.
pub const TRIMMED_AT_ONCE: u32 = 50;

/// The most files taken off a queue in one Submit: two deletes for each and a put of the run
/// record, of the 100 ops it holds.
pub const COLLECTED_AT_ONCE: u32 = 49;

/// The most file numbers looked up in one call: the keys it holds.
pub const SWEPT_AT_ONCE: u64 = 100;

/// The most runs read in one call: the record and the fence of each, of the 100 keys it holds.
const RUNS_AT_ONCE: usize = 50;

/// A fenced run that is not cleaned up yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FencedRun {
    pub run: RunId,
    pub fenced_ms: u64,
    /// The file numbers it may have used: 1 to this one.
    pub reserved: u64,
    /// The highest of them that was collected, or 0.
    pub collected: u64,
    /// Whether the objects it never committed are deleted.
    pub swept: bool,
}

/// The dead files and fenced runs of one cluster. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Garbage {
    kv: Kv,
}

impl Garbage {
    pub fn new(kv: Kv) -> Self {
        Self { kv }
    }

    /// Trims the oldest file records before `point`, up to [`TRIMMED_AT_ONCE`]: each file goes into
    /// the queue of its run, due at `due_ms`, in the Submit that deletes its record. The delete is
    /// the claim: when another broker trimmed one of them first, nothing is written, and the next
    /// call reads what is left. So a trim queues a file once; the finish of a split, sent again,
    /// queues its files again, due at another time. Whether records before `point` may be left;
    /// the caller calls again until none are.
    pub async fn trim(&self, point: IngestSeq, due_ms: u64) -> Result<bool, StoreError> {
        let newest = Consistency::Linearizable;
        let oldest = self.kv.first(keys::INGEST_PREFIX, TRIMMED_AT_ONCE, newest);
        let oldest = oldest.await?;
        let oldest: Vec<_> = oldest.iter().map(file_record).collect::<Result<_, _>>()?;
        let dead = &oldest[..oldest.partition_point(|record| record.seq < point)];
        let Some(last) = dead.last() else {
            return Ok(false);
        };
        let ops = dead.iter().flat_map(|record| {
            let queued = DeadFile {
                file: record.file,
                due_ms,
            };
            [
                put(keys::dead_file(queued), Vec::new(), Cond::Unconditional),
                delete(keys::file_record(record.seq), Cond::Exists),
            ]
        });
        let submitted = self.kv.submit(ops.collect()).await?;
        // Records are numbered without gaps, so `last` tells whether some before `point` are left.
        Ok(matches!(submitted, Submitted::Aborted { .. }) || last.seq.0 + 1 < point.0)
    }

    /// Queues a file that its run may have put to S3 and will never commit, due `delay` from now.
    /// Returns only once pulicat has answered, however long that takes: the run commits no other
    /// file before. `false`, and nothing is queued, when the run is fenced: its sweep finds the
    /// file, and an entry written after its cleanup would stay for ever.
    pub async fn discard(&self, file: FileName, delay: Duration) -> Result<bool, StoreError> {
        let delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        let due_ms = self.kv.now_ms().saturating_add(delay_ms);
        let queued = keys::dead_file(DeadFile { file, due_ms });
        let ops = vec![
            put(queued, Vec::new(), Cond::Unconditional),
            check(keys::fence(file.run), Cond::Absent),
        ];
        let answered = self.kv.submit_until_answered(ops).await?;
        Ok(matches!(answered.outcome, Submitted::Committed { .. }))
    }

    /// The files in the queue of `run` that are due at `now_ms`, the first due first, up to
    /// [`COLLECTED_AT_ONCE`]. Files due at the same time come in no useful order. The caller calls
    /// again once these are off the queue.
    pub async fn due(&self, run: RunId, now_ms: u64) -> Result<Vec<DeadFile>, StoreError> {
        let (queue, end) = (keys::dead_files(run), keys::dead_files_end(run, now_ms));
        let newest = Consistency::Linearizable;
        let first = self.kv.first(&queue, COLLECTED_AT_ONCE, newest).await?;
        let due = first.iter().take_while(|entry| entry.key < end);
        due.map(|entry| {
            keys::dead_file_at(&entry.key)
                .ok_or_else(|| corrupt(&entry.key, "not the key of a dead file"))
        })
        .collect()
    }

    /// Takes files whose objects were deleted, a page that [`due`](Self::due) gave, off the queue of
    /// `run`: one Submit deletes their `gc/` and `w/` records and raises `collected` in the run
    /// record, at the version read, to the highest of them. `collected` stays below `in_doubt`, a
    /// file that the run may have put and that nothing may point at: the sweep that finds it looks
    /// only above `collected`. Safe to repeat.
    pub async fn collected(
        &self,
        run: RunId,
        files: &[DeadFile],
        in_doubt: Option<u64>,
    ) -> Result<(), StoreError> {
        // A file queued twice has two entries and one record, which a Submit may name once.
        let records = files.iter().enumerate().flat_map(|(n, &dead)| {
            let new = files[..n].iter().all(|other| other.file != dead.file);
            let record = new.then(|| keys::file(dead.file));
            [Some(keys::dead_file(dead)), record].into_iter().flatten()
        });
        let deletes = records.map(|key| delete(key, Cond::Unconditional));
        let highest = files.iter().map(|dead| dead.file.seq).max().unwrap_or(0);
        let highest = in_doubt.map_or(highest, |seq| highest.min(seq.saturating_sub(1)));
        let raise = |record: &mut RunValue| record.collected = record.collected.max(highest);
        self.change_run(run, deletes.collect(), raise).await
    }

    /// One Submit of `ops` and of the record of `run` as `change` leaves it, at the version read. A
    /// run that was cleaned up has no record and gets none.
    async fn change_run(
        &self,
        run: RunId,
        ops: Vec<Op>,
        change: impl Fn(&mut RunValue),
    ) -> Result<(), StoreError> {
        let key = keys::run(run);
        // The run itself, or another broker that cleans up after it, may write the record meanwhile.
        loop {
            let mut ops = ops.clone();
            if let Some(entry) = self.kv.get(&key, Consistency::Linearizable).await? {
                let old = RunValue::decode(entry.value.as_slice());
                let old = old.map_err(|e| corrupt(&key, e))?;
                let mut record = old.clone();
                change(&mut record);
                if record != old {
                    let at_version = Cond::Version(entry.version);
                    ops.push(put(key.clone(), record.encode_to_vec(), at_version));
                }
            }
            if ops.is_empty() || matches!(self.kv.submit(ops).await?, Submitted::Committed { .. }) {
                return Ok(());
            }
        }
    }

    /// The runs that are fenced and not cleaned up yet: those with a run record and a fence that
    /// are not in `live`. The two of a run are read at one position of the log, so what it
    /// reserved is final.
    pub async fn fenced_runs(&self, live: &LiveBrokers) -> Result<Vec<FencedRun>, StoreError> {
        let newest = Consistency::Linearizable;
        let entries = self.kv.scan_all(keys::RUNS_PREFIX, newest).await?;
        let runs = entries.iter().filter_map(|entry| keys::run_id(&entry.key));
        let runs: Vec<RunId> = runs
            .filter(|&run| live.iter().all(|broker| broker.run != run))
            .collect();
        let mut fenced = Vec::new();
        for page in runs.chunks(RUNS_AT_ONCE) {
            let wanted = page
                .iter()
                .flat_map(|&run| [keys::run(run), keys::fence(run)]);
            let wanted: Vec<_> = wanted.collect();
            let found = self.kv.transact_get(&wanted, newest).await?;
            for (&run, found) in page.iter().zip(found.chunks(2)) {
                let [Some(entry), Some(fence)] = found else {
                    continue;
                };
                let record = RunValue::decode(entry.value.as_slice());
                let record = record.map_err(|e| corrupt(&entry.key, e))?;
                let value = FenceValue::decode(fence.value.as_slice());
                fenced.push(FencedRun {
                    run,
                    fenced_ms: value.map_err(|e| corrupt(&fence.key, e))?.fenced_ms,
                    reserved: record.reserved,
                    collected: record.collected,
                    swept: record.swept_ms.is_some(),
                });
            }
        }
        Ok(fenced)
    }

    /// The numbers among `numbers`, at most [`SWEPT_AT_ONCE`], that have no `w/` record: for a
    /// fenced run, the files that will never be committed, whose objects may have been put all the
    /// same, and those collected already.
    pub async fn uncommitted(
        &self,
        run: RunId,
        numbers: Range<u64>,
    ) -> Result<Vec<u64>, StoreError> {
        let files = numbers.clone().map(|seq| keys::file(FileName { run, seq }));
        let files: Vec<_> = files.collect();
        let found = self
            .kv
            .transact_get(&files, Consistency::Linearizable)
            .await?;
        let missing = numbers.zip(found).filter(|(_, found)| found.is_none());
        Ok(missing.map(|(seq, _)| seq).collect())
    }

    /// Writes that every object `run` never committed is deleted, at the version of its record
    /// read.
    pub async fn swept(&self, run: RunId) -> Result<(), StoreError> {
        let now_ms = self.kv.now_ms();
        let sweep = |record: &mut RunValue| {
            record.swept_ms.get_or_insert(now_ms);
        };
        self.change_run(run, Vec::new(), sweep).await
    }

    /// Raises `collected` of a fenced run to `number`, once no file up to there is left: the sweep
    /// deleted those never committed, and the others were collected. So a sweep that stops halfway
    /// is gone on with from there.
    pub async fn raise_collected(&self, run: RunId, number: u64) -> Result<(), StoreError> {
        let raise = |record: &mut RunValue| record.collected = record.collected.max(number);
        self.change_run(run, Vec::new(), raise).await
    }

    /// Whether no file of `run` is left to collect: nothing is under `w/{run}/` or `gc/{run}/`.
    pub async fn is_collected(&self, run: RunId) -> Result<bool, StoreError> {
        // The records first: a fenced run without one gets no new file in its queue.
        for prefix in [keys::files(run), keys::dead_files(run)] {
            let left = self.kv.first(&prefix, 1, Consistency::Linearizable).await?;
            if !left.is_empty() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Forgets a run that is swept, is collected and owns no producer: one Submit deletes `r/{run}`
    /// and `pt/{run}`. `f/{run}` stays for ever, because it is what refuses a commit of the run if
    /// its process wakes from a long pause.
    pub async fn forget_run(&self, run: RunId) -> Result<(), StoreError> {
        let records = [keys::run(run), keys::taken(run)];
        let ops = records.map(|key| delete(key, Cond::Unconditional));
        self.kv.submit(ops.into()).await.map(drop)
    }
}
