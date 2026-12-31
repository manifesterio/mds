//! The state of producers rebuilt from the footers of the files their owners committed, for a run
//! that took them from others or forgot them. Time only chooses where a producer's files start: at
//! the first one committed within the producer history, by the clock of the run that committed it.
//! From there on, every file of the producer's runs is replayed in the order of the log, however
//! old its own time looks, since the clocks of runs differ: a file may look older than one
//! committed before it.
use crate::files::FileError;
use crate::keys;
use crate::kv::{Consistency, StoreError, corrupt};
use crate::owners::Owners;
use crate::values::{FileValue, FooterValue, RunValue};
use futures::{StreamExt as _, stream};
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{FileName, ProducerId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_core::producer::ProducerState;
use prost::Message as _;
use pulicat_proto::v1::Version;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use tokio::time::Instant;

/// The most footers read at once.
const FOOTERS_AT_ONCE: usize = 32;

/// The most `w/` records read in one call.
const FILES_AT_ONCE: usize = 100;

/// Why producers could not be rebuilt. Nothing is assumed of them: the rebuild is tried again.
#[derive(Debug)]
pub enum RebuildError {
    Store(StoreError),
    File(FileError),
}

impl From<StoreError> for RebuildError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<FileError> for RebuildError {
    fn from(error: FileError) -> Self {
        Self::File(error)
    }
}

/// The states of producers on partitions.
pub type States<P> = HashMap<(ProducerId, TopicPartition), ProducerState<P>>;

/// The position in the log of the commit of a file, from the version of its `w/` record.
type Position = (u64, u32);

/// A file looked up and not read yet: its name, the version of its `w/` record, and the record.
type Unread = (FileName, Version, FileValue);

/// The footers read so far, per run, so that the next producer taken from a run reads only the
/// files not seen yet. Once a rebuild is done, the files of a run older than the producer history
/// are dropped; a later rebuild that starts before them reads them again. A run's are dropped once
/// unused for as long as the producer history.
#[derive(Debug, Default)]
pub struct Footers {
    runs: HashMap<RunId, RunFiles>,
}

#[derive(Debug)]
struct RunFiles {
    /// The committed files read, by number.
    files: BTreeMap<u64, SeenFile>,
    /// The newest file found older than the producer history, by number, and its position: every
    /// file at or below it is older too.
    floor: Option<(u64, Position)>,
    /// The number up to which the files may be gone from S3: none of them is needed any more.
    collected: u64,
    used: Instant,
}

/// What a committed file holds of producers: its stored batches with a producer, in footer
/// order, and the version of its `w/` record, which is the log position of its commit.
#[derive(Debug)]
struct SeenFile {
    version: Version,
    created_ms: u64,
    batches: Vec<(TopicPartition, Sequenced)>,
}

impl Footers {
    /// Drops the footers of each run not used for as long as the producer history of `owners`.
    pub fn forget_unused(&mut self, owners: &Owners) {
        let now = Instant::now();
        self.runs
            .retain(|_, run| now.duration_since(run.used) < owners.history);
    }

    /// The state of each of `producers` on each partition, from the files of its own runs given
    /// with it: the first of them committed within the producer history and every one committed
    /// after it, in the order they were committed. A producer none of whose runs committed a file
    /// within the producer history has no state. A batch the record of its file lists as refused
    /// was not stored. Places are not known.
    ///
    /// Each run's `reserved` is read, then its `w/` records from there down, a hundred at a time,
    /// until a file older than the producer history or the last one collected; a number without one
    /// was never committed, and is read again next time. A run whose older files a producer still
    /// needs is then read on down until a file committed before that producer's first, or the last
    /// one collected. Then the footer of each file not seen yet, 32 at once, each kept as it
    /// arrives: a rebuild that fails at one footer does not read the others again.
    pub async fn rebuild<P: Copy>(
        &mut self,
        owners: &Owners,
        producers: &BTreeMap<ProducerId, BTreeSet<RunId>>,
    ) -> Result<States<P>, RebuildError> {
        let now = Instant::now();
        let since_ms = owners.history_start(owners.kv.now_ms());
        let runs: BTreeSet<RunId> = producers.values().flatten().copied().collect();
        for &run in &runs {
            let seen = self.runs.entry(run).or_insert_with(|| RunFiles {
                files: BTreeMap::new(),
                floor: None,
                collected: 0,
                used: now,
            });
            seen.used = now;
            seen.read_recent(owners, run, since_ms).await?;
        }
        let starts: HashMap<ProducerId, Position> = producers
            .iter()
            .filter_map(|(&producer, runs)| {
                let firsts = runs
                    .iter()
                    .filter_map(|run| self.runs.get(run)?.first_recent());
                firsts.min().map(|start| (producer, start))
            })
            .collect();
        let mut cuts: BTreeMap<RunId, Position> = BTreeMap::new();
        for (producer, &start) in &starts {
            for &run in &producers[producer] {
                let cut = cuts.entry(run).or_insert(start);
                *cut = (*cut).min(start);
            }
        }
        for (run, cut) in cuts {
            if let Some(seen) = self.runs.get_mut(&run) {
                seen.read_older(owners, run, cut).await?;
            }
        }
        let mut files: Vec<(RunId, &SeenFile)> = runs
            .iter()
            .filter_map(|&run| Some((run, self.runs.get(&run)?)))
            .flat_map(|(run, seen)| seen.files.values().map(move |file| (run, file)))
            .collect();
        files.sort_by_key(|(_, file)| position(&file.version));
        let mut states = States::new();
        for (run, file) in files {
            let at_or_after = |producer| {
                let start = starts.get(&producer);
                start.is_some_and(|&start| position(&file.version) >= start)
                    && producers[&producer].contains(&run)
            };
            for (at, batch) in &file.batches {
                if at_or_after(batch.producer) {
                    let state = states.entry((batch.producer, *at)).or_default();
                    state.record(batch, None);
                }
            }
        }
        for run in &runs {
            if let Some(seen) = self.runs.get_mut(run) {
                seen.files = seen.files.split_off(&(seen.above() + 1));
            }
        }
        Ok(states)
    }
}

impl RunFiles {
    /// The number above which files are kept: that of the floor or of the last one collected.
    fn above(&self) -> u64 {
        self.floor.map_or(0, |(seq, _)| seq).max(self.collected)
    }

    /// The position of the first file kept above the floor: all of those were committed within
    /// the producer history.
    fn first_recent(&self) -> Option<Position> {
        let mut recent = self.files.range(self.above() + 1..);
        recent.next().map(|(_, file)| position(&file.version))
    }

    /// Reads the files of `run` committed since `since_ms` that were not seen yet, from its
    /// `reserved` down to the floor or the last one collected, and raises the floor to the newest
    /// older file found.
    async fn read_recent(
        &mut self,
        owners: &Owners,
        run: RunId,
        since_ms: u64,
    ) -> Result<(), RebuildError> {
        let key = keys::run(run);
        let Some(entry) = owners.kv.get(&key, Consistency::Linearizable).await? else {
            // The run was cleaned up: all its files are gone.
            self.files.clear();
            self.floor = None;
            return Ok(());
        };
        let record = RunValue::decode(entry.value.as_slice()).map_err(|e| corrupt(&key, e))?;
        self.collected = record.collected;
        let older = |created_ms: u64, _: Position| created_ms < since_ms;
        let (stop, found) = self
            .look_up(owners, run, record.reserved, self.above(), older)
            .await?;
        self.floor = stop.or(self.floor);
        self.read_footers(owners, found).await
    }

    /// Reads the files of `run` at or below the floor and not collected that were committed at or
    /// after `cut`, not seen yet.
    async fn read_older(
        &mut self,
        owners: &Owners,
        run: RunId,
        cut: Position,
    ) -> Result<(), RebuildError> {
        let Some((seq, at)) = self.floor else {
            return Ok(());
        };
        if at < cut {
            return Ok(());
        }
        let before = |_: u64, at: Position| at < cut;
        let above = self.collected;
        let (_, found) = self.look_up(owners, run, seq, above, before).await?;
        self.read_footers(owners, found).await
    }

    /// Looks up the files of `run` from number `next` down to just above `above`, those not seen
    /// yet a hundred at a time, until the first for which `stops` holds of its time and position.
    /// Returns that one's number and position, and the files not seen yet before it.
    async fn look_up(
        &self,
        owners: &Owners,
        run: RunId,
        mut next: u64,
        above: u64,
        stops: impl Fn(u64, Position) -> bool,
    ) -> Result<(Option<(u64, Position)>, Vec<Unread>), RebuildError> {
        let (mut stop, mut found) = (None, Vec::new());
        while stop.is_none() && next > above {
            let mut numbers = Vec::new();
            while stop.is_none() && next > above && numbers.len() < FILES_AT_ONCE {
                match self.files.get(&next) {
                    Some(seen) if stops(seen.created_ms, position(&seen.version)) => {
                        stop = Some((next, position(&seen.version)));
                    }
                    Some(_) => {}
                    None => numbers.push(next),
                }
                next -= 1;
            }
            let names: Vec<FileName> = numbers.iter().map(|&seq| FileName { run, seq }).collect();
            if names.is_empty() {
                continue;
            }
            let wanted: Vec<Vec<u8>> = names.iter().map(|&name| keys::file(name)).collect();
            let entries = owners
                .kv
                .transact_get(&wanted, Consistency::Linearizable)
                .await?;
            for (name, entry) in names.into_iter().zip(entries) {
                let Some(entry) = entry else { continue };
                let value = FileValue::decode(entry.value.as_slice())
                    .map_err(|e| corrupt(&entry.key, e))?;
                let at = position(&entry.version);
                if stops(value.created_ms, at) {
                    stop = Some((name.seq, at));
                    break;
                }
                found.push((name, entry.version, value));
            }
        }
        Ok((stop, found))
    }

    /// Reads the footer of each of `found`, 32 at once, keeping each as it arrives.
    async fn read_footers(
        &mut self,
        owners: &Owners,
        found: Vec<Unread>,
    ) -> Result<(), RebuildError> {
        let mut read = stream::iter(found)
            .map(|(name, version, value)| async move {
                let footer = owners.files.footer(name, value.bytes).await?;
                let batches = stored_batches(&footer, &value.refused)?;
                let seen = SeenFile {
                    version,
                    created_ms: value.created_ms,
                    batches,
                };
                Ok::<_, RebuildError>((name.seq, seen))
            })
            .buffer_unordered(FOOTERS_AT_ONCE);
        while let Some(footer) = read.next().await {
            let (seq, seen) = footer?;
            self.files.insert(seq, seen);
        }
        Ok(())
    }
}

fn position(version: &Version) -> Position {
    (version.pos, version.idx)
}

/// The batches with a producer that `footer` lists, in order, without those whose index is in
/// `refused`.
fn stored_batches(
    footer: &FooterValue,
    refused: &[u32],
) -> Result<Vec<(TopicPartition, Sequenced)>, FileError> {
    let refused: BTreeSet<u32> = refused.iter().copied().collect();
    let mut index = 0_u32;
    let mut batches = Vec::new();
    for part in &footer.parts {
        let Some(slice) = &part.slice else {
            return Err(FileError::Refused(
                "a footer part without its slice".to_owned(),
            ));
        };
        let at = TopicPartition {
            topic: TopicNum(slice.topic),
            partition: slice.partition,
        };
        for batch in &part.producers {
            let kept = !refused.contains(&index);
            index += 1;
            let Ok(epoch) = i16::try_from(batch.epoch) else {
                return Err(FileError::Refused(format!("the epoch {}", batch.epoch)));
            };
            if kept {
                let sequenced = Sequenced {
                    producer: ProducerId(batch.producer),
                    epoch,
                    first_seq: batch.first_seq,
                    last_seq: batch.last_seq,
                };
                batches.push((at, sequenced));
            }
        }
    }
    Ok(batches)
}
