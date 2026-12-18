//! The state of producers rebuilt from the footers of the files their owners committed in the
//! last 5 minutes, for a run that took them from others or forgot them.
use crate::files::FileError;
use crate::keys;
use crate::kv::{Consistency, StoreError, corrupt};
use crate::owners::{HISTORY_MS, Owners};
use crate::values::{FileValue, FooterValue, RunValue};
use futures::{StreamExt as _, stream};
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{FileName, ProducerId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_core::producer::ProducerState;
use prost::Message as _;
use pulicat_proto::v1::Version;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;
use tokio::time::Instant;

/// The most footers read at once.
const FOOTERS_AT_ONCE: usize = 32;

/// The most `w/` records read in one call.
const FILES_AT_ONCE: usize = 100;

/// How long the footers read of a run are kept unused.
const KEPT_UNUSED: Duration = Duration::from_millis(HISTORY_MS);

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

/// The footers read so far, per run, so that the next producer taken from a run reads only the
/// files not seen yet. A run's are dropped once unused for 5 minutes.
#[derive(Debug, Default)]
pub struct Footers {
    runs: HashMap<RunId, RunFiles>,
}

#[derive(Debug)]
struct RunFiles {
    /// The committed files read, by number.
    files: BTreeMap<u64, SeenFile>,
    /// Every file at or below this number is older than 5 minutes.
    floor: u64,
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
    /// Drops the footers of each run not used for 5 minutes.
    pub fn forget_unused(&mut self) {
        let now = Instant::now();
        self.runs
            .retain(|_, run| now.duration_since(run.used) < KEPT_UNUSED);
    }

    /// The state of each of `producers` on each partition, from the files that `runs` committed
    /// in the last 5 minutes, in the order they were committed. A batch the record of its file
    /// lists as refused was not stored. Places are not known.
    ///
    /// Each run's `reserved` is read, then its `w/` records from there down, a hundred at a time,
    /// until a file older than 5 minutes or number 1; a number without one was never committed,
    /// and is read again next time. Then the footer of each file not seen yet, 32 at once, each
    /// kept as it arrives: a rebuild that fails at one footer does not read the others again.
    pub async fn rebuild<P: Copy>(
        &mut self,
        owners: &Owners,
        runs: &BTreeSet<RunId>,
        producers: &BTreeSet<ProducerId>,
    ) -> Result<States<P>, RebuildError> {
        let now = Instant::now();
        let since_ms = owners.kv.now_ms().saturating_sub(HISTORY_MS);
        for &run in runs {
            let seen = self.runs.entry(run).or_insert_with(|| RunFiles {
                files: BTreeMap::new(),
                floor: 0,
                used: now,
            });
            seen.used = now;
            seen.read(owners, run, since_ms).await?;
        }
        let mut files: Vec<&SeenFile> = runs
            .iter()
            .filter_map(|run| self.runs.get(run))
            .flat_map(|run| run.files.values())
            .collect();
        files.sort_by_key(|file| (file.version.pos, file.version.idx));
        let mut states = States::new();
        for file in files {
            for (at, batch) in &file.batches {
                if producers.contains(&batch.producer) {
                    let state = states.entry((batch.producer, *at)).or_default();
                    state.record(batch, None);
                }
            }
        }
        Ok(states)
    }
}

impl RunFiles {
    /// Reads the files of `run` committed since `since_ms` that were not seen yet.
    async fn read(
        &mut self,
        owners: &Owners,
        run: RunId,
        since_ms: u64,
    ) -> Result<(), RebuildError> {
        let key = keys::run(run);
        let Some(entry) = owners.kv.get(&key, Consistency::Linearizable).await? else {
            return Ok(());
        };
        let record = RunValue::decode(entry.value.as_slice()).map_err(|e| corrupt(&key, e))?;
        let (mut next, mut found) = (record.reserved, Vec::new());
        while next > self.floor {
            let mut numbers = Vec::new();
            while next > self.floor && numbers.len() < FILES_AT_ONCE {
                match self.files.get(&next) {
                    Some(seen) if seen.created_ms < since_ms => self.floor = next,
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
                if value.created_ms < since_ms {
                    self.floor = self.floor.max(name.seq);
                    break;
                }
                found.push((name, entry.version, value));
            }
        }
        self.files = self.files.split_off(&(self.floor + 1));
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
