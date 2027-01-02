//! What a broker reads of the partitions' logs: where each ends, the runs of records copied
//! into other objects, and the files committed.
use crate::files::Slice;
use crate::keys;
use crate::kv::{Cond, Consistency, Entry, Kv, StoreError, Submitted, check, corrupt, delete, put};
use crate::values::{EntryValue, FileRecordValue, RowLevel, decode_counter, encode_counter};
use futures::future::try_join_all;
use mds_kafka_broker_core::ids::{FileName, IngestSeq, TopicNum, TopicPartition};
use prost::Message as _;
use pulicat_proto::v1::Version;
use std::collections::BTreeSet;
use std::ops::Range;

/// The most partitions read in one `TransactGet`: `i` and two keys of each, at most 100 keys.
const PARTITIONS_AT_ONCE: usize = 49;

/// The most log starts moved in one Submit: a put of each and at most as many checks of topics, of
/// the 100 ops it holds.
pub const STARTS_AT_ONCE: usize = 50;

/// A partition's log as one read saw it: it holds the offsets `start..end`, and `end` is where it
/// ended just after the file record `as_of`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    pub start: u64,
    pub end: u64,
    pub as_of: IngestSeq,
}

/// A partition's bounds read so that its start can be moved.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LogStart {
    pub at: TopicPartition,
    pub bounds: Bounds,
    /// The version of the start's key; `None` while the key is absent, which means a start of 0.
    pub version: Option<Version>,
}

/// One committed file, as its record lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileRecord {
    pub seq: IngestSeq,
    pub file: FileName,
    /// When it was committed; 0 when the record holds no time.
    pub created_ms: u64,
    pub slices: Vec<Slice>,
}

/// A run of one partition's records in an object that is not a level-0 file: the offsets
/// `base..end` are the bytes `range` of `object`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitEntry {
    pub base: u64,
    pub end: u64,
    pub object: String,
    pub range: Range<u64>,
    pub max_timestamp_ms: i64,
    /// What the row points at: for a window record `range` is its partition's block of the index
    /// object `object`.
    pub level: RowLevel,
    /// The version of the row's key, which a delete of the row checks.
    pub version: Version,
    /// The window of a window record, and the one that a file left in place counts in.
    pub period: u64,
    /// The bytes of the records it covers.
    pub bytes: u64,
    /// Whether it points at a level-0 file left in place.
    pub left: bool,
}

/// The logs of one cluster, read from pulicat. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Logs {
    kv: Kv,
}

impl Logs {
    pub fn new(kv: Kv) -> Self {
        Self { kv }
    }

    /// Each partition's bounds, in the order asked. `i`, `l` and `s` of up to 49 partitions are read
    /// in one `TransactGet`, so each answer's `as_of` is the `i` read with it.
    pub async fn bounds(
        &self,
        partitions: &[TopicPartition],
        consistency: Consistency,
    ) -> Result<Vec<Bounds>, StoreError> {
        let reads = partitions
            .chunks(PARTITIONS_AT_ONCE)
            .map(|chunk| self.starts_of(chunk, consistency));
        let read = try_join_all(reads).await?.concat();
        Ok(read.into_iter().map(|start| start.bounds).collect())
    }

    /// One `TransactGet`, of at most 49 partitions.
    async fn starts_of(
        &self,
        partitions: &[TopicPartition],
        consistency: Consistency,
    ) -> Result<Vec<LogStart>, StoreError> {
        let counters = partitions
            .iter()
            .flat_map(|&at| [keys::high_watermark(at), keys::log_start(at)]);
        let wanted: Vec<Vec<u8>> = std::iter::once(keys::ingest()).chain(counters).collect();
        let read = self.kv.transact_get(&wanted, consistency).await?;
        let as_of = IngestSeq(counter(read[0].as_ref())?);
        let starts = partitions.iter().enumerate().map(|(n, &at)| {
            let (end, start) = (1 + 2 * n, 2 + 2 * n);
            let bounds = Bounds {
                start: counter(read[start].as_ref())?,
                end: counter(read[end].as_ref())?,
                as_of,
            };
            let version = read[start].as_ref().map(|entry| entry.version);
            Ok(LogStart {
                at,
                bounds,
                version,
            })
        });
        starts.collect()
    }

    /// The first entry of `at` that ends past `offset`, if any. It may begin past `offset` too.
    pub async fn entry_after(
        &self,
        at: TopicPartition,
        offset: u64,
        consistency: Consistency,
    ) -> Result<Option<SplitEntry>, StoreError> {
        let after = keys::entry(at, offset);
        let found = self
            .kv
            .first_after(&keys::entries(at), after, consistency)
            .await?;
        found.map(|entry| split_entry(&entry)).transpose()
    }

    /// Every row of `at` that ends past `offset`, in the order of the offsets, read in pages: the
    /// rows of a search by time, which are not one snapshot.
    pub async fn rows_after(
        &self,
        at: TopicPartition,
        offset: u64,
        consistency: Consistency,
    ) -> Result<Vec<SplitEntry>, StoreError> {
        let (rows, after) = (keys::entries(at), keys::entry(at, offset));
        let found = self.kv.scan_after(&rows, after, consistency).await?;
        found.iter().map(split_entry).collect()
    }

    /// The first `most` rows of `at`, the oldest first, at the newest state, in one call.
    pub async fn oldest_rows(
        &self,
        at: TopicPartition,
        most: u32,
    ) -> Result<Vec<SplitEntry>, StoreError> {
        let newest = Consistency::Linearizable;
        let found = self.kv.first(&keys::entries(at), most, newest).await?;
        found.iter().map(split_entry).collect()
    }

    /// Deletes up to 100 rows, of any partitions, each the offset its key holds and the version
    /// it was read at, in one Submit. Whether it committed: when a row changed since, none goes.
    pub async fn delete_rows(
        &self,
        rows: &[(TopicPartition, u64, Version)],
    ) -> Result<bool, StoreError> {
        let gone = |&(at, end, read): &(_, _, _)| delete(keys::entry(at, end), Cond::Version(read));
        let submitted = self.kv.submit(rows.iter().map(gone).collect()).await?;
        Ok(matches!(submitted, Submitted::Committed { .. }))
    }

    /// The file records after `seq`, in order.
    pub async fn records_after(
        &self,
        seq: IngestSeq,
        consistency: Consistency,
    ) -> Result<Vec<FileRecord>, StoreError> {
        let after = keys::file_record(seq);
        let found = self
            .kv
            .scan_after(keys::INGEST_PREFIX, after, consistency)
            .await?;
        found.iter().map(file_record).collect()
    }

    /// The first file record that still exists, at the newest state; `None` when all of them were
    /// trimmed. Records are trimmed in order, so every record before it is gone.
    pub async fn first_record(&self) -> Result<Option<IngestSeq>, StoreError> {
        let newest = Consistency::Linearizable;
        let found = self.kv.first(keys::INGEST_PREFIX, 1, newest).await?;
        found.first().map(ingest_seq).transpose()
    }

    /// The last file record committed, at the newest state, whether it still exists or not.
    pub async fn last_record(&self) -> Result<IngestSeq, StoreError> {
        let newest = Consistency::Linearizable;
        let found = self.kv.get(&keys::ingest(), newest).await?;
        counter(found.as_ref()).map(IngestSeq)
    }

    /// Whether the topic exists, at the newest state.
    pub async fn topic_exists(&self, num: TopicNum) -> Result<bool, StoreError> {
        let newest = Consistency::Linearizable;
        Ok(self.kv.get(&keys::topic(num), newest).await?.is_some())
    }

    /// Each partition's bounds at the newest state, in the order asked, with the version that
    /// [`Logs::move_starts`] checks. Up to 49 partitions are read in one call, and one call is
    /// made after another, as the background jobs must.
    pub async fn starts(&self, partitions: &[TopicPartition]) -> Result<Vec<LogStart>, StoreError> {
        let mut starts = Vec::with_capacity(partitions.len());
        for chunk in partitions.chunks(PARTITIONS_AT_ONCE) {
            starts.extend(self.starts_of(chunk, Consistency::Linearizable).await?);
        }
        Ok(starts)
    }

    /// Moves the start of up to [`STARTS_AT_ONCE`] partitions, each read by [`Logs::starts`] and
    /// given with its new start, in one Submit that checks each at the version read. It checks too
    /// that each topic still exists, so that no start comes back once a deleted topic is cleared.
    /// A partition whose start another broker moved since, and every partition of a topic that is
    /// gone, is left as it is, and the others are moved without it, in a Submit of their own.
    /// Whether each was moved, in the order given.
    pub async fn move_starts(&self, moves: &[(LogStart, u64)]) -> Result<Vec<bool>, StoreError> {
        let mut done = vec![true; moves.len()];
        loop {
            let left: Vec<usize> = (0..moves.len()).filter(|&n| done[n]).collect();
            if left.is_empty() {
                return Ok(done);
            }
            let topics: BTreeSet<TopicNum> = left.iter().map(|&n| moves[n].0.at.topic).collect();
            let exist = topics
                .iter()
                .map(|&num| check(keys::topic(num), Cond::Exists));
            let puts = left.iter().map(|&n| {
                let (read, start) = &moves[n];
                let cond = read.version.map_or(Cond::Absent, Cond::Version);
                put(keys::log_start(read.at), encode_counter(*start), cond)
            });
            match self.kv.submit(exist.chain(puts).collect()).await? {
                Submitted::Committed { .. } => return Ok(done),
                Submitted::Aborted { failed_op, .. } => match topics.iter().nth(failed_op) {
                    Some(&gone) => {
                        for n in left {
                            done[n] = moves[n].0.at.topic != gone;
                        }
                    }
                    None => done[left[failed_op - topics.len()]] = false,
                },
            }
        }
    }
}

fn split_entry(entry: &Entry) -> Result<SplitEntry, StoreError> {
    let key = &entry.key;
    let value = EntryValue::decode(entry.value.as_slice()).map_err(|e| corrupt(key, e))?;
    let end = keys::entry_end(key).ok_or_else(|| corrupt(key, "not the key of an entry"))?;
    // A row says its base; one that does not holds a record for every offset before its end.
    let base = match value.base {
        Some(base) => Some(base).filter(|&base| base <= end),
        None => end.checked_sub(u64::from(value.records)),
    };
    let base =
        base.ok_or_else(|| corrupt(key, "a base past the end, or more records than offsets"))?;
    let level = RowLevel::try_from(value.level).map_err(|e| corrupt(key, e))?;
    let ranged = level == RowLevel::Range;
    let range_end = value
        .start
        .checked_add(value.len)
        .ok_or_else(|| corrupt(key, "bytes past 64 bits"))?;
    Ok(SplitEntry {
        base,
        end,
        object: value.object,
        range: value.start..range_end,
        max_timestamp_ms: value.max_timestamp_ms,
        level,
        version: entry.version,
        period: value.period,
        bytes: if ranged { value.len } else { value.bytes },
        left: value.left_in_lane.is_some(),
    })
}

/// The counter read at a key, 0 while the key is absent.
pub(crate) fn counter(found: Option<&Entry>) -> Result<u64, StoreError> {
    found.map_or(Ok(0), |entry| {
        decode_counter(&entry.value).map_err(|e| corrupt(&entry.key, e))
    })
}

fn ingest_seq(entry: &Entry) -> Result<IngestSeq, StoreError> {
    let seq = keys::ingest_seq(&entry.key);
    seq.ok_or_else(|| corrupt(&entry.key, "not the key of a file record"))
}

/// The file record read at a key under `i/`.
pub(crate) fn file_record(entry: &Entry) -> Result<FileRecord, StoreError> {
    let key = &entry.key;
    let seq = ingest_seq(entry)?;
    let value = FileRecordValue::decode(entry.value.as_slice()).map_err(|e| corrupt(key, e))?;
    let created_ms = value.created_ms;
    let (file, slices) = value.into_slices();
    Ok(FileRecord {
        seq,
        file,
        created_ms,
        slices,
    })
}
