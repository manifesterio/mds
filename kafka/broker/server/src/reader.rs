//! From an offset to the bytes stored.
use crate::segments::Segments;
use crate::watermarks::Watermarks;
use bytes::Bytes;
use mds_kafka_broker_core::ids::TopicPartition;
use mds_kafka_broker_storage::files::{FileError, Files};
use mds_kafka_broker_storage::kv::{Consistency, StoreError};
use mds_kafka_broker_storage::log::{Bounds, Logs, STARTS_AT_ONCE};
use mds_kafka_broker_storage::recent::Lookup;

/// How many times DeleteRecords reads the starts and moves those short of their offsets before it
/// gives up. One round moves them and the next finds them moved; the others are for starts that
/// another broker moved first.
const DELETE_ROUNDS: usize = 5;

/// Why a partition could not be read.
#[derive(Debug)]
pub enum ReadError {
    Store(StoreError),
    File(FileError),
    /// The record of the offset was trimmed: the log starts past it now. The bounds as they are
    /// at the newest state.
    Trimmed(Bounds),
    /// The record of the offset was trimmed because its topic was deleted.
    Deleted,
}

/// Whole batches of one partition as stored; the first begins at offset `base`.
#[derive(Clone, Debug)]
pub struct Stretch {
    pub base: u64,
    pub records: u32,
    pub bytes: Bytes,
}

/// Reads partitions' records, wherever they are stored. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Reader {
    watermarks: Watermarks,
    logs: Logs,
    segments: Segments,
    files: Files,
}

impl Reader {
    pub fn new(watermarks: Watermarks, logs: Logs, segments: Segments, files: Files) -> Self {
        Self {
            watermarks,
            logs,
            segments,
            files,
        }
    }

    /// Each partition's bounds as held, read again when old.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn bounds(&self, at: &[TopicPartition]) -> Result<Vec<Bounds>, StoreError> {
        self.watermarks.bounds(at).await
    }

    /// One partition's bounds at the newest state of pulicat, held too when the latest read.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn fresh(&self, at: TopicPartition) -> Result<Bounds, StoreError> {
        self.watermarks.fresh(at).await
    }

    /// Moves the start of each partition up to the offset given with it, or to its end for
    /// `None`, as DeleteRecords asks. The bounds are read at the newest state; a start at or past
    /// the offset is left as it is, and one that another broker moved meanwhile is read and tried
    /// again. The new starts are held, so that this broker refuses a fetch before them at once.
    ///
    /// Returns where each partition starts afterwards, in the order asked, and `None` for an
    /// offset past the partition's end, which moves nothing.
    ///
    /// # Errors
    /// Pulicat could not be read or written, or a start was still short of its offset after
    /// [`DELETE_ROUNDS`], as when its topic was deleted meanwhile. Some of the starts may have
    /// moved.
    pub async fn delete_before(
        &self,
        asked: &[(TopicPartition, Option<u64>)],
    ) -> Result<Vec<Option<u64>>, StoreError> {
        let at: Vec<TopicPartition> = asked.iter().map(|&(at, _)| at).collect();
        let mut wanted: Vec<Option<u64>> = asked.iter().map(|&(_, offset)| offset).collect();
        for _ in 0..DELETE_ROUNDS {
            // The starts read last are the answer: what is still short of its offset is moved,
            // and then all are read again.
            let read = self.logs.starts(&at).await?;
            let (mut answer, mut moves) = (Vec::with_capacity(read.len()), Vec::new());
            for (read, wanted) in read.into_iter().zip(&mut wanted) {
                let Bounds { start, end, .. } = read.bounds;
                let offset = *wanted.get_or_insert(end);
                if start < offset && offset <= end {
                    moves.push((read, offset));
                }
                self.watermarks.hold(read.at, read.bounds);
                answer.push((offset <= end).then_some(start));
            }
            if moves.is_empty() {
                return Ok(answer);
            }
            for page in moves.chunks(STARTS_AT_ONCE) {
                match self.logs.move_starts(page).await {
                    Ok(_) | Err(StoreError::OutcomeUnknown) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Err(StoreError::OutcomeUnknown)
    }

    /// Where the log of `at` starts by the bounds held, and 0 when none are.
    pub fn start_held(&self, at: TopicPartition) -> u64 {
        self.watermarks.start_held(at)
    }

    /// Says that a fetch reached the end of these partitions, so that the next poll reads them.
    pub fn reached(&self, at: &[TopicPartition]) {
        self.watermarks.reached(at);
    }

    /// Returns once one of these partitions ends past the offset given with it.
    pub async fn moved(&self, at: &[(TopicPartition, u64)]) {
        self.watermarks.moved(at).await;
    }

    /// Each partition's bounds at the newest state of pulicat, not those held.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn newest_bounds(&self, at: &[TopicPartition]) -> Result<Vec<Bounds>, StoreError> {
        self.logs.bounds(at, Consistency::Linearizable).await
    }

    /// The stored stretch that holds `offset` of `at`, which must lie within `bounds`.
    ///
    /// The file records the broker holds in memory come first. When they hold `offset`, the
    /// stretch is the slice that has it. When they do not, the entries of `at` are searched from
    /// the key just after `offset` for the first one that ends past it, and it is read, by a
    /// range GET of its object, only if it begins at or before `offset`. Otherwise `offset` is in
    /// data not yet copied elsewhere: the file records after the ones held are read from pulicat,
    /// and the slice that holds `offset` is read from its file.
    ///
    /// # Errors
    /// Pulicat could not be read, the GET of an object failed or took 5 s, or `offset` was trimmed
    /// since `bounds` were read.
    pub async fn read(
        &self,
        at: TopicPartition,
        offset: u64,
        bounds: Bounds,
    ) -> Result<Stretch, ReadError> {
        let mut found = self.watermarks.find(at, offset, bounds);
        if found == Lookup::Behind {
            self.watermarks
                .catch_up(bounds.as_of)
                .await
                .map_err(ReadError::Store)?;
            found = self.watermarks.find(at, offset, bounds);
        }
        match found {
            Lookup::Found {
                file,
                range,
                base,
                records,
            } => {
                let bytes = self.segments.read(file, range).await;
                let bytes = bytes.map_err(ReadError::File)?;
                Ok(Stretch {
                    base,
                    records,
                    bytes,
                })
            }
            Lookup::Before | Lookup::Behind => self.entry(at, offset).await,
        }
    }

    /// The stretch of the entry of `at` that holds `offset`.
    async fn entry(&self, at: TopicPartition, offset: u64) -> Result<Stretch, ReadError> {
        let entry = self
            .logs
            .entry_after(at, offset, Consistency::Stale)
            .await
            .map_err(ReadError::Store)?;
        let Some(entry) = entry.filter(|entry| entry.base <= offset) else {
            let why = self.why_missing(at, offset).await;
            return Err(why.unwrap_or_else(ReadError::Store));
        };
        let bytes = self.files.range(&entry.object, entry.range).await;
        let bytes = bytes.map_err(ReadError::File)?;
        let records = u32::try_from(entry.end - entry.base)
            .map_err(|_| missing(at, offset, "entry of at most 2^32 records"))?;
        Ok(Stretch {
            base: entry.base,
            records,
            bytes,
        })
    }

    /// Why no record or entry holds `offset` of `at`, which lay within the bounds read before: a
    /// record is trimmed only once the log starts past it or its topic is deleted, so anything else
    /// is a fault of what is stored. The bounds are read again at the newest state, and held.
    async fn why_missing(&self, at: TopicPartition, offset: u64) -> Result<ReadError, StoreError> {
        let bounds = self.watermarks.fresh(at).await?;
        Ok(if offset < bounds.start {
            ReadError::Trimmed(bounds)
        } else if self.logs.topic_exists(at.topic).await? {
            missing(at, offset, "file record or entry")
        } else {
            ReadError::Deleted
        })
    }
}

/// The error for an offset that no record or entry holds.
fn missing(at: TopicPartition, offset: u64, what: &str) -> ReadError {
    ReadError::Store(StoreError::Corrupt {
        key: format!("d/{}/{}", at.topic.0, at.partition),
        problem: format!("offset {offset} is in no {what}"),
    })
}
