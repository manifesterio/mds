//! From an offset to the bytes stored.
use crate::ranges::{Ranges, Served};
use crate::segments::Segments;
use crate::watermarks::Watermarks;
use bytes::Bytes;
use mds_kafka_broker_core::fetch::pick;
use mds_kafka_broker_core::ids::TopicPartition;
use mds_kafka_broker_core::lanes::JobId;
use mds_kafka_broker_storage::files::{FileError, index_block, index_directory};
use mds_kafka_broker_storage::keys;
use mds_kafka_broker_storage::kv::{Consistency, StoreError};
use mds_kafka_broker_storage::log::{Bounds, Logs, STARTS_AT_ONCE, SplitEntry};
use mds_kafka_broker_storage::recent::Lookup;
use mds_kafka_broker_storage::values::{RangeValue, RowLevel};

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
    /// What served it: a file record, or the row it was read through.
    pub served: Served,
    /// Whether the batches carry their offsets, as those of a lane file do. The others are given
    /// theirs from `base`.
    pub numbered: bool,
}

/// Reads partitions' records, wherever they are stored. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Reader {
    watermarks: Watermarks,
    logs: Logs,
    segments: Segments,
    ranges: Ranges,
}

impl Reader {
    pub fn new(watermarks: Watermarks, logs: Logs, segments: Segments, ranges: Ranges) -> Self {
        Self {
            watermarks,
            logs,
            segments,
            ranges,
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
    /// stretch is the slice that has it; when S3 has no such file, the row that holds `offset`
    /// at the newest state of pulicat is read through in its place, and the records that were
    /// deleted are dropped, as this broker's pass drops them. When they do not,
    /// the rows of `at` are searched from the key just after `offset` for the first one that
    /// ends past it, and it is read through, as [`Reader::through`] does, only if it begins at
    /// or before `offset`. Otherwise `offset` is in data not yet copied elsewhere: the file
    /// records after the ones held are read from pulicat, and the slice that holds `offset` is
    /// read from its file.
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
            } => match self.segments.read(file, range).await {
                Ok(bytes) => Ok(Stretch {
                    base,
                    records,
                    bytes,
                    served: Served::Unsplit,
                    numbered: false,
                }),
                // A record is held until this broker's pass drops it. Its file is split by
                // then, and may be deleted: the rows hold the offset.
                Err(error @ FileError::Missing(_)) => {
                    let Some(row) = self.row(at, offset, Consistency::Linearizable).await? else {
                        return Err(self.failed(at, offset, error).await);
                    };
                    // As the pass would, so that the next read asks for no file.
                    let dropped = self.watermarks.drop_trimmed().await;
                    dropped.map_err(ReadError::Store)?;
                    self.through(at, offset, &row, i64::MIN).await
                }
                Err(error) => Err(ReadError::File(error)),
            },
            Lookup::Before | Lookup::Behind => self.entry(at, offset).await,
        }
    }

    /// Every row of `at` that ends past `from`, at the newest state of pulicat, in the order of
    /// the offsets: what a search by time steps through, with [`Reader::through`], without
    /// looking each row up again. They are read in pages, so a swap may show in the later ones.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn rows(&self, at: TopicPartition, from: u64) -> Result<Vec<SplitEntry>, StoreError> {
        let newest = Consistency::Linearizable;
        self.logs.rows_after(at, from, newest).await
    }

    /// The stretch of the row of `at` that holds `offset`. The row is looked up on a replica of
    /// pulicat first, and at its newest state when the replica shows none: a record leaves this
    /// broker's memory once its rows are in, and a replica that is behind does not show them yet.
    async fn entry(&self, at: TopicPartition, offset: u64) -> Result<Stretch, ReadError> {
        for consistency in [Consistency::Stale, Consistency::Linearizable] {
            if let Some(row) = self.row(at, offset, consistency).await? {
                return self.through(at, offset, &row, i64::MIN).await;
            }
        }
        let why = self.why_missing(at, offset).await;
        Err(why.unwrap_or_else(ReadError::Store))
    }

    /// The row of `at` that holds `offset`, as a read at `consistency` shows it: the first row
    /// that ends past it, when it begins at or before it.
    async fn row(
        &self,
        at: TopicPartition,
        offset: u64,
        consistency: Consistency,
    ) -> Result<Option<SplitEntry>, ReadError> {
        let row = self.logs.entry_after(at, offset, consistency).await;
        Ok(row
            .map_err(ReadError::Store)?
            .filter(|row| row.base <= offset))
    }

    /// What a read of `offset` of `at` whose GET failed with `error` answers. The bounds are read
    /// again at the newest state, and held: when the log starts past the offset by now, it was
    /// trimmed, and its object may be deleted. Otherwise the object cannot be read.
    async fn failed(&self, at: TopicPartition, offset: u64, error: FileError) -> ReadError {
        match self.watermarks.fresh(at).await {
            Ok(bounds) if offset < bounds.start => ReadError::Trimmed(bounds),
            _ => ReadError::File(error),
        }
    }

    /// The stretch that holds `offset` of `at`, read through `row`, which holds it. An entry is
    /// one stretch: a range of a lane file, or the slice of a level-0 file left in place. A
    /// window record leads through its partition's block of the index object to the range of a
    /// lane file that holds `offset`; of the block it takes only the ranges between its base and
    /// its end, since every run of the partition in the window points at the same block.
    ///
    /// A row, or a range of a window record, whose newest timestamp is before `floor` comes back
    /// as its offsets with no bytes, and costs no GET of its records.
    ///
    /// The bytes of a row whose batches carry no offsets, as those of a file left in place, must
    /// be whole batches that hold as many records as the row says. Other bytes are refused, as an
    /// object that cannot be read.
    ///
    /// # Errors
    /// The GET of an object failed or took 5 s, the bytes read are not those of the row, or what
    /// is stored leads to no range that holds `offset`. When a GET failed and the log starts past
    /// `offset` by now, `offset` was trimmed.
    pub async fn through(
        &self,
        at: TopicPartition,
        offset: u64,
        row: &SplitEntry,
        floor: i64,
    ) -> Result<Stretch, ReadError> {
        let fault = |what: &str| missing(at, offset, what);
        let (mut object, mut range) = (row.object.clone(), row.range.clone());
        let (mut base, mut end, mut newest) = (row.base, row.end, row.max_timestamp_ms);
        let served = match row.level {
            RowLevel::Range => Served::Entry,
            RowLevel::Window => Served::Window,
            RowLevel::Hour | RowLevel::Day => return Err(fault("row of a level that is read")),
        };
        if served == Served::Window && newest >= floor {
            let index = match self.ranges.index(&row.object, served).await {
                Ok(index) => index,
                Err(error) => return Err(self.failed(at, offset, error).await),
            };
            let within = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
            let block = index.get(within(range.start)..within(range.end));
            let block = block.ok_or_else(|| fault("block inside its index object"))?;
            let block = index_block(block).map_err(ReadError::File)?;
            let held = |range: &&RangeValue| {
                (row.base <= range.base && range.end <= row.end)
                    && (range.base <= offset && offset < range.end)
            };
            let found = block.ranges.iter().find(held);
            let found = found.ok_or_else(|| fault("range of its window record"))?;
            let files = index_directory(&index).map_err(ReadError::File)?.files;
            let file = files.get(within(u64::from(found.file)));
            let file = file
                .and_then(|file| keys::lane_file_beside(&row.object, JobId(file.job), file.number));
            object = file.ok_or_else(|| fault("lane file of its index object"))?;
            range = found.start..found.start.saturating_add(found.len);
            (base, end, newest) = (found.base, found.end, found.max_timestamp_ms);
        }
        let numbered = keys::lane_file_at(&object).is_some();
        let bytes = if newest < floor {
            Bytes::new()
        } else {
            let bytes = match self.ranges.read(&object, range, served).await {
                Ok(bytes) => bytes,
                Err(error) => return Err(self.failed(at, offset, error).await),
            };
            // Batches that carry no offsets are given theirs by counting from the row's base. The
            // records of them all are counted here, whatever part of them a read then takes, so
            // that no record is ever given an offset outside its row.
            let counted = || pick(&bytes, base, base, usize::MAX, true).map(|all| all.next_offset);
            if !numbered && counted() != Ok(end) {
                let why = format!("{object} does not hold the records {base}..{end} of its row");
                return Err(ReadError::File(FileError::Refused(why)));
            }
            bytes
        };
        let records =
            u32::try_from(end - base).map_err(|_| fault("row of at most 2^32 records"))?;
        Ok(Stretch {
            base,
            records,
            bytes,
            served,
            numbered,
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
