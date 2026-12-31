//! The file records a broker holds in memory, for finding where an offset lies in a file.
use crate::log::{Bounds, FileRecord};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, TopicPartition};
use mds_kafka_broker_core::retention::LogSlice;
use std::collections::HashMap;
use std::ops::Range;

/// The file records after some point of the ingest sequence, by partition: where the data not yet
/// copied elsewhere lies.
#[derive(Debug, Default)]
pub struct Recent {
    through: IngestSeq,
    held: HashMap<TopicPartition, Vec<Held>>,
}

/// One slice of a partition in a file record.
#[derive(Debug)]
struct Held {
    seq: IngestSeq,
    file: FileName,
    range: Range<u64>,
    records: u32,
    /// When the file was committed; 0 when its record holds no time.
    created_ms: u64,
    /// The partition's records held up to and including this slice.
    count: u64,
}

/// What `Recent::find` answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lookup {
    /// The slice that holds the offset: the offsets `base..base + records` are the bytes `range` of `file`.
    Found {
        file: FileName,
        range: Range<u64>,
        base: u64,
        records: u32,
    },
    /// The bounds were read after records not held yet: add them, then ask again.
    Behind,
    /// No record held has the offset: it is before them, or at or past the end of the bounds.
    Before,
}

impl Recent {
    /// Holds nothing; the next record is `seq + 1`.
    pub fn starting_after(seq: IngestSeq) -> Self {
        Self {
            through: seq,
            held: HashMap::new(),
        }
    }

    /// The last record held.
    pub fn through(&self) -> IngestSeq {
        self.through
    }

    /// Adds the next record.
    ///
    /// # Errors
    /// The record, given back, when it is not `through() + 1`.
    pub fn push(&mut self, record: FileRecord) -> Result<(), FileRecord> {
        if self.through.0.checked_add(1) != Some(record.seq.0) {
            return Err(record);
        }
        for slice in &record.slices {
            let held = self.held.entry(slice.at).or_default();
            let count = held.last().map_or(0, |last| last.count) + u64::from(slice.records);
            held.push(Held {
                seq: record.seq,
                file: record.file,
                range: slice.start..slice.start + slice.len,
                records: slice.records,
                created_ms: record.created_ms,
                count,
            });
        }
        self.through = record.seq;
        Ok(())
    }

    /// Takes the next record read of those that still exist. Records are trimmed in order, so one
    /// past `through() + 1` means that every record before it is gone: what is held is dropped,
    /// and this record is the first held. So an empty `Recent` starts at the first record that
    /// exists. A record already held changes nothing.
    pub fn follow(&mut self, record: FileRecord) {
        if record.seq.0 > self.through.0.saturating_add(1) {
            self.drop_before(record.seq);
        }
        // One held already is refused.
        let _ = self.push(record);
    }

    /// Drops every record before `first`, which were trimmed. When nothing from `first` on is
    /// held, `first` is the next record, whether it is committed yet or not.
    pub fn drop_before(&mut self, first: IngestSeq) {
        self.held.retain(|_, held| {
            held.drain(..held.partition_point(|slice| slice.seq < first));
            !held.is_empty()
        });
        self.through = self.through.max(IngestSeq(first.0.saturating_sub(1)));
    }

    /// The slices of `at` held up to the record `bounds.as_of`, oldest first, with the offset each
    /// ends at, counted back from `bounds.end` as [`Recent::find`] does. Empty while that record is
    /// not held yet, since no end can be told then.
    pub fn slices(&self, at: TopicPartition, bounds: Bounds) -> Vec<LogSlice> {
        let held = self.held_up_to(at, bounds).unwrap_or_default();
        let slices = held.iter().map(|slice| LogSlice {
            seq: slice.seq,
            end: end_of(slice, held, bounds),
            bytes: slice.range.end - slice.range.start,
            created_ms: slice.created_ms,
        });
        slices.collect()
    }

    /// The slices of `at` up to the record `bounds.as_of`; `None` when that is not held yet.
    fn held_up_to(&self, at: TopicPartition, bounds: Bounds) -> Option<&[Held]> {
        if bounds.as_of > self.through {
            return None;
        }
        let held = self.held.get(&at).map_or(&[][..], Vec::as_slice);
        Some(&held[..held.partition_point(|slice| slice.seq <= bounds.as_of)])
    }

    /// Where `offset` of `at` lies, given that the partition ended at `bounds.end` just after the
    /// record `bounds.as_of`. The slices of later records are not looked at, so an answer never
    /// holds an offset at or past `bounds.end`.
    ///
    /// Each slice has the count of the partition's records held up to it. With `c` the count at
    /// the last slice of a record at or before `bounds.as_of`, a slice of count `u` ends at
    /// `bounds.end - (c - u)`.
    pub fn find(&self, at: TopicPartition, offset: u64, bounds: Bounds) -> Lookup {
        let Some(held) = self.held_up_to(at, bounds) else {
            return Lookup::Behind;
        };
        let end = |slice: &Held| end_of(slice, held, bounds);
        let Some(slice) = held.get(held.partition_point(|slice| end(slice) <= offset)) else {
            return Lookup::Before;
        };
        let base = end(slice).saturating_sub(u64::from(slice.records));
        if base > offset {
            return Lookup::Before;
        }
        Lookup::Found {
            file: slice.file,
            range: slice.range.clone(),
            base,
            records: slice.records,
        }
    }
}

/// The offset `slice` ends at, one of the slices `held` of a partition that ended at `bounds.end`
/// just after the last of them.
fn end_of(slice: &Held, held: &[Held], bounds: Bounds) -> u64 {
    let count = held.last().map_or(0, |last| last.count);
    bounds.end.saturating_sub(count - slice.count)
}
