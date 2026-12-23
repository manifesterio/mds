//! The file records a broker holds in memory, for finding where an offset lies in a file.
use crate::log::{Bounds, FileRecord};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, TopicPartition};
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
                count,
            });
        }
        self.through = record.seq;
        Ok(())
    }

    /// Where `offset` of `at` lies, given that the partition ended at `bounds.end` just after the
    /// record `bounds.as_of`. The slices of later records are not looked at, so an answer never
    /// holds an offset at or past `bounds.end`.
    ///
    /// Each slice has the count of the partition's records held up to it. With `c` the count at
    /// the last slice of a record at or before `bounds.as_of`, a slice of count `u` ends at
    /// `bounds.end - (c - u)`.
    pub fn find(&self, at: TopicPartition, offset: u64, bounds: Bounds) -> Lookup {
        if bounds.as_of > self.through {
            return Lookup::Behind;
        }
        let held = self.held.get(&at).map_or(&[][..], Vec::as_slice);
        let held = &held[..held.partition_point(|slice| slice.seq <= bounds.as_of)];
        let Some(last) = held.last() else {
            return Lookup::Before;
        };
        let end_of = |slice: &Held| bounds.end.saturating_sub(last.count - slice.count);
        let Some(slice) = held.get(held.partition_point(|slice| end_of(slice) <= offset)) else {
            return Lookup::Before;
        };
        let base = end_of(slice).saturating_sub(u64::from(slice.records));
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
