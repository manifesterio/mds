//! The file records a broker holds in memory, for finding where an offset lies in a file.
use crate::log::{Bounds, FileRecord};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, TopicPartition};
use std::ops::Range;

/// The file records after some point of the ingest sequence, by partition: where the data not yet
/// copied elsewhere lies.
#[derive(Debug, Default)]
pub struct Recent {
    through: IngestSeq,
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
    /// The offset is before every record held.
    Before,
}

impl Recent {
    /// Holds nothing; the next record is `seq + 1`.
    pub fn starting_after(seq: IngestSeq) -> Self {
        todo!()
    }

    /// The last record held.
    pub fn through(&self) -> IngestSeq {
        todo!()
    }

    /// Adds the next record.
    ///
    /// # Errors
    /// The record, given back, when it is not `through() + 1`.
    #[expect(clippy::needless_pass_by_value, reason = "not built yet")]
    pub fn push(&mut self, record: FileRecord) -> Result<(), FileRecord> {
        todo!()
    }

    /// Where `offset` of `at` lies, given that the partition ended at `bounds.end` just after the
    /// record `bounds.as_of`.
    pub fn find(&self, at: TopicPartition, offset: u64, bounds: Bounds) -> Lookup {
        todo!()
    }
}
