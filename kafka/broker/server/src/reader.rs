//! From an offset to the bytes stored.
use crate::segments::Segments;
use crate::watermarks::Watermarks;
use bytes::Bytes;
use mds_kafka_broker_core::ids::TopicPartition;
use mds_kafka_broker_storage::files::{FileError, Files};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::log::{Bounds, Logs};

/// Why a partition could not be read.
#[derive(Debug)]
pub enum ReadError {
    Store(StoreError),
    File(FileError),
}

/// Whole batches of one partition as stored; the first begins at offset `base`.
#[derive(Clone, Debug)]
pub struct Stretch {
    pub base: u64,
    pub records: u32,
    pub bytes: Bytes,
}

/// Reads partitions' records, wherever they are stored. Cheap to clone.
#[expect(dead_code, reason = "not built yet")]
#[derive(Clone, Debug)]
pub struct Reader {
    watermarks: Watermarks,
    logs: Logs,
    segments: Segments,
    files: Files,
}

#[expect(clippy::needless_pass_by_value, reason = "not built yet")]
impl Reader {
    pub fn new(watermarks: Watermarks, logs: Logs, segments: Segments, files: Files) -> Self {
        todo!()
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
    /// Pulicat could not be read, or the GET of an object failed or took 5 s.
    pub async fn read(
        &self,
        at: TopicPartition,
        offset: u64,
        bounds: Bounds,
    ) -> Result<Stretch, ReadError> {
        todo!()
    }
}
