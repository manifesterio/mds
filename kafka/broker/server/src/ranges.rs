//! The parts of lane files and index objects a broker keeps in memory for reads of old data.
use bytes::Bytes;
use foyer_memory::Cache;
use mds_kafka_broker_storage::files::{FileError, Files};
use std::hash::{BuildHasherDefault, DefaultHasher};
use std::ops::Range;

/// What served a fetch's bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Served {
    /// Data not yet split.
    Unsplit,
    Entry,
    Window,
    Hour,
    Day,
}

impl Served {
    /// Counts GETs and bytes fetched in the two counters of this source:
    /// `kafka_fetch_gets_{unsplit|entry|window|hour|day}_total` and `kafka_fetch_bytes_…_total`.
    pub fn count(self, gets: u64, bytes: u64) {
        unimplemented!("count the GETs and the bytes of a fetch by what served it")
    }
}

/// Ranges of lane files and parts of index objects, the least recently used dropped first once
/// they pass a size; apart from the whole level-0 files. Cheap to clone.
#[derive(Clone, Debug)]
#[expect(dead_code, reason = "the reads that use them are not built yet")]
pub struct Ranges {
    files: Files,
    kept: Cache<(String, u64), Bytes, BuildHasherDefault<DefaultHasher>>,
}

impl Ranges {
    #[expect(clippy::needless_pass_by_value, reason = "the cache keeps them")]
    pub fn new(files: Files, limit_bytes: usize) -> Self {
        unimplemented!("make an empty cache of ranges that holds at most the limit")
    }

    /// The bytes `range` of `object`. A range not kept is read with one GET, shared by everyone who
    /// asks meanwhile, kept, and counted for `served`; its time goes to `kafka_range_get_seconds`.
    ///
    /// # Errors
    /// The GET failed or took too long, or the object is shorter than the range.
    pub async fn read(
        &self,
        object: &str,
        range: Range<u64>,
        served: Served,
    ) -> Result<Bytes, FileError> {
        unimplemented!("read a range from memory, or with one GET that is shared and kept")
    }
}
