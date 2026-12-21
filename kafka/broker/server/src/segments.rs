//! The level-0 files a broker keeps in memory, so that most reads need no GET.
use bytes::Bytes;
use mds_kafka_broker_core::ids::FileName;
use mds_kafka_broker_storage::files::{FileError, Files};
use std::ops::Range;

/// Whole level-0 files, the least recently used dropped first once they pass a size. Cheap to clone.
#[expect(dead_code, reason = "not built yet")]
#[derive(Clone, Debug)]
pub struct Segments {
    files: Files,
    limit_bytes: usize,
}

#[expect(clippy::needless_pass_by_value, reason = "not built yet")]
impl Segments {
    pub fn new(files: Files, limit_bytes: usize) -> Self {
        todo!()
    }

    /// Keeps a file this broker just wrote, so that reading it needs no GET.
    pub fn keep(&self, file: FileName, bytes: Bytes) {
        todo!()
    }

    /// The bytes `range` of `file`. A file not kept is read whole with one GET, shared by
    /// everyone who asks meanwhile, and kept.
    ///
    /// # Errors
    /// The GET failed or took 5 s.
    pub async fn read(&self, file: FileName, range: Range<u64>) -> Result<Bytes, FileError> {
        todo!()
    }
}
