//! The level-0 files a broker keeps in memory, so that most reads need no GET.
use bytes::Bytes;
use mds_kafka_broker_core::ids::FileName;
use mds_kafka_broker_storage::files::{FileError, Files};
use std::ops::Range;

/// Whole level-0 files, the least recently used dropped first once they pass a size. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Segments {
    files: Files,
    #[expect(dead_code, reason = "files are not kept in memory yet")]
    limit_bytes: usize,
}

impl Segments {
    pub fn new(files: Files, limit_bytes: usize) -> Self {
        Self { files, limit_bytes }
    }

    /// Keeps a file this broker just wrote, so that reading it needs no GET.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "files are not kept in memory yet"
    )]
    pub fn keep(&self, file: FileName, bytes: Bytes) {}

    /// The bytes `range` of `file`. A file not kept is read whole with one GET, shared by
    /// everyone who asks meanwhile, and kept.
    ///
    /// # Errors
    /// The GET failed or took 5 s, or the file is shorter than `range`.
    pub async fn read(&self, file: FileName, range: Range<u64>) -> Result<Bytes, FileError> {
        let whole = self.files.whole(file).await?;
        let wanted = usize::try_from(range.start)
            .ok()
            .zip(usize::try_from(range.end).ok())
            .filter(|&(start, end)| start <= end && end <= whole.len());
        match wanted {
            Some((start, end)) => Ok(whole.slice(start..end)),
            None => Err(FileError::Refused(format!(
                "the bytes {range:?} are not in {file:?}, which holds {}",
                whole.len()
            ))),
        }
    }
}
