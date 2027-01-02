//! The level-0 files a broker keeps in memory, so that most reads need no GET.
use crate::ranges::Served;
use bytes::Bytes;
use foyer_memory::{Cache, CacheBuilder, LruConfig};
use mds_kafka_broker_core::ids::FileName;
use mds_kafka_broker_storage::files::{FileError, Files};
use metrics::{Counter, counter};
use std::hash::{BuildHasherDefault, DefaultHasher};
use std::ops::Range;

/// The files kept, by name. The hasher has no random keys, so the same reads drop the same files
/// in every run.
type Kept = Cache<FileName, Bytes, BuildHasherDefault<DefaultHasher>>;

/// Whole level-0 files, the least recently used dropped first once they pass a size. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Segments {
    files: Files,
    kept: Kept,
    gets: Counter,
    hits: Counter,
}

impl Segments {
    /// One shard, so that the limit holds for the files together and a file larger than a part of
    /// it is still kept.
    pub fn new(files: Files, limit_bytes: usize) -> Self {
        let kept = CacheBuilder::new(limit_bytes)
            .with_shards(1)
            .with_eviction_config(LruConfig::default())
            .with_hash_builder(BuildHasherDefault::<DefaultHasher>::default())
            .with_weighter(|_: &FileName, bytes: &Bytes| bytes.len())
            .build();
        Self {
            files,
            kept,
            gets: counter!("kafka_file_gets_total"),
            hits: counter!("kafka_file_cache_hits_total"),
        }
    }

    /// Keeps a file this broker just wrote, so that reading it needs no GET.
    pub fn keep(&self, file: FileName, bytes: Bytes) {
        self.kept.insert(file, bytes);
    }

    /// The bytes `range` of `file`. A file not kept is read whole with one GET, shared by
    /// everyone who asks meanwhile, and kept. A GET that fails is not kept.
    ///
    /// # Errors
    /// The GET failed or took 5 s, S3 has no such file, which is `Missing`, or the file is
    /// shorter than `range`.
    pub async fn read(&self, file: FileName, range: Range<u64>) -> Result<Bytes, FileError> {
        let whole = self.whole(file).await?;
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

    async fn whole(&self, file: FileName) -> Result<Bytes, FileError> {
        let (files, gets) = (self.files.clone(), self.gets.clone());
        let read = self.kept.get_or_fetch(&file, move || async move {
            gets.increment(1);
            Served::Unsplit.count(1, 0);
            files.whole(file).await
        });
        if !read.need_await() {
            self.hits.increment(1);
        }
        let entry = read.await;
        // The error of the GET itself, so that a file that S3 does not have is known as one.
        let entry = entry.map_err(|error| {
            let of_get = error.downcast_ref::<FileError>().cloned();
            of_get.unwrap_or_else(|| FileError::Unavailable(error.to_string()))
        })?;
        Ok(entry.value().clone())
    }
}
