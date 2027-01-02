//! The parts of lane files and index objects a broker keeps in memory for reads of old data.
use bytes::Bytes;
use foyer_memory::{Cache, CacheBuilder, LruConfig};
use mds_kafka_broker_storage::files::{FileError, Files};
use metrics::{Histogram, counter, histogram};
use std::future::Future;
use std::hash::{BuildHasherDefault, DefaultHasher};
use std::ops::Range;
use tokio::time::Instant;

/// What is kept, by its object and the byte it starts at. The hasher has no random keys, so the
/// same reads drop the same ranges in every run.
type Kept = Cache<(String, u64), Bytes, BuildHasherDefault<DefaultHasher>>;

/// The start that no range has: a whole index object is kept there.
const WHOLE: u64 = u64::MAX;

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
        let source = match self {
            Self::Unsplit => "unsplit",
            Self::Entry => "entry",
            Self::Window => "window",
            Self::Hour => "hour",
            Self::Day => "day",
        };
        counter!(format!("kafka_fetch_gets_{source}_total")).increment(gets);
        counter!(format!("kafka_fetch_bytes_{source}_total")).increment(bytes);
    }
}

/// Ranges of lane files, slices of level-0 files left in place and whole index objects, the least
/// recently used dropped first once they pass a size; apart from the whole level-0 files of data
/// not yet split. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Ranges {
    files: Files,
    kept: Kept,
    seconds: Histogram,
}

impl Ranges {
    /// One shard, so that the limit holds for the ranges together and a range larger than a part
    /// of it is still kept. The counters of every source are there from now on, at 0 until it
    /// serves a read.
    pub fn new(files: Files, limit_bytes: usize) -> Self {
        use Served::{Day, Entry, Hour, Unsplit, Window};
        for source in [Unsplit, Entry, Window, Hour, Day] {
            source.count(0, 0);
        }
        let kept = CacheBuilder::new(limit_bytes)
            .with_shards(1)
            .with_eviction_config(LruConfig::default())
            .with_hash_builder(BuildHasherDefault::<DefaultHasher>::default())
            .with_weighter(|_: &(String, u64), bytes: &Bytes| bytes.len())
            .build();
        Self {
            files,
            kept,
            seconds: histogram!("kafka_range_get_seconds"),
        }
    }

    /// The bytes `range` of `object`. A range not kept is read with one GET, shared by everyone who
    /// asks meanwhile, kept, and counted for `served`; its time goes to `kafka_range_get_seconds`.
    /// What is kept from the same start for another length is read again, and replaced.
    ///
    /// # Errors
    /// The GET failed or took too long, or the object is shorter than the range; nothing is kept
    /// then.
    pub async fn read(
        &self,
        object: &str,
        range: Range<u64>,
        served: Served,
    ) -> Result<Bytes, FileError> {
        let len = range.end.saturating_sub(range.start);
        let key = (object.to_owned(), range.start);
        let kept = self.kept.get(&key).map(|kept| kept.value().len() as u64);
        if kept.is_some_and(|kept| kept != len) {
            self.kept.remove(&key);
        }
        let (files, name) = (self.files.clone(), object.to_owned());
        let get = async move { whole(files.range(&name, range).await?, len) };
        // A read of another length from this start may have been under way.
        whole(self.shared(key, served, get).await?, len)
    }

    /// The whole index object `object`, read, shared, kept and counted as [`Ranges::read`] does a
    /// range, under a key that no range has. One kept object serves every partition of its
    /// lane-window.
    ///
    /// # Errors
    /// The GET failed or took too long.
    pub async fn index(&self, object: &str, served: Served) -> Result<Bytes, FileError> {
        let (files, name) = (self.files.clone(), object.to_owned());
        let get = async move { files.whole_object(&name).await };
        self.shared((object.to_owned(), WHOLE), served, get).await
    }

    /// What is kept at `key`, or else what `get` reads, which is kept then: one GET for everyone
    /// who asks meanwhile, counted for `served` and timed. A GET that fails is not kept.
    async fn shared(
        &self,
        key: (String, u64),
        served: Served,
        get: impl Future<Output = Result<Bytes, FileError>> + Send + 'static,
    ) -> Result<Bytes, FileError> {
        let seconds = self.seconds.clone();
        let read = self.kept.get_or_fetch(&key, move || async move {
            served.count(1, 0);
            let started = Instant::now();
            let got = get.await;
            seconds.record(started.elapsed());
            got
        });
        let entry = read.await;
        let entry = entry.map_err(|error| FileError::Unavailable(error.to_string()))?;
        Ok(entry.value().clone())
    }
}

/// `bytes`, when they are the `len` bytes that were asked for.
fn whole(bytes: Bytes, len: u64) -> Result<Bytes, FileError> {
    if bytes.len() as u64 == len {
        return Ok(bytes);
    }
    Err(FileError::Refused(format!(
        "{} bytes of a range of {len}",
        bytes.len()
    )))
}
