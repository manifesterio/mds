//! The objects brokers write to S3: how a file is laid out, and how it is put, read and deleted.
use crate::values::{
    FileRecordValue, FooterBatch, FooterPart, FooterValue, IndexDirectoryValue, LaneFileValue,
    RangesValue, SliceValue,
};
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::ids::{FileName, RunId, TopicNum, TopicPartition};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutPayload};
use prost::Message as _;
use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

/// How long one put may take before it counts as failed.
const PUT_TIMEOUT: Duration = Duration::from_secs(5);

/// The pause before a failed put is sent again.
const PUT_PAUSE: Duration = Duration::from_millis(200);

/// How long a file is put again before it is given up.
const PUT_GIVE_UP: Duration = Duration::from_secs(10);

/// How long one read or delete may take before it counts as failed.
const CALL_TIMEOUT: Duration = Duration::from_secs(5);

/// How much of the end of a file is read first to find its footer.
const FOOTER_READ: u64 = 16 * 1024;

/// The last byte of every file: the layout below.
pub const FILE_FORMAT: u8 = 1;

/// The last byte of a lane file.
pub const LANE_FORMAT: u8 = 2;

/// The last byte of an index object.
pub const INDEX_FORMAT: u8 = 3;

/// A run of whole batches of one partition in a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slice {
    pub at: TopicPartition,
    pub start: u64,
    pub len: u64,
    pub records: u32,
}

impl SliceValue {
    pub fn from_slice(slice: &Slice) -> Self {
        Self {
            topic: slice.at.topic.0,
            partition: slice.at.partition,
            start: slice.start,
            len: slice.len,
            records: slice.records,
        }
    }

    pub fn into_slice(self) -> Slice {
        let at = TopicPartition {
            topic: TopicNum(self.topic),
            partition: self.partition,
        };
        Slice {
            at,
            start: self.start,
            len: self.len,
            records: self.records,
        }
    }
}

impl FileRecordValue {
    /// The record of `file`, committed at `created_ms`, whose batches are stored in `slices`.
    pub fn from_slices(file: FileName, created_ms: u64, slices: &[Slice]) -> Self {
        Self {
            run: file.run.0,
            file: file.seq,
            slices: slices.iter().map(SliceValue::from_slice).collect(),
            created_ms,
        }
    }

    pub fn into_slices(self) -> (FileName, Vec<Slice>) {
        let file = FileName {
            run: RunId(self.run),
            seq: self.file,
        };
        (
            file,
            self.slices
                .into_iter()
                .map(SliceValue::into_slice)
                .collect(),
        )
    }
}

/// A file ready to be put: each partition's batches together, partitions in order, batches in
/// the order they came; the footer; its length (4 bytes, big-endian); and [`FILE_FORMAT`].
#[derive(Clone, Debug)]
pub struct FileBody {
    pub payload: PutPayload,
    /// Where each batch given to [`FileBody::of`] went, in the order given.
    pub places: Vec<Slice>,
    /// For each batch given, in the order given, the index of its entry among the footer's
    /// batches with a producer, counted over all parts in order; `None` for a batch without one.
    pub footer_batches: Vec<Option<u32>>,
}

impl FileBody {
    /// Lays out `batches`. Their bytes are shared, not copied. The records of each partition
    /// must come to at most `u32::MAX`, as a slice counts them.
    pub fn of(batches: &[(TopicPartition, CheckedBatch)]) -> Self {
        let len = |i: usize| u64::try_from(batches[i].1.bytes.len()).unwrap_or(u64::MAX);
        let mut order: Vec<usize> = (0..batches.len()).collect();
        order.sort_by_key(|&i| batches[i].0);
        let mut starts = vec![0; batches.len()];
        let (mut end, mut footer_batches, mut counted) = (0, vec![None; batches.len()], 0);
        for &i in &order {
            starts[i] = end;
            end += len(i);
            if batches[i].1.sequenced.is_some() {
                footer_batches[i] = Some(counted);
                counted += 1;
            }
        }
        let places: Vec<Slice> = batches
            .iter()
            .zip(starts)
            .enumerate()
            .map(|(i, ((at, batch), start))| Slice {
                at: *at,
                start,
                len: len(i),
                records: batch.records,
            })
            .collect();
        let same_partition = |&a: &usize, &b: &usize| batches[a].0 == batches[b].0;
        let part = |group: &[usize]| {
            let mut slice = SliceValue::from_slice(&places[group[0]]);
            slice.len = group.iter().map(|&i| places[i].len).sum();
            slice.records = group.iter().map(|&i| places[i].records).sum();
            let (mut max_timestamp_ms, mut producers) = (i64::MIN, Vec::new());
            for batch in group.iter().map(|&i| &batches[i].1) {
                max_timestamp_ms = max_timestamp_ms.max(batch.max_timestamp_ms);
                producers.extend(batch.sequenced.map(footer_batch));
            }
            FooterPart {
                slice: Some(slice),
                max_timestamp_ms,
                producers,
            }
        };
        let footer = FooterValue {
            parts: order.chunk_by(same_partition).map(part).collect(),
        };
        let mut tail = footer.encode_to_vec();
        let footer_len = u32::try_from(tail.len()).unwrap_or(u32::MAX);
        tail.extend(footer_len.to_be_bytes());
        tail.push(FILE_FORMAT);
        let shared = order.iter().map(|&i| batches[i].1.bytes.clone());
        Self {
            payload: shared.chain([Bytes::from(tail)]).collect(),
            places,
            footer_batches,
        }
    }

    /// Reads the footer from the end of a file: `tail` is its last bytes, the footer among them.
    pub fn footer(tail: &Bytes) -> Result<FooterValue, FileError> {
        let held = footer_end(tail)?;
        let Some(start) = tail.len().checked_sub(held) else {
            return Err(FileError::Refused(format!(
                "a footer and its length of {held} bytes in {} bytes",
                tail.len()
            )));
        };
        let footer = &tail[start..tail.len() - 5];
        FooterValue::decode(footer).map_err(|e| FileError::Refused(e.to_string()))
    }
}

/// How many of the last bytes of a file hold its footer, its length and the format byte, read
/// from `tail`, the file's last bytes.
fn footer_end(tail: &[u8]) -> Result<usize, FileError> {
    let refused = |why: String| Err(FileError::Refused(why));
    let Some((&format, rest)) = tail.split_last() else {
        return refused("an empty file".to_owned());
    };
    if format != FILE_FORMAT {
        return refused(format!("the format byte is {format}, not {FILE_FORMAT}"));
    }
    let Some(at) = rest.len().checked_sub(4) else {
        return refused(format!("{} bytes hold no footer length", tail.len()));
    };
    let footer_len = u32::from_be_bytes([rest[at], rest[at + 1], rest[at + 2], rest[at + 3]]);
    match usize::try_from(footer_len)
        .ok()
        .and_then(|n| n.checked_add(5))
    {
        Some(held) => Ok(held),
        None => refused(format!("a footer of {footer_len} bytes")),
    }
}

/// The end of a lane file, after its ranges: the footer that lists them, its length (4 bytes,
/// big-endian) and [`LANE_FORMAT`].
pub fn lane_tail(ranges: &RangesValue) -> Bytes {
    unimplemented!("encode the footer of a lane file, its length and its format byte")
}

/// An index object: one block of ranges for each partition, in the order given, then the
/// directory of the blocks, its length (4 bytes, big-endian) and [`INDEX_FORMAT`]. Also the
/// directory, which says where each block is.
pub fn index_object(
    files: &[LaneFileValue],
    blocks: &[(TopicPartition, RangesValue)],
) -> (Bytes, IndexDirectoryValue) {
    unimplemented!("lay out an index object's blocks and the directory of them")
}

/// Why a file was not put or read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileError {
    /// S3 did not take it, or did not give it, within the time allowed.
    Unavailable(String),
    /// S3 refused it, or it is not a file of this format.
    Refused(String),
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(why) => write!(f, "the object store did not answer: {why}"),
            Self::Refused(why) => write!(f, "the object store refused: {why}"),
        }
    }
}

impl std::error::Error for FileError {}

/// The bucket, for the files of one cluster. Cheap to clone. Objects are put, read and deleted by
/// exact name; nothing is listed.
#[derive(Clone, Debug)]
pub struct Files {
    store: Arc<dyn ObjectStore>,
    cluster_id: String,
}

impl Files {
    /// The files of the cluster `cluster_id`, whose names all start with it, so that two
    /// clusters in one bucket never meet.
    pub fn new(store: Arc<dyn ObjectStore>, cluster_id: &str) -> Self {
        Self {
            store,
            cluster_id: cluster_id.to_owned(),
        }
    }

    /// Puts `{cluster id}/wal/{run}/{seq}`, if absent. A put that fails or takes 5 s is sent again
    /// every 200 ms, until 10 s have passed. Only `file`'s run uses the name, always with these
    /// bytes, so an object already there is an earlier attempt of this put.
    pub async fn put(&self, file: FileName, body: &FileBody) -> Result<(), FileError> {
        let name = self.path(file);
        let started = Instant::now();
        loop {
            let attempt = self
                .store
                .put_opts(&name, body.payload.clone(), PutMode::Create.into());
            let failure = match timeout(PUT_TIMEOUT, attempt).await {
                Ok(Ok(_) | Err(object_store::Error::AlreadyExists { .. })) => return Ok(()),
                Ok(Err(error)) => error.to_string(),
                Err(_) => format!("no answer in {PUT_TIMEOUT:?}"),
            };
            if started.elapsed() >= PUT_GIVE_UP {
                return Err(FileError::Unavailable(failure));
            }
            sleep(PUT_PAUSE).await;
        }
    }

    /// The footer of `file`, whose object holds `bytes`: its last 16 KiB are read, and the rest
    /// of the footer only when it is longer.
    pub async fn footer(&self, file: FileName, bytes: u64) -> Result<FooterValue, FileError> {
        let name = self.path(file);
        let tail = self
            .read(&name, bytes.saturating_sub(FOOTER_READ)..bytes)
            .await?;
        let held = footer_end(&tail)?;
        if held <= tail.len() {
            return FileBody::footer(&tail);
        }
        let held = u64::try_from(held).unwrap_or(u64::MAX);
        let tail = self.read(&name, bytes.saturating_sub(held)..bytes).await?;
        FileBody::footer(&tail)
    }

    /// The whole of `wal/{run}/{seq}`, in one GET.
    pub async fn whole(&self, file: FileName) -> Result<Bytes, FileError> {
        let name = self.path(file);
        let got = async {
            let result = self.store.get(&name).await?;
            result.bytes().await
        };
        within_timeout(got).await
    }

    /// The bytes `range` of `{cluster id}/{object}`, in one GET: the object of an entry.
    pub async fn range(&self, object: &str, range: Range<u64>) -> Result<Bytes, FileError> {
        let name = Path::from(format!("{}/{object}", self.cluster_id));
        self.read(&name, range).await
    }

    /// Deletes the object of `file`, in one DELETE by its exact name. An object that is not there
    /// counts as deleted, so a delete whose answer was lost is safe to send again.
    #[expect(
        clippy::disallowed_methods,
        reason = "the one delete of an object, by its exact name"
    )]
    pub async fn delete(&self, file: FileName) -> Result<(), FileError> {
        let name = self.path(file);
        let deleted = async {
            match self.store.delete(&name).await {
                Err(object_store::Error::NotFound { .. }) => Ok(()),
                answer => answer,
            }
        };
        within_timeout(deleted).await
    }

    async fn read(&self, name: &Path, range: Range<u64>) -> Result<Bytes, FileError> {
        within_timeout(self.store.get_range(name, range)).await
    }

    fn path(&self, file: FileName) -> Path {
        Path::from(format!(
            "{}/wal/{}/{}",
            self.cluster_id, file.run.0, file.seq
        ))
    }
}

/// What `call` returns, or `Unavailable` when it fails or takes 5 s.
async fn within_timeout<T>(
    call: impl Future<Output = object_store::Result<T>>,
) -> Result<T, FileError> {
    match timeout(CALL_TIMEOUT, call).await {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(error)) => Err(FileError::Unavailable(error.to_string())),
        Err(_) => Err(FileError::Unavailable(format!(
            "no answer in {CALL_TIMEOUT:?}"
        ))),
    }
}

fn footer_batch(sequenced: Sequenced) -> FooterBatch {
    FooterBatch {
        producer: sequenced.producer.0,
        epoch: i32::from(sequenced.epoch),
        first_seq: sequenced.first_seq,
        last_seq: sequenced.last_seq,
    }
}
