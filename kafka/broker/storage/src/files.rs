//! The objects brokers write to S3: how a file is laid out, and how it is put, read and deleted.
use crate::values::{
    FileRecordValue, FooterBatch, FooterPart, FooterValue, IndexDirectoryValue,
    IndexPartitionValue, LaneFileValue, RangeValue, RangesValue, SliceValue,
};
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::fetch::pick;
use mds_kafka_broker_core::ids::{FileName, RunId, TopicNum, TopicPartition};
use object_store::multipart::{MultipartStore, PartId};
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
pub const FOOTER_READ: u64 = 16 * 1024;

/// The last byte of every file: the layout below.
pub const FILE_FORMAT: u8 = 1;

/// The bytes of a batch before those its length counts: its base offset and the length.
const LENGTH_PREFIX: usize = 12;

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
        let tail = closed(footer.encode_to_vec(), FILE_FORMAT);
        let shared = order.iter().map(|&i| batches[i].1.bytes.clone());
        Self {
            payload: shared.chain([tail]).collect(),
            places,
            footer_batches,
        }
    }

    /// Reads the footer from the end of a file: `tail` is its last bytes, the footer among them.
    pub fn footer(tail: &Bytes) -> Result<FooterValue, FileError> {
        decoded(tail, FILE_FORMAT)
    }
}

/// A footer as it ends a file: it, its length (4 bytes, big-endian) and the format byte.
fn closed(mut footer: Vec<u8>, format: u8) -> Bytes {
    let footer_len = u32::try_from(footer.len()).unwrap_or(u32::MAX);
    footer.extend(footer_len.to_be_bytes());
    footer.push(format);
    footer.into()
}

/// Reads the footer of a file of `format` from `tail`, the file's last bytes.
fn decoded<T: prost::Message + Default>(tail: &[u8], format: u8) -> Result<T, FileError> {
    let held = footer_end(tail, format)?;
    let Some(start) = tail.len().checked_sub(held) else {
        return Err(FileError::Refused(format!(
            "a footer and its length of {held} bytes in {} bytes",
            tail.len()
        )));
    };
    let footer = &tail[start..tail.len() - 5];
    T::decode(footer).map_err(|e| FileError::Refused(e.to_string()))
}

/// How many of the last bytes of a file hold its footer, its length and the format byte, read
/// from `tail`, the file's last bytes.
fn footer_end(tail: &[u8], expected: u8) -> Result<usize, FileError> {
    let refused = |why: String| Err(FileError::Refused(why));
    let Some((&format, rest)) = tail.split_last() else {
        return refused("an empty file".to_owned());
    };
    if format != expected {
        return refused(format!("the format byte is {format}, not {expected}"));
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

/// Whole batches of one partition out of a level-0 file, the first at offset `base`.
#[derive(Clone, Debug)]
pub struct SliceBytes {
    pub at: TopicPartition,
    pub base: u64,
    pub bytes: Bytes,
}

/// A lane file ready to be put: its ranges, then [`lane_tail`] of them.
#[derive(Clone, Debug)]
pub struct LaneBody {
    pub payload: PutPayload,
    /// The ranges, as the footer lists them.
    pub ranges: RangesValue,
}

impl LaneBody {
    /// Lays out `slices`: partitions in order, each one's batches in offset order, with each
    /// batch's base offset written into its header. The other bytes are shared, not copied. A
    /// range holds at most `range_bytes` and ends on a batch boundary, but for one batch that is
    /// larger, and it also ends where a partition's offsets do not follow on.
    ///
    /// # Errors
    /// A slice is not whole batches.
    pub fn of(slices: &[SliceBytes], range_bytes: u64) -> Result<Self, FileError> {
        let mut ordered: Vec<&SliceBytes> = slices.iter().collect();
        ordered.sort_by_key(|slice| (slice.at, slice.base));
        let (mut parts, mut ranges, mut start) = (Vec::new(), Vec::<RangeValue>::new(), 0);
        for slice in ordered {
            let (topic, partition) = (slice.at.topic.0, slice.at.partition);
            let refused = || {
                let base = slice.base;
                FileError::Refused(format!(
                    "not whole batches of topic {topic}, partition {partition}, offset {base}"
                ))
            };
            let picked = pick(&slice.bytes, slice.base, slice.base, usize::MAX, false);
            let picked = picked.map_err(|_| refused())?;
            if picked.bytes != slice.bytes.len() {
                return Err(refused());
            }
            let mut at = 0;
            for batch in picked.batches {
                let size = usize::try_from(batch.batch_length).map_err(|_| refused())?;
                let size = size + LENGTH_PREFIX;
                let len = u64::try_from(size).map_err(|_| refused())?;
                let base = u64::try_from(batch.base_offset).map_err(|_| refused())?;
                let end = base + u64::from(batch.record_count);
                let follows = |range: &&mut RangeValue| {
                    (range.topic, range.partition, range.end) == (topic, partition, base)
                        && range.len + len <= range_bytes
                };
                if let Some(range) = ranges.last_mut().filter(follows) {
                    range.len += len;
                    range.end = end;
                    range.records += batch.record_count;
                    range.max_timestamp_ms = range.max_timestamp_ms.max(batch.max_timestamp);
                } else {
                    ranges.push(RangeValue {
                        topic,
                        partition,
                        start,
                        len,
                        base,
                        end,
                        records: batch.record_count,
                        max_timestamp_ms: batch.max_timestamp,
                        ..RangeValue::default()
                    });
                }
                parts.push(Bytes::copy_from_slice(&batch.base_offset.to_be_bytes()));
                parts.push(slice.bytes.slice(at + 8..at + size));
                at += size;
                start += len;
            }
        }
        let ranges = RangesValue { ranges };
        parts.push(lane_tail(&ranges));
        Ok(Self {
            payload: parts.into_iter().collect(),
            ranges,
        })
    }
}

/// Reads the footer from the end of a lane file: `tail` is its last bytes, the footer among them.
pub fn lane_footer(tail: &Bytes) -> Result<RangesValue, FileError> {
    decoded(tail, LANE_FORMAT)
}

/// The end of a lane file, after its ranges: the footer that lists them, its length (4 bytes,
/// big-endian) and [`LANE_FORMAT`].
pub fn lane_tail(ranges: &RangesValue) -> Bytes {
    closed(ranges.encode_to_vec(), LANE_FORMAT)
}

/// An index object: one block of ranges for each partition, in the order given, then the
/// directory of the blocks, its length (4 bytes, big-endian) and [`INDEX_FORMAT`]. Also the
/// directory, which says where each block is.
pub fn index_object(
    files: &[LaneFileValue],
    blocks: &[(TopicPartition, RangesValue)],
) -> (Bytes, IndexDirectoryValue) {
    let (mut object, mut partitions) = (Vec::new(), Vec::new());
    for (at, block) in blocks {
        let (start, ranges) = (object.len() as u64, &block.ranges);
        object.extend(block.encode_to_vec());
        let newest = ranges.iter().map(|range| range.max_timestamp_ms).max();
        partitions.push(IndexPartitionValue {
            topic: at.topic.0,
            partition: at.partition,
            start,
            len: object.len() as u64 - start,
            base: ranges.first().map_or(0, |range| range.base),
            end: ranges.last().map_or(0, |range| range.end),
            bytes: ranges.iter().map(|range| range.len).sum(),
            max_timestamp_ms: newest.unwrap_or(i64::MIN),
        });
    }
    let directory = IndexDirectoryValue {
        files: files.to_vec(),
        partitions,
    };
    object.extend(closed(directory.encode_to_vec(), INDEX_FORMAT));
    (object.into(), directory)
}

/// Reads the directory from the end of an index object: `tail` is its last bytes, the directory
/// among them.
pub fn index_directory(tail: &Bytes) -> Result<IndexDirectoryValue, FileError> {
    decoded(tail, INDEX_FORMAT)
}

/// One partition's block of an index object, from its bytes.
pub fn index_block(block: &[u8]) -> Result<RangesValue, FileError> {
    RangesValue::decode(block).map_err(|e| FileError::Refused(e.to_string()))
}

/// Why a file was not put or read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileError {
    /// S3 did not take it, or did not give it, within the time allowed.
    Unavailable(String),
    /// S3 refused it, or it is not a file of this format.
    Refused(String),
    /// S3 answered that there is no object of this name. Only a read of a whole file says so.
    Missing(String),
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(why) => write!(f, "the object store did not answer: {why}"),
            Self::Refused(why) => write!(f, "the object store refused: {why}"),
            Self::Missing(name) => write!(f, "the object store holds no {name}"),
        }
    }
}

impl std::error::Error for FileError {}

/// The bucket, for the files of one cluster. Cheap to clone. Objects are put, read and deleted by
/// exact name; nothing is listed. Only lane files are put in parts.
#[derive(Clone)]
pub struct Files {
    store: Arc<dyn ObjectStore>,
    /// The same bucket, for the uploads of lane files, which have ids.
    parts: Arc<dyn MultipartStore>,
    cluster_id: String,
}

impl fmt::Debug for Files {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut files = f.debug_struct("Files");
        files.field("store", &self.store);
        files
            .field("cluster_id", &self.cluster_id)
            .finish_non_exhaustive()
    }
}

impl Files {
    /// The files of the cluster `cluster_id` in the bucket that `store` and `parts`, one client,
    /// reach; their names all start with it, so that two
    /// clusters in one bucket never meet.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        parts: Arc<dyn MultipartStore>,
        cluster_id: &str,
    ) -> Self {
        Self {
            store,
            parts,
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
        let tail = self.tail(&self.path(file), bytes, FILE_FORMAT).await?;
        FileBody::footer(&tail)
    }

    /// The footer of the lane file `object`, which holds `bytes`, read as [`Files::footer`]
    /// reads one.
    pub async fn lane_footer(&self, object: &str, bytes: u64) -> Result<RangesValue, FileError> {
        let tail = self.tail(&self.object(object), bytes, LANE_FORMAT).await?;
        lane_footer(&tail)
    }

    /// Puts the index object `object`, in one PUT, if absent.
    pub async fn put_index(&self, object: &str, bytes: Bytes) -> Result<(), FileError> {
        let (name, create) = (self.object(object), PutMode::Create.into());
        let put = self.store.put_opts(&name, bytes.into(), create);
        within_timeout(put).await.map(drop)
    }

    /// The directory of the index object `object`, which holds `bytes`, read as
    /// [`Files::footer`] reads a footer.
    pub async fn index_directory(
        &self,
        object: &str,
        bytes: u64,
    ) -> Result<IndexDirectoryValue, FileError> {
        let tail = self.tail(&self.object(object), bytes, INDEX_FORMAT).await?;
        index_directory(&tail)
    }

    /// One partition's block of the index object `object`, at the bytes `range`.
    pub async fn index_block(
        &self,
        object: &str,
        range: Range<u64>,
    ) -> Result<RangesValue, FileError> {
        index_block(&self.range(object, range).await?)
    }

    /// The whole of `wal/{run}/{seq}`, in one GET. `Missing` when S3 answers that there is no
    /// such object.
    pub async fn whole(&self, file: FileName) -> Result<Bytes, FileError> {
        let name = self.path(file);
        let got = async {
            match self.store.get(&name).await {
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                result => result?.bytes().await.map(Some),
            }
        };
        let got = within_timeout(got).await?;
        got.ok_or_else(|| FileError::Missing(name.to_string()))
    }

    /// The bytes `range` of `{cluster id}/{object}`, in one GET: the object of an entry.
    pub async fn range(&self, object: &str, range: Range<u64>) -> Result<Bytes, FileError> {
        self.read(&self.object(object), range).await
    }

    /// Deletes the object of `file`, in one DELETE by its exact name. An object that is not there
    /// counts as deleted, so a delete whose answer was lost is safe to send again.
    pub async fn delete(&self, file: FileName) -> Result<(), FileError> {
        self.delete_at(&self.path(file)).await
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the one delete of an object, by its exact name"
    )]
    async fn delete_at(&self, name: &Path) -> Result<(), FileError> {
        removed(self.store.delete(name)).await
    }

    /// The last bytes of the file `name` of `format`, which holds `bytes`, with its footer.
    async fn tail(&self, name: &Path, bytes: u64, format: u8) -> Result<Bytes, FileError> {
        let tail = self
            .read(name, bytes.saturating_sub(FOOTER_READ)..bytes)
            .await?;
        let held = footer_end(&tail, format)?;
        if held <= tail.len() {
            return Ok(tail);
        }
        let held = u64::try_from(held).unwrap_or(u64::MAX);
        self.read(name, bytes.saturating_sub(held)..bytes).await
    }

    fn object(&self, object: &str) -> Path {
        Path::from(format!("{}/{object}", self.cluster_id))
    }

    /// Starts the upload of `object` in parts, and returns the upload's id.
    pub async fn start_upload(&self, object: &str) -> Result<String, FileError> {
        within_timeout(self.parts.create_multipart(&self.object(object))).await
    }

    /// Puts part `number`, from 0, of the upload `upload_id` of `object`.
    pub async fn put_part(
        &self,
        object: &str,
        upload_id: &str,
        number: usize,
        part: PutPayload,
    ) -> Result<PartId, FileError> {
        let (name, upload_id) = (self.object(object), upload_id.to_owned());
        within_timeout(self.parts.put_part(&name, &upload_id, number, part)).await
    }

    /// Makes `object` of `parts`, as [`Files::put_part`] returned them, in order.
    pub async fn complete_upload(
        &self,
        object: &str,
        upload_id: &str,
        parts: Vec<PartId>,
    ) -> Result<(), FileError> {
        let (name, upload_id) = (self.object(object), upload_id.to_owned());
        let completed = self.parts.complete_multipart(&name, &upload_id, parts);
        within_timeout(completed).await.map(drop)
    }

    /// Drops the upload `upload_id` of `object` with its parts. An upload that is not there
    /// counts as dropped.
    pub async fn abort_upload(&self, object: &str, upload_id: &str) -> Result<(), FileError> {
        let (name, upload_id) = (self.object(object), upload_id.to_owned());
        removed(self.parts.abort_multipart(&name, &upload_id)).await
    }

    /// Deletes `object`, as [`Files::delete`] deletes a file.
    pub async fn delete_object(&self, object: &str) -> Result<(), FileError> {
        self.delete_at(&self.object(object)).await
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

/// A removal by `call`: what is not there counts as removed.
async fn removed(call: impl Future<Output = object_store::Result<()>>) -> Result<(), FileError> {
    let removed = async {
        match call.await {
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            answer => answer,
        }
    };
    within_timeout(removed).await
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
