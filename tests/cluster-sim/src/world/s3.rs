//! The S3 of one world: a bucket in memory that every broker shares, with the faults the plan puts
//! on it. It keeps each object it stored, for the checkers. Brokers only put and get objects by
//! exact name, so every other call panics: a list can never go unseen.
use super::Bugs;
use super::record::{Recorder, now_ms};
use crate::checks::SETTLE_MS;
use crate::history::{StoredBatch, StoredObject};
use crate::rng::Rng;
use bytes::Bytes;
use futures::stream::BoxStream;
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{FileName, ProducerId, RunId};
use mds_kafka_broker_storage::files::FileBody;
use mds_kafka_protocol::record::{Record, deflated};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, Extensions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::sleep;

/// How often a held put looks whether it is released.
const HOLD_STEP: Duration = Duration::from_millis(100);

/// The bytes before a batch's records: its header.
const BATCH_HEADER: usize = 61;

/// The bucket.
#[derive(Debug)]
pub struct S3 {
    objects: InMemory,
    recorder: Recorder,
    bugs: Bugs,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    rng: Rng,
    /// Every put is refused.
    refusing: bool,
    /// The hosts whose puts are late, refused or unanswered now and then.
    flaky: BTreeSet<&'static str>,
    /// The hosts whose puts wait.
    holding: BTreeSet<&'static str>,
    healed_ms: Option<u64>,
    /// The hosts that met the put that is never answered.
    hung: BTreeSet<&'static str>,
    /// Every name a put was tried for.
    tried: BTreeSet<String>,
    /// Every object stored: who put it, when, and its bytes.
    stored: BTreeMap<String, (&'static str, u64, Bytes)>,
}

/// What becomes of one put.
enum Fate {
    Store,
    Refuse,
    /// Stored after a while.
    Late(Duration),
    /// Stored, but the answer is lost.
    Unanswered,
    /// Answered as stored, but not stored.
    Dropped,
    /// Never answered, nor stored.
    Hung,
}

impl S3 {
    pub fn new(seed: u64, bugs: Bugs, recorder: Recorder) -> Self {
        let state = State {
            rng: Rng::new(seed),
            refusing: false,
            flaky: BTreeSet::new(),
            holding: BTreeSet::new(),
            healed_ms: None,
            hung: BTreeSet::new(),
            tried: BTreeSet::new(),
            stored: BTreeMap::new(),
        };
        Self {
            objects: InMemory::new(),
            recorder,
            bugs,
            state: Mutex::new(state),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn refuse(&self, refusing: bool) {
        self.lock().refusing = refusing;
        if refusing {
            self.recorder.bump("s3.refusing");
        }
    }

    pub fn flaky(&self, host: &'static str, flaky: bool) {
        let mut state = self.lock();
        if flaky {
            state.flaky.insert(host);
            self.recorder.bump("s3.flaky");
        } else {
            state.flaky.remove(host);
        }
    }

    pub fn hold(&self, host: &'static str, holding: bool) {
        let mut state = self.lock();
        if holding {
            state.holding.insert(host);
            self.recorder.bump("s3.holding");
        } else {
            state.holding.remove(host);
        }
    }

    /// Ends every fault.
    pub fn heal(&self, now_ms: u64) {
        let mut state = self.lock();
        state.refusing = false;
        state.flaky.clear();
        state.holding.clear();
        state.healed_ms = Some(now_ms);
    }

    fn fate(&self, host: &'static str) -> Fate {
        let mut state = self.lock();
        let settled = state.healed_ms.is_some_and(|at| now_ms() >= at + SETTLE_MS);
        if state.refusing {
            Fate::Refuse
        } else if self.bugs.hang_after_heal && settled && state.hung.insert(host) {
            Fate::Hung
        } else if state.flaky.contains(host) {
            match state.rng.below(100) {
                0..15 => Fate::Refuse,
                15..30 => Fate::Unanswered,
                30..55 => Fate::Late(Duration::from_millis(state.rng.range(1_000, 7_000))),
                _ => Fate::Store,
            }
        } else if self.bugs.lose_puts && state.rng.percent(5) {
            Fate::Dropped
        } else {
            Fate::Store
        }
    }

    async fn put(
        &self,
        host: &'static str,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let name = location.to_string();
        self.lock().tried.insert(name.clone());
        while self.lock().holding.contains(host) {
            sleep(HOLD_STEP).await;
        }
        let fate = self.fate(host);
        match fate {
            Fate::Refuse => {
                self.recorder.bump("s3.refused_puts");
                return Err(failed("S3 refused the put"));
            }
            Fate::Hung => {
                self.recorder.bump("s3.hung_puts");
                std::future::pending::<()>().await;
            }
            Fate::Late(wait) => {
                self.recorder.bump("s3.late_puts");
                sleep(wait).await;
            }
            Fate::Dropped => {
                self.recorder.bump("s3.dropped_puts");
                return Ok(PutResult {
                    e_tag: None,
                    version: None,
                    extensions: Extensions::default(),
                });
            }
            Fate::Store | Fate::Unanswered => {}
        }
        let mut bytes = Bytes::from(payload);
        if self.bugs.swap_batches {
            bytes = swapped(bytes);
        }
        let put = self
            .objects
            .put_opts(location, PutPayload::from(bytes.clone()), opts)
            .await?;
        self.lock()
            .stored
            .entry(name)
            .or_insert((host, now_ms(), bytes));
        if matches!(fate, Fate::Unanswered) {
            self.recorder.bump("s3.unanswered_puts");
            return Err(failed("the connection was reset"));
        }
        Ok(put)
    }

    /// Every file S3 holds, as the checkers read it.
    pub fn objects(&self) -> BTreeMap<FileName, StoredObject> {
        let state = self.lock();
        let files = state
            .stored
            .iter()
            .filter_map(|(name, (_, _, bytes))| Some((file_name(name)?, stored_object(bytes))));
        files.collect()
    }

    /// Every file stored, with the host that put it and when.
    pub fn puts(&self) -> Vec<(FileName, &'static str, u64)> {
        let state = self.lock();
        let puts = state
            .stored
            .iter()
            .filter_map(|(name, (host, at, _))| file_name(name).map(|file| (file, *host, *at)));
        puts.collect()
    }

    /// How many files were tried and never stored.
    pub fn refused_files(&self) -> u64 {
        let state = self.lock();
        let refused = state
            .tried
            .iter()
            .filter(|n| !state.stored.contains_key(*n));
        refused.count() as u64
    }
}

fn failed(why: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: why.into(),
    }
}

/// The file of an object named `{cluster id}/wal/{run}/{seq}`.
fn file_name(name: &str) -> Option<FileName> {
    let mut parts = name.rsplit('/');
    let seq = parts.next()?.parse().ok()?;
    let run = parts.next()?.parse().ok()?;
    (parts.next()? == "wal").then_some(FileName {
        run: RunId(run),
        seq,
    })
}

/// How many bytes at the end of a file hold its footer, its length and its format byte.
fn footer_bytes(bytes: &[u8]) -> Option<usize> {
    let at = bytes.len().checked_sub(5)?;
    let len: [u8; 4] = bytes.get(at..at + 4)?.try_into().ok()?;
    usize::try_from(u32::from_be_bytes(len))
        .ok()?
        .checked_add(5)
}

/// The batches of a stored file, up to its footer.
fn stored_object(bytes: &Bytes) -> StoredObject {
    let end = footer_bytes(bytes).map_or(0, |n| bytes.len().saturating_sub(n));
    let mut batches = Vec::new();
    let mut start = 0;
    while start + BATCH_HEADER <= end {
        let Ok(header) = deflated::Batch::try_from_header(&bytes[start..]) else {
            break;
        };
        let Some(len) = usize::try_from(header.batch_length)
            .ok()
            .map(|n| n + 12)
            .filter(|n| start + n <= end)
        else {
            break;
        };
        let records = deflated::Batch::try_from(bytes.slice(start..start + len))
            .and_then(|batch| Vec::<Record>::try_from(&batch))
            .unwrap_or_default();
        let tags: BTreeSet<Option<u64>> = records.iter().map(tag).collect();
        let tag = match tags.into_iter().collect::<Vec<_>>().as_slice() {
            [one] => *one,
            _ => None,
        };
        let producer = header.is_idempotent().then(|| Sequenced {
            producer: ProducerId(header.producer_id),
            epoch: header.producer_epoch,
            first_seq: header.base_sequence,
            last_seq: header.base_sequence.wrapping_add(header.last_offset_delta),
        });
        batches.push(StoredBatch {
            start: start as u64,
            len: len as u64,
            records: header.record_count,
            tag,
            producer,
        });
        start += len;
    }
    StoredObject { batches }
}

/// The tag a record carries: the first 8 bytes of its value.
fn tag(record: &Record) -> Option<u64> {
    let value = record.value.as_ref()?;
    Some(u64::from_be_bytes(value.get(..8)?.try_into().ok()?))
}

/// The file with the first two neighbouring batches of one producer in one partition swapped,
/// when it has such a pair.
fn swapped(bytes: Bytes) -> Bytes {
    let Ok(footer) = FileBody::footer(&bytes) else {
        return bytes;
    };
    for part in &footer.parts {
        let Some(slice) = &part.slice else { continue };
        let (Ok(mut at), Ok(end)) = (
            usize::try_from(slice.start),
            usize::try_from(slice.start + slice.len),
        ) else {
            continue;
        };
        let mut before: Option<(usize, usize, i64)> = None;
        while at + BATCH_HEADER <= end {
            let Ok(header) = deflated::Batch::try_from_header(&bytes[at..]) else {
                break;
            };
            let Some(len) = usize::try_from(header.batch_length).ok().map(|n| n + 12) else {
                break;
            };
            if let Some((first, first_len, producer)) = before
                && producer == header.producer_id
                && header.is_idempotent()
            {
                let mut changed = bytes[..first].to_vec();
                changed.extend_from_slice(&bytes[at..at + len]);
                changed.extend_from_slice(&bytes[first..first + first_len]);
                changed.extend_from_slice(&bytes[at + len..]);
                return Bytes::from(changed);
            }
            before = Some((at, len, header.producer_id));
            at += len;
        }
    }
    bytes
}

/// One broker host's way to the bucket.
#[derive(Debug)]
pub struct Bucket {
    s3: Arc<S3>,
    host: &'static str,
}

impl Bucket {
    pub fn new(s3: Arc<S3>, host: &'static str) -> Self {
        Self { s3, host }
    }
}

impl fmt::Display for Bucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the S3 of {}", self.host)
    }
}

fn never<T>(what: &str) -> T {
    panic!("a broker {what} an object of S3")
}

#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.s3.put(self.host, location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        never("wrote in parts")
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.s3.objects.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        never("deleted")
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        never("listed")
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        never("listed")
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        never("copied")
    }
}
