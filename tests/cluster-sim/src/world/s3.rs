//! The S3 of one world: a bucket in memory that every broker shares, with the faults the plan puts
//! on it. It keeps each object it stored, for the checkers. Brokers only put, get and delete
//! objects by exact name, one in a call, so every other call panics: a list can never go unseen.
use super::Bugs;
use super::record::{Recorder, now_ms};
use crate::checks::SETTLE_MS;
use crate::history::{ObjectDelete, StoredBatch, StoredObject};
use crate::rng::{Rng, derive};
use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream::{self, BoxStream};
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{FileName, ProducerId, RunId};
use mds_kafka_broker_storage::files::FileBody;
use mds_kafka_broker_storage::kv::WallClock;
use mds_kafka_protocol::record::{Record, deflated};
use object_store::memory::InMemory;
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    CopyOptions, Extensions, GetOptions, GetResult, ListResult, MultipartId, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt as _, PutMultipartOptions, PutOptions, PutPayload,
    PutResult,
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

/// The byte of the first batch of a file that a damaged copy changes: one of its maximum
/// timestamp, which the CRC covers.
const ROTTEN_BYTE: usize = 40;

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
    /// Every put and every DELETE is refused.
    refusing: bool,
    /// The hosts whose puts and DELETEs are late, refused or unanswered now and then.
    flaky: BTreeSet<&'static str>,
    /// The hosts whose DELETEs alone are.
    flaky_deletes: BTreeSet<&'static str>,
    /// The hosts whose puts wait.
    holding: BTreeSet<&'static str>,
    healed_ms: Option<u64>,
    /// The hosts that met the put that is never answered.
    hung: BTreeSet<&'static str>,
    /// Every name a put was tried for.
    tried: BTreeSet<String>,
    /// Every object stored: who put it, when, and its bytes.
    stored: BTreeMap<String, (&'static str, u64, Bytes)>,
    /// Every DELETE sent, in order.
    deletes: Vec<ObjectDelete>,
    /// The random choices of DELETEs, apart from those of puts.
    deleting: Rng,
    /// The random choices of GETs, apart from those of puts.
    gets: Rng,
    /// Every GET is refused.
    refusing_gets: bool,
    /// The hosts whose GETs are late, refused or unanswered now and then.
    flaky_gets: BTreeSet<&'static str>,
    /// The hosts whose GETs are late.
    slow_gets: BTreeSet<&'static str>,
}

/// What becomes of one put, or of one DELETE. Both change the bucket, so either can be done while
/// its sender is told nothing. Only a put can be answered and not done.
enum Fate {
    Done,
    Refuse,
    /// Done after a while.
    Late(Duration),
    /// Done, but the answer is lost.
    Unanswered,
    /// Answered as done, but not done.
    Dropped,
    /// Never answered, nor done.
    Hung,
}

/// What becomes of one GET.
enum GetFate {
    Serve,
    Refuse,
    /// Answered after a while.
    Late(Duration),
    /// Never answered.
    Hung,
}

/// The bytes of a GET take this long to come, and this much longer at most.
const GET_MS: (u64, u64) = (2, 30);

/// The same for the answer to a DELETE.
const DELETE_MS: (u64, u64) = (2, 30);

/// How long after a DELETE the bug that repeats it sends it again.
const REPEATED_AFTER: Duration = Duration::from_secs(3);

impl S3 {
    pub fn new(seed: u64, bugs: Bugs, recorder: Recorder) -> Self {
        let state = State {
            rng: Rng::new(seed),
            refusing: false,
            flaky: BTreeSet::new(),
            flaky_deletes: BTreeSet::new(),
            holding: BTreeSet::new(),
            healed_ms: None,
            hung: BTreeSet::new(),
            tried: BTreeSet::new(),
            stored: BTreeMap::new(),
            deletes: Vec::new(),
            deleting: Rng::new(derive(seed, 0x6465_6c65)),
            gets: Rng::new(derive(seed, 0x6765_7473)),
            refusing_gets: false,
            flaky_gets: BTreeSet::new(),
            slow_gets: BTreeSet::new(),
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

    pub fn flaky_deletes(&self, host: &'static str, flaky: bool) {
        let mut state = self.lock();
        if flaky {
            state.flaky_deletes.insert(host);
        } else {
            state.flaky_deletes.remove(host);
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

    pub fn refuse_gets(&self, refusing: bool) {
        self.lock().refusing_gets = refusing;
        if refusing {
            self.recorder.bump("s3.refusing_gets");
        }
    }

    pub fn flaky_gets(&self, host: &'static str, flaky: bool) {
        let mut state = self.lock();
        if flaky {
            state.flaky_gets.insert(host);
            self.recorder.bump("s3.flaky_gets");
        } else {
            state.flaky_gets.remove(host);
        }
    }

    pub fn slow_gets(&self, host: &'static str, slow: bool) {
        let mut state = self.lock();
        if slow {
            state.slow_gets.insert(host);
            self.recorder.bump("s3.slow_gets");
        } else {
            state.slow_gets.remove(host);
        }
    }

    /// Ends every fault.
    pub fn heal(&self, now_ms: u64) {
        let mut state = self.lock();
        state.refusing = false;
        state.flaky.clear();
        state.flaky_deletes.clear();
        state.holding.clear();
        state.refusing_gets = false;
        state.flaky_gets.clear();
        state.slow_gets.clear();
        state.healed_ms = Some(now_ms);
    }

    fn get_fate(&self, host: &'static str) -> GetFate {
        let mut state = self.lock();
        let settled = state.healed_ms.is_some_and(|at| now_ms() >= at + SETTLE_MS);
        let late = |state: &mut State| {
            GetFate::Late(Duration::from_millis(state.gets.range(1_000, 7_000)))
        };
        if state.refusing_gets {
            GetFate::Refuse
        } else if self.bugs.hang_gets_after_heal && settled {
            GetFate::Hung
        } else if state.flaky_gets.contains(host) {
            match state.gets.below(100) {
                0..25 => GetFate::Refuse,
                25..40 => GetFate::Hung,
                40..65 => late(&mut state),
                _ => GetFate::Serve,
            }
        } else if state.slow_gets.contains(host) {
            late(&mut state)
        } else {
            GetFate::Serve
        }
    }

    /// The object a GET of `location` is answered from: the object itself, or with the bugs that
    /// plant a wrong answer, another file, or the file cut or damaged.
    fn answered_from(&self, location: &Path) -> Path {
        let mut state = self.lock();
        let bugs = self.bugs;
        let wrong = bugs.get_other_file || bugs.get_cut_file || bugs.get_rotten_file;
        if !wrong || !state.gets.percent(10) {
            return location.clone();
        }
        let name = location.to_string();
        if bugs.get_other_file {
            let others: Vec<String> = (state.stored.keys())
                .filter(|n| **n != name)
                .cloned()
                .collect();
            if !others.is_empty() {
                let at = state.gets.below(others.len() as u64);
                self.recorder.bump("s3.other_file_gets");
                return Path::from(others[usize::try_from(at).unwrap_or(0)].as_str());
            }
        }
        let suffix = if bugs.get_cut_file { "cut" } else { "rot" };
        self.recorder.bump("s3.damaged_gets");
        Path::from(format!("{name}.{suffix}"))
    }

    async fn get(
        &self,
        host: &'static str,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        match self.get_fate(host) {
            GetFate::Serve => {}
            GetFate::Refuse => {
                self.recorder.bump("s3.refused_gets");
                self.read_fault(host);
                return Err(failed("S3 refused the GET"));
            }
            GetFate::Hung => {
                self.recorder.bump("s3.hung_gets");
                self.read_fault(host);
                std::future::pending::<()>().await;
            }
            GetFate::Late(wait) => {
                self.recorder.bump("s3.late_gets");
                self.read_fault(host);
                sleep(wait).await;
            }
        }
        let wait = self.lock().gets.range(GET_MS.0, GET_MS.1);
        sleep(Duration::from_millis(wait)).await;
        let from = self.answered_from(location);
        self.objects.get_opts(&from, options).await
    }

    /// Notes that a GET of `host` met a fault now.
    fn read_fault(&self, host: &'static str) {
        self.recorder.lock().read_faults.push((host, now_ms()));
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
                _ => Fate::Done,
            }
        } else if self.bugs.lose_puts && state.rng.percent(5) {
            Fate::Dropped
        } else {
            Fate::Done
        }
    }

    fn delete_fate(&self, host: &'static str) -> Fate {
        let mut state = self.lock();
        if state.refusing {
            Fate::Refuse
        } else if state.flaky.contains(host) || state.flaky_deletes.contains(host) {
            match state.deleting.below(100) {
                0..15 => Fate::Refuse,
                15..30 => Fate::Unanswered,
                30..50 => Fate::Late(Duration::from_millis(state.deleting.range(1_000, 7_000))),
                50..60 => Fate::Hung,
                _ => Fate::Done,
            }
        } else {
            Fate::Done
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
            Fate::Done | Fate::Unanswered => {}
        }
        let mut bytes = Bytes::from(payload);
        if self.bugs.swap_batches {
            bytes = swapped(bytes);
        }
        let put = self
            .objects
            .put_opts(location, PutPayload::from(bytes.clone()), opts)
            .await?;
        self.store_damaged(&name, &bytes).await;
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

    /// One DELETE of `host`, whose wall clock says `wall_ms`. It is noted as sent, and then has the
    /// [`Fate`] drawn for it from a stream apart from those of puts and GETs. Once it is done no GET
    /// finds the object, and the time is noted. An object that is not there counts as deleted.
    #[expect(clippy::disallowed_methods, reason = "this is the bucket itself")]
    async fn delete(
        &self,
        host: &'static str,
        wall_ms: u64,
        location: &Path,
    ) -> object_store::Result<()> {
        let Some(file) = file_name(location.as_ref()) else {
            panic!("a broker deleted {location}, which is not a file");
        };
        let sent = {
            let mut state = self.lock();
            state.deletes.push(ObjectDelete {
                file,
                host,
                sent_ms: now_ms(),
                sent_wall_ms: wall_ms,
                removed_ms: None,
            });
            state.deletes.len() - 1
        };
        self.recorder.bump("s3.deletes");
        let fate = self.delete_fate(host);
        match fate {
            Fate::Refuse => {
                self.recorder.bump("s3.refused_deletes");
                return Err(failed("S3 refused the DELETE"));
            }
            Fate::Hung => {
                self.recorder.bump("s3.hung_deletes");
                std::future::pending::<()>().await;
            }
            Fate::Late(wait) => {
                self.recorder.bump("s3.late_deletes");
                sleep(wait).await;
            }
            Fate::Done | Fate::Unanswered | Fate::Dropped => {}
        }
        let wait = self.lock().deleting.range(DELETE_MS.0, DELETE_MS.1);
        sleep(Duration::from_millis(wait)).await;
        match self.objects.delete(location).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error),
        }
        self.lock().deletes[sent].removed_ms = Some(now_ms());
        if matches!(fate, Fate::Unanswered) {
            self.recorder.bump("s3.unanswered_deletes");
            return Err(failed("the connection was reset"));
        }
        Ok(())
    }

    /// With the bugs that damage a file, stores the damaged copies a GET may answer with.
    async fn store_damaged(&self, name: &str, bytes: &Bytes) {
        if self.bugs.get_cut_file {
            let cut = bytes.slice(..bytes.len() * 2 / 3);
            self.store_copy(&format!("{name}.cut"), cut).await;
        }
        if self.bugs.get_rotten_file {
            let mut rotten = bytes.to_vec();
            if let Some(byte) = rotten.get_mut(ROTTEN_BYTE) {
                *byte ^= 0xff;
            }
            self.store_copy(&format!("{name}.rot"), Bytes::from(rotten))
                .await;
        }
    }

    async fn store_copy(&self, name: &str, bytes: Bytes) {
        let _ = self
            .objects
            .put_opts(
                &Path::from(name),
                PutPayload::from(bytes),
                PutOptions::default(),
            )
            .await;
    }

    /// Every file S3 stored, as the checkers read it, those deleted since too.
    pub fn objects(&self) -> BTreeMap<FileName, StoredObject> {
        let state = self.lock();
        let files = state
            .stored
            .iter()
            .filter_map(|(name, (_, _, bytes))| Some((file_name(name)?, stored_object(bytes))));
        files.collect()
    }

    /// Every DELETE sent, in order.
    pub fn deletes(&self) -> Vec<ObjectDelete> {
        self.lock().deletes.clone()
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
            crc: header.crc,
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

/// One broker host's way to the bucket, with the wall clock of its process.
#[derive(Debug)]
pub struct Bucket {
    s3: Arc<S3>,
    host: &'static str,
    wall: WallClock,
}

impl Bucket {
    pub fn new(s3: Arc<S3>, host: &'static str, wall: &WallClock) -> Self {
        let wall = wall.clone();
        Self { s3, host, wall }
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
impl MultipartStore for Bucket {
    async fn create_multipart(&self, _: &Path) -> object_store::Result<MultipartId> {
        never("wrote in parts")
    }

    async fn put_part(
        &self,
        _: &Path,
        _: &MultipartId,
        _: usize,
        _: PutPayload,
    ) -> object_store::Result<PartId> {
        never("wrote in parts")
    }

    async fn complete_multipart(
        &self,
        _: &Path,
        _: &MultipartId,
        _: Vec<PartId>,
    ) -> object_store::Result<PutResult> {
        never("wrote in parts")
    }

    async fn abort_multipart(&self, _: &Path, _: &MultipartId) -> object_store::Result<()> {
        never("wrote in parts")
    }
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
        self.s3.get(self.host, location, options).await
    }

    fn delete_stream(
        &self,
        mut names: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let (s3, host, wall_ms) = (Arc::clone(&self.s3), self.host, self.wall.now_ms());
        let deleted = async move {
            let Some(name) = names.next().await else {
                never("sent a delete without")
            };
            let name = name?;
            if names.next().await.is_some() {
                never::<()>("sent one delete for more than");
            }
            if s3.bugs.repeat_deletes {
                let (s3, name) = (Arc::clone(&s3), name.clone());
                tokio::spawn(async move {
                    sleep(REPEATED_AFTER).await;
                    let wall_ms = wall_ms + 3_000;
                    let _ = s3.delete(host, wall_ms, &name).await;
                });
            }
            s3.delete(host, wall_ms, &name).await?;
            Ok(name)
        };
        stream::once(deleted).boxed()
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
