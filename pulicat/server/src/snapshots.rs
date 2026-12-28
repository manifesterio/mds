//! The server side of snapshots: uploading a snapshot object, loading one at start and on
//! reload, and reading and updating the chain record.
use crate::BoxError;
use crate::env::{DynSnapshotStore, Encoder};
use crate::stores::AnyStore;
use pulicat_core::{
    Chain, KvState, PutIfVersionOutcome, ReadError, SNAPSHOT_PART_BYTES, SnapshotError, SnapshotId,
    SnapshotLocation, SnapshotManifest, SnapshotReader, SnapshotWriter, StoreResponse, StoredChain,
    Timed, WallTime, WriteError, chain_get_request, frame_len,
};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tonic::Status;

/// How often a store call is tried before giving up, and the pauses between tries.
const TRIES: u32 = 8;
const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);
/// How often a chain write is tried against concurrent writers.
const CHAIN_TRIES: u32 = 30;
/// The longest range read when a snapshot is loaded.
#[allow(clippy::cast_possible_truncation)]
const READ_BYTES: u32 = SNAPSHOT_PART_BYTES as u32;
/// How many times a snapshot is loaded, reading the chain again between tries.
pub const LOAD_ATTEMPTS: u32 = 5;
/// The first pause between those tries; it doubles.
pub const LOAD_BACKOFF: Duration = Duration::from_millis(200);

/// Runs `op`, again after a growing pause while it fails with an error `again` accepts.
pub(crate) async fn retry<T, E, Fut: Future<Output = Result<T, E>>>(
    mut op: impl FnMut() -> Fut,
    again: impl Fn(&E) -> bool,
) -> Result<T, E> {
    let (mut pause, mut tries) = (FIRST_PAUSE, 1);
    loop {
        match op().await {
            Err(e) if tries < TRIES && again(&e) => {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
                tries += 1;
            }
            done => return done,
        }
    }
}

/// Every write error is worth another try: none of them is a final refusal.
#[allow(clippy::trivially_copy_pass_by_ref)]
pub(crate) fn write_again(_: &WriteError) -> bool {
    true
}

/// Uploads the parts of one snapshot object: `begin`, one `put_part` per part in order, then
/// `complete`. The parts come from `parts`, which runs on a thread of its own (or, with
/// [`Encoder::Task`], a task) and builds a part only when the uploader asks for one, right after
/// it took the previous one: so one part is uploading while the next is built, and no more are held. Uploading is paced to
/// `bytes_per_sec`, and a failed call is retried with a pause, since a part is idempotent by
/// number. Returns the number of parts.
pub async fn upload_parts<S: DynSnapshotStore + ?Sized>(
    store: &S,
    id: SnapshotId,
    at: &SnapshotLocation,
    mut parts: impl Iterator<Item = Vec<u8>> + Send + 'static,
    bytes_per_sec: u64,
    encoder: Encoder,
) -> Result<u32, WriteError> {
    // At most one request is outstanding: the uploader asks again only after taking a part.
    let (want, mut wanted) = mpsc::channel::<()>(1);
    let (give, mut given) = mpsc::channel::<Option<Vec<u8>>>(1);
    match encoder {
        // A thread of its own rather than a blocking-pool task: it spends its life waiting for
        // the uploader, and a paused test clock never advances while a pool task is pending.
        Encoder::Thread => {
            std::thread::spawn(move || {
                while wanted.blocking_recv().is_some() {
                    let part = parts.next();
                    let last = part.is_none();
                    if give.blocking_send(part).is_err() || last {
                        break;
                    }
                }
            });
        }
        Encoder::Task => {
            tokio::spawn(async move {
                while wanted.recv().await.is_some() {
                    let part = parts.next();
                    let last = part.is_none();
                    if give.send(part).await.is_err() || last {
                        break;
                    }
                }
            });
        }
    }
    async {
        let up = retry(|| store.begin(id, at), write_again).await?;
        let (start, mut sent, mut n) = (tokio::time::Instant::now(), 0_u128, 0_u32);
        let _ = want.try_send(());
        loop {
            let Some(next) = given.recv().await else {
                return Err(WriteError::Unavailable);
            };
            let Some(part) = next else { break };
            // The next part is built while this one uploads.
            let _ = want.try_send(());
            let nanos = sent.saturating_mul(1_000_000_000) / u128::from(bytes_per_sec.max(1));
            let due = Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX));
            tokio::time::sleep_until(start + due).await;
            sent = sent.saturating_add(part.len() as u128);
            retry(|| store.put_part(&up, n, part.clone()), write_again).await?;
            n = n.saturating_add(1);
        }
        retry(|| store.complete(up.clone()), write_again).await?;
        Ok(n)
    }
    .await
}

/// A snapshot writer the encoder thread and the caller can both reach: the caller takes the
/// object's size and checksum from it once the upload is over.
#[derive(Debug)]
pub(crate) struct Shared(pub(crate) Arc<Mutex<Option<SnapshotWriter>>>);

impl Iterator for Shared {
    type Item = Vec<u8>;
    fn next(&mut self) -> Option<Vec<u8>> {
        self.0.lock().ok()?.as_mut()?.next()
    }
}

/// Why a snapshot object could not be loaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadError {
    /// The object is gone.
    Missing,
    /// The store could not be read.
    Store(ReadError),
    /// The bytes are not the snapshot the manifest names.
    Corrupt(SnapshotError),
}

/// Builds the state a snapshot holds, reading the object in ranges of at most `read_bytes` and
/// feeding it to the decoder one frame at a time, so it never holds the whole object.
pub async fn load_snapshot<S: DynSnapshotStore + ?Sized>(
    store: &S,
    manifest: &SnapshotManifest,
    read_bytes: u32,
) -> Result<KvState, LoadError> {
    let corrupt = LoadError::Corrupt;
    let mut reader = SnapshotReader::new(manifest);
    let (mut held, mut offset) = (Vec::<u8>::new(), 0_u64);
    loop {
        while let Some(len) = frame_len(&held).map_err(corrupt)? {
            reader
                .push(held.get(..len).unwrap_or_default())
                .map_err(corrupt)?;
            held.drain(..len);
        }
        let left = manifest.bytes().saturating_sub(offset);
        if left == 0 {
            break;
        }
        let want = u32::try_from(left).map_or(read_bytes, |l| l.min(read_bytes));
        let chunk = store
            .read(manifest.id(), manifest.at(), offset, want)
            .await
            .map_err(LoadError::Store)?
            .ok_or(LoadError::Missing)?;
        if chunk.is_empty() {
            return Err(corrupt(SnapshotError::Count));
        }
        offset = offset.saturating_add(chunk.len() as u64);
        held.extend_from_slice(&chunk);
    }
    if !held.is_empty() {
        return Err(corrupt(SnapshotError::Malformed));
    }
    reader.finish().map_err(corrupt)
}

/// A snapshot that could not be loaded after every attempt. An `id` of 0 means the chain itself
/// could not be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadFailed {
    pub id: SnapshotId,
    pub cause: LoadError,
}

impl std::fmt::Display for LoadFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "snapshot {} cannot be loaded: {:?}",
            self.id.get(),
            self.cause
        )
    }
}

impl std::error::Error for LoadFailed {}

/// The state the published snapshot of the chain holds, or `None` when the chain has no
/// snapshot. A missing object or a bad checksum may mean the chain moved on and the object was
/// trimmed, so each retry reads the chain again; after `attempts` tries it gives up, naming the
/// snapshot, with `backoff` doubling between tries.
pub async fn load_current<S, F, Fut>(
    store: &S,
    mut read_chain: F,
    attempts: u32,
    backoff: Duration,
) -> Result<Option<KvState>, LoadFailed>
where
    S: DynSnapshotStore + ?Sized,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Chain, Status>>,
{
    let mut pause = backoff;
    let mut failed = LoadFailed {
        id: SnapshotId::new(0),
        cause: LoadError::Store(ReadError::Unavailable),
    };
    for attempt in 0..attempts {
        if attempt > 0 {
            tokio::time::sleep(pause).await;
            pause = pause.saturating_mul(2);
        }
        let Ok(chain) = read_chain().await else {
            continue;
        };
        let Some(manifest) = chain.snapshot() else {
            return Ok(None);
        };
        let started = tokio::time::Instant::now();
        match load_snapshot(store, manifest, READ_BYTES).await {
            Ok(kv) => {
                tracing::info!(
                    snapshot = manifest.id().get(),
                    covers = ?manifest.covers(),
                    bytes = manifest.bytes(),
                    parts = manifest.parts(),
                    elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    keys = kv.iter().count(),
                    "loaded snapshot"
                );
                return Ok(Some(kv));
            }
            Err(cause) => {
                failed = LoadFailed {
                    id: manifest.id(),
                    cause,
                }
            }
        }
    }
    Err(failed)
}

/// The state to start from: that of the published snapshot, or `None` for a chain without one.
/// A chain that publishes a snapshot when no snapshot store is configured is an error.
pub async fn startup_state<S, F, Fut>(
    store: Option<&S>,
    mut read_chain: F,
) -> Result<Option<KvState>, BoxError>
where
    S: DynSnapshotStore + ?Sized,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Chain, Status>>,
{
    let chain = read_chain().await?;
    let Some(manifest) = chain.snapshot() else {
        tracing::info!("no snapshot published; starting from the log");
        return Ok(None);
    };
    let Some(store) = store else {
        return Err(format!(
            "the chain publishes snapshot {}, but no snapshot bucket is configured \
             (PULICAT_SNAPSHOT_BUCKET)",
            manifest.id().get()
        )
        .into());
    };
    Ok(load_current(store, read_chain, LOAD_ATTEMPTS, LOAD_BACKOFF).await?)
}

/// The chain record with the version it was read at, and the store's time on that read.
pub async fn read_stored(meta: &AnyStore) -> Result<Timed<StoredChain>, Status> {
    let Timed { value, at } = meta.execute(chain_get_request()).await;
    match value {
        StoreResponse::Get(Ok(Some(stored))) => StoredChain::from_stored(&stored)
            .map(|value| Timed { value, at })
            .map_err(|e| Status::internal(format!("the chain record cannot be decoded: {e:?}"))),
        other => Err(Status::unavailable(format!(
            "the chain record cannot be read: {other:?}"
        ))),
    }
}

/// The chain record.
pub async fn read_chain(meta: &AnyStore) -> Result<Chain, Status> {
    Ok(read_stored(meta).await?.value.chain().clone())
}

/// What one step of [`update_chain`] decides.
pub(crate) enum Step<T> {
    /// Replace the chain with this one.
    Write(Chain, T),
    /// As `Write`, but only one server may succeed with this chain. Another server can write
    /// exactly the same one, so a write with an unknown outcome is never taken as ours.
    Claim(Chain, T),
    /// The chain needs no change.
    Keep(T),
}

/// Reads the chain, lets `step` decide the next one from it and the store's time on that read, and
/// writes it only if the record is still at the version read; when it is not, reads again and
/// repeats. After an indeterminate `Write`, the record is read back: if it holds exactly what was
/// written, the step is done. Returns the chain that stands afterwards.
pub(crate) async fn update_chain<T>(
    meta: &AnyStore,
    mut step: impl FnMut(&Chain, Option<WallTime>) -> Result<Step<T>, Status>,
) -> Result<(Chain, T), Status> {
    for _ in 0..CHAIN_TRIES {
        let Timed { value: stored, at } = read_stored(meta).await?;
        let (next, out, claim) = match step(stored.chain(), at)? {
            Step::Keep(out) => return Ok((stored.chain().clone(), out)),
            Step::Write(next, out) => (next, out, false),
            Step::Claim(next, out) => (next, out, true),
        };
        let request = stored
            .replace_request(&next)
            .map_err(|e| Status::internal(format!("the next chain cannot be written: {e:?}")))?;
        let written = match meta.execute(request).await.value {
            StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_))) => true,
            StoreResponse::PutIfVersion(Err(WriteError::Indeterminate)) if !claim => {
                read_chain(meta).await.is_ok_and(|c| c == next)
            }
            _ => false,
        };
        if written {
            return Ok((next, out));
        }
        tokio::time::sleep(FIRST_PAUSE).await;
    }
    Err(Status::unavailable(
        "the chain record kept changing or failing",
    ))
}

/// The store's time on an answer, or `UNAVAILABLE` when it carries none.
pub(crate) fn store_time(at: Option<WallTime>) -> Result<WallTime, Status> {
    at.ok_or_else(|| Status::unavailable("the store's answer carries no time"))
}

/// Starts the wait of the garbage that has none, and returns the chain that stands afterwards.
/// The start is the store's time on the read that shows the garbage, so it is never before the
/// garbage left the chain.
pub(crate) async fn stamp_garbage(meta: &AnyStore) -> Result<Chain, Status> {
    let (chain, ()) = update_chain(meta, |c, at| {
        let next = c.stamped(store_time(at)?);
        Ok(next.map_or(Step::Keep(()), |next| Step::Write(next, ())))
    })
    .await?;
    Ok(chain)
}

/// Where a driver loads snapshots from when its replica falls behind the trimmed log.
#[derive(Clone, Debug)]
pub struct Snapshots {
    pub store: Arc<dyn DynSnapshotStore>,
}

#[cfg(test)]
#[allow(
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::too_many_lines
)]
mod tests {
    use super::*;
    use crate::env::Encoder;
    use pulicat_core::{
        BatchId, BucketName, ChainVersion, DataEntry, Key, KeyPrefix, LogPos, LogletConfig,
        LogletId, Op, OpenSegment, ReplicaId, SnapshotWriter, TableName, Txn, TxnId, UploadToken,
        Value, frame_len,
    };
    use pulicat_core::{SnapshotStore, SnapshotUpload};
    use std::collections::{BTreeMap, VecDeque};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::time::Instant;

    fn location() -> SnapshotLocation {
        SnapshotLocation {
            bucket: BucketName::try_from("pulicat".to_owned()).unwrap(),
            prefix: KeyPrefix::try_from("unit".to_owned()).unwrap(),
        }
    }

    /// A store that keeps objects in memory and records how it is used.
    #[derive(Default)]
    struct Fake {
        parts: Mutex<BTreeMap<u32, Vec<u8>>>,
        object: Mutex<Option<Vec<u8>>>,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        bytes_in_flight: AtomicUsize,
        max_bytes_in_flight: AtomicUsize,
        completed: Arc<AtomicUsize>,
        put_delay: Duration,
        failures: Mutex<VecDeque<WriteError>>,
        max_read: AtomicUsize,
        reads: AtomicUsize,
        missing: bool,
    }

    impl SnapshotStore for Fake {
        async fn begin(
            &self,
            id: SnapshotId,
            at: &SnapshotLocation,
        ) -> Result<SnapshotUpload, WriteError> {
            let token = UploadToken::try_from(b"t".to_vec()).unwrap();
            Ok(SnapshotUpload::new(id, at.clone(), token))
        }
        async fn put_part(
            &self,
            _up: &SnapshotUpload,
            n: u32,
            bytes: Vec<u8>,
        ) -> Result<(), WriteError> {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(now, Ordering::SeqCst);
            let held = self
                .bytes_in_flight
                .fetch_add(bytes.len(), Ordering::SeqCst)
                + bytes.len();
            self.max_bytes_in_flight.fetch_max(held, Ordering::SeqCst);
            tokio::time::sleep(self.put_delay).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.bytes_in_flight
                .fetch_sub(bytes.len(), Ordering::SeqCst);
            let failure = self.failures.lock().unwrap().pop_front();
            if let Some(failure) = failure {
                return Err(failure);
            }
            self.parts.lock().unwrap().insert(n, bytes);
            self.completed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn complete(&self, _up: SnapshotUpload) -> Result<(), WriteError> {
            let whole = self
                .parts
                .lock()
                .unwrap()
                .values()
                .flatten()
                .copied()
                .collect();
            *self.object.lock().unwrap() = Some(whole);
            Ok(())
        }
        async fn read(
            &self,
            _id: SnapshotId,
            _at: &SnapshotLocation,
            offset: u64,
            len: u32,
        ) -> Result<Option<Vec<u8>>, ReadError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.max_read.fetch_max(len as usize, Ordering::SeqCst);
            if self.missing {
                return Ok(None);
            }
            let object = self.object.lock().unwrap();
            let Some(object) = object.as_ref() else {
                return Ok(None);
            };
            let start = usize::try_from(offset).unwrap();
            if start >= object.len() {
                return Err(ReadError::Unavailable);
            }
            let end = (start + len as usize).min(object.len());
            Ok(Some(object[start..end].to_vec()))
        }
        async fn delete(&self, _id: SnapshotId, _at: &SnapshotLocation) -> Result<(), WriteError> {
            Ok(())
        }
    }

    /// Yields `count` parts of `size` bytes and records how far ahead of the store it runs.
    struct Counted {
        left: usize,
        size: usize,
        pulled: Arc<AtomicUsize>,
        completed: Arc<AtomicUsize>,
        max_ahead: Arc<AtomicUsize>,
    }
    impl Iterator for Counted {
        type Item = Vec<u8>;
        fn next(&mut self) -> Option<Vec<u8>> {
            if self.left == 0 {
                return None;
            }
            self.left -= 1;
            let n = self.pulled.fetch_add(1, Ordering::SeqCst) + 1;
            let ahead = n - self.completed.load(Ordering::SeqCst);
            self.max_ahead.fetch_max(ahead, Ordering::SeqCst);
            Some(vec![u8::try_from(n % 251).unwrap(); self.size])
        }
    }

    fn plain(count: usize, size: usize) -> impl Iterator<Item = Vec<u8>> + Send + 'static {
        (0..count).map(move |n| vec![u8::try_from(n % 251).unwrap(); size])
    }

    #[tokio::test(start_paused = true)]
    async fn the_uploader_has_one_part_in_flight_and_holds_about_two() {
        let store = Fake {
            put_delay: Duration::from_millis(10),
            ..Fake::default()
        };
        let pulled = Arc::new(AtomicUsize::new(0));
        let max_ahead = Arc::new(AtomicUsize::new(0));
        let parts = Counted {
            left: 20,
            size: 1000,
            pulled: Arc::clone(&pulled),
            completed: Arc::clone(&store.completed),
            max_ahead: Arc::clone(&max_ahead),
        };
        let count = upload_parts(
            &store,
            SnapshotId::new(1),
            &location(),
            parts,
            u64::MAX,
            Encoder::Thread,
        )
        .await
        .unwrap();
        assert_eq!(count, 20);
        assert_eq!(store.max_in_flight.load(Ordering::SeqCst), 1);
        assert!(store.max_bytes_in_flight.load(Ordering::SeqCst) <= 1000);
        // One uploading and one built and waiting: never the whole object.
        assert!(
            max_ahead.load(Ordering::SeqCst) <= 2,
            "the encoder ran {} parts ahead of the upload",
            max_ahead.load(Ordering::SeqCst)
        );
        assert_eq!(
            store.object.lock().unwrap().as_ref().map(Vec::len),
            Some(20_000)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_encoder_uploads_the_same_parts_as_the_thread_encoder() {
        let mut uploaded = Vec::new();
        for encoder in [Encoder::Thread, Encoder::Task] {
            let store = Fake {
                put_delay: Duration::from_millis(10),
                ..Fake::default()
            };
            let max_ahead = Arc::new(AtomicUsize::new(0));
            let parts = Counted {
                left: 20,
                size: 1000,
                pulled: Arc::new(AtomicUsize::new(0)),
                completed: Arc::clone(&store.completed),
                max_ahead: Arc::clone(&max_ahead),
            };
            let count = upload_parts(
                &store,
                SnapshotId::new(1),
                &location(),
                parts,
                u64::MAX,
                encoder,
            )
            .await
            .unwrap();
            assert_eq!(count, 20, "{encoder:?}");
            assert!(max_ahead.load(Ordering::SeqCst) <= 2, "{encoder:?}");
            uploaded.push(store.parts.lock().unwrap().clone());
        }
        assert_eq!(uploaded[0], uploaded[1]);
        assert_eq!(uploaded[0].len(), 20);
    }

    #[tokio::test]
    async fn the_encoder_does_not_run_ahead_of_a_slow_upload() {
        let store = Arc::new(Fake {
            put_delay: Duration::from_millis(300),
            ..Fake::default()
        });
        let pulled = Arc::new(AtomicUsize::new(0));
        let parts = Counted {
            left: 50,
            size: 100,
            pulled: Arc::clone(&pulled),
            completed: Arc::clone(&store.completed),
            max_ahead: Arc::new(AtomicUsize::new(0)),
        };
        let run = {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                upload_parts(
                    &*store,
                    SnapshotId::new(1),
                    &location(),
                    parts,
                    u64::MAX,
                    Encoder::Thread,
                )
                .await
            })
        };
        tokio::time::sleep(Duration::from_millis(1000)).await;
        let done = store.completed.load(Ordering::SeqCst);
        let ahead = pulled.load(Ordering::SeqCst) - done;
        assert!(
            ahead <= 2,
            "{ahead} parts were encoded and not yet uploaded"
        );
        assert!(store.max_in_flight.load(Ordering::SeqCst) <= 1);
        assert!(done >= 1, "nothing was uploaded");
        assert!(
            !run.is_finished(),
            "the upload ended before the slow store did"
        );
        run.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn the_upload_is_paced_to_the_rate() {
        let store = Fake::default();
        let start = Instant::now();
        upload_parts(
            &store,
            SnapshotId::new(1),
            &location(),
            plain(5, 1000),
            1000,
            Encoder::Thread,
        )
        .await
        .unwrap();
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_secs(4), "{elapsed:?}");
        assert!(elapsed <= Duration::from_millis(5500), "{elapsed:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_part_is_sent_again_until_it_is_stored() {
        let store = Fake::default();
        store.failures.lock().unwrap().extend([
            WriteError::Unavailable,
            WriteError::Throttled,
            WriteError::Indeterminate,
        ]);
        let count = upload_parts(
            &store,
            SnapshotId::new(1),
            &location(),
            plain(4, 10),
            u64::MAX,
            Encoder::Thread,
        )
        .await
        .unwrap();
        assert_eq!(count, 4);
        let whole: Vec<u8> = plain(4, 10).flatten().collect();
        assert_eq!(store.object.lock().unwrap().as_ref(), Some(&whole));
    }

    fn txn(id: u64, key: u32, len: usize) -> Txn {
        let mut raw = [0; 16];
        raw[..8].copy_from_slice(&id.to_le_bytes());
        let op = Op::Put {
            key: Key::try_from(key.to_be_bytes().to_vec()).unwrap(),
            value: Value::try_from(vec![7; len]).unwrap(),
            cond: None,
        };
        Txn::new(TxnId::new(raw), vec![op]).unwrap()
    }

    fn state(keys: u32) -> KvState {
        let mut kv = KvState::default();
        for n in 0..keys {
            let entry = DataEntry::new(
                BatchId::new(ReplicaId::new(1), u64::from(n)),
                vec![txn(u64::from(n), n, 300)],
            )
            .unwrap();
            kv.apply_entry(LogPos::new(u64::from(n)), &entry).unwrap();
        }
        kv
    }

    /// The object of `kv` in parts of `part_bytes`, held in a fake store, with its manifest.
    fn stored(kv: &KvState, id: u64, part_bytes: usize) -> (Fake, SnapshotManifest, Vec<usize>) {
        let mut writer = SnapshotWriter::new(kv.clone(), SnapshotId::new(id), part_bytes);
        let parts: Vec<Vec<u8>> = writer.by_ref().collect();
        let (bytes, count, checksum) = writer.finish();
        let sizes = parts.iter().map(Vec::len).collect();
        let fake = Fake::default();
        *fake.object.lock().unwrap() = Some(parts.concat());
        let manifest = SnapshotManifest::new(
            SnapshotId::new(id),
            kv.applied(),
            location(),
            bytes,
            count,
            checksum,
        );
        (fake, manifest, sizes)
    }

    #[tokio::test]
    async fn a_snapshot_loads_through_small_ranged_reads() {
        let kv = state(200);
        let (fake, manifest, sizes) = stored(&kv, 5, 2048);
        assert!(sizes.len() > 5);
        let loaded = load_snapshot(&fake, &manifest, 700).await.unwrap();
        assert_eq!(loaded, kv);
        assert!(fake.max_read.load(Ordering::SeqCst) <= 700);
        assert!(fake.reads.load(Ordering::SeqCst) > sizes.len());
    }

    #[tokio::test]
    async fn a_read_size_larger_than_the_object_loads_it_whole() {
        let kv = state(20);
        let (fake, manifest, _) = stored(&kv, 5, 1 << 20);
        let loaded = load_snapshot(&fake, &manifest, 1 << 24).await.unwrap();
        assert_eq!(loaded, kv);
    }

    #[test]
    fn frames_are_found_in_a_stream_by_their_length() {
        let kv = state(50);
        let (fake, _, sizes) = stored(&kv, 5, 1024);
        let object = fake.object.lock().unwrap().clone().unwrap();
        let mut at = 0;
        for size in sizes {
            assert_eq!(frame_len(&object[at..]), Ok(Some(size)));
            at += size;
        }
    }

    #[tokio::test]
    async fn a_corrupt_object_is_refused() {
        let kv = state(50);
        let (fake, manifest, _) = stored(&kv, 5, 1024);
        fake.object.lock().unwrap().as_mut().unwrap()[300] ^= 1;
        let err = load_snapshot(&fake, &manifest, 512).await.unwrap_err();
        assert!(matches!(err, LoadError::Corrupt(_)), "{err:?}");
    }

    fn chain_with(manifest: Option<SnapshotManifest>, version: u64) -> Chain {
        let tail = OpenSegment::new(
            LogletId::new(1),
            LogletConfig::Dynamo {
                table: TableName::try_from("tbl".to_owned()).unwrap(),
            },
            LogPos::new(0),
        );
        Chain::with_parts(ChainVersion::new(version), vec![], tail, manifest, vec![]).unwrap()
    }

    fn manifest_of(id: u64) -> SnapshotManifest {
        stored(&state(3), id, 1024).1
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_object_stops_the_start_after_five_tries_and_names_the_snapshot() {
        let fake = Fake {
            missing: true,
            ..Fake::default()
        };
        let reads = AtomicUsize::new(0);
        let err = load_current(
            &fake,
            || {
                reads.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok(chain_with(Some(manifest_of(4242)), 3)))
            },
            5,
            Duration::from_millis(100),
        )
        .await
        .unwrap_err();
        assert_eq!(err.id, SnapshotId::new(4242));
        assert_eq!(err.cause, LoadError::Missing);
        assert!(err.to_string().contains("4242"), "{err}");
        assert_eq!(reads.load(Ordering::SeqCst), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn a_newer_chain_found_on_a_later_try_is_loaded() {
        let kv = state(30);
        let (fake, good, _) = stored(&kv, 9, 1024);
        let tries = AtomicUsize::new(0);
        let loaded = load_current(
            &fake,
            || {
                let n = tries.fetch_add(1, Ordering::SeqCst);
                // The first chain names an object that was trimmed; the second names the new one.
                let manifest = if n == 0 {
                    SnapshotManifest::new(
                        SnapshotId::new(2),
                        good.covers(),
                        location(),
                        good.bytes(),
                        good.parts(),
                        good.checksum(),
                    )
                } else {
                    good.clone()
                };
                std::future::ready(Ok(chain_with(Some(manifest), 3 + n as u64)))
            },
            5,
            Duration::from_millis(100),
        )
        .await
        .unwrap();
        // The first manifest has another id, so its frames are the wrong part, and it is retried.
        assert_eq!(loaded, Some(kv));
        assert_eq!(tries.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_chain_with_a_snapshot_and_no_snapshot_store_stops_the_start() {
        let err = startup_state(None::<&Fake>, || {
            std::future::ready(Ok(chain_with(Some(manifest_of(77)), 3)))
        })
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("77") && err.contains("PULICAT_SNAPSHOT_BUCKET"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn a_chain_without_a_snapshot_starts_empty_with_or_without_a_store() {
        for store in [None, Some(&Fake::default())] {
            let state = startup_state(store, || std::future::ready(Ok(chain_with(None, 1))))
                .await
                .unwrap();
            assert_eq!(state, None);
        }
    }

    #[tokio::test]
    async fn a_chain_without_a_snapshot_loads_nothing() {
        let fake = Fake::default();
        let loaded = load_current(
            &fake,
            || std::future::ready(Ok(chain_with(None, 1))),
            5,
            Duration::from_millis(1),
        )
        .await
        .unwrap();
        assert_eq!(loaded, None);
    }
}
