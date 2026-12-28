//! A whole server on in-memory stores the test injects through `serve_with`, with real gRPC over
//! in-process connections. Needs no backend.
use pulicat_adapters::DynamoEndpoint;
use pulicat_core::{
    BucketName, CasStore, LogletConfig, Page, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError,
    SnapshotId, SnapshotLocation, SnapshotStore, SnapshotUpload, StoreKey, StoreRequest,
    StoreResponse, StoreValue, StoreVersion, Stored, TableName, Timed, TrimError, TrimStore,
    UploadToken, VirtualTableId, WallTime, WriteError,
};
use pulicat_proto::in_process;
use pulicat_server::config::{BackendConfig, Config};
use pulicat_server::env::{
    BoxFuture, DynSnapshotStore, DynStore, Encoder, Env, Injected, ReplicaIds,
};
use pulicat_server::pb;
use pulicat_server::pb::admin_client::AdminClient;
use pulicat_server::pb::kv_client::KvClient;
use pulicat_server::pb::submit_response::Outcome;
use pulicat_server::run::{Connections, Running, serve_with};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};
use tokio_stream::{StreamExt, StreamMap};
use tonic::Code;
use tonic::transport::Channel;

/// The trim grace of [`config`], in milliseconds.
pub const GRACE_MS: u64 = 5_000;

/// What the clock of a new [`Mem`] reads, in Unix milliseconds.
pub const START_MS: u64 = 1_700_000_000_000;

/// An in-memory store with the storage contract's semantics, enough for one server.
pub struct Mem {
    data: Mutex<(BTreeMap<StoreKey, Stored>, u64)>,
    /// The store's clock, in Unix milliseconds. It stands still until a test moves it.
    pub clock: Arc<AtomicU64>,
}

impl Default for Mem {
    fn default() -> Self {
        Self {
            data: Mutex::default(),
            clock: Arc::new(AtomicU64::new(START_MS)),
        }
    }
}

impl Mem {
    /// `value` with the time on the store's clock.
    fn timed<T>(&self, value: T) -> Timed<T> {
        let at = Some(WallTime::new(self.clock.load(Ordering::SeqCst)));
        Timed { value, at }
    }
}

impl CasStore for Mem {
    async fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> Timed<Result<PutIfAbsentOutcome, WriteError>> {
        let mut guard = self.data.lock().unwrap();
        let (data, next) = &mut *guard;
        if data.contains_key(&key) {
            return self.timed(Ok(PutIfAbsentOutcome::AlreadyExists));
        }
        *next += 1;
        let version = StoreVersion::try_from(next.to_be_bytes().to_vec()).unwrap();
        data.insert(key.clone(), Stored::new(key, value, version.clone()));
        self.timed(Ok(PutIfAbsentOutcome::Written(version)))
    }

    async fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> Timed<Result<PutIfVersionOutcome, WriteError>> {
        let mut guard = self.data.lock().unwrap();
        let (data, next) = &mut *guard;
        let outcome = match data.get(&key) {
            Some(stored) if *stored.version() == expected => {
                *next += 1;
                let version = StoreVersion::try_from(next.to_be_bytes().to_vec()).unwrap();
                data.insert(key.clone(), Stored::new(key, value, version.clone()));
                PutIfVersionOutcome::Written(version)
            }
            _ => PutIfVersionOutcome::VersionMismatch,
        };
        self.timed(Ok(outcome))
    }

    async fn get(&self, key: StoreKey) -> Timed<Result<Option<Stored>, ReadError>> {
        self.timed(Ok(self.data.lock().unwrap().0.get(&key).cloned()))
    }

    async fn list_from(
        &self,
        from: StoreKey,
        limit: pulicat_core::ListLimit,
    ) -> Timed<Result<Page, ReadError>> {
        let guard = self.data.lock().unwrap();
        let mut items = Vec::new();
        let mut want = Some(from);
        while items.len() < limit.get().get() as usize {
            let Some(item) = want.as_ref().and_then(|k| guard.0.get(k)) else {
                break;
            };
            want = item.key().next_slot();
            items.push(item.clone());
        }
        let exhausted = want.is_none_or(|k| !guard.0.contains_key(&k));
        self.timed(Ok(Page::new(items, exhausted)))
    }
}

impl TrimStore for Mem {
    async fn delete_run(&self, from: StoreKey, to: StoreKey) -> Result<(), TrimError> {
        let mut guard = self.data.lock().unwrap();
        let doomed: Vec<StoreKey> = guard.0.range(from..=to).map(|(k, _)| k.clone()).collect();
        for key in doomed {
            guard.0.remove(&key);
        }
        Ok(())
    }
}

/// Snapshot objects in memory, by id.
#[derive(Default)]
pub struct MemSnapshots {
    pub uploads: Mutex<BTreeMap<u64, BTreeMap<u32, Vec<u8>>>>,
    pub objects: Mutex<BTreeMap<u64, Vec<u8>>>,
}

impl SnapshotStore for MemSnapshots {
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
        up: &SnapshotUpload,
        n: u32,
        bytes: Vec<u8>,
    ) -> Result<(), WriteError> {
        let mut uploads = self.uploads.lock().unwrap();
        uploads.entry(up.id().get()).or_default().insert(n, bytes);
        Ok(())
    }

    async fn complete(&self, up: SnapshotUpload) -> Result<(), WriteError> {
        let parts = self.uploads.lock().unwrap().remove(&up.id().get());
        let whole = parts.unwrap_or_default().into_values().flatten().collect();
        self.objects.lock().unwrap().insert(up.id().get(), whole);
        Ok(())
    }

    async fn read(
        &self,
        id: SnapshotId,
        _at: &SnapshotLocation,
        offset: u64,
        len: u32,
    ) -> Result<Option<Vec<u8>>, ReadError> {
        let objects = self.objects.lock().unwrap();
        let Some(object) = objects.get(&id.get()) else {
            return Ok(None);
        };
        let start = usize::try_from(offset).unwrap().min(object.len());
        let end = (start + len as usize).min(object.len());
        Ok(Some(object[start..end].to_vec()))
    }

    async fn delete(&self, id: SnapshotId, _at: &SnapshotLocation) -> Result<(), WriteError> {
        self.objects.lock().unwrap().remove(&id.get());
        Ok(())
    }
}

pub fn table(name: &str) -> TableName {
    TableName::try_from(name.to_owned()).unwrap()
}

/// A configuration over `DynamoDB` endpoints that are never reached, for stores the test injects.
pub fn config(virtual_table: &str) -> Config {
    let endpoint = DynamoEndpoint {
        endpoint_url: None,
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(1),
        static_credentials: None,
    };
    let mut config = Config::new(
        VirtualTableId::try_from(virtual_table.to_owned()).unwrap(),
        table("meta"),
        table("loglet"),
        BackendConfig::Dynamo(endpoint),
    );
    config.tick = Duration::from_millis(20);
    config.snapshot_bucket = Some(BucketName::try_from("sim-snapshots".to_owned()).unwrap());
    config.trim_grace = Duration::from_millis(GRACE_MS);
    config
}

/// Stores that serve only `DynamoDB` loglets: a loglet on any other backend is refused. The meta
/// store and the loglet store share one clock.
pub fn injected() -> (Injected, Arc<Mem>, Arc<MemSnapshots>) {
    let meta = Arc::new(Mem::default());
    let loglets = Arc::new(Mem {
        clock: Arc::clone(&meta.clock),
        ..Mem::default()
    });
    let snapshots = Arc::new(MemSnapshots::default());
    let served = Arc::clone(&loglets);
    let injected = Injected {
        meta: Arc::clone(&meta) as Arc<dyn DynStore>,
        loglets: Arc::new(move |config| match config {
            LogletConfig::Dynamo { .. } => Some(Arc::clone(&served) as Arc<dyn DynStore>),
            _ => None,
        }),
        snapshots: Some(Arc::clone(&snapshots) as Arc<dyn DynSnapshotStore>),
    };
    (injected, meta, snapshots)
}

pub struct Served {
    pub running: Running,
    pub kv: KvClient<Channel>,
    pub admin: AdminClient<Channel>,
    pub meta: Arc<Mem>,
    pub snapshots: Arc<MemSnapshots>,
}

/// A server on fresh injected stores, configured by `config`, in the surroundings `env` builds.
pub async fn start(config: Config, env: impl FnOnce(Injected) -> Env) -> Served {
    let (injected, meta, snapshots) = injected();
    let (client, kv_channel) = in_process::pair();
    let (admin, admin_channel) = in_process::pair();
    let running = serve_with(env(injected), Connections { client, admin }, config)
        .await
        .unwrap();
    Served {
        running,
        kv: KvClient::new(kv_channel),
        admin: AdminClient::new(admin_channel),
        meta,
        snapshots,
    }
}

pub fn env_of(injected: Injected, ids: ReplicaIds) -> Env {
    Env {
        ids,
        encoder: Encoder::Task,
        backend: Some(injected),
    }
}

pub fn put(key: &str, value: &[u8]) -> pb::SubmitRequest {
    let put = pb::Put {
        key: key.as_bytes().to_vec(),
        value: value.to_vec(),
        cond: None,
    };
    pb::SubmitRequest {
        txn_id: vec![7; 16],
        ops: vec![pb::Op {
            op: Some(pb::op::Op::Put(put)),
        }],
    }
}

/// Sends `request` until it is not `UNAVAILABLE`, and panics on any other error.
pub async fn submit(kv: &mut KvClient<Channel>, request: pb::SubmitRequest) {
    for _ in 0..100 {
        match kv.submit(request.clone()).await {
            Ok(_) => return,
            Err(s) if s.code() == Code::Unavailable => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(s) => panic!("{s}"),
        }
    }
    panic!("the server stayed unavailable");
}

/// Passes every request to the store, but each write first waits for a permit of `gate`: with
/// the permit taken, writes wait.
pub struct Held {
    pub inner: Arc<Mem>,
    pub gate: Arc<Semaphore>,
}

impl DynStore for Held {
    fn execute(&self, req: StoreRequest) -> BoxFuture<'_, Timed<StoreResponse>> {
        let write = matches!(
            req,
            StoreRequest::PutIfAbsent { .. } | StoreRequest::PutIfVersion { .. }
        );
        Box::pin(async move {
            if write {
                drop(self.gate.acquire().await.unwrap());
            }
            self.inner.execute(req).await
        })
    }

    fn delete_run(&self, from: StoreKey, to: StoreKey) -> BoxFuture<'_, Result<(), TrimError>> {
        DynStore::delete_run(&*self.inner, from, to)
    }
}

/// A put of key `k{n}` with transaction id `n`.
pub fn numbered(n: usize) -> pb::SubmitRequest {
    let mut request = put(&format!("k{n}"), b"v");
    request.txn_id = u128::try_from(n).unwrap().to_be_bytes().to_vec();
    request
}

/// A server whose loglet writes each wait for a permit of `gate`, with one client on each of
/// several connections.
pub struct Gated {
    pub running: Running,
    pub kvs: Vec<KvClient<Channel>>,
    pub gate: Arc<Semaphore>,
    pub admin: Channel,
}

/// Starts a [`Gated`] server configured by `config` with `connections` connections and commits
/// one submit on each, so every connection is open and the server is ready.
pub async fn gated(connections: usize, config: Config) -> Gated {
    let (mut injected, _meta, _snapshots) = injected();
    let gate = Arc::new(Semaphore::new(1));
    let held = Arc::new(Held {
        inner: Arc::new(Mem::default()),
        gate: Arc::clone(&gate),
    });
    injected.loglets = Arc::new(move |config| match config {
        LogletConfig::Dynamo { .. } => Some(Arc::clone(&held) as Arc<dyn DynStore>),
        _ => None,
    });
    // Each in-process pair is a channel with its own connection; the server accepts from all.
    let mut incoming = StreamMap::new();
    let mut kvs = Vec::new();
    for c in 0..connections {
        let (server_side, channel) = in_process::pair();
        incoming.insert(c, server_side);
        kvs.push(KvClient::new(channel));
    }
    let client = incoming.map(|(_, conn)| conn);
    let (admin, admin_channel) = in_process::pair();
    let env = env_of(injected, ReplicaIds::random());
    let running = serve_with(env, Connections { client, admin }, config)
        .await
        .unwrap();
    for (c, kv) in kvs.iter_mut().enumerate() {
        submit(kv, numbered(1_000_000 + c)).await;
    }
    Gated {
        running,
        kvs,
        gate,
        admin: admin_channel,
    }
}

/// Sends `per_connection` submits at once on each connection while the store holds its writes.
/// Checks that `refused` of them are refused with `RESOURCE_EXHAUSTED` and that the rest commit
/// once writes go through. Returns the numbers of the refused submits.
pub async fn overload(g: &Gated, per_connection: usize, refused: usize) -> Vec<usize> {
    g.gate.acquire().await.unwrap().forget();
    let (answers, mut answered) = mpsc::unbounded_channel();
    for (c, kv) in g.kvs.iter().enumerate() {
        for n in c * per_connection..(c + 1) * per_connection {
            let mut kv = kv.clone();
            let answers = answers.clone();
            tokio::spawn(async move {
                let answer = kv.submit(numbered(n)).await;
                answers
                    .send((n, answer.map(tonic::Response::into_inner)))
                    .unwrap();
            });
        }
    }
    drop(answers);

    // No write can finish, so every answer that comes now is a refusal.
    let mut numbers = Vec::new();
    while numbers.len() < refused {
        let next = tokio::time::timeout(Duration::from_secs(10), answered.recv()).await;
        let (n, answer) = next
            .expect("no submit was refused while the store held its writes")
            .unwrap();
        let status = answer.expect_err("a submit committed while the store held its writes");
        assert_eq!(status.code(), Code::ResourceExhausted, "{status}");
        numbers.push(n);
    }

    g.gate.add_permits(1);
    while let Some((n, answer)) = answered.recv().await {
        let outcome = answer.unwrap_or_else(|s| panic!("submit {n}: {s}")).outcome;
        assert!(matches!(outcome, Some(Outcome::Committed(_))));
    }
    numbers
}
