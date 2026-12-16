//! A whole server on stores the test supplies: in-memory stores injected through `serve_with`,
//! real gRPC over in-process connections, and a wall clock and replica ids the test controls.
//! Needs no backend.
use pulicat_adapters::DynamoEndpoint;
use pulicat_core::{
    BucketName, CasStore, Chain, KvState, LogletConfig, Page, PutIfAbsentOutcome,
    PutIfVersionOutcome, ReadError, ReplicaId, SnapshotId, SnapshotLocation, SnapshotStore,
    SnapshotUpload, StoreKey, StoreRequest, StoreResponse, StoreValue, StoreVersion, Stored,
    StoredChain, TableName, TrimError, TrimStore, UploadToken, VirtualTableId, WriteError,
};
use pulicat_proto::in_process;
use pulicat_server::config::{BackendConfig, Config};
use pulicat_server::driver::Driver;
use pulicat_server::env::{
    BoxFuture, DynSnapshotStore, DynStore, Encoder, Env, Injected, ReplicaIds, WallClock,
};
use pulicat_server::pb;
use pulicat_server::pb::admin_client::AdminClient;
use pulicat_server::pb::kv_client::KvClient;
use pulicat_server::pb::submit_response::Outcome;
use pulicat_server::run::{Connections, MAX_REQUESTS_PER_CONNECTION, Running, serve_with};
use pulicat_server::service::MAX_REQUESTS_IN_PROGRESS;
use pulicat_server::stores::{AnyStore, BackendClient, StoreFactory, Stores};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};
use tokio_stream::{StreamExt, StreamMap};
use tonic::transport::Channel;
use tonic::{Code, Status};

const GRACE_MS: u64 = 5_000;

/// An in-memory store with the storage contract's semantics, enough for one server.
#[derive(Default)]
struct Mem {
    data: Mutex<(BTreeMap<StoreKey, Stored>, u64)>,
}

impl CasStore for Mem {
    async fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> Result<PutIfAbsentOutcome, WriteError> {
        let mut guard = self.data.lock().unwrap();
        let (data, next) = &mut *guard;
        if data.contains_key(&key) {
            return Ok(PutIfAbsentOutcome::AlreadyExists);
        }
        *next += 1;
        let version = StoreVersion::try_from(next.to_be_bytes().to_vec()).unwrap();
        data.insert(key.clone(), Stored::new(key, value, version.clone()));
        Ok(PutIfAbsentOutcome::Written(version))
    }

    async fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> Result<PutIfVersionOutcome, WriteError> {
        let mut guard = self.data.lock().unwrap();
        let (data, next) = &mut *guard;
        match data.get(&key) {
            Some(stored) if *stored.version() == expected => {
                *next += 1;
                let version = StoreVersion::try_from(next.to_be_bytes().to_vec()).unwrap();
                data.insert(key.clone(), Stored::new(key, value, version.clone()));
                Ok(PutIfVersionOutcome::Written(version))
            }
            _ => Ok(PutIfVersionOutcome::VersionMismatch),
        }
    }

    async fn get(&self, key: StoreKey) -> Result<Option<Stored>, ReadError> {
        Ok(self.data.lock().unwrap().0.get(&key).cloned())
    }

    async fn list_from(
        &self,
        from: StoreKey,
        limit: pulicat_core::ListLimit,
    ) -> Result<Page, ReadError> {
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
        Ok(Page::new(items, exhausted))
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
struct MemSnapshots {
    uploads: Mutex<BTreeMap<u64, BTreeMap<u32, Vec<u8>>>>,
    objects: Mutex<BTreeMap<u64, Vec<u8>>>,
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

fn table(name: &str) -> TableName {
    TableName::try_from(name.to_owned()).unwrap()
}

fn config() -> Config {
    let endpoint = DynamoEndpoint {
        endpoint_url: None,
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(1),
        static_credentials: None,
    };
    let mut config = Config::new(
        VirtualTableId::try_from("injected".to_owned()).unwrap(),
        table("meta"),
        table("loglet"),
        BackendConfig::Dynamo(endpoint),
    );
    config.tick = Duration::from_millis(20);
    config.snapshot_bucket = Some(BucketName::try_from("sim-snapshots".to_owned()).unwrap());
    config.trim_grace = Duration::from_millis(GRACE_MS);
    config
}

/// Stores that serve only `DynamoDB` loglets: a loglet on any other backend is refused.
fn injected() -> (Injected, Arc<Mem>, Arc<MemSnapshots>) {
    let meta = Arc::new(Mem::default());
    let loglets = Arc::new(Mem::default());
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

/// Passes every request to the store and counts it.
struct Counting {
    inner: Arc<Mem>,
    calls: Arc<AtomicU64>,
}

impl DynStore for Counting {
    fn execute(&self, req: StoreRequest) -> BoxFuture<'_, StoreResponse> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.execute(req)
    }

    fn delete_run(&self, from: StoreKey, to: StoreKey) -> BoxFuture<'_, Result<(), TrimError>> {
        DynStore::delete_run(&*self.inner, from, to)
    }
}

struct Served {
    _running: Running,
    kv: KvClient<Channel>,
    admin: AdminClient<Channel>,
    meta: Arc<Mem>,
    snapshots: Arc<MemSnapshots>,
}

async fn start(env: impl FnOnce(Injected) -> Env) -> Served {
    let (injected, meta, snapshots) = injected();
    let (client, kv_channel) = in_process::pair();
    let (admin, admin_channel) = in_process::pair();
    let running = serve_with(env(injected), Connections { client, admin }, config())
        .await
        .unwrap();
    Served {
        _running: running,
        kv: KvClient::new(kv_channel),
        admin: AdminClient::new(admin_channel),
        meta,
        snapshots,
    }
}

fn env_of(injected: Injected, wall: WallClock, ids: ReplicaIds) -> Env {
    Env {
        wall,
        ids,
        encoder: Encoder::Task,
        backend: Some(injected),
    }
}

fn put(key: &str, value: &[u8]) -> pb::SubmitRequest {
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

async fn submit(kv: &mut KvClient<Channel>, request: pb::SubmitRequest) {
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

async fn chain_of(meta: &Mem) -> Chain {
    let stored = meta.get(pulicat_core::chain_key()).await.unwrap().unwrap();
    StoredChain::from_stored(&stored).unwrap().chain().clone()
}

#[tokio::test]
async fn an_injected_server_serves_puts_gets_and_snapshots() {
    let mut s = start(|i| {
        env_of(
            i,
            WallClock::from_fn(|| 1_000_000),
            ReplicaIds::from_fn(|| ReplicaId::new(1)),
        )
    })
    .await;
    submit(&mut s.kv, put("k", b"v")).await;
    let request = pb::GetRequest {
        key: b"k".to_vec(),
        consistency: Some(pb::ReadConsistency {
            level: Some(pb::read_consistency::Level::Linearizable(
                pb::Linearizable {},
            )),
        }),
    };
    let got = s.kv.get(request).await.unwrap().into_inner();
    assert_eq!(got.state.unwrap().found.unwrap().value, b"v");

    let done = s.admin.snapshot(pb::SnapshotRequest {}).await.unwrap();
    assert!(done.into_inner().bytes > 0);
    assert_eq!(s.snapshots.objects.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_extend_to_a_backend_the_injected_stores_do_not_serve_is_invalid() {
    let mut s = start(|i| env_of(i, WallClock::system(), ReplicaIds::random())).await;
    let extend = pb::ExtendRequest {
        after: 1,
        new: Some(pb::LogletConfig {
            backend: Some(pb::loglet_config::Backend::Postgres(pb::PostgresLoglet {
                table: "elsewhere".to_owned(),
            })),
        }),
    };
    let status: Status = s.admin.extend(extend).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status}");
}

#[tokio::test]
async fn the_snapshot_and_trim_grace_use_the_injected_clock() {
    let now = Arc::new(AtomicU64::new(1_000_000));
    let clock = Arc::clone(&now);
    let mut s = start(|i| {
        let wall = WallClock::from_fn(move || clock.load(Ordering::SeqCst));
        env_of(i, wall, ReplicaIds::random())
    })
    .await;
    submit(&mut s.kv, put("k", b"v")).await;
    s.admin.snapshot(pb::SnapshotRequest {}).await.unwrap();

    let chain = chain_of(&s.meta).await;
    assert!(!chain.garbage().is_empty());
    assert!(chain.garbage().iter().all(|g| g.since().get() == 1_000_000));

    now.store(1_000_000 + GRACE_MS - 1, Ordering::SeqCst);
    let early = s.admin.trim(pb::TrimRequest {}).await.unwrap().into_inner();
    assert!(early.deleted.is_empty(), "{early:?}");
    assert!(!early.waiting.is_empty());

    now.store(1_000_000 + GRACE_MS, Ordering::SeqCst);
    let due = s.admin.trim(pb::TrimRequest {}).await.unwrap().into_inner();
    assert!(!due.deleted.is_empty(), "{due:?}");
}

#[tokio::test]
async fn replica_ids_come_from_the_injected_source() {
    let drawn = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&drawn);
    let ids = ReplicaIds::from_fn(move || {
        ReplicaId::new(u128::from(counter.fetch_add(1, Ordering::SeqCst)) + 100)
    });
    let _ = start(|i| env_of(i, WallClock::system(), ids.clone())).await;
    assert!(drawn.load(Ordering::SeqCst) >= 1, "the server drew no id");

    let (injected, meta, _) = injected();
    let factory = StoreFactory {
        client: BackendClient::Injected(injected.clone()),
        virtual_table: VirtualTableId::try_from("injected".to_owned()).unwrap(),
    };
    let stores = Stores {
        meta: Arc::new(AnyStore::Injected(meta as Arc<dyn DynStore>)),
        loglets: BTreeMap::new(),
        factory,
    };
    let before = drawn.load(Ordering::SeqCst);
    let (driver, _handle) = Driver::new(ids.next(), stores, Duration::from_secs(1));
    let driver = driver.with_ids(ids.clone()).with_state(KvState::default());
    drop(driver);
    assert_eq!(drawn.load(Ordering::SeqCst), before + 2);
    assert_eq!(ids.next(), ReplicaId::new(u128::from(before + 2) + 100));
}

fn scan_request(consistency: pb::read_consistency::Level) -> pb::ScanRequest {
    pb::ScanRequest {
        prefix: b"log/".to_vec(),
        start: None,
        limit: 10,
        consistency: Some(pb::ReadConsistency {
            level: Some(consistency),
        }),
    }
}

#[tokio::test]
async fn a_stale_scan_sends_no_store_request_and_a_linearizable_scan_no_more_than_a_get() {
    use pb::read_consistency::Level;
    let (mut injected, _meta, _snapshots) = injected();
    let calls = Arc::new(AtomicU64::new(0));
    let counted = Arc::new(Counting {
        inner: Arc::new(Mem::default()),
        calls: Arc::clone(&calls),
    });
    injected.loglets = Arc::new(move |config| match config {
        LogletConfig::Dynamo { .. } => Some(Arc::clone(&counted) as Arc<dyn DynStore>),
        _ => None,
    });
    let (client, kv_channel) = in_process::pair();
    let (admin, _admin_channel) = in_process::pair();
    let env = env_of(injected, WallClock::system(), ReplicaIds::random());
    // A tick every hour: the timer sends no store request of its own during the test.
    let mut config = config();
    config.tick = Duration::from_secs(3600);
    let running = serve_with(env, Connections { client, admin }, config)
        .await
        .unwrap();
    let mut kv = KvClient::new(kv_channel);
    let append = pb::Append {
        key: b"log".to_vec(),
        value: b"v".to_vec(),
        n: 1,
        ..Default::default()
    };
    let request = pb::SubmitRequest {
        txn_id: vec![9; 16],
        ops: vec![pb::Op {
            op: Some(pb::op::Op::Append(append)),
        }],
    };
    submit(&mut kv, request).await;
    let linearizable = || Level::Linearizable(pb::Linearizable {});
    let page = kv.scan(scan_request(linearizable())).await.unwrap();
    assert_eq!(page.into_inner().items.len(), 1);

    let idle = calls.load(Ordering::SeqCst);

    for _ in 0..5 {
        let stale = scan_request(Level::Stale(pb::Stale {}));
        assert_eq!(kv.scan(stale).await.unwrap().into_inner().items.len(), 1);
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        idle,
        "a stale scan sent a request"
    );

    let before = calls.load(Ordering::SeqCst);
    let get = pb::GetRequest {
        key: b"log".to_vec(),
        consistency: Some(pb::ReadConsistency {
            level: Some(linearizable()),
        }),
    };
    kv.get(get).await.unwrap();
    let get_cost = calls.load(Ordering::SeqCst) - before;
    let before = calls.load(Ordering::SeqCst);
    kv.scan(scan_request(linearizable())).await.unwrap();
    let scan_cost = calls.load(Ordering::SeqCst) - before;
    assert!(get_cost > 0, "the linearizable get sent no request");
    assert!(
        scan_cost <= get_cost,
        "scan sent {scan_cost}, get sent {get_cost}"
    );
    running.stop().await;
}

/// Passes every request to the store, but each write first waits for a permit of `gate`: with
/// the permit taken, writes wait.
struct Held {
    inner: Arc<Mem>,
    gate: Arc<Semaphore>,
}

impl DynStore for Held {
    fn execute(&self, req: StoreRequest) -> BoxFuture<'_, StoreResponse> {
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
fn numbered(n: usize) -> pb::SubmitRequest {
    let mut request = put(&format!("k{n}"), b"v");
    request.txn_id = u128::try_from(n).unwrap().to_be_bytes().to_vec();
    request
}

/// A server whose loglet writes each wait for a permit of `gate`, with one client on each of
/// several connections.
struct Gated {
    running: Running,
    kvs: Vec<KvClient<Channel>>,
    gate: Arc<Semaphore>,
    _admin: Channel,
}

/// Starts a [`Gated`] server with `connections` connections and commits one submit on each, so
/// every connection is open and the server is ready.
async fn gated(connections: usize) -> Gated {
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
    let env = env_of(injected, WallClock::system(), ReplicaIds::random());
    let running = serve_with(env, Connections { client, admin }, config())
        .await
        .unwrap();
    for (c, kv) in kvs.iter_mut().enumerate() {
        submit(kv, numbered(1_000_000 + c)).await;
    }
    Gated {
        running,
        kvs,
        gate,
        _admin: admin_channel,
    }
}

/// Sends `per_connection` submits at once on each connection while the store holds its writes.
/// Checks that `refused` of them are refused with `RESOURCE_EXHAUSTED` and that the rest commit
/// once writes go through. Returns the numbers of the refused submits.
async fn overload(g: &Gated, per_connection: usize, refused: usize) -> Vec<usize> {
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

/// Checks that each refused submit applied nothing, then sends it again and sees it commit.
async fn send_again(kv: &mut KvClient<Channel>, refused: &[usize]) {
    for &n in refused {
        let get = pb::GetRequest {
            key: format!("k{n}").into_bytes(),
            consistency: Some(pb::ReadConsistency {
                level: Some(pb::read_consistency::Level::Linearizable(
                    pb::Linearizable {},
                )),
            }),
        };
        let got = kv.get(get).await.unwrap().into_inner();
        let found = got.state.unwrap().found;
        assert_eq!(found, None, "refused submit {n} was applied");
        let outcome = kv.submit(numbered(n)).await.unwrap().into_inner().outcome;
        assert!(matches!(outcome, Some(Outcome::Committed(_))));
    }
}

#[tokio::test]
async fn submits_over_the_connection_limit_are_refused_at_once_and_commit_when_sent_again() {
    let mut g = gated(1).await;
    let refused = overload(&g, MAX_REQUESTS_PER_CONNECTION + 44, 44).await;
    send_again(&mut g.kvs[0], &refused).await;
    g.running.stop().await;
}

#[tokio::test]
async fn submits_over_the_server_limit_are_refused_at_once_and_commit_when_sent_again() {
    const CONNECTIONS: usize = 5;
    let sent = CONNECTIONS * MAX_REQUESTS_PER_CONNECTION;
    let mut g = gated(CONNECTIONS).await;
    let refused = overload(
        &g,
        MAX_REQUESTS_PER_CONNECTION,
        sent - MAX_REQUESTS_IN_PROGRESS,
    )
    .await;
    send_again(&mut g.kvs[0], &refused).await;
    g.running.stop().await;
}
