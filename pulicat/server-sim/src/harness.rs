//! A simulated deployment: servers and clients as `turmoil` hosts, the shared stores, a seeded
//! wall clock and replica ids, a history of what the clients did and a hash of a whole run.
use crate::net::{Closing, channel, incoming};
use crate::stores::{SimSnapshotStore, SimStore};
use pulicat_adapters::DynamoEndpoint;
use pulicat_core::{
    BucketName, LogletConfig, ReplicaId, SnapshotLocation, TableName, VirtualTableId,
};
use pulicat_server::config::{BackendConfig, Config};
use pulicat_server::env::{
    DynSnapshotStore, DynStore, Encoder, Env, Injected, ReplicaIds, WallClock,
};
use pulicat_server::pb;
use pulicat_server::pb::admin_client::AdminClient;
use pulicat_server::pb::kv_client::KvClient;
use pulicat_server::run::{Connections, serve_with};
use pulicat_sim::{Rng, sub_seed};
use std::collections::BTreeMap;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tonic::transport::Channel;
use tonic::{Code, Status};
use turmoil::net::TcpListener;

/// Where a server listens for the `Kv` service.
pub const CLIENT_PORT: u16 = 50051;
/// Where a server listens for the `Admin` service.
pub const ADMIN_PORT: u16 = 50052;
/// What the simulated wall clock reads when the simulation starts, in Unix milliseconds.
pub const EPOCH_MS: u64 = 1_700_000_000_000;
/// How long a simulation may run, in simulated time.
const SIM_DURATION: Duration = Duration::from_secs(3600);
/// How often a call that finds the server unavailable is tried again, and how often.
const RETRY_PAUSE: Duration = Duration::from_millis(50);
const RETRIES: u32 = 400;

/// What a client asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// A submit that committed, at this log position.
    Committed(u64),
    /// A submit whose conditions failed.
    Aborted,
    /// A read: the log position it reflects and the value found.
    Value { at: u64, value: Option<Vec<u8>> },
    /// An admin call that succeeded.
    Done,
    /// A call that ended with this gRPC code.
    Failed(String),
}

/// One call a client made: when it started and ended in simulated milliseconds, and how it ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub client: usize,
    pub op: &'static str,
    pub keys: Vec<String>,
    pub start_ms: u64,
    pub end_ms: u64,
    pub outcome: Outcome,
}

/// A flag one part of a scenario sets for another to wait on.
#[derive(Clone, Debug, Default)]
pub struct Signal(Arc<AtomicBool>);

impl Signal {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub fn is_set(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    /// Waits, in simulated time, until the flag is set.
    pub async fn wait(&self) {
        while !self.is_set() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// What every host of one run shares: the stores, the seed, the clock skew and the history.
#[derive(Clone, Debug)]
pub struct World {
    pub seed: u64,
    pub meta: SimStore,
    pub loglets: SimStore,
    pub snapshots: SimSnapshotStore,
    /// Milliseconds added to every server's wall clock; a scenario can raise it.
    pub skew: Arc<AtomicU64>,
    history: Arc<Mutex<Vec<Event>>>,
}

impl World {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            meta: SimStore::new(sub_seed(seed ^ 1)),
            loglets: SimStore::new(sub_seed(seed ^ 2)),
            snapshots: SimSnapshotStore::new(sub_seed(seed ^ 3)),
            skew: Arc::new(AtomicU64::new(0)),
            history: Arc::default(),
        }
    }

    /// The simulated wall clock: a fixed start, the simulated time elapsed, and the skew.
    pub fn wall_clock(&self) -> WallClock {
        let skew = Arc::clone(&self.skew);
        WallClock::from_fn(move || {
            let elapsed = turmoil::sim_elapsed().unwrap_or_default();
            let elapsed = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
            EPOCH_MS
                .saturating_add(elapsed)
                .saturating_add(skew.load(Ordering::SeqCst))
        })
    }

    /// The environment of one run of a server: replica ids drawn from the seed, the host index
    /// and the number of times the host started before.
    pub fn env(&self, host: u64, incarnation: u64) -> Env {
        let rng = Rng::new(sub_seed(sub_seed(sub_seed(self.seed) ^ host) ^ incarnation));
        let rng = Mutex::new(rng);
        let ids = ReplicaIds::from_fn(move || {
            let mut rng = rng
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let (high, low) = (rng.next_u64(), rng.next_u64());
            ReplicaId::new((u128::from(high) << 64) | u128::from(low))
        });
        let loglets = self.loglets.clone();
        let injected = Injected {
            meta: Arc::new(self.meta.clone()) as Arc<dyn DynStore>,
            loglets: Arc::new(move |config| match config {
                LogletConfig::Dynamo { .. } => Some(Arc::new(loglets.clone()) as Arc<dyn DynStore>),
                _ => None,
            }),
            snapshots: Some(Arc::new(self.snapshots.clone()) as Arc<dyn DynSnapshotStore>),
        };
        Env {
            wall: self.wall_clock(),
            ids,
            encoder: Encoder::Task,
            backend: Some(injected),
        }
    }

    /// The configuration every server runs with. The backend is named only to say which kind of
    /// loglet the first one is; nothing connects to it.
    ///
    /// # Panics
    /// If a built-in name is not valid.
    pub fn config(&self) -> Config {
        let table = |name: &str| TableName::try_from(name.to_owned()).expect("a valid table name");
        let endpoint = DynamoEndpoint {
            endpoint_url: None,
            region: "sim".to_owned(),
            request_timeout: Duration::from_secs(1),
            static_credentials: None,
        };
        let mut config = Config::new(
            VirtualTableId::try_from("sim".to_owned()).expect("a valid virtual table"),
            table("meta"),
            table("loglet"),
            BackendConfig::Dynamo(endpoint),
        );
        config.tick = Duration::from_millis(20);
        config.snapshot_bucket =
            Some(BucketName::try_from("sim-snapshots".to_owned()).expect("a valid bucket"));
        config.trim_grace = Duration::from_secs(1);
        config.snapshot_bytes_per_sec = 1 << 30;
        config
    }

    /// Every call the clients made, in the order they finished.
    pub fn history(&self) -> Vec<Event> {
        self.lock_history().clone()
    }

    fn lock_history(&self) -> std::sync::MutexGuard<'_, Vec<Event>> {
        self.history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A hash of the history and of everything in the stores. Two runs of one seed that agree
    /// on it did the same thing.
    ///
    /// # Panics
    /// If the configuration names no snapshot bucket.
    pub fn trace_hash(&self) -> u64 {
        let mut hash = Fnv::new();
        for event in self.history() {
            hash.add(format!("{event:?}").as_bytes());
        }
        for store in [&self.meta, &self.loglets] {
            for (key, value, version) in store.contents() {
                hash.add(&key);
                hash.add(&value);
                hash.add(&version);
            }
        }
        let config = self.config();
        let location = SnapshotLocation {
            bucket: config.snapshot_bucket.clone().expect("the bucket is set"),
            prefix: config.snapshot_prefix.clone(),
        };
        for id in self.snapshots.object_ids() {
            hash.add(&id.get().to_le_bytes());
            hash.add(&self.snapshots.object(id, &location).unwrap_or_default());
        }
        hash.finish()
    }
}

/// FNV-1a, so a hash is the same on every platform and toolchain. Each item is length-prefixed.
struct Fnv(u64);

impl Fnv {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn add(&mut self, bytes: &[u8]) {
        let len = (bytes.len() as u64).to_le_bytes();
        for byte in len.iter().chain(bytes) {
            self.0 = (self.0 ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3);
        }
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// The condition of a put.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cond {
    None,
    NotExists,
    Exists,
}

/// A client: one host's calls to the servers, each recorded in the world's history.
#[derive(Debug)]
pub struct Client {
    index: usize,
    server: &'static str,
    kv: KvClient<Channel>,
    admin: AdminClient<Channel>,
    world: World,
    rng: Rng,
}

/// Simulated milliseconds since the simulation started.
fn now_ms() -> u64 {
    let elapsed = turmoil::sim_elapsed().unwrap_or_default();
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

/// Whether a client tries the call again: the server is unavailable, or the connection broke
/// (tonic reports a connection that closed under a call as `UNKNOWN` or `CANCELLED`). Sending a
/// request again is safe: a submit keeps its transaction id.
fn broken(code: Code) -> bool {
    matches!(code, Code::Unavailable | Code::Unknown | Code::Cancelled)
}

/// Runs `call` until it answers with something other than a broken connection or an unavailable
/// server.
async fn retried<T>(mut call: impl AsyncFnMut() -> Result<T, Status>) -> Result<T, Status> {
    let mut result = call().await;
    for _ in 0..RETRIES {
        match &result {
            Err(status) if broken(status.code()) => {
                tokio::time::sleep(RETRY_PAUSE).await;
                result = call().await;
            }
            _ => break,
        }
    }
    result
}

impl Client {
    /// A client of `server` that is number `index` in its run.
    pub fn new(world: &World, index: usize, server: &'static str) -> Self {
        Self {
            index,
            server,
            kv: KvClient::new(channel(server, CLIENT_PORT)),
            admin: AdminClient::new(channel(server, ADMIN_PORT)),
            world: world.clone(),
            rng: Rng::new(sub_seed(sub_seed(world.seed ^ 0xc11e) ^ index as u64)),
        }
    }

    /// Sends later calls to `server`.
    pub fn use_server(&mut self, server: &'static str) {
        self.server = server;
        self.kv = KvClient::new(channel(server, CLIENT_PORT));
        self.admin = AdminClient::new(channel(server, ADMIN_PORT));
    }

    pub fn server(&self) -> &'static str {
        self.server
    }

    fn record(&self, op: &'static str, keys: &[&str], start_ms: u64, outcome: Outcome) -> Outcome {
        let event = Event {
            client: self.index,
            op,
            keys: keys.iter().map(|k| (*k).to_owned()).collect(),
            start_ms,
            end_ms: now_ms(),
            outcome: outcome.clone(),
        };
        self.world.lock_history().push(event);
        outcome
    }

    /// Writes `value` under `key`, retrying with one transaction id while the server is
    /// unavailable.
    pub async fn put(&mut self, key: &str, value: &[u8], cond: Cond) -> Outcome {
        let start = now_ms();
        let cond = match cond {
            Cond::None => None,
            Cond::NotExists => Some(pb::condition::Kind::NotExists(pb::NotExists {})),
            Cond::Exists => Some(pb::condition::Kind::Exists(pb::Exists {})),
        };
        let put = pb::Put {
            key: key.as_bytes().to_vec(),
            value: value.to_vec(),
            cond: cond.map(|kind| pb::Condition { kind: Some(kind) }),
        };
        let mut txn_id = self.rng.next_u64().to_le_bytes().to_vec();
        txn_id.extend_from_slice(&self.rng.next_u64().to_le_bytes());
        let request = pb::SubmitRequest {
            txn_id,
            ops: vec![pb::Op {
                op: Some(pb::op::Op::Put(put)),
            }],
        };
        let kv = &mut self.kv;
        let result = retried(async || kv.submit(request.clone()).await).await;
        let outcome = match result.map(|r| r.into_inner().outcome) {
            Ok(Some(pb::submit_response::Outcome::Committed(c))) => {
                Outcome::Committed(c.version.map_or(0, |v| v.pos))
            }
            Ok(Some(pb::submit_response::Outcome::Aborted(_))) => Outcome::Aborted,
            Ok(None) => Outcome::Failed("empty".to_owned()),
            Err(status) => Outcome::Failed(format!("{:?}", status.code())),
        };
        self.record("put", &[key], start, outcome)
    }

    async fn read(
        &mut self,
        op: &'static str,
        key: &str,
        level: pb::read_consistency::Level,
    ) -> Outcome {
        let start = now_ms();
        let request = pb::GetRequest {
            key: key.as_bytes().to_vec(),
            consistency: Some(pb::ReadConsistency { level: Some(level) }),
        };
        let kv = &mut self.kv;
        let outcome = match retried(async || kv.get(request.clone()).await).await {
            Ok(response) => {
                let response = response.into_inner();
                let found = response.state.and_then(|s| s.found);
                Outcome::Value {
                    at: response.at,
                    value: found.map(|f| f.value),
                }
            }
            Err(status) => Outcome::Failed(format!("{:?}", status.code())),
        };
        self.record(op, &[key], start, outcome)
    }

    /// A read that sees every write committed before it started.
    pub async fn get_linearizable(&mut self, key: &str) -> Outcome {
        let level = pb::read_consistency::Level::Linearizable(pb::Linearizable {});
        self.read("get_linearizable", key, level).await
    }

    /// A read that reflects at least log position `pos`.
    pub async fn get_at_least(&mut self, key: &str, pos: u64) -> Outcome {
        let level = pb::read_consistency::Level::AtLeast(pos);
        self.read("get_at_least", key, level).await
    }

    /// Asks the server for a snapshot.
    pub async fn snapshot(&mut self) -> Outcome {
        let start = now_ms();
        let admin = &mut self.admin;
        let outcome = match retried(async || admin.snapshot(pb::SnapshotRequest {}).await).await {
            Ok(_) => Outcome::Done,
            Err(status) => Outcome::Failed(format!("{:?}", status.code())),
        };
        self.record("snapshot", &[], start, outcome)
    }
}

/// A simulation under construction: the `turmoil` simulation and the world its hosts share.
pub struct Harness<'a> {
    pub sim: turmoil::Sim<'a>,
    pub world: World,
    servers: u64,
    clients: usize,
    closings: BTreeMap<&'static str, Arc<Closing>>,
}

impl std::fmt::Debug for Harness<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Harness")
            .field("seed", &self.world.seed)
            .finish_non_exhaustive()
    }
}

impl Harness<'_> {
    pub fn new(seed: u64) -> Self {
        let mut builder = turmoil::Builder::new();
        builder
            .rng_seed(seed)
            .epoch(std::time::UNIX_EPOCH + Duration::from_millis(EPOCH_MS))
            .simulation_duration(SIM_DURATION);
        Self {
            sim: builder.build(),
            world: World::new(seed),
            servers: 0,
            clients: 0,
            closings: BTreeMap::new(),
        }
    }

    /// Adds a host that runs a server and starts it again, with new replica ids, when the host
    /// is bounced.
    pub fn server(&mut self, name: &'static str) {
        let host = self.servers;
        self.servers += 1;
        let world = self.world.clone();
        let starts = Arc::new(AtomicU64::new(0));
        let closing = Arc::new(Closing::default());
        self.closings.insert(name, Arc::clone(&closing));
        self.sim.host(name, move || {
            let world = world.clone();
            let closing = Arc::clone(&closing);
            let incarnation = starts.fetch_add(1, Ordering::SeqCst);
            async move {
                closing.finish();
                let any = IpAddr::from(Ipv4Addr::UNSPECIFIED);
                let client = incoming(
                    TcpListener::bind((any, CLIENT_PORT)).await?,
                    Arc::clone(&closing),
                );
                let admin = incoming(TcpListener::bind((any, ADMIN_PORT)).await?, closing);
                let env = world.env(host, incarnation);
                let _running = serve_with(env, Connections { client, admin }, world.config())
                    .await
                    .map_err(|e| e.to_string())?;
                std::future::pending::<()>().await;
                Ok(())
            }
        });
    }

    /// Restarts the server host `name`: its connections close in the order they were accepted,
    /// whatever order the runtime would stop its tasks in.
    pub fn bounce(&mut self, name: &'static str) {
        if let Some(closing) = self.closings.get(name) {
            closing.begin();
        }
        self.sim.bounce(name);
    }

    /// Adds a client host that runs `script` against `server`.
    pub fn client<F, Fut>(&mut self, name: &'static str, server: &'static str, script: F)
    where
        F: FnOnce(Client) -> Fut + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let index = self.clients;
        self.clients += 1;
        let world = self.world.clone();
        self.sim.client(name, async move {
            script(Client::new(&world, index, server)).await;
            Ok(())
        });
    }
}
