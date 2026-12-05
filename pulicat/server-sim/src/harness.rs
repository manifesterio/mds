//! A simulated deployment: servers and clients as `turmoil` hosts, the shared stores, a seeded
//! wall clock and replica ids, a history of what the clients did and a hash of a whole run.
use crate::counters::Counters;
use crate::history::{AbortInfo, AbortKind, Cond, Event, Outcome, Write};
use crate::net::{Closing, channel, incoming};
use crate::stores::{Link, LinkControl, LinkNames, SimSnapshotStore, SimStore, StoreBugs};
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
use std::collections::{BTreeMap, BTreeSet};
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
/// How long a client waits for one attempt before it tries again, and how long it pauses between
/// attempts.
const ATTEMPT_TIMEOUT: Duration = Duration::from_millis(700);
const RETRY_PAUSE: Duration = Duration::from_millis(50);
/// How many attempts a client makes before it gives up on a call, and how many a call that must
/// be answered makes.
const ATTEMPTS: u32 = 3;
const PATIENT_ATTEMPTS: u32 = 400;

const META_LINK: LinkNames = [
    "meta.delay",
    "meta.error",
    "meta.indeterminate",
    "meta.lost_answer",
    "meta.stall",
    "meta.partitioned",
];
const LOGLET_LINK: LinkNames = [
    "loglets.delay",
    "loglets.error",
    "loglets.indeterminate",
    "loglets.lost_answer",
    "loglets.stall",
    "loglets.partitioned",
];

/// Deliberate defects, in the stores and in the clients, for checking that the checkers see them.
#[derive(Clone, Copy, Debug, Default)]
pub struct Bugs {
    /// A loglet slot write is acknowledged and dropped.
    pub drop_acked_ppm: u32,
    /// A put-if-absent on a written slot overwrites it.
    pub overwrite_ppm: u32,
    /// A read of a loglet slot, or a listing, does not see the newest slot.
    pub hide_slot_ppm: u32,
    /// A client that retries a submit sends it under a new transaction id.
    pub retry_new_txn_id: bool,
}

/// One server's connections to the stores, and the switches that break them.
#[derive(Clone, Debug)]
pub struct ServerLinks {
    pub control: LinkControl,
    meta: Link,
    loglets: Link,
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
    pub counters: Counters,
    pub bugs: Bugs,
    links: Arc<Mutex<BTreeMap<u64, ServerLinks>>>,
    history: Arc<Mutex<Vec<Event>>>,
}

impl World {
    pub fn new(seed: u64) -> Self {
        Self::with_bugs(seed, Bugs::default())
    }

    /// A world whose stores and clients carry the defects in `bugs`.
    pub fn with_bugs(seed: u64, bugs: Bugs) -> Self {
        let counters = Counters::default();
        let loglet_bugs = StoreBugs {
            drop_acked_ppm: bugs.drop_acked_ppm,
            hide_slot_ppm: bugs.hide_slot_ppm,
            overwrite_ppm: bugs.overwrite_ppm,
        };
        Self {
            seed,
            meta: SimStore::new(sub_seed(seed ^ 1)),
            loglets: SimStore::with_bugs(sub_seed(seed ^ 2), loglet_bugs, counters.clone()),
            snapshots: SimSnapshotStore::new(sub_seed(seed ^ 3)),
            skew: Arc::new(AtomicU64::new(0)),
            counters,
            bugs,
            links: Arc::default(),
            history: Arc::default(),
        }
    }

    /// The connections server `host` holds to the stores. Every incarnation of the host gets the
    /// same ones, so their random streams carry on where the last incarnation left them.
    pub fn links(&self, host: u64) -> ServerLinks {
        let mut links = self
            .links
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        links
            .entry(host)
            .or_insert_with(|| {
                let control = LinkControl::default();
                let seed =
                    |which: u64| sub_seed(sub_seed(self.seed ^ 0x6c69_6e6b) ^ (host << 8) ^ which);
                ServerLinks {
                    meta: Link::new(
                        control.clone(),
                        seed(1),
                        self.counters.clone(),
                        META_LINK,
                        40,
                    ),
                    loglets: Link::new(
                        control.clone(),
                        seed(2),
                        self.counters.clone(),
                        LOGLET_LINK,
                        1,
                    ),
                    control,
                }
            })
            .clone()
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
        let links = self.links(host);
        let loglets = self.loglets.via(links.loglets);
        let injected = Injected {
            meta: Arc::new(self.meta.via(links.meta)) as Arc<dyn DynStore>,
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

    pub(crate) fn push_event(&self, event: Event) {
        self.lock_history().push(event);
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
        for (name, count) in self.counters.all() {
            hash.add(name.as_bytes());
            hash.add(&count.to_le_bytes());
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

/// A client: one host's calls to the servers, each recorded in the world's history.
#[derive(Debug)]
pub struct Client {
    index: usize,
    servers: Vec<&'static str>,
    /// The server the next attempt goes to, unless the client moves on.
    current: usize,
    kv: Vec<KvClient<Channel>>,
    admin: Vec<AdminClient<Channel>>,
    world: World,
    rng: Rng,
    /// The latest version of each key this client saw, and the value written under it.
    seen: BTreeMap<String, (u64, u32, Vec<u8>)>,
    /// The highest log position this client was told about.
    high: u64,
}

/// Simulated milliseconds since the simulation started.
pub fn now_ms() -> u64 {
    let elapsed = turmoil::sim_elapsed().unwrap_or_default();
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

/// Whether a client tries the call again: the server is unavailable, or the connection broke
/// (tonic reports a connection that closed under a call as `UNKNOWN` or `CANCELLED`). Sending a
/// request again is safe: a submit keeps its transaction id.
fn broken(code: Code) -> bool {
    matches!(code, Code::Unavailable | Code::Unknown | Code::Cancelled)
}

/// What a call came to: the answer, if one came, and the server that gave it.
struct Answered<T> {
    result: Option<Result<T, Status>>,
    server: &'static str,
}

fn version_of(v: Option<pb::Version>) -> Option<(u64, u32)> {
    v.map(|v| (v.pos, v.idx))
}

fn abort_info(aborted: pb::Aborted) -> AbortInfo {
    use pb::abort_reason::Reason;
    let kind = match aborted.reason.and_then(|r| r.reason) {
        Some(Reason::KeyMissing(_)) => AbortKind::KeyMissing,
        Some(Reason::VersionMismatch(m)) => AbortKind::VersionMismatch(version_of(m.actual)),
        Some(Reason::KeyExists(_)) | None => AbortKind::KeyExists,
    };
    AbortInfo {
        failed_op: aborted.failed_op,
        kind,
    }
}

impl Client {
    /// A client of `server` that is number `index` in its run.
    pub fn new(world: &World, index: usize, server: &'static str) -> Self {
        Self::of(world, index, vec![server])
    }

    /// A client that sends each attempt to one of `servers`.
    pub fn of(world: &World, index: usize, servers: Vec<&'static str>) -> Self {
        Self {
            index,
            kv: servers
                .iter()
                .map(|s| KvClient::new(channel(s, CLIENT_PORT)))
                .collect(),
            admin: servers
                .iter()
                .map(|s| AdminClient::new(channel(s, ADMIN_PORT)))
                .collect(),
            servers,
            current: 0,
            world: world.clone(),
            rng: Rng::new(sub_seed(sub_seed(world.seed ^ 0xc11e) ^ index as u64)),
            seen: BTreeMap::new(),
            high: 0,
        }
    }

    pub fn index(&self) -> usize {
        self.index
    }

    pub fn server(&self) -> &'static str {
        self.servers.get(self.current).copied().unwrap_or_default()
    }

    /// A number below `n` from the client's own random stream.
    pub fn below(&mut self, n: u64) -> u64 {
        self.rng.below(n)
    }

    /// The highest log position this client knows holds an entry.
    pub fn high(&self) -> u64 {
        self.high
    }

    /// A condition on the version of `key` this client last saw, if it saw one.
    pub fn version_of(&self, key: &str) -> Option<Cond> {
        self.seen.get(key).map(|(pos, idx, value)| Cond::Version {
            pos: *pos,
            idx: *idx,
            written: value.clone(),
        })
    }

    /// Sends the next attempt to a server: usually the last one, sometimes another.
    fn pick(&mut self) -> usize {
        let count = self.servers.len() as u64;
        if count > 1 && self.rng.chance(500_000) {
            self.current = usize::try_from(self.rng.below(count)).unwrap_or(0);
        }
        self.current
    }

    /// Opens new connections to `server`: the old ones may be stuck behind a partition.
    fn reconnect(&mut self, server: usize) {
        if let Some(name) = self.servers.get(server) {
            if let Some(kv) = self.kv.get_mut(server) {
                *kv = KvClient::new(channel(name, CLIENT_PORT));
            }
            if let Some(admin) = self.admin.get_mut(server) {
                *admin = AdminClient::new(channel(name, ADMIN_PORT));
            }
        }
    }

    /// Calls `send` until a server answers with something other than a broken connection or an
    /// unavailable server, or the attempts run out. An attempt that gets no answer in time is
    /// dropped and the next one starts on a new connection.
    async fn attempts<T, Fut>(
        &mut self,
        patient: bool,
        mut send: impl FnMut(KvClient<Channel>, u32) -> Fut,
    ) -> Answered<T>
    where
        Fut: Future<Output = Result<T, Status>>,
    {
        let limit = if patient { PATIENT_ATTEMPTS } else { ATTEMPTS };
        for attempt in 0..limit {
            if attempt > 0 {
                self.world.counters.bump("client.retries");
                tokio::time::sleep(RETRY_PAUSE).await;
            }
            let at = self.pick();
            let Some(kv) = self.kv.get(at).cloned() else {
                break;
            };
            let server = self.servers.get(at).copied().unwrap_or_default();
            match tokio::time::timeout(ATTEMPT_TIMEOUT, send(kv, attempt)).await {
                Err(_) => {
                    self.world.counters.bump("client.timeouts");
                    self.reconnect(at);
                }
                Ok(Err(status)) if broken(status.code()) => {}
                Ok(done) => {
                    return Answered {
                        result: Some(done),
                        server,
                    };
                }
            }
        }
        Answered {
            result: None,
            server: self.server(),
        }
    }

    fn record(&self, event: Event) -> Outcome {
        let outcome = event.outcome.clone();
        self.world.push_event(event);
        outcome
    }

    fn event(&self, op: &'static str, key: &str, start_ms: u64, outcome: Outcome) -> Event {
        Event {
            client: self.index,
            op,
            keys: if key.is_empty() {
                Vec::new()
            } else {
                vec![key.to_owned()]
            },
            start_ms,
            end_ms: now_ms(),
            outcome,
            write: None,
            floor: None,
            txn_ids: Vec::new(),
            server: "",
        }
    }

    fn fresh_txn_id(rng: &mut Rng) -> [u8; 16] {
        let mut id = [0; 16];
        id[..8].copy_from_slice(&rng.next_u64().to_le_bytes());
        id[8..].copy_from_slice(&rng.next_u64().to_le_bytes());
        id
    }

    /// Writes `value` under `key`, retrying with one transaction id while the server does not
    /// answer. If it never does, the outcome is `Unknown`: the put may or may not have happened.
    pub async fn put(&mut self, key: &str, value: &[u8], cond: Cond) -> Outcome {
        let start = now_ms();
        let kind = match &cond {
            Cond::None => None,
            Cond::NotExists => Some(pb::condition::Kind::NotExists(pb::NotExists {})),
            Cond::Exists => Some(pb::condition::Kind::Exists(pb::Exists {})),
            Cond::Version { pos, idx, .. } => Some(pb::condition::Kind::VersionEq(pb::Version {
                pos: *pos,
                idx: *idx,
            })),
        };
        let put = pb::Put {
            key: key.as_bytes().to_vec(),
            value: value.to_vec(),
            cond: kind.map(|kind| pb::Condition { kind: Some(kind) }),
        };
        let new_id_on_retry = self.world.bugs.retry_new_txn_id;
        let mut ids_rng = Rng::new(self.rng.next_u64());
        let mut txn_ids = vec![Self::fresh_txn_id(&mut ids_rng)];
        let answered = self
            .attempts(false, |mut kv, attempt| {
                if attempt > 0 && new_id_on_retry {
                    txn_ids.push(Self::fresh_txn_id(&mut ids_rng));
                }
                let request = pb::SubmitRequest {
                    txn_id: txn_ids.last().copied().unwrap_or_default().to_vec(),
                    ops: vec![pb::Op {
                        op: Some(pb::op::Op::Put(put.clone())),
                    }],
                };
                async move { kv.submit(request).await }
            })
            .await;
        let outcome = match answered.result.map(|r| r.map(|r| r.into_inner().outcome)) {
            Some(Ok(Some(pb::submit_response::Outcome::Committed(c)))) => {
                let (pos, idx) = version_of(c.version).unwrap_or_default();
                self.high = self.high.max(pos);
                self.seen.insert(key.to_owned(), (pos, idx, value.to_vec()));
                Outcome::Committed { pos, idx }
            }
            Some(Ok(Some(pb::submit_response::Outcome::Aborted(a)))) => {
                Outcome::Aborted(abort_info(a))
            }
            Some(Ok(None)) => Outcome::Failed("empty".to_owned()),
            Some(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            None => {
                self.world.counters.bump("client.unknown_outcomes");
                Outcome::Unknown
            }
        };
        let mut event = self.event("put", key, start, outcome);
        event.write = Some(Write {
            value: value.to_vec(),
            cond,
        });
        event.txn_ids = txn_ids;
        event.server = answered.server;
        self.record(event)
    }

    async fn read(
        &mut self,
        op: &'static str,
        key: &str,
        level: pb::read_consistency::Level,
        patient: bool,
    ) -> Outcome {
        let start = now_ms();
        let request = pb::GetRequest {
            key: key.as_bytes().to_vec(),
            consistency: Some(pb::ReadConsistency { level: Some(level) }),
        };
        let answered = self
            .attempts(patient, |mut kv, _| {
                let request = request.clone();
                async move { kv.get(request).await }
            })
            .await;
        let outcome = match answered.result {
            Some(Ok(response)) => {
                let response = response.into_inner();
                self.high = self.high.max(response.at.saturating_sub(1));
                let found = response.state.and_then(|s| s.found);
                let version = found.as_ref().and_then(|f| version_of(f.version));
                if let (Some((pos, idx)), Some(found)) = (version, &found) {
                    self.seen
                        .insert(key.to_owned(), (pos, idx, found.value.clone()));
                } else {
                    self.seen.remove(key);
                }
                Outcome::Value {
                    at: response.at,
                    version,
                    value: found.map(|f| f.value),
                }
            }
            Some(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            None => Outcome::Failed("gave up".to_owned()),
        };
        let mut event = self.event(op, key, start, outcome);
        if let pb::read_consistency::Level::AtLeast(floor) = level {
            event.floor = Some(floor);
        }
        event.server = answered.server;
        self.record(event)
    }

    /// A read that sees every write committed before it started.
    pub async fn get_linearizable(&mut self, key: &str) -> Outcome {
        let level = pb::read_consistency::Level::Linearizable(pb::Linearizable {});
        self.read("get_linearizable", key, level, false).await
    }

    /// Like [`Client::get_linearizable`], but keeps trying until a server answers.
    pub async fn get_linearizable_patiently(&mut self, key: &str) -> Outcome {
        let level = pb::read_consistency::Level::Linearizable(pb::Linearizable {});
        self.read("get_linearizable", key, level, true).await
    }

    /// A read that reflects at least log position `pos`.
    pub async fn get_at_least(&mut self, key: &str, pos: u64) -> Outcome {
        let level = pb::read_consistency::Level::AtLeast(pos);
        self.read("get_at_least", key, level, false).await
    }

    /// Asks the server for a snapshot.
    pub async fn snapshot(&mut self) -> Outcome {
        let start = now_ms();
        let mut result = None;
        for attempt in 0..PATIENT_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(RETRY_PAUSE).await;
            }
            let at = self.pick();
            let Some(mut admin) = self.admin.get(at).cloned() else {
                break;
            };
            let call = admin.snapshot(pb::SnapshotRequest {});
            match tokio::time::timeout(ATTEMPT_TIMEOUT, call).await {
                Err(_) => self.reconnect(at),
                Ok(Err(status)) if broken(status.code()) => {}
                Ok(done) => {
                    result = Some(done);
                    break;
                }
            }
        }
        let outcome = match result {
            Some(Ok(_)) => Outcome::Done,
            Some(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            None => Outcome::Failed("gave up".to_owned()),
        };
        let event = self.event("snapshot", "", start, outcome);
        self.record(event)
    }
}

/// What a scenario does to the deployment at one moment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Drops every message between client host `.0` and server `.1` until repaired.
    Partition(usize, usize),
    Repair(usize, usize),
    /// Holds messages between client host `.0` and server `.1` until released.
    Hold(usize, usize),
    Release(usize, usize),
    /// Stops server `.0` and leaves it down.
    Crash(usize),
    /// Starts a server that was crashed.
    Restart(usize),
    /// Stops server `.0` and starts it again at once.
    Bounce(usize),
    /// Moves every server's wall clock forward.
    Skew(u64),
    /// Sets what goes wrong on server `.0`'s links to the stores.
    Faults(usize, crate::stores::LinkFaults),
    /// Cuts server `.0` off from the stores, or reconnects it.
    CutOff(usize, bool),
    /// Ends every fault: repairs and releases the network, restarts what is down, quiets the
    /// links. Clients waiting for the heal go on.
    Heal,
}

/// An action and the simulated time it happens at, in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timed {
    pub at_ms: u64,
    pub action: Action,
}

/// A simulation under construction: the `turmoil` simulation and the world its hosts share.
pub struct Harness<'a> {
    pub sim: turmoil::Sim<'a>,
    pub world: World,
    servers: Vec<&'static str>,
    clients: Vec<&'static str>,
    closings: BTreeMap<&'static str, Arc<Closing>>,
    down: BTreeSet<usize>,
    /// Set when the faults end.
    pub healed: Signal,
    healed_at: Option<u64>,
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
        Self::build(seed, Bugs::default(), None)
    }

    /// A harness whose messages take between `min_ms` and `max_ms` to arrive and whose stores and
    /// clients carry the defects in `bugs`.
    pub fn configured(seed: u64, bugs: Bugs, min_ms: u64, max_ms: u64) -> Self {
        Self::build(seed, bugs, Some((min_ms, max_ms)))
    }

    fn build(seed: u64, bugs: Bugs, latency: Option<(u64, u64)>) -> Self {
        let mut builder = turmoil::Builder::new();
        builder
            .rng_seed(seed)
            .epoch(std::time::UNIX_EPOCH + Duration::from_millis(EPOCH_MS))
            .simulation_duration(SIM_DURATION);
        if let Some((min, max)) = latency {
            builder
                .min_message_latency(Duration::from_millis(min))
                .max_message_latency(Duration::from_millis(max));
        }
        Self {
            sim: builder.build(),
            world: World::with_bugs(seed, bugs),
            servers: Vec::new(),
            clients: Vec::new(),
            closings: BTreeMap::new(),
            down: BTreeSet::new(),
            healed: Signal::new(),
            healed_at: None,
        }
    }

    /// When the faults ended, in simulated milliseconds, if they have.
    pub fn healed_at(&self) -> Option<u64> {
        self.healed_at
    }

    /// Adds a host that runs a server and starts it again, with new replica ids, when the host
    /// is bounced.
    pub fn server(&mut self, name: &'static str) {
        let host = self.servers.len() as u64;
        self.servers.push(name);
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
                let client = Arc::new(TcpListener::bind((any, CLIENT_PORT)).await?);
                let admin = Arc::new(TcpListener::bind((any, ADMIN_PORT)).await?);
                // A server that cannot start (the store is unreachable) exits; whatever runs it
                // starts it again.
                loop {
                    let connections = Connections {
                        client: incoming(Arc::clone(&client), Arc::clone(&closing)),
                        admin: incoming(Arc::clone(&admin), Arc::clone(&closing)),
                    };
                    let env = world.env(host, incarnation);
                    if let Ok(running) = serve_with(env, connections, world.config()).await {
                        std::future::pending::<()>().await;
                        drop(running);
                    } else {
                        world.counters.bump("server.start_failures");
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                }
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

    /// Stops the server host `name` and leaves it down. Its accepted connections are kept, not
    /// closed, until the host starts again, which closes them in the order they were accepted.
    pub fn crash(&mut self, name: &'static str) {
        if let Some(closing) = self.closings.get(name) {
            closing.begin();
        }
        self.sim.crash(name);
    }

    /// Adds a client host that runs `script` against `server`.
    pub fn client<F, Fut>(&mut self, name: &'static str, server: &'static str, script: F)
    where
        F: FnOnce(Client) -> Fut + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        self.client_of(name, vec![server], script);
    }

    /// Adds a client host that runs `script`, sending its attempts to any of `servers`.
    pub fn client_of<F, Fut>(&mut self, name: &'static str, servers: Vec<&'static str>, script: F)
    where
        F: FnOnce(Client) -> Fut + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let index = self.clients.len();
        self.clients.push(name);
        let world = self.world.clone();
        self.sim.client(name, async move {
            script(Client::of(&world, index, servers)).await;
            Ok(())
        });
    }

    fn pair(&self, client: usize, server: usize) -> Option<(&'static str, &'static str)> {
        Some((*self.clients.get(client)?, *self.servers.get(server)?))
    }

    fn name(&self, server: usize) -> Option<&'static str> {
        self.servers.get(server).copied()
    }

    /// Does `action` now.
    pub fn apply(&mut self, action: Action) {
        let counters = self.world.counters.clone();
        match action {
            Action::Partition(c, s) => {
                if let Some((c, s)) = self.pair(c, s) {
                    counters.bump("net.partitions");
                    self.sim.partition(c, s);
                }
            }
            Action::Repair(c, s) => {
                if let Some((c, s)) = self.pair(c, s) {
                    self.sim.repair(c, s);
                }
            }
            Action::Hold(c, s) => {
                if let Some((c, s)) = self.pair(c, s) {
                    counters.bump("net.holds");
                    self.sim.hold(c, s);
                }
            }
            Action::Release(c, s) => {
                if let Some((c, s)) = self.pair(c, s) {
                    self.sim.release(c, s);
                }
            }
            Action::Crash(s) => {
                if let Some(name) = self.name(s)
                    && self.down.insert(s)
                {
                    counters.bump("crashes");
                    self.crash(name);
                }
            }
            Action::Restart(s) => {
                if let Some(name) = self.name(s)
                    && self.down.remove(&s)
                {
                    counters.bump("restarts");
                    self.bounce(name);
                }
            }
            Action::Bounce(s) => {
                if let Some(name) = self.name(s)
                    && !self.down.contains(&s)
                {
                    counters.bump("bounces");
                    self.bounce(name);
                }
            }
            Action::Skew(ms) => {
                counters.bump("clock.skew_bumps");
                self.world.skew.fetch_add(ms, Ordering::SeqCst);
            }
            Action::Faults(s, faults) => self.world.links(s as u64).control.set_faults(faults),
            Action::CutOff(s, on) => self.world.links(s as u64).control.set_partitioned(on),
            Action::Heal => self.heal(),
        }
    }

    fn heal(&mut self) {
        for c in 0..self.clients.len() {
            for s in 0..self.servers.len() {
                if let Some((c, s)) = self.pair(c, s) {
                    self.sim.repair(c, s);
                    self.sim.release(c, s);
                }
            }
        }
        let down: Vec<usize> = self.down.iter().copied().collect();
        for s in down {
            self.apply(Action::Restart(s));
        }
        for s in 0..self.servers.len() {
            let control = self.world.links(s as u64).control;
            control.set_faults(crate::stores::LinkFaults::default());
            control.set_partitioned(false);
        }
        self.healed_at = Some(now_ms_of(&self.sim));
        self.healed.set();
    }

    /// Runs the simulation to its end, doing each action of `plan` at its time.
    pub fn run_plan(&mut self, mut plan: Vec<Timed>) -> turmoil::Result {
        plan.sort_by_key(|t| t.at_ms);
        let mut plan = plan.into_iter().peekable();
        loop {
            let now = now_ms_of(&self.sim);
            while let Some(timed) = plan.next_if(|t| t.at_ms <= now) {
                self.apply(timed.action);
            }
            if self.sim.step()? {
                return Ok(());
            }
        }
    }
}

fn now_ms_of(sim: &turmoil::Sim<'_>) -> u64 {
    u64::try_from(sim.elapsed().as_millis()).unwrap_or(u64::MAX)
}
