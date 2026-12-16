//! A simulated deployment: servers and clients as `turmoil` hosts, the shared stores, a seeded
//! wall clock and replica ids, a history of what the clients did and a hash of a whole run.
use crate::counters::Counters;
use crate::history::{
    AbortInfo, AbortKind, Cond, Event, Outcome, PageItem, ScanAsk, ScanFrom, Sent, Write,
};
use crate::hooks::{Hooks, Probe};
use crate::invariants::ChainHistory;
use crate::net::{Closing, channel, incoming};
use crate::stores::{
    Link, LinkControl, LinkNames, Referee, SimSnapshotStore, SimStore, SnapshotBugs, StoreBugs,
};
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
use std::collections::{BTreeMap, BTreeSet, VecDeque};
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
/// How long the garbage of a run waits before trim may delete it: between 30 and 120 seconds,
/// drawn from the seed.
pub fn trim_grace(seed: u64) -> Duration {
    Duration::from_secs(30 + sub_seed(seed ^ 0x9ace) % 91)
}

/// What the simulated wall clock reads when the simulation starts, in Unix milliseconds.
pub const EPOCH_MS: u64 = 1_700_000_000_000;
/// How long a simulation may run, in simulated time.
const SIM_DURATION: Duration = Duration::from_secs(3600);
/// How much simulated time one step of the simulation covers.
const TICK_MS: u64 = 2;
/// How long a client waits for one attempt before it tries again, and how long it pauses between
/// attempts.
const ATTEMPT_TIMEOUT: Duration = Duration::from_millis(700);
const RETRY_PAUSE: Duration = Duration::from_millis(50);
/// How many attempts a client makes before it gives up on a call, and how many a call that must
/// be answered makes.
/// How long an admin call may take before the client gives up on it.
const ADMIN_TIMEOUT: Duration = Duration::from_secs(30);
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
#[allow(clippy::struct_excessive_bools)]
pub struct Bugs {
    /// A loglet slot write is acknowledged and dropped.
    pub drop_acked_ppm: u32,
    /// A put-if-absent on a written slot overwrites it.
    pub overwrite_ppm: u32,
    /// A read of a loglet slot, or a listing, does not see the newest slot.
    pub hide_slot_ppm: u32,
    /// A client that retries a submit sends it under a new transaction id.
    pub retry_new_txn_id: bool,
    /// The snapshot store acknowledges a part and keeps nothing.
    pub snapshot_drops_parts_ppm: u32,
    /// A read of a snapshot object returns a flipped byte.
    pub snapshot_corrupt_read_ppm: u32,
    /// A delete of a snapshot object removes the newest object instead.
    pub snapshot_delete_newest_ppm: u32,
    /// A delete of a run of loglet slots also deletes the whole next loglet.
    pub loglet_delete_overrun_ppm: u32,
    /// One server's wall clock jumps far ahead while the others keep true time.
    pub lone_clock_jump: bool,
    /// In one seed in 32, a client records each committed append's first counter one too high.
    pub append_counter_off_by_one: bool,
    /// In one seed in 32, a client leaves the first item out of each scan page it records.
    pub scan_drops_item: bool,
    /// In one seed in 32, a client records the first `also` counter of each committed append one
    /// too high.
    pub also_counter_off_by_one: bool,
}

/// The seeds, out of every 32, in which each client defect is on.
const APPEND_BUG_SEED: u64 = 3;
const SCAN_BUG_SEED: u64 = 5;
const ALSO_BUG_SEED: u64 = 7;

impl Bugs {
    /// Whether the counter defect is on in `seed`.
    pub fn counter_off(&self, seed: u64) -> bool {
        self.append_counter_off_by_one && seed % 32 == APPEND_BUG_SEED
    }

    /// Whether the scan defect is on in `seed`.
    pub fn scan_drop(&self, seed: u64) -> bool {
        self.scan_drops_item && seed % 32 == SCAN_BUG_SEED
    }

    /// Whether the `also` counter defect is on in `seed`.
    pub fn also_off(&self, seed: u64) -> bool {
        self.also_counter_off_by_one && seed % 32 == ALSO_BUG_SEED
    }

    /// Whether a client defect is on in `seed`.
    pub fn client_defect(&self, seed: u64) -> bool {
        self.counter_off(seed) || self.scan_drop(seed) || self.also_off(seed)
    }
}

/// An admin call waiting for the admin client: the server, the call, and how many times an
/// operator tries it before giving up on it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Queued {
    server: usize,
    call: AdminCall,
    tries: u32,
}

/// How often an operator repeats an admin call that failed, and how long they wait first.
const OPERATOR_TRIES: u32 = 4;
const OPERATOR_PAUSE: Duration = Duration::from_secs(2);

/// What an admin call asks of a server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdminCall {
    /// Extend the log to a new loglet in table number `table`; `stale` names the loglet before
    /// the tail as the one to extend.
    Extend {
        table: u8,
        stale: bool,
    },
    Snapshot,
    Trim,
}

/// One server's connections to the stores, and the switches that break them.
#[derive(Clone, Debug)]
pub struct ServerLinks {
    pub control: LinkControl,
    meta: Link,
    loglets: Link,
    snapshots: Link,
}

/// A flag one part of a scenario sets for another to wait on.
#[derive(Clone, Debug, Default)]
pub struct Signal(Arc<SignalState>);

#[derive(Debug, Default)]
struct SignalState {
    set: AtomicBool,
    changed: tokio::sync::Notify,
}

impl Signal {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(&self) {
        self.0.set.store(true, Ordering::SeqCst);
        self.0.changed.notify_waiters();
    }

    pub fn is_set(&self) -> bool {
        self.0.set.load(Ordering::SeqCst)
    }

    /// Waits, in simulated time, until the flag is set.
    pub async fn wait(&self) {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.is_set() {
                return;
            }
            changed.await;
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
    /// Milliseconds added to one server's wall clock alone.
    lone_skew: Arc<Mutex<BTreeMap<u64, u64>>>,
    pub counters: Counters,
    pub bugs: Bugs,
    pub hooks: Arc<Hooks>,
    referee: Referee,
    /// Whether each server host has started serving since it last started.
    serving: Arc<Mutex<BTreeMap<u64, Arc<AtomicBool>>>>,
    admin_queue: Arc<Mutex<VecDeque<Queued>>>,
    admin_wake: Arc<tokio::sync::Notify>,
    links: Arc<Mutex<BTreeMap<u64, ServerLinks>>>,
    history: Arc<Mutex<Vec<Event>>>,
    /// How each server host last started.
    starts: Arc<Mutex<BTreeMap<u64, Start>>>,
    /// The host number of each server name.
    hosts: Arc<Mutex<BTreeMap<&'static str, u64>>>,
}

/// How a server host last started: how many times it started before, and whether the chain
/// already named a snapshot for it to load.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Start {
    pub incarnation: u64,
    pub snapshot: bool,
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
            delete_overrun_ppm: bugs.loglet_delete_overrun_ppm,
        };
        let snapshot_bugs = SnapshotBugs {
            drop_part_ppm: bugs.snapshot_drops_parts_ppm,
            corrupt_read_ppm: bugs.snapshot_corrupt_read_ppm,
            delete_newest_ppm: bugs.snapshot_delete_newest_ppm,
        };
        let skew = Arc::new(AtomicU64::new(0));
        let meta = SimStore::new(sub_seed(seed ^ 1));
        let true_skew = Arc::clone(&skew);
        let grace_ms = u64::try_from(trim_grace(seed).as_millis()).unwrap_or(u64::MAX);
        let referee = Referee::new(meta.clone(), grace_ms, move || {
            elapsed_ms()
                .saturating_add(EPOCH_MS)
                .saturating_add(true_skew.load(Ordering::SeqCst))
        });
        let snapshots = SimSnapshotStore::with_bugs(
            sub_seed(seed ^ 3),
            snapshot_bugs,
            counters.clone(),
            Some(referee.clone()),
        );
        Self {
            seed,
            meta,
            loglets: SimStore::with_bugs(sub_seed(seed ^ 2), loglet_bugs, counters.clone())
                .watched(referee.clone()),
            snapshots,
            skew,
            lone_skew: Arc::default(),
            hooks: Arc::new(Hooks::new(counters.clone())),
            counters,
            bugs,
            referee,
            serving: Arc::default(),
            admin_queue: Arc::default(),
            admin_wake: Arc::default(),
            links: Arc::default(),
            history: Arc::default(),
            starts: Arc::default(),
            hosts: Arc::default(),
        }
    }

    /// Says that the server called `name` runs on host `host`.
    pub(crate) fn name_host(&self, name: &'static str, host: u64) {
        self.hosts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(name, host);
    }

    /// How the server called `name` last started, if it did.
    pub fn start_of(&self, name: &str) -> Option<Start> {
        let host = *self
            .hosts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)?;
        self.starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&host)
            .copied()
    }

    /// What the invariants that watch the stores found.
    pub fn violations(&self) -> Vec<crate::history::Violation> {
        self.referee.violations()
    }

    /// Every chain record the meta store held.
    ///
    /// # Errors
    /// If a record does not decode.
    pub fn chain_history(&self) -> Result<ChainHistory, pulicat_core::DecodeError> {
        ChainHistory::from_values(&self.meta.journal(&pulicat_core::chain_key()))
    }

    /// Whether each server host is serving.
    pub fn serving(&self) -> BTreeMap<u64, bool> {
        let serving = self
            .serving
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        serving
            .iter()
            .map(|(host, up)| (*host, up.load(Ordering::SeqCst)))
            .collect()
    }

    /// The flag that says whether server `host` serves.
    pub fn serving_flag(&self, host: u64) -> Arc<AtomicBool> {
        let mut serving = self
            .serving
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(serving.entry(host).or_default())
    }

    pub(crate) fn admin_queue(&self) -> std::sync::MutexGuard<'_, VecDeque<Queued>> {
        self.admin_queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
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
                    snapshots: control.snapshot_link(seed(3), self.counters.clone(), 40),
                    control,
                }
            })
            .clone()
    }

    /// The simulated wall clock of server `host`: a fixed start, the simulated time elapsed, the
    /// skew every clock has and the skew of this clock alone.
    pub fn wall_clock(&self, host: u64) -> WallClock {
        let skew = Arc::clone(&self.skew);
        let lone = Arc::clone(&self.lone_skew);
        WallClock::from_fn(move || {
            let lone = lone
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&host)
                .copied()
                .unwrap_or(0);
            EPOCH_MS
                .saturating_add(elapsed_ms())
                .saturating_add(skew.load(Ordering::SeqCst))
                .saturating_add(lone)
        })
    }

    /// The environment of one run of a server: replica ids drawn from the seed, the host index
    /// and the number of times the host started before.
    pub fn env(&self, host: u64, incarnation: u64) -> Env {
        let snapshot = self
            .meta
            .peek(&pulicat_core::chain_key())
            .and_then(|s| pulicat_core::StoredChain::from_stored(&s).ok())
            .is_some_and(|c| c.chain().snapshot().is_some());
        self.starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                host,
                Start {
                    incarnation,
                    snapshot,
                },
            );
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
        let probe = Arc::new(Probe::new(
            usize::try_from(host).unwrap_or(0),
            Arc::clone(&self.hooks),
            self.serving_flag(host),
        ));
        let loglets = self.loglets.via(links.loglets).probed(Arc::clone(&probe));
        let injected = Injected {
            meta: Arc::new(self.meta.via(links.meta)) as Arc<dyn DynStore>,
            loglets: Arc::new(move |config| match config {
                LogletConfig::Dynamo { .. } => Some(Arc::new(loglets.clone()) as Arc<dyn DynStore>),
                _ => None,
            }),
            snapshots: Some(
                Arc::new(self.snapshots.via(links.snapshots, probe)) as Arc<dyn DynSnapshotStore>
            ),
        };
        Env {
            wall: self.wall_clock(host),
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
        config.trim_grace = trim_grace(self.seed);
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
    /// Sends every attempt to this server while set.
    pinned: Option<usize>,
}

/// What a `put_if` of an append requires of its key.
#[derive(Clone, Copy, Debug)]
pub enum Guard {
    NotExists,
    Exists,
    /// The key has the version `(pos, idx)`.
    Version(u64, u32),
}

impl Guard {
    fn condition(self) -> pb::Condition {
        let kind = match self {
            Guard::NotExists => pb::condition::Kind::NotExists(pb::NotExists {}),
            Guard::Exists => pb::condition::Kind::Exists(pb::Exists {}),
            Guard::Version(pos, idx) => pb::condition::Kind::VersionEq(pb::Version { pos, idx }),
        };
        pb::Condition { kind: Some(kind) }
    }
}

/// One op of a submit that may hold appends.
#[derive(Clone, Copy, Debug)]
pub enum Step<'a> {
    /// Adds `n` to the counter `key` and stores `value` under it; each `also` counter gets its
    /// amount; each `put_if` key gets `value` if its guard holds.
    Append {
        key: &'a str,
        value: &'a [u8],
        n: u64,
        also: &'a [(&'a str, u64)],
        put_if: &'a [(&'a str, Guard)],
    },
    Put {
        key: &'a str,
        value: &'a [u8],
    },
    Delete {
        key: &'a str,
    },
    /// Aborts the submit unless the key exists, or, with `exists` false, unless it is absent.
    Check {
        key: &'a str,
        exists: bool,
    },
}

impl Step<'_> {
    fn op(&self) -> pb::Op {
        let bytes = |key: &str| key.as_bytes().to_vec();
        let op = match *self {
            Step::Append {
                key,
                value,
                n,
                also,
                put_if,
            } => pb::op::Op::Append(pb::Append {
                key: bytes(key),
                value: value.to_vec(),
                n,
                also: also
                    .iter()
                    .map(|(key, n)| pb::AlsoCounter {
                        key: bytes(key),
                        n: *n,
                    })
                    .collect(),
                put_if: put_if
                    .iter()
                    .map(|(key, guard)| pb::PutIf {
                        key: bytes(key),
                        cond: Some(guard.condition()),
                        value: value.to_vec(),
                    })
                    .collect(),
            }),
            Step::Put { key, value } => pb::op::Op::Put(pb::Put {
                key: bytes(key),
                value: value.to_vec(),
                cond: None,
            }),
            Step::Delete { key } => pb::op::Op::Delete(pb::Delete {
                key: bytes(key),
                cond: None,
            }),
            Step::Check { key, exists } => {
                let kind = if exists {
                    pb::condition::Kind::Exists(pb::Exists {})
                } else {
                    pb::condition::Kind::NotExists(pb::NotExists {})
                };
                pb::op::Op::Check(pb::Check {
                    key: bytes(key),
                    cond: Some(pb::Condition { kind: Some(kind) }),
                })
            }
        };
        pb::Op { op: Some(op) }
    }

    fn sent(&self) -> Sent {
        match *self {
            Step::Append {
                key,
                n,
                also,
                put_if,
                ..
            } => Sent::Append {
                key: key.to_owned(),
                n,
                also: also.iter().map(|(k, n)| ((*k).to_owned(), *n)).collect(),
                put_if: put_if.iter().map(|(k, _)| (*k).to_owned()).collect(),
            },
            Step::Put { key, .. } => Sent::Put {
                key: key.to_owned(),
            },
            Step::Delete { key } => Sent::Delete {
                key: key.to_owned(),
            },
            Step::Check { key, .. } => Sent::Check {
                key: key.to_owned(),
            },
        }
    }
}

/// Where, in the counters of a commit of `steps`, the first `also` counter is.
fn first_also_index(steps: &[Step<'_>]) -> Option<usize> {
    let mut before = 0;
    for step in steps {
        if let Step::Append { also, .. } = step {
            if !also.is_empty() {
                return Some(before + 1);
            }
            before += 1 + also.len();
        }
    }
    None
}

/// Waits for `fut` at most [`ADMIN_TIMEOUT`].
async fn within<F: Future>(fut: F) -> Result<F::Output, tokio::time::error::Elapsed> {
    tokio::time::timeout(ADMIN_TIMEOUT, fut).await
}

/// Simulated milliseconds since the simulation started.
pub fn now_ms() -> u64 {
    let elapsed = turmoil::sim_elapsed().unwrap_or_default();
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

fn elapsed_ms() -> u64 {
    now_ms()
}

/// Whether a client tries the call again: the server is unavailable, the connection has too many
/// requests in progress, or the connection broke (tonic reports a connection that closed under a
/// call as `UNKNOWN` or `CANCELLED`). Sending a request again is safe: a submit keeps its
/// transaction id.
fn broken(code: Code) -> bool {
    matches!(
        code,
        Code::Unavailable | Code::ResourceExhausted | Code::Unknown | Code::Cancelled
    )
}

/// What a call came to: the answer, if one came, and the server that gave it.
struct Answered<T> {
    result: Option<Result<T, Status>>,
    server: &'static str,
    /// How many attempts were made.
    tries: u32,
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
        Some(Reason::NotACounter(_)) => AbortKind::NotACounter,
        Some(Reason::CounterOverflow(_)) => AbortKind::CounterOverflow,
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
            pinned: None,
        }
    }

    /// Sends every attempt to server number `server`, or lets the client choose again.
    pub fn pin(&mut self, server: Option<usize>) {
        self.pinned = server;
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
        if let Some(server) = self.pinned {
            self.current = server;
            return server;
        }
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
        let mut tries = 0;
        for attempt in 0..limit {
            tries = attempt + 1;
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
                        tries,
                    };
                }
            }
        }
        Answered {
            result: None,
            server: self.server(),
            tries,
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
            sent: Vec::new(),
            counters: Vec::new(),
            scan: None,
            attempts: 0,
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

    /// Submits `steps` as one transaction, retrying with one transaction id while the server
    /// does not answer. If it never does, the outcome is `Unknown`.
    pub async fn submit(&mut self, steps: &[Step<'_>]) -> Outcome {
        let start = now_ms();
        let ops: Vec<pb::Op> = steps.iter().map(Step::op).collect();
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
                    ops: ops.clone(),
                };
                async move { kv.submit(request).await }
            })
            .await;
        let mut counters = Vec::new();
        let outcome = match answered.result.map(|r| r.map(|r| r.into_inner().outcome)) {
            Some(Ok(Some(pb::submit_response::Outcome::Committed(c)))) => {
                let (pos, idx) = version_of(c.version).unwrap_or_default();
                self.high = self.high.max(pos);
                counters = c.counters;
                if self.world.bugs.counter_off(self.world.seed)
                    && let Some(first) = counters.first_mut()
                {
                    *first = first.wrapping_add(1);
                    self.world.counters.bump("bug.append_counter_off");
                }
                if self.world.bugs.also_off(self.world.seed)
                    && let Some(at) = first_also_index(steps)
                    && let Some(counter) = counters.get_mut(at)
                {
                    *counter = counter.wrapping_add(1);
                    self.world.counters.bump("bug.also_counter_off");
                }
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
        let mut event = self.event("txn", "", start, outcome);
        event.sent = steps.iter().map(Step::sent).collect();
        event.counters = counters;
        event.txn_ids = txn_ids;
        event.server = answered.server;
        event.attempts = answered.tries;
        self.record(event)
    }

    /// Reads one page of the keys under a prefix, as asked in `ask`, at the consistency `level`.
    /// With `patient`, keeps trying until a server answers.
    pub async fn scan(
        &mut self,
        ask: &ScanAsk,
        level: pb::read_consistency::Level,
        patient: bool,
    ) -> Outcome {
        let start = now_ms();
        let request = pb::ScanRequest {
            prefix: ask.prefix.clone(),
            start: ask.start.as_ref().map(|from| match from {
                ScanFrom::From(key) => pb::scan_request::Start::From(key.clone()),
                ScanFrom::After(key) => pb::scan_request::Start::After(key.clone()),
            }),
            limit: ask.limit,
            consistency: Some(pb::ReadConsistency { level: Some(level) }),
        };
        let answered = self
            .attempts(patient, |mut kv, _| {
                let request = request.clone();
                async move { kv.scan(request).await }
            })
            .await;
        let outcome = match answered.result {
            Some(Ok(response)) => {
                let response = response.into_inner();
                self.high = self.high.max(response.at.saturating_sub(1));
                let mut items: Vec<PageItem> = response
                    .items
                    .into_iter()
                    .map(|item| {
                        let version = version_of(item.version).unwrap_or_default();
                        (item.key, version, item.value)
                    })
                    .collect();
                if self.world.bugs.scan_drop(self.world.seed) && !items.is_empty() {
                    items.remove(0);
                    self.world.counters.bump("bug.scan_item_dropped");
                }
                if let Some(started) = self.world.start_of(answered.server) {
                    if started.incarnation > 0 {
                        self.world.counters.bump("scans.after_restart");
                    }
                    if started.incarnation > 0 && started.snapshot {
                        self.world.counters.bump("scans.after_snapshot_load");
                    }
                }
                Outcome::Page {
                    at: response.at,
                    items,
                    cursor: response.cursor,
                }
            }
            Some(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            None => Outcome::Failed("gave up".to_owned()),
        };
        let op = match level {
            pb::read_consistency::Level::Stale(_) => "scan_stale",
            pb::read_consistency::Level::Linearizable(_) => "scan_linearizable",
            pb::read_consistency::Level::AtLeast(_) => "scan_at_least",
        };
        let mut event = self.event(op, "", start, outcome);
        if let pb::read_consistency::Level::AtLeast(floor) = level {
            event.floor = Some(floor);
        }
        event.scan = Some(ask.clone());
        event.server = answered.server;
        event.attempts = answered.tries;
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

    /// Asks the server the client last used for a snapshot.
    pub async fn snapshot(&mut self) -> Outcome {
        let server = self.current;
        self.admin(server, AdminCall::Snapshot).await
    }

    /// Does the admin call `call` on server number `server`, once, and waits at most
    /// [`ADMIN_TIMEOUT`] for the answer.
    pub async fn admin(&mut self, server: usize, call: AdminCall) -> Outcome {
        let start = now_ms();
        let name = self.servers.get(server).copied().unwrap_or_default();
        let Some(mut admin) = self.admin.get(server).cloned() else {
            return Outcome::Failed("no such server".to_owned());
        };
        let (op, outcome) = match call {
            AdminCall::Snapshot => {
                let done = within(admin.snapshot(pb::SnapshotRequest {})).await;
                let names = ("snapshots.done", "snapshots.failed");
                (
                    "snapshot",
                    self.admin_outcome(server, names, done.map(|r| r.map(|_| ()))),
                )
            }
            AdminCall::Trim => {
                let done = within(admin.trim(pb::TrimRequest {})).await;
                if let Ok(Ok(response)) = &done {
                    for item in &response.get_ref().deleted {
                        let name = match item.item {
                            Some(pb::garbage_item::Item::Loglet(_)) => "trims.loglets_deleted",
                            _ => "trims.snapshots_deleted",
                        };
                        self.world.counters.bump(name);
                    }
                }
                let names = ("trims.done", "trims.failed");
                (
                    "trim",
                    self.admin_outcome(server, names, done.map(|r| r.map(|_| ()))),
                )
            }
            AdminCall::Extend { table, stale } => {
                let request = self.extend_request(table, stale);
                let done = within(admin.extend(request)).await;
                let names = ("extends.done", "extends.failed");
                (
                    "extend",
                    self.admin_outcome(server, names, done.map(|r| r.map(|_| ()))),
                )
            }
        };
        let mut event = self.event(op, "", start, outcome);
        event.server = name;
        self.record(event)
    }

    /// The loglet after the chain's tail (or, when `stale`, before it) is the one an extend
    /// asks to extend; the new loglet is in one of a few tables.
    fn extend_request(&self, table: u8, stale: bool) -> pb::ExtendRequest {
        let tail = self
            .world
            .meta
            .peek(&pulicat_core::chain_key())
            .and_then(|s| pulicat_core::StoredChain::from_stored(&s).ok())
            .map_or(1, |c| c.chain().tail().loglet().get());
        let after = if stale {
            tail.saturating_sub(1).max(1)
        } else {
            tail
        };
        let table = format!("loglet-{}", char::from(b'a' + table % 4));
        pb::ExtendRequest {
            after,
            new: Some(pb::LogletConfig {
                backend: Some(pb::loglet_config::Backend::Dynamo(pb::DynamoLoglet {
                    table,
                })),
            }),
        }
    }

    /// Counts how an admin call ended under `names` (done, failed) and says it in the history.
    fn admin_outcome<T>(
        &mut self,
        server: usize,
        names: (&'static str, &'static str),
        done: Result<Result<T, Status>, tokio::time::error::Elapsed>,
    ) -> Outcome {
        let outcome = match done {
            Ok(Ok(_)) => Outcome::Done,
            Ok(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            Err(_) => {
                self.reconnect(server);
                Outcome::Failed("timeout".to_owned())
            }
        };
        self.world.counters.bump(if outcome == Outcome::Done {
            names.0
        } else {
            names.1
        });
        outcome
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
    /// Cuts server `.0` off from the snapshot store alone, or reconnects it.
    CutOffSnapshots(usize, bool),
    /// Asks server `.0` to do an admin call, once.
    Admin(usize, AdminCall),
    /// Like `Admin`, but an operator who sees the call fail repeats it, on the next server each
    /// time, a few times.
    Operator(usize, AdminCall),
    /// Crashes server `.0` the next time it reaches `.1`, and restarts it a little later.
    Arm(usize, crate::hooks::CrashPoint),
    /// Moves the wall clock of server `.0` alone forward.
    SkewServer(usize, u64),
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
    /// Set when the plan has nothing left to do.
    pub plan_done: Signal,
    rng: Rng,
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
            .tick_duration(Duration::from_millis(TICK_MS))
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
            plan_done: Signal::new(),
            rng: Rng::new(sub_seed(seed ^ 0xc7a5)),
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
        self.world.name_host(name, host);
        let world = self.world.clone();
        let starts = Arc::new(AtomicU64::new(0));
        let closing = Arc::new(Closing::default());
        self.closings.insert(name, Arc::clone(&closing));
        let serving = world.serving_flag(host);
        self.sim.host(name, move || {
            let world = world.clone();
            let closing = Arc::clone(&closing);
            let serving = Arc::clone(&serving);
            let incarnation = starts.fetch_add(1, Ordering::SeqCst);
            async move {
                serving.store(false, Ordering::SeqCst);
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
                        serving.store(true, Ordering::SeqCst);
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

    /// Adds a client host that carries out the admin calls the plan asks for, each on its own
    /// task, and ends when the plan has nothing left to do and every call is over. Add it after
    /// the other clients.
    pub fn admin_client(&mut self, name: &'static str, servers: Vec<&'static str>) {
        let index = self.clients.len();
        self.clients.push(name);
        let world = self.world.clone();
        let done = self.plan_done.clone();
        self.sim.client(name, async move {
            let mut tasks = Vec::new();
            loop {
                let next = world.admin_queue().pop_front();
                match next {
                    Some(Queued {
                        server,
                        call,
                        tries,
                    }) => {
                        let (world, servers) = (world.clone(), servers.clone());
                        let me = index + tasks.len() + 1;
                        tasks.push(tokio::spawn(async move {
                            let mut client = Client::of(&world, me, servers.clone());
                            let mut server = server;
                            for attempt in 0..tries {
                                if attempt > 0 {
                                    world.counters.bump("admin.retries");
                                    tokio::time::sleep(OPERATOR_PAUSE).await;
                                    server = (server + 1) % servers.len();
                                }
                                // An answer that says no (a newer snapshot exists, the request
                                // is refused) is final; one that never came is tried again.
                                let again = match client.admin(server, call).await {
                                    Outcome::Failed(why) => {
                                        matches!(
                                            why.as_str(),
                                            "Unavailable" | "Unknown" | "Cancelled" | "timeout"
                                        )
                                    }
                                    _ => false,
                                };
                                if !again {
                                    break;
                                }
                            }
                        }));
                    }
                    None if done.is_set() => break,
                    None => {
                        // A call is queued with a wake-up; the plan being over is not.
                        let wake = world.admin_wake.notified();
                        let _ = tokio::time::timeout(Duration::from_millis(100), wake).await;
                    }
                }
            }
            for task in tasks {
                let _ = task.await;
            }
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
            Action::CutOffSnapshots(s, on) => {
                self.world.links(s as u64).control.set_snapshots_cut(on);
            }
            Action::Heal => self.heal(),
            Action::Admin(server, call) | Action::Operator(server, call) => {
                let tries = if matches!(action, Action::Operator(..)) {
                    OPERATOR_TRIES
                } else {
                    1
                };
                self.world.admin_queue().push_back(Queued {
                    server,
                    call,
                    tries,
                });
                self.world.admin_wake.notify_one();
            }
            Action::Arm(s, point) => self.world.hooks.arm(s, point),
            Action::SkewServer(s, ms) => {
                counters.bump("clock.lone_jumps");
                *self
                    .world
                    .lone_skew
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .entry(s as u64)
                    .or_default() += ms;
            }
        }
    }

    fn heal(&mut self) {
        self.world.hooks.disarm();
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
            control.set_snapshots_cut(false);
        }
        self.healed_at = Some(now_ms_of(&self.sim));
        self.healed.set();
    }

    /// Runs the simulation to its end, doing each action of `plan` at its time. A server that a
    /// crash point took down is restarted a little later.
    pub fn run_plan(&mut self, plan: Vec<Timed>) -> turmoil::Result {
        let mut due: BTreeMap<(u64, u64), Action> = BTreeMap::new();
        let mut seq = 0_u64;
        for timed in plan {
            due.insert((timed.at_ms, seq), timed.action);
            seq += 1;
        }
        loop {
            let now = now_ms_of(&self.sim);
            while let Some(entry) = due.first_entry()
                && entry.key().0 <= now
            {
                self.apply(entry.remove());
            }
            for host in self.world.hooks.take() {
                self.apply(Action::Crash(host));
                let back = now + 100 + self.rng.below(1_500);
                due.insert((back, seq), Action::Restart(host));
                seq += 1;
            }
            if due.is_empty() {
                self.plan_done.set();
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
