//! A simulated deployment: servers and clients as `turmoil` hosts, the shared stores, a seeded
//! wall clock and replica ids, a history of what the clients did and a hash of a whole run.
use crate::history::{AbortInfo, AbortKind, Outcome, Sent};
use crate::net::{Closing, incoming};
use crate::stores::{Link, LinkControl, LinkNames};
use pulicat_server::pb;
use pulicat_server::run::{Connections, serve_with};
use pulicat_sim::{Rng, sub_seed};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tonic::{Code, Status};
use turmoil::net::TcpListener;

mod client;
mod world;

pub use client::Client;
pub use world::World;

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

/// How a server host last started: how many times it started before, and whether the chain
/// already named a snapshot for it to load.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Start {
    pub incarnation: u64,
    pub snapshot: bool,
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
    sim: turmoil::Sim<'a>,
    world: World,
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

impl<'a> Harness<'a> {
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

    /// The world the hosts share.
    pub fn world(&self) -> World {
        self.world.clone()
    }

    /// Adds a client host that runs `client`.
    pub fn sim_client<F>(&mut self, name: &'static str, client: F)
    where
        F: Future<Output = turmoil::Result> + 'static,
    {
        self.sim.client(name, client);
    }

    /// Adds a host that runs `host`.
    pub fn sim_host<F, Fut>(&mut self, name: &'static str, host: F)
    where
        F: Fn() -> Fut + 'a,
        Fut: Future<Output = turmoil::Result> + 'static,
    {
        self.sim.host(name, host);
    }

    /// Simulated time elapsed since the run started.
    pub fn elapsed(&self) -> Duration {
        self.sim.elapsed()
    }

    /// Advances the simulation by one step. True when every host has finished.
    pub fn step(&mut self) -> turmoil::Result<bool> {
        self.sim.step()
    }

    /// Runs the simulation until every host has finished.
    pub fn run(&mut self) -> turmoil::Result {
        self.sim.run()
    }

    /// Stops host `name` and leaves it down.
    pub fn sim_crash(&mut self, name: &'static str) {
        self.sim.crash(name);
    }

    /// Restarts host `name`.
    pub fn sim_bounce(&mut self, name: &'static str) {
        self.sim.bounce(name);
    }

    /// Drops messages between `a` and `b` until [`Self::sim_repair`].
    pub fn sim_partition(&self, a: &str, b: &str) {
        self.sim.partition(a, b);
    }

    /// Lets messages between `a` and `b` through again.
    pub fn sim_repair(&self, a: &str, b: &str) {
        self.sim.repair(a, b);
    }

    /// Holds messages between `a` and `b` until [`Self::sim_release`].
    pub fn sim_hold(&self, a: &str, b: &str) {
        self.sim.hold(a, b);
    }

    /// Delivers messages held between `a` and `b`.
    pub fn sim_release(&self, a: &str, b: &str) {
        self.sim.release(a, b);
    }

    /// The world, after the run.
    pub fn into_world(self) -> World {
        self.world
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
                        world.counters().bump("server.start_failures");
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
                                    world.counters().bump("admin.retries");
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
                        let wake = world.admin_wake();
                        let notified = wake.notified();
                        let _ = tokio::time::timeout(Duration::from_millis(100), notified).await;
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
        let counters = self.world.counters();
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
                self.world.skew().fetch_add(ms, Ordering::SeqCst);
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
                self.world.admin_wake().notify_one();
            }
            Action::Arm(s, point) => self.world.hooks().arm(s, point),
            Action::SkewServer(s, ms) => {
                counters.bump("clock.lone_jumps");
                *self
                    .world
                    .lone_skew()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .entry(s as u64)
                    .or_default() += ms;
            }
        }
    }

    fn heal(&mut self) {
        self.world.hooks().disarm();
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
            for host in self.world.hooks().take() {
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
