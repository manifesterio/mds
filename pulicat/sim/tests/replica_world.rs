//! Replicas over one shared virtual log, with writers that retry through other replicas, readers
//! in every mode, and an admin that extends the log during traffic, under every fault.
#![allow(
    clippy::too_many_lines,
    clippy::type_complexity,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::too_many_arguments
)]
use pulicat_core::{
    BucketName, Bug, CallId, Chain, Condition, CounterKey, DEDUP_WINDOW, DataEntry, Entry, EntryV,
    ExtendResult, GarbageItem, Instant, Key, KeyPrefix, KvState, LogPos, LogletConfig, LogletId,
    LogletLayout, MAX_ENTRY_BYTES, Op, Outbox, Publish, PutIf, PutIfAbsentOutcome,
    PutIfVersionOutcome, ReadConsistency, ReadKeys, Refusal, Replica, ReplicaBug, ReplicaDest,
    ReplicaId, ReplicaMsg, ReplicaRequest, ReplicaResult, Scan, SnapshotId, SnapshotLocation,
    SnapshotManifest, SnapshotReader, SnapshotUpload, SnapshotWriter, StateMachine, StoreKey,
    StoreRequest, StoreResponse, StoredChain, TRIM_BATCH, TableName, TrimError, Txn, TxnError,
    TxnId, TxnOutcome, Value, Version, VirtualBug, VirtualDest, VirtualLog, VirtualMsg, WallTime,
    WriteError, chain_create_request, chain_get_request, chain_key, decode_entry,
};
use pulicat_sim::{
    ChainHistory, Checker, Event, FaultCounts, MemSnapshotStore, MemStore, ReadTold, RefModel,
    RefStats, ReplicaLedger, ReplicaSnapshot, ReplicaView, ReplicaViolation, ReplicaWatch, Rng,
    RunReport, ScanPage, SimConfig, SnapRequest, SnapResponse, SnapshotFaults, Stop, StoreFaults,
    TxnTold, Violation, VirtualStores, World, answered_once, commits_at_most_once,
    matches_reference, random_scan, replicas_converge, run, sub_seed,
};
use std::collections::BTreeMap;
use std::num::NonZeroU64;

/// A defect of the admin or the janitor to inject.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdminBug {
    /// Trim treats every piece of garbage as due, however young.
    TrimIgnoresGrace,
    /// The snapshot is published without completing its upload first.
    PublishBeforeComplete,
    /// Trim deletes without recording first that the deletion has started.
    TrimWithoutMark,
}

/// A defect to inject, if any.
#[derive(Clone, Copy, Debug)]
enum Planted {
    None,
    Replica(ReplicaBug),
    Loglet(Bug),
    Virtual(VirtualBug),
    Admin(AdminBug),
}

/// How old a replica's cached chain may be before its log stops sending loglet requests.
const CHAIN_MAX_AGE: u64 = 400_000_000;
/// How long a piece of garbage waits before its deletion may start, in milliseconds.
const GRACE_MS: u64 = 600;
/// The largest delay of one message: the base delay plus the longest extra delay a fault adds.
const MAX_DELAY: u64 = 10_000_000;
const EXTRA_DELAY: u64 = 100_000_000;
/// Snapshot objects are uploaded in parts of this size, so a snapshot of a busy table has several.
const PART_BYTES: usize = 8192;
/// A deletion starts only after the loglet requests of a replica that read the old chain just
/// before the garbage was made have landed.
const _: () = assert!(GRACE_MS * 1_000_000 > CHAIN_MAX_AGE + MAX_DELAY + EXTRA_DELAY);

/// How long a run lasts, and when it changes.
#[derive(Clone, Copy, Debug)]
struct Horizon {
    /// Whether the run takes snapshots, and has replicas stall.
    snapshots: bool,
    max: u64,
    /// Network and store faults stop at this time; the rest of the run is quiet.
    quiet: u64,
    /// Clients make no new requests from this time on.
    drain: u64,
}

impl Horizon {
    /// A run that takes snapshots is longer: the admin loses time to crashes, stalls and
    /// retries, and the faults must stop with time left for the last snapshot and its trim.
    fn of(snapshots: bool) -> Self {
        let max = if snapshots {
            6_000_000_000
        } else {
            2_000_000_000
        };
        Self {
            snapshots,
            max,
            quiet: max / 10 * if snapshots { 7 } else { 6 },
            drain: max / 100 * 75,
        }
    }
}

/// Whether the admin and the janitor work in the run of `seed`: in a third of them.
fn takes_snapshots(seed: u64) -> bool {
    sub_seed(seed ^ 0x7a11).is_multiple_of(3)
}
/// A client with no answer after this long asks another replica.
const TIMEOUT: u64 = 250_000_000;
/// Garbage that is this much older than the grace by the end of the run was never trimmed.
const STALE_SLACK_MS: u64 = 500;
/// Keys are one byte, from 1 to this.
const KEYS: u8 = 12;
/// Appends count on the keys from 1 to this.
const COUNTERS: u8 = 4;
const CLIENT_SHIFT: u32 = 40;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Addr {
    Replica(u8),
    Client(u8),
    Stores,
}

#[derive(Clone, Debug)]
enum Msg {
    Call {
        call: CallId,
        req: ReplicaRequest,
    },
    Done {
        call: CallId,
        replica: ReplicaId,
        /// The replica answered in the same step that received the call.
        immediate: bool,
        result: ReplicaResult,
    },
    ToStore {
        from: u8,
        dest: VirtualDest,
        msg: VirtualMsg,
    },
    FromStore(VirtualMsg),
    /// From the admin or the janitor to the stores; `tag` is echoed in the answer.
    AdminCall {
        admin: u8,
        tag: u64,
        req: AdminReq,
    },
    AdminDone {
        tag: u64,
        res: AdminRes,
    },
}

/// What the admin or the janitor asks of a store.
#[derive(Clone, Debug)]
enum AdminReq {
    /// A request for the chain store.
    Meta(StoreRequest),
    /// Delete the keys `from..=to` of the store that holds loglets of `config`.
    Trim {
        config: LogletConfig,
        from: StoreKey,
        to: StoreKey,
    },
    Snap(SnapRequest),
}

#[derive(Clone, Debug)]
enum AdminRes {
    Meta(StoreResponse),
    Trim(Result<(), WriteError>),
    Snap(SnapResponse),
}

#[derive(Clone, Debug)]
enum What {
    Txn(TxnId),
    Read {
        consistency: ReadConsistency,
        keys: Vec<Key>,
    },
    Scan {
        consistency: ReadConsistency,
        scan: Scan,
    },
    Extend {
        round: usize,
        /// The loglet the call asks to extend.
        after: LogletId,
    },
    SnapExtend,
    SnapCapture,
}

#[derive(Clone, Debug)]
struct CallInfo {
    client: u8,
    replica: u8,
    first_replica: u8,
    attempt: u32,
    sent: Instant,
    what: What,
    answered: bool,
    superseded: bool,
    lost: bool,
}

struct PendingTxn {
    txn: Txn,
    first: u8,
    replica: u8,
    attempt: u32,
    sent: u64,
    call: CallId,
    /// Ask again at the next tick, as the replica refused.
    now: bool,
}

struct PendingRead {
    call: CallId,
    req: ReplicaRequest,
    consistency: ReadConsistency,
    keys: Vec<Key>,
    /// The scan this read asks, if it is one.
    scan: Option<Scan>,
    first: u8,
    attempt: u32,
    sent: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Writer,
    Reader,
    /// Extends the log and takes snapshots.
    Admin,
    /// Deletes what the chain lists as garbage once it is old enough.
    Janitor,
}

/// The steps of taking a snapshot, in the order the admin does them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SnapStep {
    /// Extend the log so a sealed segment ends where the snapshot may start.
    Extend,
    /// Capture a replica's state at or past that position.
    Capture,
    /// Record the attempt in the chain.
    Attempt,
    /// Upload the parts and complete the object.
    Upload,
    /// Publish the snapshot in the chain.
    Publish,
}
const SNAP_STEPS: usize = 5;

/// The steps of deleting garbage, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TrimStep {
    /// Mark the due items as being deleted.
    Mark,
    /// Delete their keys or objects.
    Delete,
    /// Take them out of the chain.
    Forget,
}
const TRIM_STEPS: usize = 3;

/// How long a store call waits for its answer before it is sent again.
const RETRY: u64 = 60_000_000;
/// How long the janitor waits before it looks at the chain again.
const POLL: u64 = 40_000_000;

/// A call of the admin or the janitor that has not been answered: its tag (a call id for a
/// replica call) and when it left.
#[derive(Clone, Copy, Debug)]
struct Outstanding {
    tag: u64,
    sent: u64,
    call: bool,
}

impl Outstanding {
    fn call(call: CallId, now: Instant) -> Self {
        Self {
            tag: call.get(),
            sent: now.get(),
            call: true,
        }
    }
    fn store(tag: u64, now: Instant) -> Self {
        Self {
            tag,
            sent: now.get(),
            call: false,
        }
    }
}

/// Why the snapshot job reads the chain.
#[derive(Clone, Copy, Debug)]
enum ReadFor {
    SealedEnd,
    Attempt,
    Publish,
}

/// Why the snapshot job replaces the chain.
#[derive(Clone, Copy, Debug)]
enum WriteFor {
    Attempt,
    Publish,
}

/// What the snapshot job waits for.
#[derive(Clone, Debug)]
enum SnapWant {
    Extend,
    Capture,
    ReadChain(ReadFor),
    Write(WriteFor, AdminReq),
    Begin,
    /// Upload part `n`, counted from 1.
    Put(u32),
    Complete,
    /// Read the object back after an unclear answer to the completion.
    Verify,
}

#[derive(Clone, Copy, Debug)]
enum SnapEnd {
    Published,
    Abandoned,
    Superseded,
}

/// A snapshot in progress.
struct SnapJob {
    /// Which snapshot of the plan this is.
    idx: usize,
    want: SnapWant,
    out: Option<Outstanding>,
    /// Nothing is sent before this time: the job is paused.
    resume_at: u64,
    replica: u8,
    after: LogletId,
    /// The end of the sealed segment `after`.
    p: LogPos,
    kv: Option<KvState>,
    id: Option<SnapshotId>,
    parts: Vec<Vec<u8>>,
    manifest: Option<SnapshotManifest>,
    upload: Option<SnapshotUpload>,
}

impl SnapJob {
    fn new(idx: usize) -> Self {
        Self {
            idx,
            want: SnapWant::Extend,
            out: None,
            resume_at: 0,
            replica: 0,
            after: LogletId::new(0),
            p: LogPos::new(0),
            kv: None,
            id: None,
            parts: Vec::new(),
            manifest: None,
            upload: None,
        }
    }
}

#[derive(Clone, Debug)]
enum TrimWant {
    Read,
    /// Replace the chain: to mark, or to forget.
    Write(TrimStep, StoreRequest),
    Delete,
    ReadForget,
}

/// Garbage being deleted.
struct TrimJob {
    want: TrimWant,
    out: Option<Outstanding>,
    items: Vec<GarbageItem>,
    /// The item being deleted, and the highest key of it not yet deleted.
    item: usize,
    hi: u64,
}

impl TrimJob {
    fn new() -> Self {
        Self {
            want: TrimWant::Read,
            out: None,
            items: Vec::new(),
            item: 0,
            hi: 0,
        }
    }
}

/// What an admin or a janitor is in the middle of. It dies with the client, so a crash loses
/// the work and the chain alone says what is left to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Work {
    Idle,
    Snapshot(SnapStep),
    Trim(TrimStep),
}

struct Client {
    kind: Kind,
    work: Work,
    snap: Option<SnapJob>,
    trim: Option<TrimJob>,
    /// Numbers calls and transaction ids; it survives a crash so neither repeats.
    seq: u64,
    txns: BTreeMap<TxnId, PendingTxn>,
    reads: Vec<PendingRead>,
    last_commit: Option<LogPos>,
    known: BTreeMap<Key, Version>,
    /// The prefix and cursor of the last scan page that had a cursor.
    resume: Option<(pulicat_core::ScanPrefix, Key)>,
}

impl Client {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            work: Work::Idle,
            snap: None,
            trim: None,
            seq: 0,
            txns: BTreeMap::new(),
            reads: Vec::new(),
            last_commit: None,
            known: BTreeMap::new(),
            resume: None,
        }
    }
}

/// One snapshot the admin is to take.
#[derive(Clone, Copy, Debug)]
struct SnapSpec {
    /// The earliest time to start.
    at: u64,
    /// After finishing this step the admin does nothing for this long, as a stalled process
    /// would, so the janitor may find its work old.
    pause: Option<(SnapStep, u64)>,
    /// When the extend of the snapshot is done, a replica stalls for this long: across the
    /// seal, and across the trim of the segment it sealed.
    stall: Option<u64>,
}

/// The admin's work. It lives outside the client, so a crash does not lose what was asked.
struct Plan {
    at: Vec<u64>,
    done: usize,
    /// The extend asked for and not yet answered.
    round: Option<Round>,
    snaps: Vec<SnapSpec>,
    /// Snapshots that ended: published, or given up because the chain moved on.
    snaps_done: usize,
}

struct Round {
    after: LogletId,
    new: LogletConfig,
    call: Option<CallId>,
    sent: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct Counts {
    submitted: u64,
    retargets: u64,
    reads_issued: u64,
    read_retargets: u64,
    /// Transaction answers a replica gave in the step that received the call.
    dedup_immediate: u64,
    /// Such answers to a retry sent to a replica other than the first one asked.
    retry_dedup: u64,
    too_large: u64,
    /// Transactions the generator made that `Txn::new` refused, as they had to be.
    refused_overlap: u64,
    refused_duplicate: u64,
    unavailable_txn: u64,
    unavailable_read: u64,
    committed: u64,
    aborted: u64,
    stale: u64,
    linearizable: u64,
    at_least: u64,
    at_least_waited: u64,
    extended: u64,
    already: u64,
    /// Calls a replica ignored because the same call id was still waiting there.
    ignored_calls: u64,
    /// Calls to the nested log that it answered busy.
    busy_retries: u64,
    /// Listings that went on to another page because the page was not exhausted.
    paged_on: u64,
    snapshots_published: u64,
    /// Snapshots given up because the chain no longer listed the attempt.
    snapshots_abandoned: u64,
    /// Snapshots given up because the chain published one that covers at least as much.
    snapshots_superseded: u64,
    loglets_trimmed: u64,
    snapshot_objects_trimmed: u64,
    /// Replicas that started from a snapshot, after a crash or a reload.
    loads_from_snapshot: u64,
    /// Replicas replaced because the log reported their position trimmed.
    lagging_reloads: u64,
    /// Replica crashes while the admin was in the middle of a snapshot.
    replica_crash_mid_snapshot: u64,
    /// Admin crashes in each snapshot step, and janitor crashes in each trim step.
    admin_crash_snap: [u64; SNAP_STEPS],
    janitor_crash_trim: [u64; TRIM_STEPS],
}

/// A replica that started from a snapshot: its id, the position the snapshot covers, and the
/// state it started from.
struct Load {
    replica: ReplicaId,
    covers: LogPos,
    state: KvState,
}

struct Cluster {
    replicas: Vec<Replica>,
    incarnations: Vec<u32>,
    clients: Vec<Client>,
    plan: Plan,
    stores: VirtualStores,
    snaps: MemSnapshotStore,
    horizon: Horizon,
    /// Messages a client sends in answer to what it was just told.
    outbox: Outbox<Msg, Addr>,
    /// The janitor looks at the chain again at this time.
    janitor_next: u64,
    /// Stalls the world asks the bus for.
    stalls: Vec<(Addr, u64)>,
    /// Every state a replica started from because of a snapshot.
    loads: Vec<Load>,
    /// Snapshot objects a deletion was already checked for: a repeat is a retry or a duplicate.
    deleted: std::collections::BTreeSet<SnapshotId>,
    /// The first deletion that broke a rule, described.
    unsafe_delete: Option<String>,
    /// The first write that landed in a loglet the chain had already dropped, described.
    unsafe_write: Option<String>,
    admin_bug: Option<AdminBug>,
    /// Counters go near the top of `u64` and take huge steps in this run.
    wild: bool,
    /// Appends carry large values in this run, so a scan page can reach the byte limit.
    fat: bool,
    configs: [LogletConfig; 2],
    ledger: ReplicaLedger,
    calls: BTreeMap<CallId, CallInfo>,
    rng: Rng,
    bug: Planted,
    counts: Counts,
    bad_extend: Option<ExtendResult>,
}

fn config_named(name: &str) -> LogletConfig {
    LogletConfig::Dynamo {
        table: TableName::try_from(name.to_string()).unwrap(),
    }
}

/// Wall time in milliseconds: the sim clock.
fn wall(now: Instant) -> WallTime {
    WallTime::new(now.get() / 1_000_000)
}

fn snapshot_location() -> SnapshotLocation {
    SnapshotLocation {
        bucket: BucketName::try_from("snapshots".to_string()).unwrap(),
        prefix: KeyPrefix::try_from("table/".to_string()).unwrap(),
    }
}

fn key_of(k: u8) -> Key {
    Key::try_from(vec![k]).unwrap()
}

fn counter_text(n: u64) -> Value {
    Value::try_from(format!("{n:020}").into_bytes()).unwrap()
}

fn entry_key(k: u8, n: u64) -> Key {
    let mut bytes = vec![k, b'/'];
    bytes.extend(format!("{n:020}").bytes());
    Key::try_from(bytes).unwrap()
}

fn client_of(call: CallId) -> u8 {
    u8::try_from(call.get() >> CLIENT_SHIFT).unwrap_or(0)
}

impl Cluster {
    fn new(
        seed: u64,
        replicas: u8,
        writers: u8,
        readers: u8,
        at: Vec<u64>,
        snaps: Vec<SnapSpec>,
        horizon: Horizon,
        bug: Planted,
    ) -> Self {
        let configs = [config_named("log-a"), config_named("log-b")];
        let quiet_store = |n: u64| {
            MemStore::new(seed.wrapping_add(n), StoreFaults::default())
                .with_short_pages(SHORT_PAGE_PPM)
        };
        let mut stores = VirtualStores::new(
            quiet_store(1),
            configs
                .iter()
                .cloned()
                .zip([quiet_store(2), quiet_store(3)])
                .collect(),
        );
        let genesis = chain_create_request(&Chain::genesis(configs[0].clone())).unwrap();
        if let Some(meta) = stores.store_for(&VirtualDest::Meta) {
            meta.handle(genesis);
        }
        let mut clients = Vec::new();
        clients.extend((0..writers).map(|_| Client::new(Kind::Writer)));
        clients.extend((0..readers).map(|_| Client::new(Kind::Reader)));
        clients.push(Client::new(Kind::Admin));
        clients.push(Client::new(Kind::Janitor));
        let mut cluster = Self {
            replicas: Vec::new(),
            incarnations: vec![0; usize::from(replicas)],
            clients,
            plan: Plan {
                at,
                done: 0,
                round: None,
                snaps,
                snaps_done: 0,
            },
            stores,
            snaps: MemSnapshotStore::new(seed, SnapshotFaults::default()),
            horizon,
            outbox: Vec::new(),
            janitor_next: 0,
            stalls: Vec::new(),
            loads: Vec::new(),
            deleted: std::collections::BTreeSet::new(),
            unsafe_delete: None,
            unsafe_write: None,
            admin_bug: match bug {
                Planted::Admin(b) => Some(b),
                _ => None,
            },
            wild: seed % 16 == 5,
            // A snapshot of this much data would not finish in the time a run has.
            fat: seed % 16 == 9 && !horizon.snapshots,
            configs,
            ledger: ReplicaLedger::new(),
            calls: BTreeMap::new(),
            rng: Rng::new(sub_seed(seed ^ 0x5eed)),
            bug,
            counts: Counts::default(),
            bad_extend: None,
        };
        for i in 0..replicas {
            let replica = cluster.spawn(i);
            cluster.replicas.push(replica);
        }
        cluster
    }

    /// Turns the store faults on, or off for the quiet end of a run.
    fn set_faults(&mut self, on: bool) {
        let (faults, snap_faults) = if on {
            (store_faults(), snapshot_faults())
        } else {
            (StoreFaults::default(), SnapshotFaults::default())
        };
        self.snaps.set_faults(snap_faults);
        for dest in std::iter::once(VirtualDest::Meta)
            .chain(self.configs.iter().cloned().map(VirtualDest::Loglet))
            .collect::<Vec<_>>()
        {
            if let Some(store) = self.stores.store_for(&dest) {
                store.set_faults(faults);
            }
        }
    }

    /// A new incarnation of replica `i`: from the published snapshot if it can load one, from
    /// an empty state otherwise.
    fn spawn(&mut self, i: u8) -> Replica {
        let incarnation = self.incarnations.get(usize::from(i)).copied().unwrap_or(0);
        let id = ReplicaId::new((u128::from(i) << 32) | u128::from(incarnation));
        let mut log = VirtualLog::new(id).with_chain_max_age(CHAIN_MAX_AGE);
        if let Planted::Virtual(bug) = self.bug {
            log = log.with_bug(bug);
        }
        let replica = match self.restore() {
            Some(kv) => {
                self.counts.loads_from_snapshot += 1;
                self.loads.push(Load {
                    replica: id,
                    covers: kv.applied(),
                    state: kv.clone(),
                });
                Replica::from_state(log, kv)
            }
            None => Replica::new(log),
        };
        match self.bug {
            Planted::Replica(bug) => replica.with_bug(bug),
            Planted::Loglet(bug) => replica.with_loglet_bug(bug),
            Planted::Virtual(_) | Planted::Admin(_) | Planted::None => replica,
        }
    }

    /// The state to start a replica from: the chain's published snapshot, read from the snapshot
    /// store part by part and decoded with a `SnapshotReader`. `None` when the chain has no
    /// snapshot, or when its object is missing or does not decode; the replica then starts
    /// empty, and the log sends it back here if it turns out to be trimmed. The chain and the
    /// store are read in one step, so reading them again would show the same.
    fn restore(&self) -> Option<KvState> {
        let chain = self.chain_now()?;
        let manifest = chain.snapshot()?;
        let parts = self.snaps.object(manifest.id(), manifest.at())?;
        let mut reader = SnapshotReader::new(manifest);
        for part in parts {
            reader.push(part).ok()?;
        }
        reader.finish().ok()
    }

    /// The chain record in the chain store now.
    fn chain_now(&self) -> Option<Chain> {
        let stored = self.stores.meta().peek(&chain_key())?;
        Some(StoredChain::from_stored(stored).ok()?.chain().clone())
    }

    /// True while the admin is in the middle of a snapshot.
    fn snapshot_in_flight(&self) -> bool {
        self.clients
            .iter()
            .any(|c| c.kind == Kind::Admin && matches!(c.work, Work::Snapshot(_)))
    }

    /// Replaces replica `i` by a new incarnation if the log reported its position trimmed. The
    /// calls it had accepted were answered `Unavailable` already.
    fn reload_if_lost(&mut self, i: usize) {
        if self.replicas[i].needs_reload() {
            self.counts.lagging_reloads += 1;
            self.crash(Addr::Replica(u8::try_from(i).unwrap_or(0)));
        }
    }

    fn tail_now(&self) -> Option<LogletId> {
        let stored = self.stores.meta().peek(&chain_key())?;
        Some(
            StoredChain::from_stored(stored)
                .ok()?
                .chain()
                .tail()
                .loglet(),
        )
    }

    fn pick_other(&mut self, not: u8) -> u8 {
        let n = self.replicas.len() as u64;
        let pick = u8::try_from(self.rng.below(n - 1)).unwrap_or(0);
        if pick >= not { pick + 1 } else { pick }
    }

    /// Sends a call from client `c` and remembers what it was for.
    fn issue(
        &mut self,
        c: usize,
        replica: u8,
        req: ReplicaRequest,
        what: What,
        first: u8,
        attempt: u32,
        now: Instant,
        out: &mut Outbox<Msg, Addr>,
    ) -> CallId {
        let client = &mut self.clients[c];
        client.seq += 1;
        let call = CallId::new((u64::try_from(c).unwrap_or(0) << CLIENT_SHIFT) | client.seq);
        self.calls.insert(
            call,
            CallInfo {
                client: u8::try_from(c).unwrap_or(0),
                replica,
                first_replica: first,
                attempt,
                sent: now,
                what,
                answered: false,
                superseded: false,
                lost: false,
            },
        );
        out.push((Msg::Call { call, req }, Addr::Replica(replica)));
        call
    }

    fn supersede(&mut self, call: CallId) {
        if let Some(info) = self.calls.get_mut(&call) {
            info.superseded = true;
        }
    }

    /// The step of an Append: mostly 1 or a few, sometimes large, and huge in a wild run.
    fn step(&mut self) -> NonZeroU64 {
        let pick = self.rng.below(100);
        let n = if self.wild && pick < 35 {
            1 << 33
        } else if pick < 55 || self.wild && pick < 65 {
            1
        } else if pick < 90 {
            self.rng.range(2, 4)
        } else {
            self.rng.range(5, 1000)
        };
        NonZeroU64::new(n).unwrap_or(NonZeroU64::MIN)
    }

    /// The value of a Put on `k`: on a counter key often a counter, sometimes close to the top
    /// of `u64` or not a counter at all.
    fn put_value(&mut self, k: u8) -> Option<Value> {
        if k > COUNTERS {
            let len = usize::try_from(1 + self.rng.below(8)).unwrap_or(1);
            let byte = u8::try_from(self.rng.below(256)).unwrap_or(0);
            return Value::try_from(vec![byte; len]).ok();
        }
        let top = if self.wild {
            u64::MAX - self.rng.below(6)
        } else {
            self.rng.range(1, 40)
        };
        let junk: [&[u8]; 5] = [
            b"99999999999999999999",
            b"0000000000000000000a",
            b"3",
            b"",
            b"abc",
        ];
        match self.rng.below(100) {
            0..=44 => Some(counter_text(self.rng.range(1, 40))),
            45..=69 => Some(counter_text(top)),
            70..=79 if self.wild => Some(counter_text((1 << 33) * self.rng.range(1, 3))),
            _ => {
                let at = usize::try_from(self.rng.below(junk.len() as u64)).unwrap_or(0);
                Value::try_from(junk.get(at).copied().unwrap_or(b"").to_vec()).ok()
            }
        }
    }

    /// An Append on a counter key: `k` if it is one, else a counter key not in `used`.
    fn append_op(&mut self, k: u8, used: &mut Vec<u8>) -> Option<Op> {
        let k = if k <= COUNTERS {
            k
        } else {
            let free: Vec<u8> = (1..=COUNTERS).filter(|c| !used.contains(c)).collect();
            let at = usize::try_from(self.rng.below(free.len() as u64)).ok()?;
            let k = *free.get(at)?;
            used.push(k);
            k
        };
        let len = if self.fat && self.rng.chance(500_000) {
            60_000
        } else {
            1
        };
        Some(Op::Append {
            key: CounterKey::try_from(vec![k]).ok()?,
            value: Value::try_from(vec![k; len]).ok()?,
            n: self.step(),
            also: vec![],
            put_if: vec![],
        })
    }

    /// `op`, an Append, with its `also` counters and `put_if` writes set.
    fn with_extras(&mut self, op: Op, also: &[u8], put_if: &[(u8, Condition)]) -> Option<Op> {
        let Op::Append { key, value, n, .. } = op else {
            return None;
        };
        let mut extra = Vec::new();
        for k in also {
            extra.push((CounterKey::try_from(vec![*k]).ok()?, self.step()));
        }
        let mut writes = Vec::new();
        for (k, cond) in put_if {
            let value = self.put_value(*k)?;
            writes.push(PutIf {
                key: key_of(*k),
                cond: *cond,
                value,
            });
        }
        Some(Op::Append {
            key,
            value,
            n,
            also: extra,
            put_if: writes,
        })
    }

    /// A key from `1..=top` not in `used`, now taken.
    fn free_key(&mut self, used: &mut Vec<u8>, top: u8) -> Option<u8> {
        let free: Vec<u8> = (1..=top).filter(|k| !used.contains(k)).collect();
        let at = usize::try_from(self.rng.below(free.len() as u64)).ok()?;
        let k = *free.get(at)?;
        used.push(k);
        Some(k)
    }

    /// An Append that in a fair share of cases also adds to other counters and writes other
    /// keys on a condition, using keys not in `used`.
    fn rich_op(&mut self, c: usize, op: Op, used: &mut Vec<u8>) -> Op {
        if !self.rng.chance(350_000) {
            return op;
        }
        let kind = self.rng.below(3);
        let (mut also, mut put_if) = (Vec::new(), Vec::new());
        for _ in 0..if kind == 1 { 0 } else { self.rng.range(1, 3) } {
            also.extend(self.free_key(used, COUNTERS));
        }
        for _ in 0..if kind == 0 { 0 } else { self.rng.range(1, 2) } {
            if let Some(k) = self.free_key(used, KEYS) {
                let cond = self
                    .cond(c, &key_of(k))
                    .unwrap_or(if self.rng.chance(500_000) {
                        Condition::Exists
                    } else {
                        Condition::NotExists
                    });
                put_if.push((k, cond));
            }
        }
        self.with_extras(op.clone(), &also, &put_if).unwrap_or(op)
    }

    /// A transaction `Txn::new` must refuse, counted. It is sent nowhere.
    fn refused_probe(&mut self, id: TxnId) {
        let k = u8::try_from(1 + self.rng.below(u64::from(COUNTERS))).unwrap_or(1);
        let mut used = vec![k];
        let (Some(first), Some(second)) =
            (self.append_op(k, &mut used), self.append_op(k, &mut used))
        else {
            return;
        };
        if self.rng.chance(400_000) {
            let j = k % COUNTERS + 1;
            let exists = (j, Condition::Exists);
            let put = |key: Key| Op::Put {
                key,
                value: counter_text(1),
                cond: None,
            };
            let (dup, over) = (TxnError::DuplicateKey, TxnError::AppendOverlap);
            let (also, put_if, other, want): (&[u8], &[(u8, Condition)], _, _) =
                match self.rng.below(6) {
                    0 => (&[k], &[], None, dup),
                    1 => (&[j, j], &[], None, dup),
                    2 => (&[j], &[], Some(put(key_of(j))), dup),
                    3 => (&[], &[exists], Some(put(key_of(j))), over),
                    4 => (&[], &[exists, exists], None, over),
                    _ => (&[j], &[], Some(put(entry_key(j, 1))), over),
                };
            let Some(op) = self.with_extras(first, also, put_if) else {
                return;
            };
            let ops = std::iter::once(op).chain(other).collect();
            assert_eq!(Txn::new(id, ops), Err(want));
            if want == over {
                self.counts.refused_overlap += 1;
            } else {
                self.counts.refused_duplicate += 1;
            }
            return;
        }
        if self.rng.chance(500_000) {
            let under = if self.rng.chance(500_000) {
                entry_key(k, self.rng.range(1, 6))
            } else {
                Key::try_from(vec![k, b'/', b'x']).unwrap()
            };
            let other = if self.rng.chance(500_000) {
                Op::Put {
                    key: under,
                    value: counter_text(1),
                    cond: None,
                }
            } else {
                Op::Check {
                    key: under,
                    cond: Condition::Exists,
                }
            };
            assert_eq!(
                Txn::new(id, vec![first, other]),
                Err(TxnError::AppendOverlap)
            );
            self.counts.refused_overlap += 1;
        } else {
            assert_eq!(
                Txn::new(id, vec![first, second]),
                Err(TxnError::DuplicateKey)
            );
            self.counts.refused_duplicate += 1;
        }
    }

    fn gen_txn(&mut self, c: usize) -> Option<Txn> {
        let mut raw = [0u8; 16];
        raw[0] = u8::try_from(c).ok()?;
        raw[1..9].copy_from_slice(&self.clients[c].seq.to_le_bytes());
        self.clients[c].seq += 1;
        let id = TxnId::new(raw);
        if self.rng.chance(15_000) {
            self.refused_probe(id);
            return None;
        }
        let mut keys: Vec<u8> = (1..=KEYS).collect();
        let shape = self.rng.below(1000);
        let ops = match shape {
            // Too large for any entry.
            0..=1 => 6,
            // Large enough that two of them do not share an entry.
            2..=4 => 3,
            _ => 1 + usize::try_from(self.rng.below(4)).unwrap_or(0),
        };
        let mut chosen = Vec::new();
        for _ in 0..ops {
            let at = usize::try_from(self.rng.below(keys.len() as u64)).unwrap_or(0);
            chosen.push(keys.remove(at));
        }
        let mut list = Vec::new();
        let mut used = chosen.clone();
        for k in chosen {
            let key = key_of(k);
            let cond = self.cond(c, &key);
            let op = if shape <= 4 {
                let len = if shape <= 1 { 65_536 } else { 60_000 };
                let value = Value::try_from(vec![k; len]).ok()?;
                Op::Put {
                    key,
                    value,
                    cond: None,
                }
            } else {
                match self.rng.below(100) {
                    0..=29 => Op::Put {
                        value: self.put_value(k)?,
                        key,
                        cond,
                    },
                    30..=39 => Op::Delete { key, cond },
                    40..=54 => Op::Check {
                        key,
                        cond: cond.unwrap_or(Condition::Exists),
                    },
                    _ => match self.append_op(k, &mut used) {
                        Some(op) => self.rich_op(c, op, &mut used),
                        None => Op::Delete { key, cond },
                    },
                }
            };
            list.push(op);
        }
        if shape > 4 && self.rng.chance(50_000) {
            // An entry key that may be taken before an Append reaches it.
            let k = u8::try_from(1 + self.rng.below(u64::from(COUNTERS))).unwrap_or(1);
            let n = if self.wild && self.rng.chance(500_000) {
                (1 << 33) * self.rng.range(1, 3)
            } else {
                self.rng.range(1, 12)
            };
            let taken = list.iter().any(|op| match op {
                Op::Append { key, also, .. } => {
                    *key.as_key() == key_of(k) || also.iter().any(|(c, _)| *c.as_key() == key_of(k))
                }
                _ => false,
            });
            if !taken {
                list.push(if self.rng.chance(700_000) {
                    Op::Put {
                        key: entry_key(k, n),
                        value: counter_text(1),
                        cond: None,
                    }
                } else {
                    Op::Check {
                        key: entry_key(k, n),
                        cond: Condition::NotExists,
                    }
                });
            }
        }
        Txn::new(id, list).ok()
    }

    /// A condition for an op on `key`, often using a version the client learned earlier.
    fn cond(&mut self, c: usize, key: &Key) -> Option<Condition> {
        match self.rng.below(100) {
            0..=59 => None,
            60..=66 => Some(Condition::Exists),
            67..=76 => Some(Condition::NotExists),
            _ => {
                let known = self.clients[c].known.get(key).copied();
                Some(Condition::VersionEq(match known {
                    Some(v) if self.rng.chance(750_000) => v,
                    _ => Version::new(
                        LogPos::new(self.rng.below(300)),
                        u16::try_from(self.rng.below(3)).unwrap_or(0),
                    ),
                }))
            }
        }
    }

    fn pick_replica(&mut self) -> u8 {
        u8::try_from(self.rng.below(self.replicas.len() as u64)).unwrap_or(0)
    }

    fn start_txn(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        let Some(txn) = self.gen_txn(c) else { return };
        let replica = self.pick_replica();
        let req = ReplicaRequest::Submit(txn.clone());
        let call = self.issue(c, replica, req, What::Txn(txn.id()), replica, 0, now, out);
        self.counts.submitted += 1;
        self.clients[c].txns.insert(
            txn.id(),
            PendingTxn {
                txn,
                first: replica,
                replica,
                attempt: 0,
                sent: now.get(),
                call,
                now: false,
            },
        );
    }

    fn start_read(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        let consistency = match (self.rng.below(100), self.clients[c].last_commit) {
            (0..=29, _) => ReadConsistency::Stale,
            (30..=64, _) | (_, None) => ReadConsistency::Linearizable,
            (_, Some(pos)) => ReadConsistency::AtLeast(pos),
        };
        if self.rng.chance(350_000) {
            let alphabet: Vec<u8> = (1..=KEYS).collect();
            let resume = self.clients[c].resume.clone();
            let scan = random_scan(
                &mut self.rng,
                &alphabet,
                resume.as_ref().map(|(p, k)| (p, k)),
            );
            let req = ReplicaRequest::Scan {
                scan: scan.clone(),
                consistency,
            };
            let replica = self.pick_replica();
            let what = What::Scan {
                consistency,
                scan: scan.clone(),
            };
            let call = self.issue(c, replica, req.clone(), what, replica, 0, now, out);
            self.counts.reads_issued += 1;
            self.clients[c].reads.push(PendingRead {
                call,
                req,
                consistency,
                keys: Vec::new(),
                scan: Some(scan),
                first: replica,
                attempt: 0,
                sent: now.get(),
            });
            return;
        }
        let count = if self.rng.chance(500_000) {
            1
        } else {
            2 + self.rng.below(3)
        };
        let mut keys: Vec<u8> = (1..=KEYS).collect();
        let keys: Vec<Key> = (0..count)
            .map(|_| {
                let at = usize::try_from(self.rng.below(keys.len() as u64)).unwrap_or(0);
                key_of(keys.remove(at))
            })
            .collect();
        let req = match keys.as_slice() {
            [key] => ReplicaRequest::Get {
                key: key.clone(),
                consistency,
            },
            _ => ReplicaRequest::TransactGet {
                keys: ReadKeys::try_from(keys.clone()).unwrap(),
                consistency,
            },
        };
        let replica = self.pick_replica();
        let what = What::Read {
            consistency,
            keys: keys.clone(),
        };
        let call = self.issue(c, replica, req.clone(), what, replica, 0, now, out);
        self.counts.reads_issued += 1;
        self.clients[c].reads.push(PendingRead {
            call,
            req,
            consistency,
            keys,
            scan: None,
            first: replica,
            attempt: 0,
            sent: now.get(),
        });
    }

    fn client_tick(&mut self, c: usize, now: Instant) -> Outbox<Msg, Addr> {
        let mut out = Vec::new();
        match self.clients[c].kind {
            Kind::Admin => {
                self.admin_tick(c, now, &mut out);
                return out;
            }
            Kind::Janitor => {
                self.janitor_tick(c, now, &mut out);
                return out;
            }
            Kind::Writer | Kind::Reader => {}
        }
        let late: Vec<TxnId> = self.clients[c]
            .txns
            .iter()
            .filter(|(_, p)| p.now || now.get().saturating_sub(p.sent) >= TIMEOUT)
            .map(|(id, _)| *id)
            .collect();
        for id in late {
            let Some(p) = self.clients[c].txns.get(&id) else {
                continue;
            };
            let (old, current, first, attempt) = (p.call, p.replica, p.first, p.attempt);
            let txn = p.txn.clone();
            let replica = self.pick_other(current);
            self.supersede(old);
            let call = self.issue(
                c,
                replica,
                ReplicaRequest::Submit(txn),
                What::Txn(id),
                first,
                attempt + 1,
                now,
                &mut out,
            );
            self.counts.retargets += 1;
            if let Some(p) = self.clients[c].txns.get_mut(&id) {
                (p.call, p.replica, p.attempt, p.sent, p.now) =
                    (call, replica, attempt + 1, now.get(), false);
            }
        }
        let late: Vec<usize> = self.clients[c]
            .reads
            .iter()
            .enumerate()
            .filter(|(_, r)| now.get().saturating_sub(r.sent) >= TIMEOUT)
            .map(|(i, _)| i)
            .collect();
        for i in late {
            let r = &self.clients[c].reads[i];
            let (old, req, consistency, keys, first, attempt, scan) = (
                r.call,
                r.req.clone(),
                r.consistency,
                r.keys.clone(),
                r.first,
                r.attempt,
                r.scan.clone(),
            );
            let previous = self.calls.get(&old).map_or(first, |info| info.replica);
            let replica = self.pick_other(previous);
            self.supersede(old);
            let what = match scan {
                Some(scan) => What::Scan { consistency, scan },
                None => What::Read { consistency, keys },
            };
            let call = self.issue(c, replica, req, what, first, attempt + 1, now, &mut out);
            self.counts.read_retargets += 1;
            let r = &mut self.clients[c].reads[i];
            (r.call, r.sent, r.attempt) = (call, now.get(), attempt + 1);
        }
        if now.get() < self.horizon.drain {
            let max_out = if self.clients[c].kind == Kind::Writer {
                8
            } else {
                0
            };
            if self.clients[c].txns.len() < max_out && self.rng.chance(600_000) {
                self.start_txn(c, now, &mut out);
            }
            let read_ppm = if self.clients[c].kind == Kind::Reader {
                500_000
            } else {
                200_000
            };
            if self.clients[c].reads.len() < 2 && self.rng.chance(read_ppm) {
                self.start_read(c, now, &mut out);
            }
        }
        out
    }

    /// The replica after `previous`, which did not answer, in order; a random one at first.
    fn next_replica(&mut self, previous: Option<u8>) -> u8 {
        match previous {
            Some(p) => u8::try_from((usize::from(p) + 1) % self.replicas.len()).unwrap_or(0),
            None => self.pick_replica(),
        }
    }

    fn next_tag(&mut self, c: usize) -> u64 {
        self.clients[c].seq += 1;
        self.clients[c].seq
    }

    /// Sends a store call from client `c` and returns its tag.
    fn call_store(&mut self, c: usize, req: AdminReq, out: &mut Outbox<Msg, Addr>) -> u64 {
        let tag = self.next_tag(c);
        let admin = u8::try_from(c).unwrap_or(0);
        out.push((Msg::AdminCall { admin, tag, req }, Addr::Stores));
        tag
    }

    /// Sends what the snapshot job waits on, unless it is paused or still waiting for an answer.
    fn snap_drive(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        let Some(job) = self.clients[c].snap.as_ref() else {
            return;
        };
        if now.get() < job.resume_at {
            return;
        }
        let limit = |o: &Outstanding| if o.call { TIMEOUT } else { RETRY };
        if job
            .out
            .as_ref()
            .is_some_and(|o| now.get().saturating_sub(o.sent) < limit(o))
        {
            return;
        }
        let (want, old) = (job.want.clone(), job.out);
        let (replica, p) = (job.replica, job.p);
        let (id, upload) = (job.id, job.upload.clone());
        if let Some(o) = old.filter(|o| o.call) {
            self.supersede(CallId::new(o.tag));
        }
        let out_tag = match want {
            SnapWant::Extend => {
                let Some(chain) = self.chain_now() else {
                    return;
                };
                let (after, new) = (chain.tail().loglet(), chain.tail().config().clone());
                let replica = self.next_replica(old.is_some().then_some(replica));
                let req = ReplicaRequest::Extend { after, new };
                let call = self.issue(c, replica, req, What::SnapExtend, replica, 0, now, out);
                if let Some(job) = self.clients[c].snap.as_mut() {
                    (job.after, job.replica) = (after, replica);
                }
                Outstanding::call(call, now)
            }
            SnapWant::Capture => {
                let req = ReplicaRequest::Capture { at_least: p };
                let replica = if old.is_some() {
                    self.next_replica(Some(replica))
                } else {
                    replica
                };
                let call = self.issue(c, replica, req, What::SnapCapture, replica, 0, now, out);
                if let Some(job) = self.clients[c].snap.as_mut() {
                    job.replica = replica;
                }
                Outstanding::call(call, now)
            }
            SnapWant::ReadChain(_) => {
                let tag = self.call_store(c, AdminReq::Meta(chain_get_request()), out);
                Outstanding::store(tag, now)
            }
            SnapWant::Write(_, req) => Outstanding::store(self.call_store(c, req, out), now),
            SnapWant::Begin | SnapWant::Put(_) | SnapWant::Complete | SnapWant::Verify => {
                let (Some(id), at) = (id, snapshot_location()) else {
                    return;
                };
                let req = match (&want, upload) {
                    (SnapWant::Begin, _) => SnapRequest::Begin { id, at },
                    (SnapWant::Put(n), Some(up)) => {
                        let bytes = self.clients[c].snap.as_ref().and_then(|j| {
                            j.parts
                                .get(usize::try_from(*n).unwrap_or(0).wrapping_sub(1))
                        });
                        SnapRequest::PutPart {
                            up,
                            n: *n,
                            bytes: bytes.cloned().unwrap_or_default(),
                        }
                    }
                    (SnapWant::Complete, Some(up)) => SnapRequest::Complete { up },
                    (SnapWant::Verify, _) => SnapRequest::Read {
                        id,
                        at,
                        offset: 0,
                        len: 1,
                    },
                    _ => return,
                };
                Outstanding::store(self.call_store(c, AdminReq::Snap(req), out), now)
            }
        };
        if let Some(job) = self.clients[c].snap.as_mut() {
            job.out = Some(out_tag);
        }
    }

    /// Sends whatever the snapshot job waits on now, into the world's outbox.
    fn snap_kick(&mut self, c: usize, now: Instant) {
        let mut out = Vec::new();
        self.snap_drive(c, now, &mut out);
        self.outbox.extend(out);
    }

    /// The job finished step `done` and waits on `next`. A pause in the plan starts here.
    fn snap_step(&mut self, c: usize, now: Instant, done: SnapStep, next: SnapWant) {
        let Some(job) = self.clients[c].snap.as_mut() else {
            return;
        };
        job.want = next;
        job.out = None;
        if done == SnapStep::Extend
            && let Some(nanos) = self
                .plan
                .snaps
                .get_mut(job.idx)
                .and_then(|s| s.stall.take())
            && now.get().saturating_add(nanos) <= self.horizon.quiet
        {
            let replica = u8::try_from(self.rng.below(self.replicas.len() as u64)).unwrap_or(0);
            self.stalls.push((Addr::Replica(replica), nanos));
        }
        let following = match done {
            SnapStep::Extend => SnapStep::Capture,
            SnapStep::Capture => SnapStep::Attempt,
            SnapStep::Attempt => SnapStep::Upload,
            SnapStep::Upload | SnapStep::Publish => SnapStep::Publish,
        };
        let spec = self.plan.snaps.get_mut(job.idx);
        if let Some(spec) = spec
            && let Some((step, nanos)) = spec.pause
            && step == done
        {
            job.resume_at = now.get().saturating_add(nanos);
            spec.pause = None;
        }
        self.clients[c].work = Work::Snapshot(following);
        self.snap_kick(c, now);
    }

    /// Ends the snapshot: published, or given up.
    fn snap_end(&mut self, c: usize, how: SnapEnd) {
        match how {
            SnapEnd::Published => self.counts.snapshots_published += 1,
            SnapEnd::Abandoned => self.counts.snapshots_abandoned += 1,
            SnapEnd::Superseded => self.counts.snapshots_superseded += 1,
        }
        self.plan.snaps_done += 1;
        self.clients[c].snap = None;
        self.clients[c].work = Work::Idle;
    }

    /// The answer of a replica to the snapshot job's extend or capture.
    fn snap_got_replica(&mut self, c: usize, call: CallId, result: ReplicaResult, now: Instant) {
        let Some(job) = self.clients[c].snap.as_mut() else {
            return;
        };
        if job
            .out
            .as_ref()
            .is_none_or(|o| !o.call || o.tag != call.get())
        {
            return;
        }
        job.out = None;
        match (job.want.clone(), result) {
            (
                SnapWant::Extend,
                ReplicaResult::Extend(
                    ExtendResult::Extended { .. } | ExtendResult::AlreadyExtended { .. },
                ),
            ) => {
                job.want = SnapWant::ReadChain(ReadFor::SealedEnd);
            }
            (SnapWant::Capture, ReplicaResult::Captured(kv)) => {
                job.kv = Some(kv);
                self.snap_step(
                    c,
                    now,
                    SnapStep::Capture,
                    SnapWant::ReadChain(ReadFor::Attempt),
                );
                return;
            }
            _ => {}
        }
        self.snap_kick(c, now);
    }

    /// The answer of a store to a call of the admin or the janitor.
    fn admin_told(&mut self, c: usize, tag: u64, res: AdminRes, now: Instant) {
        match self.clients[c].kind {
            Kind::Admin => self.snap_got_store(c, tag, res, now),
            Kind::Janitor => self.trim_got(c, tag, res, now),
            Kind::Writer | Kind::Reader => {}
        }
    }

    fn snap_got_store(&mut self, c: usize, tag: u64, res: AdminRes, now: Instant) {
        let bug = self.admin_bug;
        let Some(job) = self.clients[c].snap.as_mut() else {
            return;
        };
        if job.out.as_ref().is_none_or(|o| o.call || o.tag != tag) {
            return;
        }
        job.out = None;
        let want = job.want.clone();
        match (want, res) {
            (SnapWant::ReadChain(why), AdminRes::Meta(StoreResponse::Get(Ok(Some(stored))))) => {
                if let Ok(sc) = StoredChain::from_stored(&stored) {
                    self.snap_chain(c, now, why, &sc);
                    return;
                }
            }
            (
                SnapWant::Write(why, _),
                AdminRes::Meta(StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_)))),
            ) => match why {
                WriteFor::Attempt => {
                    self.snap_begin_upload(c, now);
                    return;
                }
                WriteFor::Publish => {
                    self.snap_end(c, SnapEnd::Published);
                    return;
                }
            },
            (SnapWant::Write(why, _), AdminRes::Meta(StoreResponse::PutIfVersion(_))) => {
                job.want = SnapWant::ReadChain(match why {
                    WriteFor::Attempt => ReadFor::Attempt,
                    WriteFor::Publish => ReadFor::Publish,
                });
            }
            (SnapWant::Begin, AdminRes::Snap(SnapResponse::Begin(Ok(up)))) => {
                job.upload = Some(up);
                job.want = SnapWant::Put(1);
            }
            (SnapWant::Put(n), AdminRes::Snap(SnapResponse::PutPart(Ok(())))) => {
                if usize::try_from(n).unwrap_or(0) < job.parts.len() {
                    job.want = SnapWant::Put(n + 1);
                } else if bug == Some(AdminBug::PublishBeforeComplete) {
                    self.snap_step(
                        c,
                        now,
                        SnapStep::Upload,
                        SnapWant::ReadChain(ReadFor::Publish),
                    );
                    return;
                } else {
                    job.want = SnapWant::Complete;
                }
            }
            (SnapWant::Complete, AdminRes::Snap(SnapResponse::Complete(Ok(()))))
            | (SnapWant::Verify, AdminRes::Snap(SnapResponse::Read(Ok(Some(_))))) => {
                self.snap_step(
                    c,
                    now,
                    SnapStep::Upload,
                    SnapWant::ReadChain(ReadFor::Publish),
                );
                return;
            }
            (SnapWant::Complete, AdminRes::Snap(SnapResponse::Complete(Err(_)))) => {
                job.want = SnapWant::Verify;
            }
            (SnapWant::Verify, AdminRes::Snap(SnapResponse::Read(Ok(None)))) => {
                job.want = SnapWant::Complete;
            }
            _ => {}
        }
        self.snap_kick(c, now);
    }

    /// The snapshot job read the chain for `why`.
    fn snap_chain(&mut self, c: usize, now: Instant, why: ReadFor, sc: &StoredChain) {
        let chain = sc.chain();
        let Some(job) = self.clients[c].snap.as_mut() else {
            return;
        };
        let attempt = |id| {
            chain
                .garbage()
                .iter()
                .find(|g| matches!(g.item(), GarbageItem::Snapshot { id: i, .. } if Some(*i) == id))
        };
        match why {
            ReadFor::SealedEnd => {
                let sealed = chain.sealed().iter().find(|s| s.loglet() == job.after);
                if let Some(end) = sealed.map(pulicat_core::SealedSegment::end) {
                    job.p = end;
                    self.snap_step(c, now, SnapStep::Extend, SnapWant::Capture);
                    return;
                }
                job.want = SnapWant::Extend;
            }
            ReadFor::Attempt => {
                if attempt(job.id).is_some() {
                    self.snap_begin_upload(c, now);
                    return;
                }
                if let Ok((next, id)) = chain.with_attempt(wall(now), snapshot_location())
                    && let Ok(req) = sc.replace_request(&next)
                {
                    job.id = Some(id);
                    job.want = SnapWant::Write(WriteFor::Attempt, AdminReq::Meta(req));
                }
            }
            ReadFor::Publish => {
                let Some(m) = job.manifest.clone() else {
                    return;
                };
                match chain.published(&m, wall(now)) {
                    Publish::Done => {
                        self.snap_end(c, SnapEnd::Published);
                        return;
                    }
                    Publish::Next(next) => {
                        if let Ok(req) = sc.replace_request(&next) {
                            job.want = SnapWant::Write(WriteFor::Publish, AdminReq::Meta(req));
                        }
                    }
                    Publish::Abandoned => {
                        self.snap_end(c, SnapEnd::Abandoned);
                        return;
                    }
                    Publish::Superseded => {
                        self.snap_end(c, SnapEnd::Superseded);
                        return;
                    }
                }
            }
        }
        self.snap_kick(c, now);
    }

    /// The attempt is in the chain: cut the captured state into the parts of the object and
    /// start uploading them.
    fn snap_begin_upload(&mut self, c: usize, now: Instant) {
        let Some(job) = self.clients[c].snap.as_mut() else {
            return;
        };
        let (Some(kv), Some(id)) = (job.kv.clone(), job.id) else {
            return;
        };
        let covers = kv.applied();
        let mut writer = SnapshotWriter::new(kv, id, PART_BYTES);
        job.parts = writer.by_ref().collect();
        let (bytes, parts, sum) = writer.finish();
        job.manifest = Some(SnapshotManifest::new(
            id,
            covers,
            snapshot_location(),
            bytes,
            parts,
            sum,
        ));
        self.snap_step(c, now, SnapStep::Attempt, SnapWant::Begin);
    }

    /// The snapshot job: when the next snapshot of the plan is due and nothing else of the
    /// admin's is running, take it. The admin does one job at a time, the extends of the plan
    /// and the snapshots alike, and each snapshot runs these steps with `self.plan.snaps`
    /// giving the pauses:
    /// 1. Extend the current tail with the same configuration through a replica. `P` is the end
    ///    of the sealed segment the extend names as `after`.
    /// 2. Capture a state at or past `P` from a replica; `Q` is its applied position.
    /// 3. Replace the chain, version-checked, with `with_attempt`. On a version mismatch read
    ///    the chain and try again; after an indeterminate answer read it and see whether the
    ///    attempt is there.
    /// 4. Upload the object: begin, one put per part of a `SnapshotWriter` over the captured
    ///    state, then complete. After an unclear answer to the completion, read the object back.
    /// 5. Replace the chain, version-checked, with `published`, and loop: `Done` ends the
    ///    snapshot; `Abandoned` or `Superseded` give it up and the attempt stays garbage.
    ///
    /// Wall time is the sim clock in milliseconds. Every step lives in the client's `snap`, so a
    /// crash loses it and the plan starts the snapshot again.
    fn snapshot_tick(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        if self.clients[c].snap.is_none() {
            let Some(spec) = self.plan.snaps.get(self.plan.snaps_done) else {
                return;
            };
            if now.get() < spec.at {
                return;
            }
            self.clients[c].snap = Some(SnapJob::new(self.plan.snaps_done));
            self.clients[c].work = Work::Snapshot(SnapStep::Extend);
        }
        self.snap_drive(c, now, out);
    }

    /// Sends the janitor's next request, unless one is out.
    fn trim_drive(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        let Some(job) = self.clients[c].trim.as_ref() else {
            return;
        };
        if job
            .out
            .is_some_and(|o| now.get().saturating_sub(o.sent) < RETRY)
        {
            return;
        }
        let req = match &job.want {
            TrimWant::Read | TrimWant::ReadForget => AdminReq::Meta(chain_get_request()),
            TrimWant::Write(_, req) => AdminReq::Meta(req.clone()),
            TrimWant::Delete => match job.items.get(job.item) {
                Some(GarbageItem::Loglet(seg)) => {
                    let layout = LogletLayout::new(seg.loglet(), seg.start());
                    let lo = job
                        .hi
                        .saturating_sub(TRIM_BATCH as u64 - 1)
                        .max(seg.start().get());
                    AdminReq::Trim {
                        config: seg.config().clone(),
                        from: layout.slot_key(LogPos::new(lo)),
                        to: layout.slot_key(LogPos::new(job.hi)),
                    }
                }
                Some(GarbageItem::Snapshot { id, at }) => AdminReq::Snap(SnapRequest::Delete {
                    id: *id,
                    at: at.clone(),
                }),
                None => return,
            },
        };
        let tag = self.call_store(c, req, out);
        if let Some(job) = self.clients[c].trim.as_mut() {
            job.out = Some(Outstanding::store(tag, now));
        }
    }

    fn trim_kick(&mut self, c: usize, now: Instant) {
        let mut out = Vec::new();
        self.trim_drive(c, now, &mut out);
        self.outbox.extend(out);
    }

    /// Points the job at the first batch of the item it deletes next.
    fn trim_item(&mut self, c: usize, item: usize) {
        let Some(job) = self.clients[c].trim.as_mut() else {
            return;
        };
        job.item = item;
        if let Some(GarbageItem::Loglet(seg)) = job.items.get(item) {
            job.hi = seg.end().get();
        }
    }

    fn trim_end(&mut self, c: usize, now: Instant) {
        if let Some(job) = self.clients[c].trim.take() {
            for item in &job.items {
                match item {
                    GarbageItem::Loglet(_) => self.counts.loglets_trimmed += 1,
                    GarbageItem::Snapshot { .. } => self.counts.snapshot_objects_trimmed += 1,
                }
            }
        }
        self.clients[c].work = Work::Idle;
        self.janitor_next = now.get().saturating_add(POLL);
    }

    fn trim_got(&mut self, c: usize, tag: u64, res: AdminRes, now: Instant) {
        let bug = self.admin_bug;
        let grace = if bug == Some(AdminBug::TrimIgnoresGrace) {
            0
        } else {
            GRACE_MS
        };
        let Some(job) = self.clients[c].trim.as_mut() else {
            return;
        };
        if job.out.is_none_or(|o| o.tag != tag) {
            return;
        }
        job.out = None;
        let want = job.want.clone();
        match (want, res) {
            (TrimWant::Read, AdminRes::Meta(StoreResponse::Get(Ok(found)))) => {
                let Some(sc) = found.and_then(|s| StoredChain::from_stored(&s).ok()) else {
                    return self.trim_kick(c, now);
                };
                let items: Vec<GarbageItem> = sc
                    .chain()
                    .due(wall(now), grace)
                    .iter()
                    .map(|g| g.item().clone())
                    .collect();
                if items.is_empty() {
                    self.clients[c].trim = None;
                    self.clients[c].work = Work::Idle;
                    self.janitor_next = now.get().saturating_add(POLL);
                    return;
                }
                job.items = items;
                let marked = sc.chain().marked(&job.items);
                match marked.map(|next| sc.replace_request(&next)) {
                    Some(Ok(req)) if bug != Some(AdminBug::TrimWithoutMark) => {
                        job.want = TrimWant::Write(TrimStep::Mark, req);
                    }
                    _ => {
                        job.want = TrimWant::Delete;
                        self.clients[c].work = Work::Trim(TrimStep::Delete);
                        self.trim_item(c, 0);
                    }
                }
            }
            (
                TrimWant::Write(step, _),
                AdminRes::Meta(StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_)))),
            ) => match step {
                TrimStep::Mark => {
                    job.want = TrimWant::Delete;
                    self.clients[c].work = Work::Trim(TrimStep::Delete);
                    self.trim_item(c, 0);
                }
                _ => return self.trim_end(c, now),
            },
            (TrimWant::Write(step, _), AdminRes::Meta(StoreResponse::PutIfVersion(_))) => {
                job.want = if step == TrimStep::Mark {
                    TrimWant::Read
                } else {
                    TrimWant::ReadForget
                };
            }
            (TrimWant::Delete, AdminRes::Trim(Ok(()))) => {
                let batch_start = match job.items.get(job.item) {
                    Some(GarbageItem::Loglet(seg)) => {
                        let lo = job.hi.saturating_sub(TRIM_BATCH as u64 - 1);
                        (lo > seg.start().get()).then(|| lo.saturating_sub(1))
                    }
                    _ => None,
                };
                self.trim_next(c, batch_start, now);
                return;
            }
            (TrimWant::Delete, AdminRes::Snap(SnapResponse::Delete(Ok(())))) => {
                self.trim_next(c, None, now);
                return;
            }
            (TrimWant::ReadForget, AdminRes::Meta(StoreResponse::Get(Ok(found)))) => {
                let Some(sc) = found.and_then(|s| StoredChain::from_stored(&s).ok()) else {
                    return self.trim_kick(c, now);
                };
                match sc
                    .chain()
                    .forgotten(&job.items)
                    .map(|n| sc.replace_request(&n))
                {
                    Some(Ok(req)) => job.want = TrimWant::Write(TrimStep::Forget, req),
                    _ => return self.trim_end(c, now),
                }
            }
            _ => {}
        }
        self.trim_kick(c, now);
    }

    /// One batch is deleted: go on with the lower keys of the item (`lower` is the next
    /// highest key), or with the next item, or forget them all.
    fn trim_next(&mut self, c: usize, lower: Option<u64>, now: Instant) {
        let Some(job) = self.clients[c].trim.as_mut() else {
            return;
        };
        if let Some(hi) = lower {
            job.hi = hi;
        } else if job.item + 1 < job.items.len() {
            let next = job.item + 1;
            self.trim_item(c, next);
        } else {
            job.want = TrimWant::ReadForget;
            self.clients[c].work = Work::Trim(TrimStep::Forget);
        }
        self.trim_kick(c, now);
    }

    /// The trim job, run by the janitor:
    /// 1. Read the chain and take `due(now, GRACE_MS)`.
    /// 2. Replace the chain, version-checked, with `marked(due items)`.
    /// 3. Delete each item: a loglet's keys `start..=end` (the seal marker included) in the store
    ///    of its configuration, highest first, in runs of at most 50 keys; or the snapshot
    ///    object.
    /// 4. Read the chain and replace it with `forgotten(items)`.
    fn janitor_tick(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        if self.clients[c].trim.is_none() {
            if now.get() < self.janitor_next {
                return;
            }
            self.clients[c].trim = Some(TrimJob::new());
            self.clients[c].work = Work::Trim(TrimStep::Mark);
        }
        self.trim_drive(c, now, out);
    }

    fn admin_tick(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        if self.clients[c].snap.is_some() {
            self.snapshot_tick(c, now, out);
            return;
        }
        if self.plan.round.is_none()
            && let Some(at) = self.plan.at.get(self.plan.done).copied()
            && now.get() >= at
            && let Some(after) = self.tail_now()
        {
            let new = self.configs[(self.plan.done + 1) % 2].clone();
            self.plan.round = Some(Round {
                after,
                new,
                call: None,
                sent: 0,
            });
        }
        let Some(round) = &self.plan.round else {
            self.snapshot_tick(c, now, out);
            return;
        };
        let waited = now.get().saturating_sub(round.sent);
        let due = match round.call {
            Some(_) => waited >= TIMEOUT,
            None => waited >= 20_000_000,
        };
        if !due {
            return;
        }
        let (old, after, new) = (round.call, round.after, round.new.clone());
        let previous = old.and_then(|o| self.calls.get(&o)).map(|i| i.replica);
        if let Some(old) = old {
            self.supersede(old);
        }
        let replica = self.next_replica(previous);
        let what = What::Extend {
            round: self.plan.done,
            after,
        };
        let call = self.issue(
            c,
            replica,
            ReplicaRequest::Extend { after, new },
            what,
            replica,
            0,
            now,
            out,
        );
        if let Some(round) = self.plan.round.as_mut() {
            round.call = Some(call);
            round.sent = now.get();
        }
    }

    /// What a client does with an answer.
    fn told(
        &mut self,
        call: CallId,
        replica: ReplicaId,
        immediate: bool,
        result: ReplicaResult,
        now: Instant,
    ) {
        let Some(info) = self.calls.get_mut(&call) else {
            return;
        };
        info.answered = true;
        let info = info.clone();
        let c = usize::from(info.client);
        match (&info.what, result) {
            (What::Txn(id), ReplicaResult::Txn(outcome)) => {
                self.ledger.txn_told(TxnTold {
                    replica,
                    txn: *id,
                    outcome: outcome.clone(),
                    at: now,
                });
                if immediate {
                    self.counts.dedup_immediate += 1;
                    self.counts.retry_dedup +=
                        u64::from(info.attempt > 0 && info.replica != info.first_replica);
                }
                let Some(p) = self.clients[c].txns.remove(id) else {
                    return;
                };
                // The client stops waiting for its other calls for this transaction.
                for other in self.calls.values_mut() {
                    if matches!(&other.what, What::Txn(t) if t == id) && other.client == info.client
                    {
                        other.superseded = true;
                    }
                }
                match outcome {
                    TxnOutcome::Committed { version, .. } => {
                        self.counts.committed += 1;
                        let client = &mut self.clients[c];
                        client.last_commit = client.last_commit.max(Some(version.pos()));
                        for op in p.txn.ops() {
                            match op {
                                Op::Put { key, .. } => {
                                    client.known.insert(key.clone(), version);
                                }
                                Op::Delete { key, .. } => {
                                    client.known.remove(key);
                                }
                                Op::Check { .. } => {}
                                Op::Append {
                                    key, also, put_if, ..
                                } => {
                                    let mut keys = vec![key.as_key().clone()];
                                    keys.extend(also.iter().map(|(c, _)| c.as_key().clone()));
                                    keys.extend(put_if.iter().map(|p| p.key.clone()));
                                    for k in keys {
                                        client.known.insert(k, version);
                                    }
                                }
                            }
                        }
                    }
                    TxnOutcome::Aborted { .. } => self.counts.aborted += 1,
                }
            }
            (What::Txn(id), ReplicaResult::Refused(Refusal::TooLarge)) => {
                self.counts.too_large += 1;
                self.clients[c].txns.remove(id);
                for other in self.calls.values_mut() {
                    if matches!(&other.what, What::Txn(t) if t == id) {
                        other.superseded = true;
                    }
                }
            }
            (What::Txn(id), ReplicaResult::Refused(Refusal::Unavailable)) => {
                self.counts.unavailable_txn += 1;
                if let Some(p) = self.clients[c].txns.get_mut(id)
                    && p.call == call
                {
                    p.now = true;
                }
            }
            (
                What::Read { consistency, keys },
                result @ (ReplicaResult::Got { .. } | ReplicaResult::GotMany { .. }),
            ) => {
                let (at, found) = match result {
                    ReplicaResult::Got { at, found } => (at, vec![found]),
                    ReplicaResult::GotMany { at, found } => (at, found),
                    _ => return,
                };
                match consistency {
                    ReadConsistency::Stale => self.counts.stale += 1,
                    ReadConsistency::Linearizable => self.counts.linearizable += 1,
                    ReadConsistency::AtLeast(_) => {
                        self.counts.at_least += 1;
                        self.counts.at_least_waited += u64::from(!immediate);
                    }
                }
                let client = &mut self.clients[c];
                for (key, f) in keys.iter().zip(&found) {
                    if let Some((v, _)) = f {
                        client.known.insert(key.clone(), *v);
                    }
                }
                client.reads.retain(|r| r.keys != *keys || r.call != call);
                self.ledger.read_told(ReadTold {
                    replica,
                    consistency: *consistency,
                    started: info.sent,
                    told: now,
                    at,
                    keys: keys.clone(),
                    found,
                });
            }
            (What::Scan { consistency, scan }, ReplicaResult::Scanned { at, items, cursor }) => {
                match consistency {
                    ReadConsistency::Stale => self.counts.stale += 1,
                    ReadConsistency::Linearizable => self.counts.linearizable += 1,
                    ReadConsistency::AtLeast(_) => {
                        self.counts.at_least += 1;
                        self.counts.at_least_waited += u64::from(!immediate);
                    }
                }
                let client = &mut self.clients[c];
                client.reads.retain(|r| r.call != call);
                client.resume = cursor.clone().map(|k| (scan.prefix().clone(), k));
                let told = ReadTold {
                    replica,
                    consistency: *consistency,
                    started: info.sent,
                    told: now,
                    at,
                    keys: Vec::new(),
                    found: Vec::new(),
                };
                let page = ScanPage {
                    scan: scan.clone(),
                    items,
                    cursor,
                };
                self.ledger.scan_told(told, page);
            }
            (What::Read { .. } | What::Scan { .. }, ReplicaResult::Refused(_)) => {
                self.counts.unavailable_read += 1;
                self.clients[c].reads.retain(|r| r.call != call);
            }
            (What::Extend { round, after }, ReplicaResult::Extend(result))
                if *round == self.plan.done =>
            {
                match result {
                    ExtendResult::Extended { .. } => self.counts.extended += 1,
                    ExtendResult::AlreadyExtended { .. } => self.counts.already += 1,
                    // Another extend, such as one a stalled replica held back from an admin
                    // that has crashed since, got in first. That is fine as long as `after`
                    // really is no longer the tail; the round starts again from the chain.
                    ExtendResult::Diverged { .. }
                        if self
                            .chain_now()
                            .is_some_and(|c| c.tail().loglet() != *after) =>
                    {
                        if self.plan.round.as_ref().is_some_and(|r| r.after == *after) {
                            self.plan.round = None;
                        }
                        return;
                    }
                    ExtendResult::Diverged { .. } | ExtendResult::Exhausted => {
                        self.bad_extend = Some(result);
                    }
                }
                for other in self.calls.values_mut() {
                    if matches!(&other.what, What::Extend { round: r, .. } if r == round) {
                        other.superseded = true;
                    }
                }
                self.plan.round = None;
                self.plan.done += 1;
            }
            (What::Extend { round, .. }, ReplicaResult::Refused(_)) if *round == self.plan.done => {
                if let Some(r) = self.plan.round.as_mut()
                    && r.call == Some(call)
                {
                    r.call = None;
                    r.sent = now.get();
                }
            }
            (What::SnapExtend | What::SnapCapture, result) => {
                self.snap_got_replica(c, call, result, now);
            }
            _ => {}
        }
    }

    /// Notes a write that landed in a loglet the chain had already dropped: that loglet's keys
    /// were deleted, or are being, and nothing may write there again.
    fn note_write(&mut self, loglet: LogletId, chain: &Chain, reply: &VirtualMsg, now: Instant) {
        let written = matches!(
            reply,
            VirtualMsg::FromLoglet {
                resp: StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_))),
                ..
            }
        );
        let first = chain
            .segments()
            .next()
            .map(pulicat_core::SegmentRef::loglet);
        if written && first.is_some_and(|f| loglet < f) && self.unsafe_write.is_none() {
            self.unsafe_write = Some(format!(
                "a write landed in loglet {loglet:?} at {now:?}, below the chain's first loglet {first:?}"
            ));
        }
    }

    /// Serves one call of the admin or the janitor to a store. A deletion is checked against
    /// the chain as it is at that moment before it is applied.
    fn admin_call(&mut self, req: AdminReq, now: Instant) -> AdminRes {
        match req {
            AdminReq::Meta(req) => match self.stores.store_for(&VirtualDest::Meta) {
                Some(store) => AdminRes::Meta(store.handle(req)),
                None => AdminRes::Trim(Err(WriteError::Unavailable)),
            },
            AdminReq::Trim { config, from, to } => {
                self.check_trim(&config, &from, &to, now);
                let result = match self.stores.store_for(&VirtualDest::Loglet(config)) {
                    Some(store) => store
                        .delete_run(&from, &to)
                        .map(|_| ())
                        .map_err(|e| match e {
                            TrimError::Throttled => WriteError::Throttled,
                            _ => WriteError::Unavailable,
                        }),
                    None => Err(WriteError::Unavailable),
                };
                AdminRes::Trim(result)
            }
            AdminReq::Snap(req) => {
                if let SnapRequest::Delete { id, at } = &req {
                    self.check_snapshot_delete(*id, at, now);
                }
                AdminRes::Snap(self.snaps.handle(req))
            }
        }
    }

    /// Records the first deletion that breaks a rule.
    fn unsafe_delete(&mut self, what: String) {
        if self.unsafe_delete.is_none() {
            self.unsafe_delete = Some(what);
        }
    }

    /// The rules for deleting keys of a loglet, for every key a run would remove: the chain does
    /// not list the key, the chain holds the loglet as garbage that was marked as being deleted
    /// before, and the garbage is at least `GRACE_MS` old.
    fn check_trim(&mut self, config: &LogletConfig, from: &StoreKey, to: &StoreKey, now: Instant) {
        let Some(chain) = self.chain_now() else {
            return;
        };
        let keys = self
            .stores
            .loglet_store(config)
            .map(|s| s.keys_between(from, to))
            .unwrap_or_default();
        for key in keys {
            let Some((loglet, pos)) = key.slot() else {
                continue;
            };
            let listed = chain
                .segments()
                .any(|s| s.loglet() == loglet && s.end().is_none_or(|end| pos <= end));
            if listed {
                self.unsafe_delete(format!("deleted {pos:?} of listed loglet {loglet:?}"));
                return;
            }
            let item = chain
                .garbage()
                .iter()
                .find(|g| matches!(g.item(), GarbageItem::Loglet(seg) if seg.loglet() == loglet));
            let why = match item {
                None => Some("is not garbage"),
                Some(g) if !g.deleting() => Some("was not marked as being deleted"),
                Some(g) if g.since().get() + GRACE_MS > wall(now).get() => {
                    Some("is inside the grace")
                }
                Some(_) => None,
            };
            if let Some(why) = why {
                self.unsafe_delete(format!("deleted {pos:?} of loglet {loglet:?}, which {why}"));
                return;
            }
        }
    }

    /// The same rules for deleting the object of snapshot `id`.
    fn check_snapshot_delete(
        &mut self,
        id: pulicat_core::SnapshotId,
        at: &SnapshotLocation,
        now: Instant,
    ) {
        if !self.snaps.holds(id, at) || !self.deleted.insert(id) {
            return;
        }
        let Some(chain) = self.chain_now() else {
            return;
        };
        if chain.snapshot().is_some_and(|m| m.id() == id) {
            self.unsafe_delete(format!("deleted the published snapshot {id:?}"));
            return;
        }
        let item = chain
            .garbage()
            .iter()
            .find(|g| matches!(g.item(), GarbageItem::Snapshot { id: i, .. } if *i == id));
        let why = match item {
            None => Some("is not garbage"),
            Some(g) if !g.deleting() => Some("was not marked as being deleted"),
            Some(g) if g.since().get() + GRACE_MS > wall(now).get() => Some("is inside the grace"),
            Some(_) => None,
        };
        if let Some(why) = why {
            self.unsafe_delete(format!("deleted snapshot {id:?}, which {why}"));
        }
    }

    /// Routes what replica `i` sent: answers to the calling clients, store calls to the stores.
    fn route(
        &mut self,
        i: usize,
        out: Outbox<ReplicaMsg, ReplicaDest>,
        in_reply_to: Option<CallId>,
    ) -> Outbox<Msg, Addr> {
        let replica = self.replicas[i].id();
        let mut bus = Vec::new();
        for (msg, dest) in out {
            match (dest, msg) {
                (ReplicaDest::Caller, ReplicaMsg::Done { call, result }) => {
                    let immediate = in_reply_to == Some(call);
                    if !immediate {
                        self.ledger
                            .answer_sent_later(replica, self.incarnations[i], call);
                    }
                    let to = Addr::Client(client_of(call));
                    bus.push((
                        Msg::Done {
                            call,
                            replica,
                            immediate,
                            result,
                        },
                        to,
                    ));
                }
                (ReplicaDest::Log(dest), ReplicaMsg::Log(msg)) => {
                    let from = u8::try_from(i).unwrap_or(0);
                    bus.push((Msg::ToStore { from, dest, msg }, Addr::Stores));
                }
                _ => {}
            }
        }
        bus
    }
}

impl World for Cluster {
    type Msg = Msg;
    type Addr = Addr;

    fn addrs(&self) -> Vec<Addr> {
        let mut all = self.crashable();
        all.push(Addr::Stores);
        all
    }

    fn crashable(&self) -> Vec<Addr> {
        let replicas = (0..u8::try_from(self.replicas.len()).unwrap_or(0)).map(Addr::Replica);
        let clients = (0..u8::try_from(self.clients.len()).unwrap_or(0)).map(Addr::Client);
        replicas.chain(clients).collect()
    }

    fn stallable(&self) -> Vec<Addr> {
        (0..u8::try_from(self.replicas.len()).unwrap_or(0))
            .map(Addr::Replica)
            .collect()
    }

    fn take_stalls(&mut self) -> Vec<(Addr, u64)> {
        std::mem::take(&mut self.stalls)
    }

    fn crash(&mut self, addr: Addr) {
        match addr {
            Addr::Replica(i) => {
                self.counts.replica_crash_mid_snapshot += u64::from(self.snapshot_in_flight());
                self.incarnations[usize::from(i)] += 1;
                let old = &self.replicas[usize::from(i)];
                self.counts.ignored_calls += old.ignored_calls();
                self.counts.busy_retries += old.busy_retries();
                self.counts.paged_on += old.log().stats().paged_on;
                let fresh = self.spawn(i);
                self.replicas[usize::from(i)] = fresh;
            }
            Addr::Client(i) => {
                let client = &mut self.clients[usize::from(i)];
                match client.work {
                    Work::Snapshot(step) => self.counts.admin_crash_snap[step as usize] += 1,
                    Work::Trim(step) => self.counts.janitor_crash_trim[step as usize] += 1,
                    Work::Idle => {}
                }
                *client = Client {
                    seq: client.seq,
                    ..Client::new(client.kind)
                };
                for info in self.calls.values_mut().filter(|c| c.client == i) {
                    if !info.answered && !info.superseded {
                        info.lost = true;
                    }
                }
                if let Some(round) = self.plan.round.as_mut()
                    && self.clients[usize::from(i)].kind == Kind::Admin
                {
                    round.call = None;
                    round.sent = 0;
                }
            }
            Addr::Stores => {}
        }
    }

    fn receive(&mut self, to: Addr, msg: Msg, now: Instant) -> Outbox<Msg, Addr> {
        match (to, msg) {
            (Addr::Replica(i), Msg::Call { call, req }) => {
                let submit = matches!(req, ReplicaRequest::Submit(_));
                let out =
                    self.replicas[usize::from(i)].receive(ReplicaMsg::Call { call, req }, now);
                let sent = self.route(usize::from(i), out, Some(call));
                self.reload_if_lost(usize::from(i));
                let answered = sent
                    .iter()
                    .any(|(m, _)| matches!(m, Msg::Done { call: c, .. } if *c == call));
                let replica = self.replicas[usize::from(i)].id();
                let incarnation = self.incarnations[usize::from(i)];
                self.ledger
                    .call_delivered(replica, incarnation, call, submit, answered);
                sent
            }
            (Addr::Replica(i), Msg::FromStore(m)) => {
                let out = self.replicas[usize::from(i)].receive(ReplicaMsg::Log(m), now);
                let sent = self.route(usize::from(i), out, None);
                self.reload_if_lost(usize::from(i));
                sent
            }
            (
                Addr::Client(_),
                Msg::Done {
                    call,
                    replica,
                    immediate,
                    result,
                },
            ) => {
                self.told(call, replica, immediate, result, now);
                std::mem::take(&mut self.outbox)
            }
            (Addr::Stores, Msg::ToStore { from, dest, msg }) => {
                if now.get() >= self.horizon.quiet {
                    self.set_faults(false);
                }
                let landed = match &msg {
                    VirtualMsg::ToLoglet {
                        loglet,
                        req: StoreRequest::PutIfAbsent { .. },
                        ..
                    } => Some(*loglet),
                    _ => None,
                };
                let chain = landed.and(self.chain_now());
                let Some(store) = self.stores.store_for(&dest) else {
                    return Vec::new();
                };
                let reply = match msg {
                    VirtualMsg::ToMeta { id, req } => VirtualMsg::FromMeta {
                        id,
                        resp: store.handle(req),
                    },
                    VirtualMsg::ToLoglet { loglet, id, req } => VirtualMsg::FromLoglet {
                        loglet,
                        id,
                        resp: store.handle(req),
                    },
                    _ => return Vec::new(),
                };
                if let (Some(loglet), Some(chain)) = (landed, chain) {
                    self.note_write(loglet, &chain, &reply, now);
                }
                vec![(Msg::FromStore(reply), Addr::Replica(from))]
            }
            (Addr::Stores, Msg::AdminCall { admin, tag, req }) => {
                if now.get() >= self.horizon.quiet {
                    self.set_faults(false);
                }
                let res = self.admin_call(req, now);
                vec![(Msg::AdminDone { tag, res }, Addr::Client(admin))]
            }
            (Addr::Client(c), Msg::AdminDone { tag, res }) => {
                self.admin_told(usize::from(c), tag, res, now);
                std::mem::take(&mut self.outbox)
            }
            _ => Vec::new(),
        }
    }

    fn tick(&mut self, to: Addr, now: Instant) -> Outbox<Msg, Addr> {
        match to {
            Addr::Replica(i) => {
                let out = self.replicas[usize::from(i)].tick(now);
                let sent = self.route(usize::from(i), out, None);
                self.reload_if_lost(usize::from(i));
                sent
            }
            Addr::Client(i) => self.client_tick(usize::from(i), now),
            Addr::Stores => Vec::new(),
        }
    }
}

struct Invariants {
    history: ChainHistory,
    /// The committed log, in position order, read from the stores.
    log: Vec<(LogPos, DataEntry)>,
    watch: ReplicaWatch,
    /// Stores, ledger and applied positions at the last check.
    last: Option<(u64, usize, Vec<(ReplicaId, LogPos)>)>,
    events: u64,
    /// The largest stored entry, in bytes.
    largest: usize,
    /// The id of the last published snapshot whose object was checked.
    verified: Option<pulicat_core::SnapshotId>,
    /// How many of the world's loads were checked.
    loads_seen: usize,
}

fn violated(v: ReplicaViolation) -> Violation {
    Violation(format!("{:?} at {:?} pos {:?}", v.kind, v.replica, v.pos))
}

impl Invariants {
    fn new() -> Self {
        Self {
            history: ChainHistory::new(),
            log: Vec::new(),
            watch: ReplicaWatch::new(DEDUP_WINDOW),
            last: None,
            events: 0,
            largest: 0,
            verified: None,
            loads_seen: 0,
        }
    }

    /// The state of the reference model with every entry below `covers` applied; the log read so
    /// far must reach that far.
    fn model_at(&self, covers: LogPos) -> Result<RefModel, Violation> {
        if covers.get() > self.log.len() as u64 {
            return Err(Violation(format!(
                "a state covers {covers:?} but only {} entries were committed",
                self.log.len()
            )));
        }
        Ok(RefModel::replay(&self.log, covers, DEDUP_WINDOW))
    }

    /// The chain's published snapshot, once per snapshot: its object exists and is complete, is
    /// as large as the manifest says, decodes, and holds the reference model's state at the
    /// position it covers. Publishing before the upload completed fails the first of these.
    fn check_published(&mut self, world: &Cluster) -> Result<(), Violation> {
        let Some(m) = self
            .history
            .latest()
            .and_then(|c| c.chain().snapshot().cloned())
        else {
            return Ok(());
        };
        if self.verified == Some(m.id()) {
            return Ok(());
        }
        let Some(parts) = world.snaps.object(m.id(), m.at()) else {
            return Err(Violation(format!(
                "snapshot {:?} is published but its object is not complete in the store",
                m.id()
            )));
        };
        let bytes: usize = parts.iter().map(Vec::len).sum();
        if bytes as u64 != m.bytes() || parts.len() as u64 != u64::from(m.parts()) {
            return Err(Violation(format!(
                "snapshot {:?}: manifest says {} bytes in {} parts, the object has {bytes} in {}",
                m.id(),
                m.bytes(),
                m.parts(),
                parts.len()
            )));
        }
        let mut reader = SnapshotReader::new(&m);
        for part in parts {
            reader
                .push(part)
                .map_err(|e| Violation(format!("snapshot {:?} part: {e:?}", m.id())))?;
        }
        let kv = reader
            .finish()
            .map_err(|e| Violation(format!("snapshot {:?}: {e:?}", m.id())))?;
        if kv.applied() != m.covers() || !self.model_at(m.covers())?.agrees(&kv) {
            return Err(Violation(format!(
                "snapshot {:?} differs from the reference model at {:?}",
                m.id(),
                m.covers()
            )));
        }
        self.verified = Some(m.id());
        Ok(())
    }

    /// Every state a replica started from because of a snapshot equals the reference model's
    /// state at the position the snapshot covers.
    fn check_loads(&mut self, world: &Cluster) -> Result<(), Violation> {
        for load in world.loads.iter().skip(self.loads_seen) {
            if load.state.applied() != load.covers
                || !self.model_at(load.covers)?.agrees(&load.state)
            {
                return Err(Violation(format!(
                    "replica {:?} started from a state that differs from the model at {:?}",
                    load.replica, load.covers
                )));
            }
        }
        self.loads_seen = world.loads.len();
        Ok(())
    }

    /// Reads the committed entries the stores hold beyond those already known: from position
    /// zero, each entry from the loglet the latest chain assigns its position to, stopping at
    /// the first position with no data entry.
    fn refresh_log(&mut self, world: &Cluster) -> Result<(), Violation> {
        self.history
            .observe(world.stores.meta().peek(&chain_key()))
            .map_err(|v| Violation(format!("{v:?}")))?;
        let Some(chain) = self.history.latest().map(StoredChain::chain) else {
            return Ok(());
        };
        loop {
            let next = LogPos::new(u64::try_from(self.log.len()).unwrap_or(0));
            if next < chain.first_readable() {
                return Err(Violation(format!(
                    "the chain no longer reads below {:?} but the log was read only to {next:?}",
                    chain.first_readable()
                )));
            }
            let Some(seg) = chain.locate(next) else { break };
            let slot = LogletLayout::new(seg.loglet(), seg.start()).slot_key(next);
            let item = world
                .stores
                .loglet_store(seg.config())
                .and_then(|s| s.peek(&slot));
            let Some(item) = item else { break };
            let bytes = item.value().as_bytes();
            if bytes.len() > MAX_ENTRY_BYTES {
                return Err(Violation(format!(
                    "entry at {next:?} holds {} bytes",
                    bytes.len()
                )));
            }
            self.largest = self.largest.max(bytes.len());
            match decode_entry(bytes) {
                Ok(EntryV::V1(Entry::Data(data))) => self.log.push((next, data)),
                Ok(EntryV::V1(Entry::Seal)) => break,
                Err(_) => return Err(Violation(format!("undecodable entry at {next:?}"))),
            }
        }
        Ok(())
    }

    fn views(world: &Cluster) -> Vec<ReplicaView<'_>> {
        world
            .replicas
            .iter()
            .map(|r| ReplicaView {
                replica: r.id(),
                state: r.state(),
            })
            .collect()
    }

    /// The checks that look at whole logs and ledgers, which are too slow to run on every event.
    fn full(&self, world: &Cluster) -> Result<(), ReplicaViolation> {
        let mut snapshot = ReplicaSnapshot::new(&self.log, DEDUP_WINDOW);
        for view in Self::views(world) {
            snapshot.add_view(view);
        }
        matches_reference(&snapshot, &world.ledger)?;
        commits_at_most_once(&snapshot, &world.ledger)?;
        replicas_converge(&snapshot)
    }
}

impl Checker<Cluster> for Invariants {
    fn check(
        &mut self,
        world: &Cluster,
        _: &Event<Msg, Addr>,
        _: Instant,
    ) -> Result<(), Violation> {
        if let Some(r) = world.bad_extend {
            return Err(Violation(format!("admin extend answered {r:?}")));
        }
        if let Some(what) = world.unsafe_delete.as_ref().or(world.unsafe_write.as_ref()) {
            return Err(Violation(what.clone()));
        }
        answered_once(&world.ledger).map_err(violated)?;
        self.events += 1;
        let writes = world.stores.writes();
        let applied: Vec<_> = world
            .replicas
            .iter()
            .map(|r| (r.id(), r.state().applied()))
            .collect();
        let now = (writes, world.ledger.records(), applied);
        let periodic = self.events.is_multiple_of(2048);
        let prev = self.last.replace(now.clone());
        if prev.as_ref().is_none_or(|p| p.0 != writes) {
            self.refresh_log(world)?;
            self.check_published(world)?;
        }
        self.check_loads(world)?;
        let applied_moved = prev.as_ref().map(|p| &p.2) != Some(&now.2);
        if prev.as_ref() == Some(&now) && !periodic {
            return Ok(());
        }
        let views = Self::views(world);
        let ledger = &world.ledger;
        self.watch
            .against_model(&self.log, &views, ledger)
            .map_err(violated)?;
        self.watch.outcomes(ledger).map_err(violated)?;
        self.watch.linearizable(ledger).map_err(violated)?;
        self.watch.at_least(ledger).map_err(violated)?;
        self.watch.stale(ledger).map_err(violated)?;
        if periodic {
            self.full(world).map_err(violated)?;
        } else if applied_moved {
            let mut snapshot = ReplicaSnapshot::new(&self.log, DEDUP_WINDOW);
            for v in &views {
                snapshot.add_view(*v);
            }
            replicas_converge(&snapshot).map_err(violated)?;
        }
        Ok(())
    }
}

fn seed_count() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(150)
}

fn config(h: Horizon) -> SimConfig {
    SimConfig {
        max_events: 3_000_000,
        max_time: h.max,
        drop_ppm: 20_000,
        dup_ppm: 20_000,
        delay_ppm: 30_000,
        extra_delay_max: EXTRA_DELAY,
        max_delay: MAX_DELAY,
        crash_ppm: 8_000,
        down_min: 20_000_000,
        down_max: 80_000_000,
        faults_until: h.quiet,
        // A stall is often longer than the grace, so a replica can wake up to find the loglet it
        // last knew about deleted.
        stall_ppm: if h.snapshots { 1_500 } else { 0 },
        stall_min: 400_000_000,
        stall_max: 1_200_000_000,
        stall_until: h.max / 10 * 4,
        ..SimConfig::default()
    }
}

/// How often a listing with more items than it returns is cut short, in parts per million.
const SHORT_PAGE_PPM: u32 = 150_000;

fn store_faults() -> StoreFaults {
    StoreFaults {
        write_unavailable_ppm: 30_000,
        write_throttled_ppm: 30_000,
        write_indeterminate_ppm: 60_000,
        read_unavailable_ppm: 20_000,
        read_throttled_ppm: 20_000,
        overwrite_ppm: 0,
    }
}

fn snapshot_faults() -> SnapshotFaults {
    SnapshotFaults {
        write_unavailable_ppm: 30_000,
        write_indeterminate_ppm: 60_000,
        read_unavailable_ppm: 20_000,
    }
}

/// Two snapshots, starting at increasing random times between 4% and 15% of the run. The first
/// one, in four runs of ten, pauses after an early step for longer than the grace.
fn snapshot_plan(seed: u64, h: Horizon) -> Vec<SnapSpec> {
    if !takes_snapshots(seed) {
        return Vec::new();
    }
    let mut rng = Rng::new(sub_seed(seed ^ 0x54a9));
    let mut at: Vec<u64> = (0..2)
        .map(|_| rng.range(h.max / 100 * 4, h.max / 100 * 15))
        .collect();
    at.sort_unstable();
    let steps = [SnapStep::Capture, SnapStep::Attempt, SnapStep::Upload];
    let pause = rng.chance(400_000).then(|| {
        let step = steps[usize::try_from(rng.below(3)).unwrap_or(0)];
        (
            step,
            rng.range(
                GRACE_MS * 1_000_000 + 100_000_000,
                GRACE_MS * 1_000_000 + 250_000_000,
            ),
        )
    });
    at.into_iter()
        .enumerate()
        .map(|(i, at)| SnapSpec {
            at,
            pause: if i == 0 { pause } else { None },
            stall: rng.chance(900_000).then(|| {
                rng.range(
                    GRACE_MS * 1_000_000 + 700_000_000,
                    GRACE_MS * 1_000_000 + 1_100_000_000,
                )
            }),
        })
        .collect()
}

/// One or two extends, at increasing random times between 5% and 40% of the run.
fn extend_plan(seed: u64, h: Horizon) -> Vec<u64> {
    let mut rng = Rng::new(sub_seed(seed ^ 0xe47e));
    let count = 1 + rng.below(2);
    let mut at: Vec<u64> = (0..count)
        .map(|_| rng.range(h.max / 20, h.max / 10 * 4))
        .collect();
    at.sort_unstable();
    at
}

struct Outcome {
    report: RunReport,
    late: Option<String>,
    counts: Counts,
    short_pages: u64,
    model: RefStats,
    entries: u64,
    txns_in_entries: u64,
    multi: u64,
    largest: usize,
    unanswered: u64,
    detail: Vec<String>,
    superseded: u64,
    lost: u64,
    unanswered_quiet: u64,
    planned: usize,
    extends_done: usize,
    snaps_planned: usize,
    snaps_done: usize,
    /// Pieces of garbage still in the chain long after they were due.
    stale_garbage: usize,
    /// Snapshot objects in the store that the chain neither publishes nor lists as garbage.
    orphans: usize,
    segments: usize,
    replicas_crashed: u32,
    replayed: u32,
    converged: bool,
    drained: bool,
}

fn run_seed(seed: u64, bug: Planted) -> Outcome {
    let replicas = 3 + u8::try_from(seed % 3).unwrap_or(0);
    let writers = 4 + u8::try_from(seed / 3 % 3).unwrap_or(0);
    let readers = 2 + u8::try_from(seed / 9 % 2).unwrap_or(0);
    let horizon = Horizon::of(takes_snapshots(seed));
    let plan = extend_plan(seed, horizon);
    let planned = plan.len();
    let snaps = snapshot_plan(seed, horizon);
    let snaps_planned = snaps.len();
    let mut world = Cluster::new(seed, replicas, writers, readers, plan, snaps, horizon, bug);
    world.set_faults(true);
    let mut checker = Invariants::new();
    let report = run(seed, &config(horizon), &mut world, &mut checker);
    for r in &world.replicas {
        world.counts.ignored_calls += r.ignored_calls();
        world.counts.busy_retries += r.busy_retries();
        world.counts.paged_on += r.log().stats().paged_on;
    }
    let late = if report.failure.is_none() {
        checker
            .full(&world)
            .err()
            .map(|v| format!("{:?} at {:?} pos {:?}", v.kind, v.replica, v.pos))
    } else {
        None
    };
    let end = LogPos::new(u64::try_from(checker.log.len()).unwrap_or(0));
    let live = |i: &&Replica| i.state().applied() == end;
    let unanswered = |quiet: bool| {
        world
            .calls
            .values()
            .filter(|c| !c.answered && !c.superseded && !c.lost)
            .filter(|c| !quiet || c.sent.get() >= horizon.quiet)
            .count() as u64
    };
    Outcome {
        late,
        counts: world.counts,
        short_pages: world.stores.short_pages(),
        model: checker.watch.stats(),
        entries: checker.log.len() as u64,
        txns_in_entries: checker.log.iter().map(|(_, e)| e.txns().len() as u64).sum(),
        multi: checker
            .log
            .iter()
            .filter(|(_, e)| e.txns().len() > 1)
            .count() as u64,
        largest: checker.largest,
        unanswered: unanswered(false),
        detail: world
            .calls
            .iter()
            .filter(|(_, c)| !c.answered && !c.superseded && !c.lost)
            .map(|(k, c)| format!("{k:?} {c:?}"))
            .collect(),
        unanswered_quiet: unanswered(true),
        superseded: world
            .calls
            .values()
            .filter(|c| c.superseded && !c.answered)
            .count() as u64,
        lost: world.calls.values().filter(|c| c.lost).count() as u64,
        planned,
        extends_done: world.plan.done,
        snaps_planned,
        snaps_done: world.plan.snaps_done,
        stale_garbage: checker.history.latest().map_or(0, |c| {
            let end = wall(report.final_time).get();
            let overdue =
                |g: &&pulicat_core::Garbage| g.since().get() + GRACE_MS + STALE_SLACK_MS <= end;
            c.chain().garbage().iter().filter(overdue).count()
        }),
        orphans: checker.history.latest().map_or(0, |c| {
            let chain = c.chain();
            let listed = |id| {
                chain.snapshot().is_some_and(|m| m.id() == id)
                    || chain.garbage().iter().any(
                        |g| matches!(g.item(), GarbageItem::Snapshot { id: i, .. } if *i == id),
                    )
            };
            world.snaps.object_ids().filter(|id| !listed(*id)).count()
        }),
        segments: checker
            .history
            .latest()
            .map_or(0, |c| c.chain().sealed().len() + 1),
        replicas_crashed: world.incarnations.iter().filter(|n| **n > 0).count() as u32,
        replayed: world
            .replicas
            .iter()
            .zip(&world.incarnations)
            .filter(|(r, n)| **n > 0 && live(r) && end.get() > 0)
            .count() as u32,
        converged: world.replicas.iter().all(|r| live(&r)),
        drained: world
            .replicas
            .iter()
            .all(|r| r.queued() == 0 && r.waiting_reads() == 0 && r.pending_txns() == 0),
        report,
    }
}

/// Runs each seed of one parity twice and requires the same trace hash, event count, final
/// time, fault counts, client counts and log length. The two halves are separate tests so the
/// test runner can run them side by side.
fn deterministic_seeds(parity: u64) {
    for seed in (parity..seed_count()).step_by(2) {
        let (a, b) = (run_seed(seed, Planted::None), run_seed(seed, Planted::None));
        let key = |o: &Outcome| {
            (
                o.report.hash,
                o.report.event_count,
                o.report.final_time,
                o.report.faults,
                format!("{:?}", o.counts),
                o.entries,
            )
        };
        assert_eq!(key(&a), key(&b), "seed {seed}");
    }
}

#[test]
fn faulty_runs_are_deterministic_even_seeds() {
    deterministic_seeds(0);
}

#[test]
fn faulty_runs_are_deterministic_odd_seeds() {
    deterministic_seeds(1);
}

fn add_model(total: &mut RefStats, s: &RefStats) {
    total.add(s);
}

#[test]
fn correct_replicas_hold_and_complete() {
    let n = seed_count();
    let mut faults = FaultCounts::default();
    let (mut counts, mut model) = (Counts::default(), RefStats::default());
    let (mut entries, mut txns, mut multi, mut events) = (0u64, 0u64, 0u64, 0u64);
    let (mut largest, mut big, mut short_pages) = (0usize, 0u64, 0u64);
    let (mut superseded, mut lost, mut crash_seeds, mut replay_seeds) = (0u64, 0u64, 0u64, 0u64);
    let (mut segments2, mut extends, mut planned) = (0u64, 0usize, 0usize);
    for seed in 0..n {
        let o = run_seed(seed, Planted::None);
        assert!(
            o.report.failure.is_none(),
            "seed {seed}: {:?}",
            o.report.failure
        );
        assert!(o.late.is_none(), "seed {seed}: {:?}", o.late);
        assert_eq!(o.report.stop, Stop::MaxTime, "seed {seed}");
        assert_eq!(
            o.unanswered, 0,
            "seed {seed}: calls left unanswered {:#?}",
            o.detail
        );
        assert_eq!(o.unanswered_quiet, 0, "seed {seed}");
        assert_eq!(
            o.extends_done, o.planned,
            "seed {seed}: extend did not finish"
        );
        assert!(
            o.converged,
            "seed {seed}: replicas did not reach the end of the log"
        );
        assert!(o.drained, "seed {seed}: queues or waiting reads left");
        faults.dropped += o.report.faults.dropped;
        faults.duplicated += o.report.faults.duplicated;
        faults.crashed += o.report.faults.crashed;
        faults.delayed += o.report.faults.delayed;
        faults.lost_while_down += o.report.faults.lost_while_down;
        let c = &o.counts;
        counts.submitted += c.submitted;
        counts.retargets += c.retargets;
        counts.reads_issued += c.reads_issued;
        counts.read_retargets += c.read_retargets;
        counts.dedup_immediate += c.dedup_immediate;
        counts.retry_dedup += c.retry_dedup;
        counts.too_large += c.too_large;
        counts.refused_overlap += c.refused_overlap;
        counts.refused_duplicate += c.refused_duplicate;
        counts.unavailable_txn += c.unavailable_txn;
        counts.unavailable_read += c.unavailable_read;
        counts.committed += c.committed;
        counts.aborted += c.aborted;
        counts.stale += c.stale;
        counts.linearizable += c.linearizable;
        counts.at_least += c.at_least;
        counts.at_least_waited += c.at_least_waited;
        counts.extended += c.extended;
        counts.already += c.already;
        counts.ignored_calls += c.ignored_calls;
        counts.busy_retries += c.busy_retries;
        counts.paged_on += c.paged_on;
        short_pages += o.short_pages;
        add_model(&mut model, &o.model);
        entries += o.entries;
        txns += o.txns_in_entries;
        multi += o.multi;
        largest = largest.max(o.largest);
        big += u64::from(o.largest > 180_000);
        events += o.report.event_count;
        superseded += o.superseded;
        lost += o.lost;
        crash_seeds += u64::from(o.replicas_crashed > 0);
        replay_seeds += u64::from(o.replayed > 0);
        segments2 += u64::from(o.segments >= 2);
        extends += o.extends_done;
        planned += o.planned;
    }
    eprintln!("seeds {n}: events {events}, faults {faults:?}");
    eprintln!("counts {counts:?}");
    eprintln!(
        "short pages returned {short_pages}; listings that went on because a page was not exhausted {}",
        counts.paged_on
    );
    assert!(short_pages > 0 && counts.paged_on > 0);
    eprintln!("reference model {model:?}");
    eprintln!(
        "entries {entries}, txns in entries {txns} (avg {:.2} per entry), entries with 2+ txns {multi}",
        txns as f64 / entries.max(1) as f64
    );
    eprintln!(
        "largest entry {largest} bytes (limit {MAX_ENTRY_BYTES}); seeds with an entry over 180000 bytes {big}"
    );
    eprintln!(
        "calls superseded by a retarget {superseded}; lost to a client crash {lost}; unanswered 0"
    );
    eprintln!(
        "seeds with a replica crash {crash_seeds}; of those, a crashed replica replayed to the end of the log {replay_seeds}; seeds with 2+ segments {segments2}; extends {extends}/{planned}"
    );
    for (name, v) in [
        ("multi-txn entries", multi),
        ("too large", counts.too_large),
        ("retargets", counts.retargets),
        ("dedup immediate", counts.dedup_immediate),
        ("retry dedup", counts.retry_dedup),
        ("key exists", model.key_exists),
        ("key missing", model.key_missing),
        ("version mismatch", model.version_mismatch),
        ("committed", counts.committed),
        ("append with also", model.also_commits),
        ("append with put_if", model.put_if_commits),
        ("linearizable", counts.linearizable),
        ("at least waited", counts.at_least_waited),
        ("stale", counts.stale),
        ("extended", counts.extended),
        ("ignored duplicate calls", counts.ignored_calls),
        ("crash then replay", replay_seeds),
    ] {
        assert!(v > 0, "no coverage: {name}");
    }
    if n >= 200 {
        let rare = [
            ("appends", model.appends),
            ("multi append", model.multi_append),
            ("same entry appends", model.same_entry_appends),
            ("append retry", model.append_retry),
            ("not a counter", model.not_a_counter),
            ("digits above max", model.digits_above_max),
            ("counter overflow", model.counter_overflow),
            ("counter at max", model.counter_at_max),
            ("entry exists", model.entry_exists),
            ("entry exists, no counter", model.entry_exists_no_counter),
            ("abort by an also counter", model.also_aborts),
            ("abort by a put_if condition", model.put_if_aborts),
            ("refused overlap", counts.refused_overlap),
            ("refused duplicate", counts.refused_duplicate),
            ("stale scans", model.scans_stale),
            ("linearizable scans", model.scans_linearizable),
            ("at-least scans", model.scans_at_least),
            ("scan empty prefix", model.scan_empty_prefix),
            ("scan from", model.scan_from),
            ("scan after", model.scan_after),
            ("scan cursor", model.scan_cursor),
            ("scan limit exact", model.scan_limit_exact),
            ("scan byte cut", model.scan_byte_cut),
            ("scan empty", model.scan_empty),
        ];
        for (name, v) in rare {
            assert!(v > 0, "no coverage: {name}");
        }
    }
}

fn planted_sweep(name: &str, bug: Planted) {
    planted_sweep_until(name, bug, usize::MAX);
}

/// Like `planted_sweep`, but stops scanning seeds once `enough` of them caught the bug, for
/// the bugs that only the runs with snapshots can show.
fn planted_sweep_until(name: &str, bug: Planted, enough: usize) {
    let n = seed_count();
    let mut hits = Vec::new();
    let mut scanned = 0;
    for seed in 0..n {
        scanned += 1;
        let o = run_seed(seed, bug);
        if o.report.failure.is_some() || o.late.is_some() {
            hits.push(o);
            if hits.len() >= enough {
                break;
            }
        }
    }
    eprintln!(
        "{name}: violation in {} of {scanned} seeds ({}/10000)",
        hits.len(),
        hits.len() as u64 * 10_000 / scanned
    );
    let first = hits.first().expect("bug not caught");
    let what = first
        .report
        .failure
        .clone()
        .map(|f| format!("event_index={} {}", f.event_index, f.message))
        .or(first.late.clone());
    eprintln!("{name}: first seed={} {what:?}", first.report.seed);
    let again = run_seed(first.report.seed, bug);
    assert_eq!(
        (
            again.report.failure.clone(),
            again.report.hash,
            again.late.clone()
        ),
        (
            first.report.failure.clone(),
            first.report.hash,
            first.late.clone()
        )
    );
}

#[test]
fn early_commit_is_caught() {
    planted_sweep("early-commit", Planted::Replica(ReplicaBug::EarlyCommit));
}

#[test]
fn unsynced_linearizable_read_is_caught() {
    planted_sweep(
        "skip-tail-check",
        Planted::Replica(ReplicaBug::SkipTailCheck),
    );
}

#[test]
fn at_least_off_by_one_is_caught() {
    planted_sweep(
        "at-least-off-by-one",
        Planted::Replica(ReplicaBug::AtLeastOffByOne),
    );
}

#[test]
fn short_page_is_end_is_caught() {
    planted_sweep("short-page-is-end", Planted::Loglet(Bug::ShortPageIsEnd));
}

#[test]
fn bypassed_chain_age_guard_is_caught() {
    planted_sweep_until(
        "no-chain-guard",
        Planted::Virtual(VirtualBug::NoChainGuard),
        20,
    );
}

#[test]
fn trim_ignoring_the_grace_is_caught() {
    planted_sweep_until(
        "trim-ignores-grace",
        Planted::Admin(AdminBug::TrimIgnoresGrace),
        20,
    );
}

#[test]
fn publishing_before_the_upload_completes_is_caught() {
    planted_sweep_until(
        "publish-before-complete",
        Planted::Admin(AdminBug::PublishBeforeComplete),
        20,
    );
}

#[test]
fn trimming_without_marking_is_caught() {
    planted_sweep_until(
        "trim-without-mark",
        Planted::Admin(AdminBug::TrimWithoutMark),
        20,
    );
}

/// With snapshots, trims, reloads and long stalls in the mix, every run stays correct and every
/// planned snapshot ends, every replica reaches the end of the log and no garbage is left
/// overdue.
#[test]
fn snapshots_and_trims_hold_under_faults() {
    for seed in (0..seed_count()).filter(|s| takes_snapshots(*s)) {
        let o = run_seed(seed, Planted::None);
        assert!(
            o.report.failure.is_none(),
            "seed {seed}: {:?}",
            o.report.failure
        );
        assert!(o.late.is_none(), "seed {seed}: {:?}", o.late);
        assert_eq!(o.report.stop, Stop::MaxTime, "seed {seed}");
        assert_eq!(o.unanswered, 0, "seed {seed}: {:#?}", o.detail);
        assert_eq!(o.extends_done, o.planned, "seed {seed}: extend unfinished");
        assert_eq!(
            o.snaps_done, o.snaps_planned,
            "seed {seed}: snapshots unfinished"
        );
        assert_eq!(o.stale_garbage, 0, "seed {seed}: garbage never trimmed");
        assert!(o.converged, "seed {seed}: a replica did not reach the end");
        assert!(o.drained, "seed {seed}: queues or waiting reads left");
    }
}

/// What the runs of a set of seeds reached.
#[derive(Default)]
struct Reached {
    counts: Counts,
    stalls: u64,
    long_stall_seeds: u64,
    garbage_kinds: u64,
    orphans: usize,
}

impl Reached {
    fn run(seed: u64) -> Self {
        let o = run_seed(seed, Planted::None);
        assert!(
            o.report.failure.is_none() && o.late.is_none(),
            "seed {seed}: {:?} {:?}",
            o.report.failure,
            o.late
        );
        assert_eq!(
            o.snaps_done, o.snaps_planned,
            "seed {seed}: snapshots unfinished"
        );
        let c = o.counts;
        Self {
            counts: Counts {
                snapshots_published: c.snapshots_published,
                snapshots_abandoned: c.snapshots_abandoned,
                snapshots_superseded: c.snapshots_superseded,
                loglets_trimmed: c.loglets_trimmed,
                snapshot_objects_trimmed: c.snapshot_objects_trimmed,
                loads_from_snapshot: c.loads_from_snapshot,
                lagging_reloads: c.lagging_reloads,
                replica_crash_mid_snapshot: c.replica_crash_mid_snapshot,
                admin_crash_snap: c.admin_crash_snap,
                janitor_crash_trim: c.janitor_crash_trim,
                ..Counts::default()
            },
            stalls: o.report.faults.stalled,
            long_stall_seeds: u64::from(o.report.faults.longest_stall > GRACE_MS * 1_000_000),
            garbage_kinds: u64::from(c.loglets_trimmed > 0 && c.snapshot_objects_trimmed > 0),
            orphans: o.orphans,
        }
    }

    fn add(&mut self, o: &Self) {
        let (a, b) = (&mut self.counts, &o.counts);
        a.snapshots_published += b.snapshots_published;
        a.snapshots_abandoned += b.snapshots_abandoned;
        a.snapshots_superseded += b.snapshots_superseded;
        a.loglets_trimmed += b.loglets_trimmed;
        a.snapshot_objects_trimmed += b.snapshot_objects_trimmed;
        a.loads_from_snapshot += b.loads_from_snapshot;
        a.lagging_reloads += b.lagging_reloads;
        a.replica_crash_mid_snapshot += b.replica_crash_mid_snapshot;
        for i in 0..SNAP_STEPS {
            a.admin_crash_snap[i] += b.admin_crash_snap[i];
        }
        for i in 0..TRIM_STEPS {
            a.janitor_crash_trim[i] += b.janitor_crash_trim[i];
        }
        self.stalls += o.stalls;
        self.long_stall_seeds += o.long_stall_seeds;
        self.garbage_kinds += o.garbage_kinds;
        self.orphans += o.orphans;
    }
}

/// Every path of snapshots and trims is reached by some run of the seed set. Snapshot objects
/// that nothing lists are counted and printed: an object completed after its attempt was
/// trimmed stays.
#[test]
fn snapshot_and_trim_paths_are_all_reached() {
    const THREADS: u64 = 4;
    let n = seed_count().clamp(1000, 2000);
    let mut total = Reached::default();
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..THREADS)
            .map(|t| {
                scope.spawn(move || {
                    let mut sum = Reached::default();
                    for seed in (t..n).step_by(THREADS as usize) {
                        sum.add(&Reached::run(seed));
                    }
                    sum
                })
            })
            .collect();
        for worker in workers {
            total.add(&worker.join().unwrap());
        }
    });
    let Reached {
        counts,
        stalls,
        long_stall_seeds,
        garbage_kinds,
        orphans,
    } = total;
    eprintln!("seeds {n}: {counts:?}");
    eprintln!("stalls {stalls}, seeds with a stall longer than the grace {long_stall_seeds}");
    eprintln!(
        "seeds that trimmed both kinds of garbage {garbage_kinds}; orphan snapshot objects at the end {orphans}"
    );
    for (name, v) in [
        ("snapshot published", counts.snapshots_published),
        ("snapshot abandoned", counts.snapshots_abandoned),
        ("loglet trimmed", counts.loglets_trimmed),
        ("snapshot object trimmed", counts.snapshot_objects_trimmed),
        (
            "replica started from a snapshot",
            counts.loads_from_snapshot,
        ),
        ("lagging replica reloaded", counts.lagging_reloads),
        (
            "replica crashed mid-snapshot",
            counts.replica_crash_mid_snapshot,
        ),
        ("stall longer than the grace", long_stall_seeds),
        ("trim of both kinds in one run", garbage_kinds),
    ] {
        assert!(v > 0, "no coverage: {name}");
    }
    for (step, crashes) in counts.admin_crash_snap.iter().enumerate() {
        assert!(
            *crashes > 0,
            "no coverage: admin crash in snapshot step {step}"
        );
    }
    for (step, crashes) in counts.janitor_crash_trim.iter().enumerate() {
        assert!(
            *crashes > 0,
            "no coverage: janitor crash in trim step {step}"
        );
    }
}
