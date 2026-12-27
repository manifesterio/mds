//! Replica stepping, routing, and the World impl.
use super::admin::TRIM_STEPS;
use super::admin::{AdminBug, AdminReq, AdminRes};
use super::client::{CLIENT_SHIFT, Client, Kind, Work};
use super::plan::{
    CHAIN_MAX_AGE, GRACE_MS, Horizon, Plan, SHORT_PAGE_PPM, SNAP_STEPS, STORE_CLOCKS_APART_MS,
    SnapSpec, snapshot_faults, store_faults,
};
use pulicat_core::{
    Bug, CallId, Chain, ExtendResult, GarbageItem, Instant, Key, KvState, LogPos, LogletConfig,
    LogletId, Outbox, ReadConsistency, Refusal, Replica, ReplicaBug, ReplicaDest, ReplicaId,
    ReplicaMsg, ReplicaRequest, ReplicaResult, Scan, SnapshotId, SnapshotLocation, SnapshotReader,
    StateMachine, StoreKey, StoreRequest, StoredChain, TableName, TrimError, TxnId, TxnOutcome,
    VirtualBug, VirtualDest, VirtualLog, VirtualMsg, WallTime, WriteError, chain_create_request,
    chain_key,
};
use pulicat_sim::{
    MemSnapshotStore, MemStore, ReadTold, ReplicaLedger, ReplicaView, Rng, ScanPage, SnapRequest,
    SnapshotFaults, StoreFaults, TxnTold, VirtualStores, World, sub_seed,
};
use std::collections::{BTreeMap, BTreeSet};

/// A replica that had nothing to do for longer than this was stalled: it ticks every few
/// milliseconds, and a crash takes at most 80 ms.
const STALLED: u64 = 200_000_000;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Planted {
    None,
    Replica(ReplicaBug),
    Loglet(Bug),
    Virtual(VirtualBug),
    Admin(AdminBug),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Addr {
    Replica(u8),
    Client(u8),
    Stores,
}

#[derive(Clone, Debug)]
pub(crate) enum Msg {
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

#[derive(Clone, Debug)]
pub(crate) enum What {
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
pub(crate) struct CallInfo {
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

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Counts {
    pub(crate) submitted: u64,
    pub(crate) retargets: u64,
    pub(crate) reads_issued: u64,
    pub(crate) read_retargets: u64,
    /// Transaction answers a replica gave in the step that received the call.
    pub(crate) dedup_immediate: u64,
    /// Such answers to a retry sent to a replica other than the first one asked.
    pub(crate) retry_dedup: u64,
    pub(crate) too_large: u64,
    /// Transactions the generator made that `Txn::new` refused, as they had to be.
    pub(crate) refused_overlap: u64,
    pub(crate) refused_duplicate: u64,
    pub(crate) unavailable_txn: u64,
    pub(crate) unavailable_read: u64,
    pub(crate) committed: u64,
    pub(crate) aborted: u64,
    pub(crate) stale: u64,
    pub(crate) linearizable: u64,
    pub(crate) at_least: u64,
    pub(crate) at_least_waited: u64,
    pub(crate) extended: u64,
    pub(crate) already: u64,
    /// Calls a replica ignored because the same call id was still waiting there.
    pub(crate) ignored_calls: u64,
    /// Calls to the nested log that it answered busy.
    pub(crate) busy_retries: u64,
    /// Listings that went on to another page because the page was not exhausted.
    pub(crate) paged_on: u64,
    /// Loglet replies not used because the store gave them too long after the cached chain.
    pub(crate) late: u64,
    /// Chain writes that started the wait of garbage.
    pub(crate) stamped: u64,
    pub(crate) snapshots_published: u64,
    /// Snapshots given up because the chain no longer listed the attempt.
    pub(crate) snapshots_abandoned: u64,
    /// Snapshots given up because the chain published one that covers at least as much.
    pub(crate) snapshots_superseded: u64,
    pub(crate) loglets_trimmed: u64,
    pub(crate) snapshot_objects_trimmed: u64,
    /// Replicas that started from a snapshot, after a crash or a reload.
    pub(crate) loads_from_snapshot: u64,
    /// Replicas replaced because the log reported their position trimmed.
    pub(crate) lagging_reloads: u64,
    /// Replica crashes while the admin was in the middle of a snapshot.
    pub(crate) replica_crash_mid_snapshot: u64,
    /// Admin crashes in each snapshot step, and janitor crashes in each trim step.
    pub(crate) admin_crash_snap: [u64; SNAP_STEPS],
    pub(crate) janitor_crash_trim: [u64; TRIM_STEPS],
}

/// A replica that started from a snapshot: its id, the position the snapshot covers, and the
/// state it started from.
pub(crate) struct Load {
    pub(crate) replica: ReplicaId,
    pub(crate) covers: LogPos,
    pub(crate) state: KvState,
}

/// The clock of a replica's server, compared with simulated time.
#[derive(Clone, Copy, Default)]
struct ServerClock {
    /// When the replica last did something.
    last: u64,
    /// How far the clock is behind.
    behind: u64,
}

pub(crate) struct Cluster {
    replicas: Vec<Replica>,
    incarnations: Vec<u32>,
    clocks: Vec<ServerClock>,
    /// In this run a replica's clock stands still while the replica is stalled, as in a machine
    /// that is suspended.
    clocks_stop: bool,
    /// How far each store's clock is ahead of simulated time, in milliseconds: the chain store's,
    /// then those of the loglet stores in the order of `configs`.
    store_ahead: [u64; 3],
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
    deleted: BTreeSet<SnapshotId>,
    /// The first deletion that broke a rule, described.
    unsafe_delete: Option<String>,
    /// The first write that landed in a loglet the chain had already dropped, described. Only a
    /// replica whose clock stopped may send one.
    unsafe_write: Option<String>,
    /// Where such writes landed in a run in which clocks stop. The store accepts them, and the
    /// replica must not use the answer.
    strays: BTreeSet<StoreKey>,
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

fn client_of(call: CallId) -> u8 {
    u8::try_from(call.get() >> CLIENT_SHIFT).unwrap_or(0)
}
impl Cluster {
    pub(crate) fn new(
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
        let mut clock_rng = Rng::new(sub_seed(seed ^ 0xc10c));
        let mut cluster = Self {
            replicas: Vec::new(),
            incarnations: vec![0; usize::from(replicas)],
            clocks: vec![ServerClock::default(); usize::from(replicas)],
            clocks_stop: clock_rng.chance(500_000),
            store_ahead: std::array::from_fn(|_| clock_rng.below(STORE_CLOCKS_APART_MS)),
            clients,
            plan: Plan::new(at, snaps),
            stores,
            snaps: MemSnapshotStore::new(seed, SnapshotFaults::default()),
            horizon,
            outbox: Vec::new(),
            janitor_next: 0,
            stalls: Vec::new(),
            loads: Vec::new(),
            deleted: BTreeSet::new(),
            unsafe_delete: None,
            unsafe_write: None,
            strays: BTreeSet::new(),
            admin_bug: match bug {
                Planted::Admin(b) => Some(b),
                _ => None,
            },
            wild: seed % 16 == 5,
            // A snapshot of this much data would not finish in the time a run has.
            fat: seed % 16 == 9 && !horizon.snapshots(),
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
    pub(crate) fn set_faults(&mut self, on: bool) {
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

    /// What the clock of the store at `dest` shows.
    pub(crate) fn store_time(&self, dest: &VirtualDest, now: Instant) -> WallTime {
        let holds = |c: &LogletConfig| matches!(dest, VirtualDest::Loglet(d) if d == c);
        let loglets = self.configs.iter().position(holds);
        let ahead = self.store_ahead[loglets.map_or(0, |i| i + 1)];
        WallTime::new(now.get() / 1_000_000 + ahead)
    }

    /// What the clock of replica `i`'s server shows. A stall is seen by its length, when the
    /// replica goes on.
    fn server_time(&mut self, i: usize, now: Instant) -> Instant {
        let clock = &mut self.clocks[i];
        let idle = now.get() - clock.last;
        if self.clocks_stop && idle > STALLED {
            clock.behind += idle;
        }
        clock.last = now.get();
        Instant::new(now.get() - clock.behind)
    }

    /// The chain record in the chain store now.
    pub(crate) fn chain_now(&self) -> Option<Chain> {
        let stored = self.stores.meta().peek(&chain_key())?;
        Some(StoredChain::from_stored(stored).ok()?.chain().clone())
    }

    /// True while the admin is in the middle of a snapshot.
    fn snapshot_in_flight(&self) -> bool {
        self.clients.iter().any(super::client::Client::snapshotting)
    }

    /// Replaces replica `i` by a new incarnation if the log reported its position trimmed. The
    /// calls it had accepted were answered `Unavailable` already.
    fn reload_if_lost(&mut self, i: usize) {
        if self.replicas[i].needs_reload() {
            self.counts.lagging_reloads += 1;
            self.crash(Addr::Replica(u8::try_from(i).unwrap_or(0)));
        }
    }

    pub(crate) fn tail_now(&self) -> Option<LogletId> {
        let stored = self.stores.meta().peek(&chain_key())?;
        Some(
            StoredChain::from_stored(stored)
                .ok()?
                .chain()
                .tail()
                .loglet(),
        )
    }

    pub(crate) fn pick_other(&mut self, not: u8) -> u8 {
        let n = self.replicas.len() as u64;
        let pick = u8::try_from(self.rng.below(n - 1)).unwrap_or(0);
        if pick >= not { pick + 1 } else { pick }
    }

    /// Sends a call from client `c` and remembers what it was for.
    pub(crate) fn issue(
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
        let seq = self.clients[c].bump_seq();
        let call = CallId::new((u64::try_from(c).unwrap_or(0) << CLIENT_SHIFT) | seq);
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

    pub(crate) fn supersede(&mut self, call: CallId) {
        if let Some(info) = self.calls.get_mut(&call) {
            info.superseded = true;
        }
    }
    pub(crate) fn pick_replica(&mut self) -> u8 {
        u8::try_from(self.rng.below(self.replicas.len() as u64)).unwrap_or(0)
    }

    /// The replica after `previous`, which did not answer, in order; a random one at first.
    pub(crate) fn next_replica(&mut self, previous: Option<u8>) -> u8 {
        match previous {
            Some(p) => u8::try_from((usize::from(p) + 1) % self.replicas.len()).unwrap_or(0),
            None => self.pick_replica(),
        }
    }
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
                let Some(p) = self.clients[c].take_txn(id) else {
                    return;
                };
                let txn = p.txn().clone();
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
                        self.clients[c].note_commit(version, &txn);
                    }
                    TxnOutcome::Aborted { .. } => self.counts.aborted += 1,
                }
            }
            (What::Txn(id), ReplicaResult::Refused(Refusal::TooLarge)) => {
                self.counts.too_large += 1;
                self.clients[c].take_txn(id);
                for other in self.calls.values_mut() {
                    if matches!(&other.what, What::Txn(t) if t == id) {
                        other.superseded = true;
                    }
                }
            }
            (What::Txn(id), ReplicaResult::Refused(Refusal::Unavailable)) => {
                self.counts.unavailable_txn += 1;
                self.clients[c].retry_txn_now(id, call);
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
                self.clients[c].note_read(keys, &found, call);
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
                self.clients[c].note_scan(call, scan, cursor.clone());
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
                self.clients[c].drop_read(call);
            }
            (What::Extend { round, after }, ReplicaResult::Extend(result))
                if *round == self.plan.done() =>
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
                        if self.plan.round_after_matches(*after) {
                            self.plan.clear_round();
                        }
                        return;
                    }
                    ExtendResult::Diverged { .. }
                    | ExtendResult::Exhausted
                    | ExtendResult::ChainFull => {
                        self.bad_extend = Some(result);
                    }
                }
                for other in self.calls.values_mut() {
                    if matches!(&other.what, What::Extend { round: r, .. } if r == round) {
                        other.superseded = true;
                    }
                }
                self.plan.finish_extend();
            }
            (What::Extend { round, .. }, ReplicaResult::Refused(_))
                if *round == self.plan.done() =>
            {
                self.plan.refuse_extend(call, now);
            }
            (What::SnapExtend | What::SnapCapture, result) => {
                super::admin::snap_got_replica(self, c, call, result, now);
            }
            _ => {}
        }
    }

    /// Notes a write to `key` if it landed in a loglet the chain had already dropped: that loglet's
    /// keys were deleted, or are being. A replica whose clock is right does not write there.
    fn note_write(&mut self, key: StoreKey, now: Instant) {
        let loglet = key.slot().map(|(loglet, _)| loglet);
        let chain = self.chain_now();
        let first = chain.as_ref().and_then(|c| c.segments().next());
        let first = first.map(pulicat_core::SegmentRef::loglet);
        if loglet >= first {
            return;
        }
        if self.clocks_stop {
            self.strays.insert(key);
        } else if self.unsafe_write.is_none() {
            self.unsafe_write = Some(format!(
                "a write landed in loglet {loglet:?} at {now:?}, below the chain's first loglet {first:?}"
            ));
        }
    }

    /// Serves one call of the admin or the janitor to a store. A deletion is checked against
    /// the chain as it is at that moment before it is applied.
    fn admin_call(&mut self, req: AdminReq, now: Instant) -> AdminRes {
        match req {
            AdminReq::Meta(req) => {
                let at = self.store_time(&VirtualDest::Meta, now);
                match self.stores.store_for(&VirtualDest::Meta) {
                    Some(store) => AdminRes::Meta(store.handle_at(req, at)),
                    None => AdminRes::Trim(Err(WriteError::Unavailable)),
                }
            }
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
    /// before, and the garbage is at least `GRACE_MS` old. A write that landed there after the
    /// deletion may be deleted at any time.
    fn check_trim(&mut self, config: &LogletConfig, from: &StoreKey, to: &StoreKey, now: Instant) {
        let Some(chain) = self.chain_now() else {
            return;
        };
        let store_now = self.store_time(&VirtualDest::Meta, now);
        let keys = self
            .stores
            .loglet_store(config)
            .map(|s| s.keys_between(from, to))
            .unwrap_or_default();
        for key in keys {
            if self.strays.contains(&key) {
                continue;
            }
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
                Some(g) if g.since().get() + GRACE_MS > store_now.get() => {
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
        let store_now = self.store_time(&VirtualDest::Meta, now);
        let item = chain
            .garbage()
            .iter()
            .find(|g| matches!(g.item(), GarbageItem::Snapshot { id: i, .. } if *i == id));
        let why = match item {
            None => Some("is not garbage"),
            Some(g) if !g.deleting() => Some("was not marked as being deleted"),
            Some(g) if g.since().get() + GRACE_MS > store_now.get() => Some("is inside the grace"),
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

    pub(crate) fn client(&self, c: usize) -> &super::client::Client {
        &self.clients[c]
    }
    pub(crate) fn client_mut(&mut self, c: usize) -> &mut super::client::Client {
        &mut self.clients[c]
    }
    pub(crate) fn plan(&self) -> &Plan {
        &self.plan
    }
    pub(crate) fn plan_mut(&mut self) -> &mut Plan {
        &mut self.plan
    }
    pub(crate) fn horizon(&self) -> Horizon {
        self.horizon
    }
    pub(crate) fn rng_mut(&mut self) -> &mut Rng {
        &mut self.rng
    }
    pub(crate) fn counts_mut(&mut self) -> &mut Counts {
        &mut self.counts
    }
    pub(crate) fn counts(&self) -> Counts {
        self.counts
    }
    pub(crate) fn wild(&self) -> bool {
        self.wild
    }
    pub(crate) fn fat(&self) -> bool {
        self.fat
    }
    pub(crate) fn replica_count(&self) -> usize {
        self.replicas.len()
    }
    pub(crate) fn admin_bug(&self) -> Option<super::admin::AdminBug> {
        self.admin_bug
    }
    pub(crate) fn janitor_next(&self) -> u64 {
        self.janitor_next
    }
    pub(crate) fn set_janitor_next(&mut self, at: u64) {
        self.janitor_next = at;
    }
    pub(crate) fn push_stall(&mut self, replica: u8, nanos: u64) {
        self.stalls.push((Addr::Replica(replica), nanos));
    }
    pub(crate) fn extend_outbox(&mut self, out: Outbox<Msg, Addr>) {
        self.outbox.extend(out);
    }
    pub(crate) fn next_config(&self) -> LogletConfig {
        self.configs[(self.plan.done() + 1) % 2].clone()
    }
    pub(crate) fn call_replica(&self, call: CallId) -> Option<u8> {
        self.calls.get(&call).map(|i| i.replica)
    }
    pub(crate) fn bad_extend(&self) -> Option<ExtendResult> {
        self.bad_extend
    }
    pub(crate) fn unsafe_note(&self) -> Option<&String> {
        self.unsafe_delete.as_ref().or(self.unsafe_write.as_ref())
    }
    pub(crate) fn ledger(&self) -> &ReplicaLedger {
        &self.ledger
    }
    pub(crate) fn store_writes(&self) -> u64 {
        self.stores.writes()
    }
    pub(crate) fn replica_applied(&self) -> Vec<(ReplicaId, LogPos)> {
        self.replicas
            .iter()
            .map(|r| (r.id(), r.state().applied()))
            .collect()
    }
    pub(crate) fn replica_views(&self) -> Vec<ReplicaView<'_>> {
        self.replicas
            .iter()
            .map(|r| ReplicaView {
                replica: r.id(),
                state: r.state(),
            })
            .collect()
    }
    pub(crate) fn snapshot_parts(
        &self,
        id: pulicat_core::SnapshotId,
        at: &pulicat_core::SnapshotLocation,
    ) -> Option<&[Vec<u8>]> {
        self.snaps.object(id, at)
    }
    pub(crate) fn loads(&self) -> &[Load] {
        &self.loads
    }
    pub(crate) fn chain_stored(&self) -> Option<&pulicat_core::Stored> {
        self.stores.meta().peek(&chain_key())
    }
    pub(crate) fn peek_slot(
        &self,
        config: &LogletConfig,
        slot: &pulicat_core::StoreKey,
    ) -> Option<pulicat_core::Stored> {
        self.stores
            .loglet_store(config)
            .and_then(|s| s.peek(slot))
            .cloned()
    }
    pub(crate) fn add_replica_end_counts(&mut self) {
        for r in &self.replicas {
            self.counts.ignored_calls += r.ignored_calls();
            self.counts.busy_retries += r.busy_retries();
            self.counts.paged_on += r.log().stats().paged_on;
            self.counts.late += r.log().stats().late;
        }
    }
    pub(crate) fn short_pages(&self) -> u64 {
        self.stores.short_pages()
    }
    pub(crate) fn unanswered(&self, quiet: bool) -> u64 {
        self.calls
            .values()
            .filter(|c| !c.answered && !c.superseded && !c.lost)
            .filter(|c| !quiet || c.sent.get() >= self.horizon.quiet())
            .count() as u64
    }
    pub(crate) fn unanswered_detail(&self) -> Vec<String> {
        self.calls
            .iter()
            .filter(|(_, c)| !c.answered && !c.superseded && !c.lost)
            .map(|(k, c)| format!("{k:?} {c:?}"))
            .collect()
    }
    pub(crate) fn superseded_unanswered(&self) -> u64 {
        self.calls
            .values()
            .filter(|c| c.superseded && !c.answered)
            .count() as u64
    }
    pub(crate) fn lost_calls(&self) -> u64 {
        self.calls.values().filter(|c| c.lost).count() as u64
    }
    pub(crate) fn snapshot_ids(&self) -> impl Iterator<Item = pulicat_core::SnapshotId> + '_ {
        self.snaps.object_ids()
    }
    pub(crate) fn replicas_crashed(&self) -> u32 {
        self.incarnations.iter().filter(|n| **n > 0).count() as u32
    }
    pub(crate) fn replayed(&self, end: LogPos) -> u32 {
        let live = |i: &&Replica| i.state().applied() == end;
        self.replicas
            .iter()
            .zip(&self.incarnations)
            .filter(|(r, n)| **n > 0 && live(r) && end.get() > 0)
            .count() as u32
    }
    pub(crate) fn converged(&self, end: LogPos) -> bool {
        self.replicas.iter().all(|r| r.state().applied() == end)
    }
    pub(crate) fn drained(&self) -> bool {
        self.replicas
            .iter()
            .all(|r| r.queued() == 0 && r.waiting_reads() == 0 && r.pending_txns() == 0)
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
                self.counts.late += old.log().stats().late;
                let fresh = self.spawn(i);
                self.replicas[usize::from(i)] = fresh;
            }
            Addr::Client(i) => {
                let client = &mut self.clients[usize::from(i)];
                match client.work() {
                    Work::Snapshot(step) => self.counts.admin_crash_snap[step as usize] += 1,
                    Work::Trim(step) => self.counts.janitor_crash_trim[step as usize] += 1,
                    Work::Idle => {}
                }
                client.crash_keep_seq();
                for info in self.calls.values_mut().filter(|c| c.client == i) {
                    if !info.answered && !info.superseded {
                        info.lost = true;
                    }
                }
                if self.clients[usize::from(i)].kind() == Kind::Admin {
                    self.plan.crash_admin();
                }
            }
            Addr::Stores => {}
        }
    }

    fn receive(&mut self, to: Addr, msg: Msg, now: Instant) -> Outbox<Msg, Addr> {
        match (to, msg) {
            (Addr::Replica(i), Msg::Call { call, req }) => {
                let submit = matches!(req, ReplicaRequest::Submit(_));
                let clock = self.server_time(usize::from(i), now);
                let out =
                    self.replicas[usize::from(i)].receive(ReplicaMsg::Call { call, req }, clock);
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
                let clock = self.server_time(usize::from(i), now);
                let out = self.replicas[usize::from(i)].receive(ReplicaMsg::Log(m), clock);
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
                if now.get() >= self.horizon.quiet() {
                    self.set_faults(false);
                }
                let at = self.store_time(&dest, now);
                let Some(store) = self.stores.store_for(&dest) else {
                    return Vec::new();
                };
                // The slot that this request may fill. An answer that is lost does not count, so
                // the store is asked before and after.
                let empty = match &msg {
                    VirtualMsg::ToLoglet {
                        req: StoreRequest::PutIfAbsent { key, .. },
                        ..
                    } if store.peek(key).is_none() => Some(key.clone()),
                    _ => None,
                };
                let reply = match msg {
                    VirtualMsg::ToMeta { id, req } => VirtualMsg::FromMeta {
                        id,
                        resp: store.handle_at(req, at),
                    },
                    VirtualMsg::ToLoglet { loglet, id, req } => VirtualMsg::FromLoglet {
                        loglet,
                        id,
                        resp: store.handle_at(req, at),
                    },
                    _ => return Vec::new(),
                };
                if let Some(key) = empty.filter(|key| store.peek(key).is_some()) {
                    self.note_write(key, now);
                }
                vec![(Msg::FromStore(reply), Addr::Replica(from))]
            }
            (Addr::Stores, Msg::AdminCall { admin, tag, req }) => {
                if now.get() >= self.horizon.quiet() {
                    self.set_faults(false);
                }
                let res = self.admin_call(req, now);
                vec![(Msg::AdminDone { tag, res }, Addr::Client(admin))]
            }
            (Addr::Client(c), Msg::AdminDone { tag, res }) => {
                super::admin::admin_told(self, usize::from(c), tag, res, now);
                std::mem::take(&mut self.outbox)
            }
            _ => Vec::new(),
        }
    }

    fn tick(&mut self, to: Addr, now: Instant) -> Outbox<Msg, Addr> {
        match to {
            Addr::Replica(i) => {
                let clock = self.server_time(usize::from(i), now);
                let out = self.replicas[usize::from(i)].tick(clock);
                let sent = self.route(usize::from(i), out, None);
                self.reload_if_lost(usize::from(i));
                sent
            }
            Addr::Client(i) => super::client::client_tick(self, usize::from(i), now),
            Addr::Stores => Vec::new(),
        }
    }
}
