//! Writers and observers on a virtual log while one admin, or two racing admins, extend it to the
//! other backend, under every fault. Admins are nodes like any other and crash like them.
use pulicat_core::{
    BatchId, CallId, Chain, Condition, DataEntry, EncodedEntry, ExtendResult, Instant, Key,
    ListLimit, LogPos, LogletConfig, LogletId, Op, Outbox, ReplicaId, StateMachine, StoredChain,
    TableName, Txn, TxnId, VirtualBug, VirtualDest, VirtualLog, VirtualMsg, VirtualRead,
    VirtualRequest, VirtualResult, VirtualStats, WallTime, chain_create_request, chain_key,
};
use pulicat_sim::{
    ChainHistory, Checker, Event, FaultCounts, MemStore, ObserverId, Rng, RunReport, SimConfig,
    Stop, StoreFaults, Violation, VirtualLedger, VirtualSnapshot, VirtualStores, World,
    check_virtual, run, sub_seed,
};
use std::collections::BTreeMap;
use std::num::NonZeroU32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Addr {
    Node(u8),
    Stores,
}

#[derive(Clone, Debug)]
enum Msg {
    Request {
        from: u8,
        dest: VirtualDest,
        msg: VirtualMsg,
    },
    Reply(VirtualMsg),
}

enum Role {
    Writer {
        seq: u64,
        outstanding: Option<BatchId>,
    },
    Observer {
        cursor: LogPos,
        flip: bool,
        outstanding: bool,
    },
    /// Index into the cluster's plans.
    Admin(usize),
}

struct Node {
    log: VirtualLog,
    role: Role,
}

#[derive(Clone, Copy, Debug)]
enum Planted {
    None,
    Bug(VirtualBug),
}

/// The admin's work. It lives outside the node, so a crash does not lose what was asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Race {
    /// One admin.
    Alone,
    /// Two admins ask for the same extension.
    Same,
    /// Two admins ask to extend the same loglet to different configurations.
    Different,
}

struct Plan {
    /// When each extend is asked for.
    at: Vec<u64>,
    done: usize,
    /// The extend that is asked for and not yet answered: the loglet to extend and the config.
    pending: Option<(LogletId, LogletConfig)>,
    /// The pending extend was sent by the node's current incarnation.
    sent: bool,
    /// How many times the pending extend has been sent.
    sends: u32,
}

struct Cluster {
    nodes: Vec<Node>,
    stores: VirtualStores,
    configs: [LogletConfig; 2],
    ledger: VirtualLedger,
    plans: Vec<Plan>,
    race: Race,
    /// The loglet each round of extends is asked to extend, fixed by whichever admin asks first.
    round_after: Vec<Option<LogletId>>,
    incarnations: Vec<u32>,
    retired: VirtualStats,
    writers: u8,
    observers: u8,
    busy: u64,
    /// The admin was told something other than success.
    bad_extend: Option<ExtendResult>,
    issued: Vec<Option<u64>>,
    planted: Planted,
    segment_ends: u64,
    rerun_already: u64,
    extended: u64,
}

fn config_named(name: &str) -> LogletConfig {
    LogletConfig::Dynamo {
        table: TableName::try_from(name.to_string()).unwrap(),
    }
}

fn add(a: &mut VirtualStats, b: VirtualStats) {
    a.moved += b.moved;
    a.polls += b.polls;
    a.reasked += b.reasked;
    a.chain_writes += b.chain_writes;
    a.decided += b.decided;
    a.mismatched += b.mismatched;
    a.paged_on += b.paged_on;
    a.late += b.late;
}

impl Cluster {
    fn new(
        seed: u64,
        writers: u8,
        observers: u8,
        at: Vec<Vec<u64>>,
        race: Race,
        planted: Planted,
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
        let n = usize::from(writers) + usize::from(observers) + at.len();
        let mut cluster = Self {
            nodes: Vec::new(),
            stores,
            configs,
            ledger: VirtualLedger::new(),
            plans: at
                .into_iter()
                .map(|at| Plan {
                    at,
                    done: 0,
                    pending: None,
                    sent: false,
                    sends: 0,
                })
                .collect(),
            race,
            round_after: Vec::new(),
            incarnations: vec![0; n],
            retired: VirtualStats::default(),
            writers,
            observers,
            busy: 0,
            bad_extend: None,
            issued: vec![None; n],
            planted,
            segment_ends: 0,
            rerun_already: 0,
            extended: 0,
        };
        for i in 0..u8::try_from(n).unwrap_or(0) {
            let node = cluster.spawn(i);
            cluster.nodes.push(node);
        }
        cluster
    }

    fn set_faults(&mut self, faults: StoreFaults) {
        for dest in std::iter::once(VirtualDest::Meta)
            .chain(self.configs.iter().cloned().map(VirtualDest::Loglet))
            .collect::<Vec<_>>()
        {
            if let Some(store) = self.stores.store_for(&dest) {
                store.set_faults(faults);
            }
        }
    }

    fn spawn(&self, i: u8) -> Node {
        let incarnation = self.incarnations.get(usize::from(i)).copied().unwrap_or(0);
        let replica = ReplicaId::new((u128::from(i) << 32) | u128::from(incarnation));
        let log = VirtualLog::new(replica);
        let log = match self.planted {
            Planted::Bug(bug) => log.with_bug(bug),
            Planted::None => log,
        };
        let role = if i < self.writers {
            Role::Writer {
                seq: 0,
                outstanding: None,
            }
        } else if i < self.writers + self.observers {
            Role::Observer {
                cursor: LogPos::new(0),
                flip: false,
                outstanding: false,
            }
        } else {
            Role::Admin(usize::from(i - self.writers - self.observers))
        };
        Node { log, role }
    }

    fn stats(&self) -> VirtualStats {
        let mut total = self.retired;
        for node in &self.nodes {
            add(&mut total, node.log.stats());
        }
        total
    }

    /// The loglet that is the tail of the chain in the meta store now.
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

    /// The call this node's driver makes on a tick, if any.
    fn call_for(&mut self, i: usize, now: Instant) -> Option<VirtualMsg> {
        let node = self.nodes.get_mut(i)?;
        let replica = node.log.replica();
        match &mut node.role {
            Role::Writer { seq, outstanding } => {
                if outstanding.is_some() || now.get() >= DRAIN {
                    return None;
                }
                *seq += 1;
                let batch = BatchId::new(replica, *seq);
                *outstanding = Some(batch);
                let key = Key::try_from(vec![1]).ok()?;
                let op = Op::Check {
                    key,
                    cond: Condition::Exists,
                };
                let txn = Txn::new(TxnId::new([0; 16]), vec![op]).ok()?;
                let data = DataEntry::new(batch, vec![txn]).ok()?;
                let entry = EncodedEntry::new(data, LogPos::new(u64::MAX)).ok()?;
                Some(VirtualMsg::Call {
                    call: CallId::new(*seq),
                    req: VirtualRequest::Append(entry),
                })
            }
            Role::Observer {
                cursor,
                flip,
                outstanding,
            } => {
                if *outstanding || now.get() >= DRAIN {
                    return None;
                }
                *outstanding = true;
                *flip = !*flip;
                let req = if *flip {
                    VirtualRequest::CheckTail
                } else {
                    VirtualRequest::ReadNext {
                        from: *cursor,
                        limit: ListLimit::new(NonZeroU32::new(4)?),
                    }
                };
                Some(VirtualMsg::Call {
                    call: CallId::new(0),
                    req,
                })
            }
            Role::Admin(a) => {
                let a = *a;
                let plan = self.plans.get(a)?;
                let round = plan.done;
                if plan.pending.is_none() && now.get() >= plan.at.get(round).copied()? {
                    if self.round_after.len() <= round {
                        self.round_after.resize(round + 1, None);
                    }
                    let known = self.round_after.get(round).copied().flatten();
                    let after = match known {
                        Some(after) => after,
                        None => self.tail_now()?,
                    };
                    *self.round_after.get_mut(round)? = Some(after);
                    let target = if self.race == Race::Different && a == 1 {
                        round % 2
                    } else {
                        (round + 1) % 2
                    };
                    let new = self.configs.get(target)?.clone();
                    let plan = self.plans.get_mut(a)?;
                    plan.pending = Some((after, new));
                    plan.sent = false;
                    plan.sends = 0;
                }
                let plan = self.plans.get_mut(a)?;
                let (after, new) = plan.pending.clone()?;
                if plan.sent {
                    return None;
                }
                plan.sent = true;
                plan.sends += 1;
                Some(VirtualMsg::Call {
                    call: CallId::new(plan.done as u64),
                    req: VirtualRequest::Extend { after, new },
                })
            }
        }
    }

    /// Routes what node `i` sent: store requests go on the bus, answers go to the ledger.
    fn route(&mut self, i: usize, out: Outbox<VirtualMsg, VirtualDest>) -> Outbox<Msg, Addr> {
        let mut bus = Vec::new();
        for (msg, dest) in out {
            match (dest, msg) {
                (VirtualDest::Caller, VirtualMsg::Done { result, .. }) => {
                    if let Some(slot) = self.issued.get_mut(i) {
                        *slot = None;
                    }
                    self.told(i, result);
                }
                (dest, msg @ (VirtualMsg::ToMeta { .. } | VirtualMsg::ToLoglet { .. })) => {
                    let from = u8::try_from(i).unwrap_or(0);
                    bus.push((Msg::Request { from, dest, msg }, Addr::Stores));
                }
                _ => {}
            }
        }
        bus
    }

    fn told(&mut self, i: usize, result: VirtualResult) {
        let Some(node) = self.nodes.get_mut(i) else {
            return;
        };
        match (&mut node.role, result) {
            (_, VirtualResult::Busy) => self.busy += 1,
            (Role::Writer { outstanding, .. }, VirtualResult::Appended(pos)) => {
                if let Some(batch) = outstanding.take() {
                    self.ledger.append_told(batch, pos);
                }
            }
            (Role::Observer { outstanding, .. }, VirtualResult::Tail(t)) => {
                *outstanding = false;
                self.ledger
                    .tail_told(ObserverId(u32::try_from(i).unwrap_or(0)), t);
            }
            (Role::Observer { outstanding, .. }, VirtualResult::TailSealed) => {
                *outstanding = false;
            }
            (
                Role::Observer {
                    cursor,
                    outstanding,
                    ..
                },
                VirtualResult::Read(r),
            ) => {
                *outstanding = false;
                match &r {
                    VirtualRead::Entries(entries) => {
                        if let Some((last, _)) = entries.last() {
                            *cursor = LogPos::new(last.get() + 1);
                        }
                    }
                    VirtualRead::SegmentEnd { next } => {
                        *cursor = *next;
                        self.segment_ends += 1;
                    }
                    VirtualRead::Trimmed => {}
                }
                self.ledger.read_told(&r);
            }
            (Role::Admin(a), VirtualResult::Extend(r)) => {
                let Some(plan) = self.plans.get_mut(*a) else {
                    return;
                };
                if let Some((after, new)) = plan.pending.take() {
                    let admin = u32::try_from(*a).unwrap_or(0);
                    self.ledger.extend_told(admin, after, new, r);
                }
                match r {
                    ExtendResult::Extended { .. } => self.extended += 1,
                    ExtendResult::AlreadyExtended { .. } => {
                        self.rerun_already += u64::from(plan.sends > 1);
                    }
                    ExtendResult::Diverged { .. } if self.race == Race::Different => {}
                    ExtendResult::Diverged { .. }
                    | ExtendResult::Exhausted
                    | ExtendResult::ChainFull => {
                        self.bad_extend = Some(r);
                    }
                }
                plan.done += 1;
            }
            (_, VirtualResult::PastBound) => {
                panic!("node {i}: an entry was refused at its bound, and this test cannot retry it")
            }
            _ => {}
        }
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
        (0..u8::try_from(self.nodes.len()).unwrap_or(0))
            .map(Addr::Node)
            .collect()
    }

    fn crash(&mut self, addr: Addr) {
        let Addr::Node(i) = addr else { return };
        if let Some(count) = self.incarnations.get_mut(usize::from(i)) {
            *count += 1;
        }
        let fresh = self.spawn(i);
        if let Some(slot) = self.issued.get_mut(usize::from(i)) {
            *slot = None;
        }
        if let Role::Admin(a) = fresh.role
            && let Some(plan) = self.plans.get_mut(a)
        {
            plan.sent = false;
        }
        if let Some(slot) = self.nodes.get_mut(usize::from(i)) {
            let old = std::mem::replace(slot, fresh);
            add(&mut self.retired, old.log.stats());
        }
    }

    fn receive(&mut self, to: Addr, msg: Msg, now: Instant) -> Outbox<Msg, Addr> {
        match (to, msg) {
            (Addr::Node(i), Msg::Reply(m)) => {
                let out = self
                    .nodes
                    .get_mut(usize::from(i))
                    .map(|n| n.log.receive(m, now))
                    .unwrap_or_default();
                self.route(usize::from(i), out)
            }
            (Addr::Stores, Msg::Request { from, dest, msg }) => {
                if now.get() >= QUIET {
                    self.set_faults(StoreFaults::default());
                }
                let Some(store) = self.stores.store_for(&dest) else {
                    return Vec::new();
                };
                let at = WallTime::new(now.get() / 1_000_000);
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
                vec![(Msg::Reply(reply), Addr::Node(from))]
            }
            _ => Vec::new(),
        }
    }

    fn tick(&mut self, to: Addr, now: Instant) -> Outbox<Msg, Addr> {
        let Addr::Node(i) = to else { return Vec::new() };
        let i = usize::from(i);
        let call = self.call_for(i, now);
        let Some(node) = self.nodes.get_mut(i) else {
            return Vec::new();
        };
        let mut out = node.log.tick(now);
        if let Some(call) = call {
            if let Some(slot) = self.issued.get_mut(i) {
                *slot = Some(now.get());
            }
            out.extend(node.log.receive(call, now));
        }
        self.route(i, out)
    }
}

struct Invariants {
    history: ChainHistory,
    snapshot: Option<VirtualSnapshot>,
    /// Stores and ledger at the last check; nothing is re-checked while both are unchanged.
    last: Option<(u64, usize)>,
}

fn violated(v: pulicat_sim::VirtualViolation) -> Violation {
    Violation(format!("{:?} in {:?} at {:?}", v.kind, v.loglet, v.pos))
}

impl Checker<Cluster> for Invariants {
    fn check(
        &mut self,
        world: &Cluster,
        _: &Event<Msg, Addr>,
        _: Instant,
    ) -> Result<(), Violation> {
        if world.busy > 0 {
            return Err(Violation("test world made a call to a busy role".into()));
        }
        if let Some(r) = world.bad_extend {
            return Err(Violation(format!("admin extend answered {r:?}")));
        }
        self.history
            .observe(world.stores.meta().peek(&chain_key()))
            .map_err(violated)?;
        let now = (world.stores.writes(), world.ledger.records());
        if self.last.replace(now) == Some(now) {
            return Ok(());
        }
        let Some(latest) = self.history.latest() else {
            return Ok(());
        };
        let snapshot = self
            .snapshot
            .get_or_insert_with(|| VirtualSnapshot::new(latest.chain().clone()));
        world
            .stores
            .refresh(snapshot, latest.chain())
            .map_err(violated)?;
        check_virtual(&self.history, snapshot, &world.ledger).map_err(violated)
    }
}

/// Seeds per sweep: the `SIM_SEEDS` environment variable, or 100. Each run covers a longer span
/// than the loglet runs, so the default is smaller.
fn seed_count() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(100)
}

/// Network and store faults stop at this time; the rest of the run is quiet.
const QUIET: u64 = MAX_TIME / 10 * 7;

/// Writers and observers make no new calls from this time on, so every call has time to finish
/// in the quiet phase.
const DRAIN: u64 = MAX_TIME / 100 * 75;

/// The run ends at this time (ns).
const MAX_TIME: u64 = 2_000_000_000;

fn config() -> SimConfig {
    SimConfig {
        max_events: 400_000,
        max_time: MAX_TIME,
        drop_ppm: 20_000,
        dup_ppm: 20_000,
        delay_ppm: 30_000,
        extra_delay_max: 100_000_000,
        crash_ppm: 10_000,
        down_min: 20_000_000,
        down_max: 80_000_000,
        faults_until: QUIET,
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

/// About 30% of seeds have a second admin that asks for the same rounds a little later: for
/// the same extension in half of them, for a different configuration in the rest.
fn race_for(seed: u64) -> Race {
    let mut rng = Rng::new(sub_seed(seed ^ 0x2ace));
    match (rng.below(10) < 3, rng.below(2)) {
        (false, _) => Race::Alone,
        (true, 0) => Race::Same,
        (true, _) => Race::Different,
    }
}

/// One to three extends, at increasing random times between 5% and 40% of the run; a second
/// admin gets the same times, each pushed back by a small random amount.
fn extend_plan(seed: u64, race: Race) -> Vec<Vec<u64>> {
    let mut rng = Rng::new(sub_seed(seed ^ 0xe47e));
    let count = 1 + rng.below(3);
    let mut at: Vec<u64> = (0..count)
        .map(|_| rng.range(MAX_TIME / 20, MAX_TIME / 10 * 3))
        .collect();
    at.sort_unstable();
    if race == Race::Alone {
        return vec![at];
    }
    let jitter = rng.below(MAX_TIME / 50);
    let second = at.iter().map(|t| t + jitter).collect();
    vec![at, second]
}

struct Outcome {
    report: RunReport,
    unanswered: u64,
    planned: usize,
    done: usize,
    race: Race,
    admins: usize,
    same_ok: u64,
    split: u64,
    race_bad: bool,
    segments: usize,
    segments_read: usize,
    stats: VirtualStats,
    acked: u64,
    segment_ends: u64,
    rerun_already: u64,
    admin_crashes: u32,
    short_pages: u64,
}

/// For a racing seed, how many rounds both admins were told the extension is in the chain, how
/// many rounds split into one success and one `Diverged`, and whether any round did neither
/// (or was missing an answer).
fn race_tally(world: &Cluster) -> (u64, u64, bool) {
    let mut rounds: BTreeMap<LogletId, Vec<ExtendResult>> = BTreeMap::new();
    for t in world.ledger.extends() {
        rounds.entry(t.after).or_default().push(t.result);
    }
    let ok = |r: &ExtendResult| {
        matches!(
            r,
            ExtendResult::Extended { .. } | ExtendResult::AlreadyExtended { .. }
        )
    };
    let (mut same_ok, mut split, mut bad) = (0, 0, false);
    if world.race == Race::Alone {
        return (0, 0, false);
    }
    for results in rounds.values() {
        match (world.race, results.as_slice()) {
            (Race::Same, [a, b]) if ok(a) && ok(b) => same_ok += 1,
            (Race::Different, [a, b]) if ok(a) != ok(b) && (ok(a) || ok(b)) => split += 1,
            _ => bad = true,
        }
    }
    (same_ok, split, bad)
}

fn run_seed(seed: u64, planted: Planted) -> Outcome {
    let writers = 3 + u8::try_from(seed % 3).unwrap_or(0);
    let observers = 1 + u8::try_from(seed / 3 % 2).unwrap_or(0);
    let race = race_for(seed);
    let plan = extend_plan(seed, race);
    let mut world = Cluster::new(seed, writers, observers, plan, race, planted);
    world.set_faults(store_faults());
    let mut checker = Invariants {
        history: ChainHistory::new(),
        snapshot: None,
        last: None,
    };
    let report = run(seed, &config(), &mut world, &mut checker);
    let chain = checker.history.latest().map(|r| r.chain().clone());
    let segments = chain.as_ref().map_or(0, |c| c.sealed().len() + 1);
    let segments_read = chain.as_ref().map_or(0, |c| {
        c.segments()
            .filter(|s| {
                world
                    .ledger
                    .reads()
                    .iter()
                    .any(|(p, _)| c.locate(*p).is_some_and(|l| l.loglet() == s.loglet()))
            })
            .count()
    });
    let (same_ok, split, race_bad) = race_tally(&world);
    Outcome {
        report,
        unanswered: world.issued.iter().flatten().count() as u64,
        planned: world.plans.iter().map(|p| p.at.len()).sum(),
        done: world.plans.iter().map(|p| p.done).sum(),
        race,
        admins: world.plans.len(),
        same_ok,
        split,
        race_bad,
        segments,
        segments_read,
        stats: world.stats(),
        acked: world.ledger.acked().len() as u64,
        short_pages: world.stores.short_pages(),
        segment_ends: world.segment_ends,
        rerun_already: world.rerun_already,
        admin_crashes: world
            .incarnations
            .iter()
            .skip(usize::from(world.writers) + usize::from(world.observers))
            .sum(),
    }
}

#[test]
fn faulty_runs_are_deterministic() {
    for seed in 0..seed_count() {
        let (a, b) = (run_seed(seed, Planted::None), run_seed(seed, Planted::None));
        assert_eq!(
            (
                a.report.hash,
                a.report.event_count,
                a.report.final_time,
                a.report.faults,
                a.stats,
                a.acked
            ),
            (
                b.report.hash,
                b.report.event_count,
                b.report.final_time,
                b.report.faults,
                b.stats,
                b.acked
            )
        );
    }
}

fn histogram(values: &[usize]) -> Vec<(usize, usize)> {
    let mut h = std::collections::BTreeMap::new();
    for v in values {
        *h.entry(*v).or_insert(0usize) += 1;
    }
    h.into_iter().collect()
}

#[test]
fn correct_virtual_log_holds_and_completes() {
    let n = seed_count();
    let mut stats = VirtualStats::default();
    let mut faults = FaultCounts::default();
    let (mut done, mut segments, mut read2) = (Vec::new(), Vec::new(), 0u64);
    let (mut unanswered, mut acked, mut events) = (0u64, 0u64, 0u64);
    let (mut ends, mut reruns, mut admin_crash_seeds) = (0u64, 0u64, 0u64);
    let (mut racing, mut same_ok, mut split, mut short_pages) = (0u64, 0u64, 0u64, 0u64);
    for seed in 0..n {
        let o = run_seed(seed, Planted::None);
        assert!(
            o.report.failure.is_none(),
            "seed {seed}: {:?}",
            o.report.failure
        );
        assert_eq!(o.report.stop, Stop::MaxTime, "seed {seed}");
        assert_eq!(o.done, o.planned, "seed {seed}: an extend did not complete");
        assert!(
            !o.race_bad,
            "seed {seed}: racing admins were told {:?}",
            o.race
        );
        assert_eq!(o.segments, o.planned / o.admins + 1, "seed {seed}");
        racing += u64::from(o.admins == 2);
        same_ok += o.same_ok;
        split += o.split;
        add(&mut stats, o.stats);
        faults.dropped += o.report.faults.dropped;
        faults.duplicated += o.report.faults.duplicated;
        faults.crashed += o.report.faults.crashed;
        faults.delayed += o.report.faults.delayed;
        faults.lost_while_down += o.report.faults.lost_while_down;
        done.push(o.done);
        segments.push(o.segments);
        read2 += u64::from(o.segments_read >= 2);
        unanswered += o.unanswered;
        acked += o.acked;
        short_pages += o.short_pages;
        events += o.report.event_count;
        ends += o.segment_ends;
        reruns += o.rerun_already;
        admin_crash_seeds += u64::from(o.admin_crashes > 0);
    }
    eprintln!("seeds {n}: events {events}, acked appends {acked}, unanswered calls {unanswered}");
    eprintln!("extends per seed (count, seeds): {:?}", histogram(&done));
    eprintln!(
        "segments per seed (count, seeds): {:?}",
        histogram(&segments)
    );
    eprintln!("virtual log stats {stats:?}");
    eprintln!(
        "short pages returned {short_pages}; listings that went on because a page was not exhausted {}",
        stats.paged_on
    );
    assert!(short_pages > 0 && stats.paged_on > 0);
    eprintln!(
        "SegmentEnd told {ends}; AlreadyExtended after a rerun {reruns}; seeds with an admin crash {admin_crash_seeds}; seeds whose reads span 2+ segments {read2}; faults {faults:?}"
    );
    eprintln!(
        "seeds with two admins {racing}; same-request rounds with both extended {same_ok}; different-target rounds split into one success and one Diverged {split}; chain writes refused on a version mismatch {}",
        stats.mismatched
    );
    eprintln!(
        "delayed {}; lost while down {}",
        faults.delayed, faults.lost_while_down
    );
    assert_eq!(unanswered, 0);
    for n in [
        stats.moved,
        stats.polls,
        stats.chain_writes,
        stats.decided,
        stats.mismatched,
        racing,
        same_ok,
        split,
        ends,
        reruns,
        read2,
    ] {
        assert!(n > 0);
    }
}

fn planted_sweep(name: &str, bug: VirtualBug) {
    let n = seed_count();
    let hits: Vec<_> = (0..n)
        .map(|s| run_seed(s, Planted::Bug(bug)))
        .filter(|o| o.report.failure.is_some())
        .collect();
    eprintln!(
        "{name}: violation in {} of {n} seeds ({}/10000)",
        hits.len(),
        hits.len() as u64 * 10_000 / n
    );
    let first = &hits.first().expect("bug not caught").report;
    let f = first.failure.clone().unwrap();
    eprintln!(
        "{name}: first seed={} event_index={} {}",
        first.seed, f.event_index, f.message
    );
    let again = run_seed(first.seed, Planted::Bug(bug)).report;
    assert_eq!(
        (again.failure, again.hash),
        (first.failure.clone(), first.hash)
    );
}

#[test]
fn extend_without_seal_is_caught() {
    planted_sweep("extend-without-seal", VirtualBug::ExtendWithoutSeal);
}

#[test]
fn extend_with_end_plus_one_is_caught() {
    planted_sweep("extend-end-plus-one", VirtualBug::ExtendEndPlusOne);
}

#[test]
fn lost_update_is_caught() {
    planted_sweep("lost-update", VirtualBug::LostUpdate);
}
