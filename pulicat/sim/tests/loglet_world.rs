//! Several replicas appending to one loglet, observers reading it and admins sealing it, under
//! every fault.
mod common;

use pulicat_core::{AppendResult, EncodedEntry};
use pulicat_core::{
    BatchId, Bug, CallId, CasLoglet, Condition, DataEntry, Dest, Instant, Key, ListLimit, LogPos,
    LogletId, LogletLayout, LogletMsg, LogletRequest, LogletResult, Op, Outbox, ReadResult,
    ReplicaId, ReqId, StateMachine, Stats, StoreRequest, Tail, Txn, TxnId,
};
use pulicat_sim::{
    Checker, Contents, Event, FaultCounts, Ledger, MemStore, ObserverId, Rng, RunReport, SimConfig,
    Stop, StoreFaults, Violation, World, check_all, run, sub_seed,
};
use std::num::NonZeroU32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Addr {
    Node(u8),
    Store,
}

#[derive(Clone, Debug)]
enum Msg {
    Request {
        from: u8,
        id: ReqId,
        req: StoreRequest,
    },
    Reply(LogletMsg),
}

enum Role {
    Writer {
        seq: u64,
        /// The unanswered append's batch and bound.
        outstanding: Option<(BatchId, LogPos)>,
        /// The loglet answered `Sealed`; this incarnation appends no more.
        sealed: bool,
    },
    /// Asks for a seal once, at or after `seal_at`.
    Admin { seal_at: u64, asked: bool },
    Observer {
        cursor: LogPos,
        flip: bool,
        outstanding: bool,
    },
}

struct Node {
    loglet: CasLoglet,
    role: Role,
}

#[derive(Clone, Copy, Debug)]
enum Planted {
    None,
    Bug(Bug),
}

struct Cluster {
    layout: LogletLayout,
    nodes: Vec<Node>,
    store: MemStore,
    ledger: Ledger,
    incarnations: Vec<u32>,
    retired: Stats,
    store_calls: u64,
    writers: u8,
    observers: u8,
    /// The time at which each admin asks for a seal.
    seal_at: Vec<u64>,
    /// Calls answered `Busy`: a client made a call while its previous one was unanswered.
    busy: u64,
    /// When each node's unanswered call was made; cleared when it is answered or the node crashes.
    issued: Vec<Option<u64>>,
    /// The first time an admin asked for a seal, and the first time any caller was told `Sealed`.
    first_req: Option<u64>,
    first_told: Option<u64>,
    planted: Planted,
    /// Writers give their entries bounds near the tail; otherwise entries have none.
    tight_bounds: bool,
    /// Appends answered `PastBound`.
    refused: u64,
}

fn told_sealed(result: &LogletResult) -> bool {
    matches!(
        result,
        LogletResult::Append(AppendResult::Sealed { .. })
            | LogletResult::Seal(_)
            | LogletResult::Tail(Tail::Sealed { .. })
            | LogletResult::Read(ReadResult::Sealed { .. })
    )
}

fn add(a: &mut Stats, b: Stats) {
    a.first_try += b.first_try;
    a.over_three_writes += b.over_three_writes;
    a.lost_race += b.lost_race;
    a.read_own += b.read_own;
    a.read_empty += b.read_empty;
    a.seal_first_try += b.seal_first_try;
    a.seal_moved += b.seal_moved;
    a.seal_read_seal += b.seal_read_seal;
    a.seal_read_empty += b.seal_read_empty;
    a.append_sealed += b.append_sealed;
    a.read_sealed += b.read_sealed;
    a.paged_on += b.paged_on;
    a.reasked += b.reasked;
    a.stale_ignored += b.stale_ignored;
}

impl Cluster {
    fn new(
        seed: u64,
        writers: u8,
        observers: u8,
        seal_at: Vec<u64>,
        faults: StoreFaults,
        planted: Planted,
    ) -> Self {
        let layout = LogletLayout::new(LogletId::new(1), LogPos::new(0));
        let mut cluster = Self {
            layout,
            nodes: Vec::new(),
            store: MemStore::new(seed, faults).with_short_pages(SHORT_PAGE_PPM),
            ledger: Ledger::new(),
            incarnations: vec![0; usize::from(writers) + usize::from(observers) + seal_at.len()],
            retired: Stats::default(),
            store_calls: 0,
            writers,
            observers,
            seal_at,
            busy: 0,
            issued: Vec::new(),
            first_req: None,
            first_told: None,
            planted,
            tight_bounds: false,
            refused: 0,
        };
        cluster.issued = vec![None; cluster.incarnations.len()];
        for i in 0..writers + observers + u8::try_from(cluster.seal_at.len()).unwrap_or(0) {
            let node = cluster.spawn(i);
            cluster.nodes.push(node);
        }
        cluster
    }

    /// A fresh node whose replica id is derived from the node index and its incarnation count.
    fn spawn(&self, i: u8) -> Node {
        let incarnation = self.incarnations.get(usize::from(i)).copied().unwrap_or(0);
        let replica = ReplicaId::new((u128::from(i) << 32) | u128::from(incarnation));
        let loglet = CasLoglet::new(self.layout, replica);
        let loglet = match self.planted {
            Planted::Bug(bug) => loglet.with_bug(bug),
            Planted::None => loglet,
        };
        let role = if i < self.writers {
            Role::Writer {
                seq: 0,
                outstanding: None,
                sealed: false,
            }
        } else if i < self.writers + self.observers {
            Role::Observer {
                cursor: self.layout.start(),
                flip: false,
                outstanding: false,
            }
        } else {
            let at = usize::from(i - self.writers - self.observers);
            Role::Admin {
                seal_at: self.seal_at.get(at).copied().unwrap_or(0),
                asked: false,
            }
        };
        Node { loglet, role }
    }

    fn stats(&self) -> Stats {
        let mut total = self.retired;
        for node in &self.nodes {
            add(&mut total, node.loglet.stats());
        }
        total
    }

    /// The call this node's driver makes on a tick, if any.
    fn call_for(&mut self, i: usize, now: Instant) -> Option<LogletMsg> {
        let node = self.nodes.get_mut(i)?;
        let replica = node.loglet.replica();
        match &mut node.role {
            Role::Writer {
                seq,
                outstanding,
                sealed,
            } => {
                if outstanding.is_some() || *sealed || now.get() >= DRAIN {
                    return None;
                }
                *seq += 1;
                let batch = BatchId::new(replica, *seq);
                // At least three writers fill the log, so twice a writer's own count of appends
                // falls behind the tail, and each refused append moves it up again.
                let before = LogPos::new(if self.tight_bounds {
                    *seq * 2
                } else {
                    u64::MAX
                });
                *outstanding = Some((batch, before));
                let key = Key::try_from(vec![1]).ok()?;
                let txn = Txn::new(
                    TxnId::new([0; 16]),
                    vec![Op::Check {
                        key,
                        cond: Condition::Exists,
                    }],
                )
                .ok()?;
                let data = DataEntry::new(batch, vec![txn]).ok()?;
                let entry = EncodedEntry::new(data, before).ok()?;
                Some(LogletMsg::Call {
                    call: CallId::new(*seq),
                    req: LogletRequest::Append(entry),
                })
            }
            Role::Admin { seal_at, asked } => {
                if *asked || now.get() < *seal_at {
                    return None;
                }
                *asked = true;
                Some(LogletMsg::Call {
                    call: CallId::new(0),
                    req: LogletRequest::Seal,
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
                    LogletRequest::CheckTail
                } else {
                    LogletRequest::ReadNext {
                        from: *cursor,
                        limit: ListLimit::new(NonZeroU32::new(4)?),
                    }
                };
                Some(LogletMsg::Call {
                    call: CallId::new(0),
                    req,
                })
            }
        }
    }

    /// Routes what node `i` sent: store requests go on the bus, answers go to the ledger.
    fn route(&mut self, i: usize, out: Outbox<LogletMsg, Dest>, now: Instant) -> Outbox<Msg, Addr> {
        let mut bus = Vec::new();
        for (msg, dest) in out {
            match (dest, msg) {
                (Dest::Store, LogletMsg::ToStore { id, req }) => {
                    bus.push((
                        Msg::Request {
                            from: u8::try_from(i).unwrap_or(0),
                            id,
                            req,
                        },
                        Addr::Store,
                    ));
                }
                (Dest::Caller, LogletMsg::Done { result, .. }) => {
                    if let Some(slot) = self.issued.get_mut(i) {
                        *slot = None;
                    }
                    if told_sealed(&result) {
                        self.first_told.get_or_insert(now.get());
                    }
                    self.told(i, result);
                }
                _ => {}
            }
        }
        bus
    }

    fn told(&mut self, i: usize, result: LogletResult) {
        let Some(node) = self.nodes.get_mut(i) else {
            return;
        };
        match (&mut node.role, result) {
            (_, LogletResult::Busy) => self.busy += 1,
            (
                Role::Writer {
                    outstanding,
                    sealed,
                    ..
                },
                LogletResult::Append(r),
            ) => {
                *sealed |= matches!(r, AppendResult::Sealed { .. });
                self.refused += u64::from(r == AppendResult::PastBound);
                if let Some((batch, before)) = outstanding.take() {
                    if let AppendResult::Appended(pos) = r {
                        assert!(pos < before, "{batch:?} at {pos:?}, bound {before:?}");
                    }
                    self.ledger.append_told(batch, r);
                }
            }
            (Role::Admin { .. }, LogletResult::Seal(r)) => self.ledger.seal_told(r),
            (Role::Observer { outstanding, .. }, LogletResult::Tail(t)) => {
                *outstanding = false;
                self.ledger
                    .tail_told(ObserverId(u32::try_from(i).unwrap_or(0)), t);
            }
            (
                Role::Observer {
                    cursor,
                    outstanding,
                    ..
                },
                LogletResult::Read(r),
            ) => {
                *outstanding = false;
                if let ReadResult::Entries(entries) = &r
                    && let Some((last, _)) = entries.last()
                {
                    *cursor = LogPos::new(last.get() + 1);
                }
                self.ledger.read_told(&r);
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
        all.push(Addr::Store);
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
        if let Some(slot) = self.nodes.get_mut(usize::from(i)) {
            let old = std::mem::replace(slot, fresh);
            add(&mut self.retired, old.loglet.stats());
        }
    }

    fn receive(&mut self, to: Addr, msg: Msg, now: Instant) -> Outbox<Msg, Addr> {
        match (to, msg) {
            (Addr::Node(i), Msg::Reply(m)) => {
                let out = self
                    .nodes
                    .get_mut(usize::from(i))
                    .map(|n| n.loglet.receive(m, now))
                    .unwrap_or_default();
                self.route(usize::from(i), out, now)
            }
            (Addr::Store, Msg::Request { from, id, req }) => {
                self.store_calls += 1;
                if now.get() >= QUIET {
                    self.store.set_faults(StoreFaults::default());
                }
                vec![(
                    Msg::Reply(LogletMsg::FromStore {
                        id,
                        resp: self.store.handle(req),
                    }),
                    Addr::Node(from),
                )]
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
        let mut out = node.loglet.tick(now);
        if let Some(call) = call {
            if matches!(node.role, Role::Admin { .. }) {
                self.first_req.get_or_insert(now.get());
            }
            if let Some(slot) = self.issued.get_mut(i) {
                *slot = Some(now.get());
            }
            out.extend(node.loglet.receive(call, now));
        }
        self.route(i, out, now)
    }
}

struct Invariants {
    contents: Contents,
    /// Store and ledger state at the last check; nothing is re-checked while both are unchanged.
    last: Option<(u64, usize)>,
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
        let now = (world.store.writes(), world.ledger.records());
        if self.last.replace(now) == Some(now) {
            return Ok(());
        }
        let found = self
            .contents
            .refresh(world.store.entries())
            .and_then(|()| check_all(&self.contents, &world.ledger));
        found.map_err(|v| Violation(format!("{:?} at {:?}", v.kind, v.pos)))
    }
}

/// Network and store faults stop at this time; the rest of the run is quiet.
const QUIET: u64 = MAX_TIME / 10 * 7;

/// Writers and observers make no new calls from this time on, so every call has time to finish
/// in the quiet phase.
const DRAIN: u64 = MAX_TIME / 10 * 8;

/// The run ends at this time (ns).
const MAX_TIME: u64 = 1_000_000_000;

fn config() -> SimConfig {
    SimConfig {
        max_events: 100_000,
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

struct Outcome {
    report: RunReport,
    /// Calls that a live incarnation had not been answered by the end.
    unanswered: u64,
    /// Time (ns) from the first seal request to the first `Sealed` told to anyone.
    seal_latency: Option<u64>,
    /// A seal was requested but never told.
    seal_missed: bool,
    /// When the first seal was asked for, and how often admins crashed in the run.
    seal_req: Option<u64>,
    admin_crashes: u64,
    admins: usize,
    seals_told: usize,
    stats: Stats,
    acked: u64,
    refused: u64,
    store_calls: u64,
    short_pages: u64,
    store_faults: pulicat_sim::StoreFaultCounts,
}

/// When each admin asks for a seal: 30% of seeds none, 20% two admins, 50% one. Each asks at a
/// random time between 30% and 80% of the run.
fn seal_plan(seed: u64) -> Vec<u64> {
    let mut rng = Rng::new(sub_seed(seed ^ 0x5ea1));
    let admins = match rng.below(10) {
        0..=2 => 0,
        3..=4 => 2,
        _ => 1,
    };
    (0..admins)
        .map(|_| rng.range(MAX_TIME / 10 * 3, MAX_TIME / 10 * 8))
        .collect()
}

fn run_seed(seed: u64, planted: Planted) -> Outcome {
    run_cluster(seed, planted, false)
}

fn run_cluster(seed: u64, planted: Planted, tight_bounds: bool) -> Outcome {
    let writers = 3 + u8::try_from(seed % 3).unwrap_or(0);
    let observers = 1 + u8::try_from(seed / 3 % 2).unwrap_or(0);
    let plan = seal_plan(seed);
    let admins = plan.len();
    let mut world = Cluster::new(seed, writers, observers, plan, store_faults(), planted);
    world.tight_bounds = tight_bounds;
    let mut checker = Invariants {
        contents: Contents::new(world.layout),
        last: None,
    };
    let report = run(seed, &config(), &mut world, &mut checker);
    let unanswered = world.issued.iter().flatten().count() as u64;
    let seal_latency = world
        .first_req
        .zip(world.first_told)
        .map(|(req, told)| told.saturating_sub(req));
    let seal_missed = world.first_req.is_some_and(|_| world.first_told.is_none());
    Outcome {
        report,
        unanswered,
        seal_latency,
        seal_missed,
        seal_req: world.first_req,
        admin_crashes: world
            .incarnations
            .iter()
            .skip(usize::from(world.writers + world.observers))
            .map(|n| u64::from(*n))
            .sum(),
        admins,
        seals_told: world.ledger.seals().len(),
        stats: world.stats(),
        acked: world.ledger.acked().len() as u64,
        refused: world.refused,
        store_calls: world.store_calls,
        short_pages: world.store.short_pages(),
        store_faults: world.store.counts(),
    }
}

#[test]
fn faulty_runs_are_deterministic() {
    for seed in 0..common::seed_count() {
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

/// Prints seal latency percentiles for all seals and for those requested in the quiet phase.
fn report_latencies(all: &mut [u64], quiet: &mut [u64]) {
    for (name, set) in [("all", all), ("requested in the quiet phase", quiet)] {
        set.sort_unstable();
        let at = |p: usize| set.get(set.len() * p / 100).copied().unwrap_or(0) / 1_000_000;
        eprintln!(
            "seal latency ms, {name}: {} seals, p50={} p99={} max={}",
            set.len(),
            at(50),
            at(99),
            set.last().copied().unwrap_or(0) / 1_000_000
        );
    }
}

#[test]
fn correct_loglet_holds_and_makes_progress() {
    let n = common::seed_count();
    let (mut stats, mut faults) = (Stats::default(), FaultCounts::default());
    let (mut acks, mut calls, mut sf) = (Vec::new(), 0u64, (0u64, 0u64, 0u64));
    let (mut sealing, mut racing, mut told, mut events) = (0u64, 0u64, 0u64, 0u64);
    let (mut latencies, mut quiet_latencies) = (Vec::new(), Vec::new());
    let (mut missed, mut unanswered, mut short_pages) = (Vec::new(), 0u64, 0u64);
    for seed in 0..n {
        let o = run_seed(seed, Planted::None);
        assert!(
            o.report.failure.is_none(),
            "seed {seed}: {:?}",
            o.report.failure
        );
        assert_eq!(o.report.stop, Stop::MaxTime);
        add(&mut stats, o.stats);
        faults.dropped += o.report.faults.dropped;
        faults.duplicated += o.report.faults.duplicated;
        faults.delayed += o.report.faults.delayed;
        faults.crashed += o.report.faults.crashed;
        faults.lost_while_down += o.report.faults.lost_while_down;
        acks.push(o.acked);
        sealing += u64::from(o.admins > 0);
        racing += u64::from(o.admins > 1);
        told += u64::from(o.admins > 0 && o.seals_told > 0);
        events += o.report.event_count;
        unanswered += o.unanswered;
        latencies.extend(o.seal_latency);
        if o.seal_req.is_some_and(|r| r >= QUIET) {
            quiet_latencies.extend(o.seal_latency);
        }
        if o.seal_missed {
            missed.push((seed, o.seal_req.unwrap_or(0) / 1_000_000, o.admin_crashes));
        }
        calls += o.store_calls;
        short_pages += o.short_pages;
        sf = (
            sf.0 + o.store_faults.unavailable,
            sf.1 + o.store_faults.throttled,
            sf.2 + o.store_faults.indeterminate,
        );
    }
    acks.sort_unstable();
    let total: u64 = acks.iter().sum();
    let pct = |p: usize| acks.get(acks.len() * p / 100).copied().unwrap_or(0);
    let with_ack = acks.iter().filter(|a| **a > 0).count();
    eprintln!(
        "seeds {n}: acked per seed min={} p10={} p50={} p90={} max={}; seeds with an ack {with_ack}",
        acks.first().copied().unwrap_or(0),
        pct(10),
        pct(50),
        pct(90),
        acks.last().copied().unwrap_or(0)
    );
    eprintln!(
        "store calls {calls} for {total} acked appends = {}/100 per ack; appends needing more than 3 writes {}",
        calls * 100 / total.max(1),
        stats.over_three_writes
    );
    eprintln!("loglet stats {stats:?}");
    eprintln!(
        "short pages returned {short_pages}; listings that went on because a page was not exhausted {}",
        stats.paged_on
    );
    assert!(short_pages > 0 && stats.paged_on > 0);
    eprintln!(
        "seeds with an admin {sealing}, with two racing admins {racing}, where a seal was told {told}; events {events}"
    );
    report_latencies(&mut latencies, &mut quiet_latencies);
    eprintln!(
        "faults stop at {}ms, clients stop at {}ms; unanswered calls {unanswered}; (seed, requested at ms, admin crashes) of seeds whose seal was not told: {missed:?}",
        QUIET / 1_000_000,
        DRAIN / 1_000_000
    );
    assert_eq!(unanswered, 0);
    assert!(missed.is_empty());
    assert_eq!(told, sealing);
    eprintln!("network faults {faults:?}; store unavailable/throttled/indeterminate {sf:?}");
    assert!(with_ack * 100 >= acks.len() * 99);
    // The rare paths only happen reliably with enough seeds.
    if common::seed_count() < 1000 {
        eprintln!("rare-path coverage check skipped: fewer than 1000 seeds");
        return;
    }
    for n in [
        stats.first_try,
        stats.lost_race,
        stats.read_own,
        stats.read_empty,
        stats.reasked,
        stats.stale_ignored,
        stats.seal_first_try,
        stats.seal_moved,
        stats.seal_read_seal,
        stats.seal_read_empty,
        stats.append_sealed,
        stats.read_sealed,
    ] {
        assert!(n > 0);
    }
}

/// Under every fault, an append is stored below its bound or is refused and nowhere in the
/// loglet; the checker looks for refused entries after every event.
#[test]
fn an_append_lands_below_its_bound_or_not_at_all() {
    let (mut acked, mut refused) = (0_u64, 0_u64);
    for seed in 0..common::seed_count() {
        let o = run_cluster(seed, Planted::None, true);
        let failure = o.report.failure;
        assert!(failure.is_none(), "seed {seed}: {failure:?}");
        assert_eq!(o.unanswered, 0, "seed {seed}");
        acked += o.acked;
        refused += o.refused;
    }
    eprintln!("tight bounds: {acked} appends stored, {refused} refused");
    assert!(acked > 0 && refused > 0);
}

fn planted_sweep(name: &str, bug: Bug) {
    let n = common::seed_count();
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
fn next_after_indeterminate_is_caught() {
    planted_sweep("next-after-indeterminate", Bug::NextAfterIndeterminate);
}

#[test]
fn empty_readback_as_lost_race_is_caught() {
    planted_sweep("empty-as-lost-race", Bug::EmptyIsLostRace);
}

#[test]
fn any_reply_is_caught() {
    planted_sweep("any-reply", Bug::AnyReply);
}

#[test]
fn seal_one_above_is_caught() {
    planted_sweep("seal-one-above", Bug::SealOneAbove);
}

#[test]
fn seal_read_as_data_is_caught() {
    planted_sweep("seal-as-data", Bug::SealAsData);
}

#[test]
fn exists_taken_as_sealed_is_caught() {
    planted_sweep("exists-is-sealed", Bug::ExistsIsSealed);
}

#[test]
fn short_page_is_end_is_caught() {
    planted_sweep("short-page-is-end", Bug::ShortPageIsEnd);
}
