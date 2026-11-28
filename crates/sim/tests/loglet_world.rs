//! Several replicas appending to one loglet, observers reading it and admins sealing it, under
//! every fault.
mod common;

use pulicat_core::{AppendResult, EncodedEntry};
use pulicat_core::{
    BatchId, Bug, CallId, CasLoglet, Condition, DataEntry, Dest, Instant, Key, ListLimit, LogPos,
    LogletId, LogletLayout, LogletMsg, LogletRequest, LogletResult, Op, Outbox, ReadResult,
    ReplicaId, ReqId, StateMachine, Stats, StoreRequest, Txn, TxnId,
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
        outstanding: Option<BatchId>,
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
    planted: Planted,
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
            store: MemStore::new(seed, faults),
            ledger: Ledger::new(),
            incarnations: vec![0; usize::from(writers) + usize::from(observers) + seal_at.len()],
            retired: Stats::default(),
            store_calls: 0,
            writers,
            observers,
            seal_at,
            busy: 0,
            planted,
        };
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
                if outstanding.is_some() || *sealed {
                    return None;
                }
                *seq += 1;
                let batch = BatchId::new(replica, *seq);
                *outstanding = Some(batch);
                let key = Key::try_from(vec![1]).ok()?;
                let txn = Txn::new(
                    TxnId::new([0; 16]),
                    vec![Op::Check {
                        key,
                        cond: Condition::Exists,
                    }],
                )
                .ok()?;
                let entry = EncodedEntry::new(DataEntry::new(batch, vec![txn]).ok()?).ok()?;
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
                if *outstanding {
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
    fn route(&mut self, i: usize, out: Outbox<LogletMsg, Dest>) -> Outbox<Msg, Addr> {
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
                (Dest::Caller, LogletMsg::Done { result, .. }) => self.told(i, result),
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
                if let Some(batch) = outstanding.take() {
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
                self.route(usize::from(i), out)
            }
            (Addr::Store, Msg::Request { from, id, req }) => {
                self.store_calls += 1;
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
            out.extend(node.loglet.receive(call, now));
        }
        self.route(i, out)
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
        ..SimConfig::default()
    }
}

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
    admins: usize,
    seals_told: usize,
    stats: Stats,
    acked: u64,
    store_calls: u64,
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
    let writers = 3 + u8::try_from(seed % 3).unwrap_or(0);
    let observers = 1 + u8::try_from(seed / 3 % 2).unwrap_or(0);
    let plan = seal_plan(seed);
    let admins = plan.len();
    let mut world = Cluster::new(seed, writers, observers, plan, store_faults(), planted);
    let mut checker = Invariants {
        contents: Contents::new(world.layout),
        last: None,
    };
    let report = run(seed, &config(), &mut world, &mut checker);
    Outcome {
        report,
        admins,
        seals_told: world.ledger.seals().len(),
        stats: world.stats(),
        acked: world.ledger.acked().len() as u64,
        store_calls: world.store_calls,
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

#[test]
fn correct_loglet_holds_and_makes_progress() {
    let n = common::seed_count();
    let (mut stats, mut faults) = (Stats::default(), FaultCounts::default());
    let (mut acks, mut calls, mut sf) = (Vec::new(), 0u64, (0u64, 0u64, 0u64));
    let (mut sealing, mut racing, mut told, mut events) = (0u64, 0u64, 0u64, 0u64);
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
        calls += o.store_calls;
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
        "seeds with an admin {sealing}, with two racing admins {racing}, where a seal was told {told}; events {events}"
    );
    assert!(told * 100 >= sealing * 85);
    eprintln!("network faults {faults:?}; store unavailable/throttled/indeterminate {sf:?}");
    assert!(with_ack * 100 >= acks.len() * 99);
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
