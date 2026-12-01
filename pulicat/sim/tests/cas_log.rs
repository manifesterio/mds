//! Clients appending to a log built on the store's conditional put, under every fault.
mod common;

use pulicat_core::{
    Instant, ListLimit, LogPos, LogletId, LogletLayout, Outbox, PutIfAbsentOutcome, ReadError,
    StateMachine, StoreKey, StoreRequest, StoreResponse, StoreValue, WriteError,
};
use pulicat_sim::{
    Checker, Event, FaultCounts, MemStore, RunReport, SimConfig, Stop, StoreFaults, Violation,
    World, run,
};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Addr {
    Client(u8),
    Store,
}

#[derive(Clone, Debug)]
enum Msg {
    Request {
        from: u8,
        id: u64,
        req: StoreRequest,
    },
    Response {
        id: u64,
        resp: StoreResponse,
    },
}

fn layout() -> LogletLayout {
    LogletLayout::new(LogletId::new(1), LogPos::new(0))
}

fn key(slot: u64) -> StoreKey {
    layout().slot_key(LogPos::new(slot))
}

fn slot_of(key: &StoreKey) -> u64 {
    layout().pos_of(key).unwrap().get()
}

const PAGE: u32 = 8;

#[derive(Clone, Debug)]
enum Phase {
    Idle,
    Listing,
    Writing {
        slot: u64,
        value: Vec<u8>,
        sent: u64,
    },
    Reading {
        slot: u64,
        value: Vec<u8>,
        not_before: u64,
    },
}

struct Client {
    me: u8,
    phase: Phase,
    pending: Option<(u64, u64)>,
    cursor: u64,
    /// Writes the client told its caller succeeded: (slot, value).
    acked: Vec<(u64, Vec<u8>)>,
    /// Values the client concluded were not written.
    failed: Vec<Vec<u8>>,
    timeout: u64,
    indeterminate_is_failure: bool,
}

impl Client {
    fn new(me: u8, timeout: u64, indeterminate_is_failure: bool) -> Self {
        Self {
            me,
            phase: Phase::Idle,
            pending: None,
            cursor: 0,
            acked: Vec::new(),
            failed: Vec::new(),
            timeout,
            indeterminate_is_failure,
        }
    }

    fn ask(&mut self, now: Instant, req: StoreRequest) -> Outbox<Msg, Addr> {
        let id = now.get();
        self.pending = Some((id, id));
        vec![(
            Msg::Request {
                from: self.me,
                id,
                req,
            },
            Addr::Store,
        )]
    }

    fn finish(&mut self, slot: u64) {
        self.cursor = slot + 1;
        self.phase = Phase::Idle;
    }

    fn on_list(&mut self, items: &[pulicat_core::Stored], now: Instant) -> Outbox<Msg, Addr> {
        let mut slot = self.cursor;
        for item in items {
            if *item.key() != key(slot) {
                break;
            }
            slot += 1;
        }
        if slot - self.cursor == u64::from(PAGE) {
            self.cursor = slot;
            self.phase = Phase::Idle;
            return Vec::new();
        }
        let mut value = vec![self.me];
        value.extend_from_slice(&now.get().to_be_bytes());
        let req = StoreRequest::PutIfAbsent {
            key: key(slot),
            value: StoreValue::try_from(value.clone()).unwrap(),
        };
        self.phase = Phase::Writing {
            slot,
            value,
            sent: now.get(),
        };
        self.ask(now, req)
    }
}

impl StateMachine for Client {
    type Msg = Msg;
    type Addr = Addr;

    fn receive(&mut self, msg: Msg, now: Instant) -> Outbox<Msg, Addr> {
        let Msg::Response { id, resp } = msg else {
            return Vec::new();
        };
        match self.pending {
            Some((want, _)) if want == id => self.pending = None,
            _ => return Vec::new(),
        }
        match (self.phase.clone(), resp) {
            (Phase::Listing, StoreResponse::ListFrom(Ok(page))) => {
                return self.on_list(page.items(), now);
            }
            (
                Phase::Listing,
                StoreResponse::ListFrom(Err(ReadError::Unavailable | ReadError::Throttled)),
            ) => {
                self.phase = Phase::Idle;
            }
            (
                Phase::Writing { slot, value, .. },
                StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_))),
            ) => {
                self.acked.push((slot, value));
                self.finish(slot);
            }
            (
                Phase::Writing { slot, value, .. },
                StoreResponse::PutIfAbsent(Err(WriteError::Indeterminate)),
            ) if self.indeterminate_is_failure => {
                self.failed.push(value);
                self.finish(slot);
            }
            (Phase::Writing { slot, value, sent }, StoreResponse::PutIfAbsent(_)) => {
                let not_before = sent + self.timeout;
                self.phase = Phase::Reading {
                    slot,
                    value,
                    not_before,
                };
            }
            (Phase::Reading { slot, value, .. }, StoreResponse::Get(Ok(found))) => {
                if found.is_some_and(|s| s.value().as_bytes() == value) {
                    self.acked.push((slot, value));
                } else {
                    self.failed.push(value);
                }
                self.finish(slot);
            }
            _ => {}
        }
        Vec::new()
    }

    fn tick(&mut self, now: Instant) -> Outbox<Msg, Addr> {
        if let Some((_, sent)) = self.pending {
            if now.get() - sent <= self.timeout {
                return Vec::new();
            }
            self.pending = None;
            if let Phase::Writing { slot, value, sent } = self.phase.clone() {
                self.phase = Phase::Reading {
                    slot,
                    value,
                    not_before: sent + self.timeout,
                };
            }
        }
        if let Phase::Reading {
            slot, not_before, ..
        } = self.phase.clone()
        {
            if now.get() < not_before {
                return Vec::new();
            }
            return self.ask(now, StoreRequest::Get { key: key(slot) });
        }
        self.phase = Phase::Listing;
        let limit = ListLimit::new(NonZeroU32::new(PAGE).unwrap());
        self.ask(
            now,
            StoreRequest::ListFrom {
                from: key(self.cursor),
                limit,
            },
        )
    }
}
struct Log {
    clients: Vec<Client>,
    store: MemStore,
    retired_acked: Vec<(u64, Vec<u8>)>,
    retired_failed: Vec<Vec<u8>>,
    timeout: u64,
    indeterminate_is_failure: bool,
}

impl Log {
    fn new(
        seed: u64,
        n: u8,
        cfg: &SimConfig,
        faults: StoreFaults,
        indeterminate_is_failure: bool,
    ) -> Self {
        let timeout =
            2 * (cfg.max_delay + cfg.extra_delay_max) + cfg.tick_interval + cfg.tick_jitter;
        Self {
            clients: (0..n)
                .map(|i| Client::new(i, timeout, indeterminate_is_failure))
                .collect(),
            store: MemStore::new(seed, faults),
            retired_acked: Vec::new(),
            retired_failed: Vec::new(),
            timeout,
            indeterminate_is_failure,
        }
    }

    fn acked(&self) -> impl Iterator<Item = &(u64, Vec<u8>)> {
        self.retired_acked
            .iter()
            .chain(self.clients.iter().flat_map(|c| c.acked.iter()))
    }

    fn failed(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.retired_failed
            .iter()
            .chain(self.clients.iter().flat_map(|c| c.failed.iter()))
    }
}

impl World for Log {
    type Msg = Msg;
    type Addr = Addr;

    fn addrs(&self) -> Vec<Addr> {
        let mut all: Vec<Addr> = self.crashable();
        all.push(Addr::Store);
        all
    }

    fn crashable(&self) -> Vec<Addr> {
        self.clients.iter().map(|c| Addr::Client(c.me)).collect()
    }

    fn crash(&mut self, addr: Addr) {
        let Addr::Client(i) = addr else { return };
        let fresh = Client::new(i, self.timeout, self.indeterminate_is_failure);
        if let Some(slot) = self.clients.get_mut(usize::from(i)) {
            let old = std::mem::replace(slot, fresh);
            self.retired_acked.extend(old.acked);
            self.retired_failed.extend(old.failed);
        }
    }

    fn receive(&mut self, to: Addr, msg: Msg, now: Instant) -> Outbox<Msg, Addr> {
        match (to, msg) {
            (Addr::Client(i), msg) => self
                .clients
                .get_mut(usize::from(i))
                .map_or_else(Vec::new, |c| c.receive(msg, now)),
            (Addr::Store, Msg::Request { from, id, req }) => {
                vec![(
                    Msg::Response {
                        id,
                        resp: self.store.handle(req),
                    },
                    Addr::Client(from),
                )]
            }
            (Addr::Store, Msg::Response { .. }) => Vec::new(),
        }
    }

    fn tick(&mut self, to: Addr, now: Instant) -> Outbox<Msg, Addr> {
        match to {
            Addr::Client(i) => self
                .clients
                .get_mut(usize::from(i))
                .map_or_else(Vec::new, |c| c.tick(now)),
            Addr::Store => Vec::new(),
        }
    }
}

/// (a) written values never change, (b) acknowledged writes are present, (c) values a client
/// concluded were not written are absent.
#[derive(Default)]
struct Invariants {
    seen: BTreeMap<StoreKey, Vec<u8>>,
}

impl Checker<Log> for Invariants {
    fn check(&mut self, world: &Log, _: &Event<Msg, Addr>, _: Instant) -> Result<(), Violation> {
        for stored in world.store.entries() {
            let value = stored.value().as_bytes();
            let first = self
                .seen
                .entry(stored.key().clone())
                .or_insert_with(|| value.to_vec());
            if first != value {
                return Err(Violation(format!(
                    "slot {} changed value",
                    slot_of(stored.key())
                )));
            }
        }
        for (slot, value) in world.acked() {
            if world.store.peek(&key(*slot)).map(|s| s.value().as_bytes()) != Some(value.as_slice())
            {
                return Err(Violation(format!(
                    "acknowledged write to slot {slot} is not in the store"
                )));
            }
        }
        let failed: BTreeSet<&Vec<u8>> = world.failed().collect();
        for stored in world.store.entries() {
            if failed.contains(&stored.value().as_bytes().to_vec()) {
                return Err(Violation(format!(
                    "slot {} holds a write its client counted as failed",
                    slot_of(stored.key())
                )));
            }
        }
        Ok(())
    }
}

fn config() -> SimConfig {
    SimConfig {
        max_events: 400,
        drop_ppm: 20_000,
        dup_ppm: 20_000,
        delay_ppm: 30_000,
        extra_delay_max: 100_000_000,
        crash_ppm: 20_000,
        down_min: 20_000_000,
        down_max: 80_000_000,
        ..SimConfig::default()
    }
}

fn store_faults(overwrite_ppm: u32) -> StoreFaults {
    StoreFaults {
        write_unavailable_ppm: 30_000,
        write_throttled_ppm: 30_000,
        write_indeterminate_ppm: 60_000,
        read_unavailable_ppm: 20_000,
        read_throttled_ppm: 20_000,
        overwrite_ppm,
    }
}

#[derive(Default)]
struct Totals {
    net: FaultCounts,
    unavailable: u64,
    throttled: u64,
    indeterminate: u64,
    overwrites: u64,
}

fn run_seed(seed: u64, overwrite_ppm: u32, indeterminate_is_failure: bool) -> (RunReport, Totals) {
    let cfg = config();
    let mut world = Log::new(
        seed,
        4,
        &cfg,
        store_faults(overwrite_ppm),
        indeterminate_is_failure,
    );
    let report = run(seed, &cfg, &mut world, &mut Invariants::default());
    let c = world.store.counts();
    let totals = Totals {
        net: report.faults,
        unavailable: c.unavailable,
        throttled: c.throttled,
        indeterminate: c.indeterminate,
        overwrites: c.overwrites,
    };
    (report, totals)
}

#[test]
fn faulty_runs_are_deterministic() {
    for seed in 0..common::seed_count() {
        let (a, _) = run_seed(seed, 0, false);
        let (b, _) = run_seed(seed, 0, false);
        assert_eq!(
            (a.hash, a.event_count, a.final_time, a.faults),
            (b.hash, b.event_count, b.final_time, b.faults)
        );
    }
}

#[test]
fn correct_system_holds_and_every_fault_fires() {
    let mut t = Totals::default();
    let mut hashes = BTreeSet::new();
    for seed in 0..common::seed_count() {
        let (r, one) = run_seed(seed, 0, false);
        assert!(r.failure.is_none(), "seed {seed}: {:?}", r.failure);
        assert_eq!(r.stop, Stop::MaxEvents);
        hashes.insert(r.hash);
        t.net.dropped += one.net.dropped;
        t.net.duplicated += one.net.duplicated;
        t.net.delayed += one.net.delayed;
        t.net.crashed += one.net.crashed;
        t.net.lost_while_down += one.net.lost_while_down;
        t.unavailable += one.unavailable;
        t.throttled += one.throttled;
        t.indeterminate += one.indeterminate;
    }
    eprintln!(
        "distinct hashes {} of {}; dropped={} duplicated={} delayed={} crashed={} lost_while_down={} unavailable={} throttled={} indeterminate={}",
        hashes.len(),
        common::seed_count(),
        t.net.dropped,
        t.net.duplicated,
        t.net.delayed,
        t.net.crashed,
        t.net.lost_while_down,
        t.unavailable,
        t.throttled,
        t.indeterminate
    );
    for n in [
        t.net.dropped,
        t.net.duplicated,
        t.net.delayed,
        t.net.crashed,
        t.unavailable,
        t.throttled,
        t.indeterminate,
    ] {
        assert!(n > 0);
    }
}

fn sweep(
    name: &str,
    overwrite_ppm: u32,
    indeterminate_is_failure: bool,
) -> Vec<(RunReport, Totals)> {
    let hits: Vec<_> = (0..common::seed_count())
        .map(|s| run_seed(s, overwrite_ppm, indeterminate_is_failure))
        .filter(|(r, t)| r.failure.is_some() || t.overwrites > 0)
        .collect();
    let fired = hits.iter().filter(|(_, t)| t.overwrites > 0).count();
    let caught = hits.iter().filter(|(r, _)| r.failure.is_some()).count();
    eprintln!(
        "{name}: seeds with store overwrites: {fired} of {}; seeds with a violation: {caught}",
        common::seed_count()
    );
    hits
}

#[test]
fn overwrite_defect_is_rare_caught_and_reproducible() {
    let hits = sweep("overwrite", 1_000, false);
    let fired = hits.iter().filter(|(_, t)| t.overwrites > 0).count();
    assert!(
        fired as u64 * 20 <= common::seed_count(),
        "fires in {fired} seeds"
    );
    let (first, _) = hits.iter().find(|(r, _)| r.failure.is_some()).unwrap();
    let f = first.failure.clone().unwrap();
    eprintln!(
        "overwrite first: seed={} event_index={} message={}",
        first.seed, f.event_index, f.message
    );
    let (again, _) = run_seed(first.seed, 1_000, false);
    assert_eq!(again.failure, first.failure);
    assert_eq!(again.hash, first.hash);
}

#[test]
fn indeterminate_as_failure_is_caught() {
    let hits = sweep("indeterminate-as-failure", 0, true);
    let (first, _) = hits.iter().find(|(r, _)| r.failure.is_some()).unwrap();
    let f = first.failure.clone().unwrap();
    eprintln!(
        "indeterminate first: seed={} event_index={} message={}",
        first.seed, f.event_index, f.message
    );
    let (again, _) = run_seed(first.seed, 0, true);
    assert_eq!(again.failure, first.failure);
}
