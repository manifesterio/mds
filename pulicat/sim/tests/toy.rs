//! A three-node token ring exercising delivery, ticks and the checker.
mod common;

use pulicat_core::{Instant, Outbox, StateMachine};
use pulicat_sim::{Event, SimConfig, Stop, Violation, World, run};

#[derive(Clone, Debug)]
struct Token {
    hops: u32,
}

struct Node {
    next: u8,
    tokens: u32,
    hops: u32,
    duplicate_bug: bool,
}

impl StateMachine for Node {
    type Msg = Token;
    type Addr = u8;

    fn receive(&mut self, msg: Token, _now: Instant) -> Outbox<Token, u8> {
        self.tokens += 1;
        self.hops = msg.hops;
        Vec::new()
    }

    fn tick(&mut self, now: Instant) -> Outbox<Token, u8> {
        if self.tokens == 0 {
            return Vec::new();
        }
        let out = vec![(
            Token {
                hops: self.hops + 1,
            },
            self.next,
        )];
        // The planted bug keeps the token as well as sending it, on some timings only.
        if !(self.duplicate_bug && now.get().is_multiple_of(11)) {
            self.tokens -= 1;
        }
        out
    }
}

struct Ring {
    nodes: [Node; 3],
    in_flight: u32,
}

impl Ring {
    fn new(duplicate_bug: bool) -> Self {
        let node = |next, tokens| Node {
            next,
            tokens,
            hops: 0,
            duplicate_bug,
        };
        Self {
            nodes: [node(1, 1), node(2, 0), node(0, 0)],
            in_flight: 0,
        }
    }

    fn total_tokens(&self) -> u32 {
        self.nodes.iter().map(|n| n.tokens).sum::<u32>() + self.in_flight
    }

    fn sent(&mut self, out: &Outbox<Token, u8>) {
        self.in_flight += u32::try_from(out.len()).unwrap();
    }
}

impl World for Ring {
    type Msg = Token;
    type Addr = u8;

    fn addrs(&self) -> Vec<u8> {
        vec![0, 1, 2]
    }

    fn crashable(&self) -> Vec<u8> {
        Vec::new()
    }

    fn crash(&mut self, _addr: u8) {}

    fn stallable(&self) -> Vec<u8> {
        vec![0, 1, 2]
    }

    fn receive(&mut self, to: u8, msg: Token, now: Instant) -> Outbox<Token, u8> {
        self.in_flight -= 1;
        let out = self.nodes[usize::from(to)].receive(msg, now);
        self.sent(&out);
        out
    }

    fn tick(&mut self, to: u8, now: Instant) -> Outbox<Token, u8> {
        let out = self.nodes[usize::from(to)].tick(now);
        self.sent(&out);
        out
    }
}

fn config() -> SimConfig {
    SimConfig {
        min_delay: 1_000_000,
        max_delay: 10_000_000,
        tick_interval: 5_000_000,
        tick_jitter: 2_000_000,
        max_events: 200,
        max_time: u64::MAX,
        keep_log: false,
        ..SimConfig::default()
    }
}

fn at_most_one_token(world: &Ring, _: &Event<Token, u8>, _: Instant) -> Result<(), Violation> {
    match world.total_tokens() {
        0 | 1 => Ok(()),
        n => Err(Violation(format!("{n} tokens exist"))),
    }
}

fn run_seed(seed: u64, bug: bool) -> pulicat_sim::RunReport {
    run(seed, &config(), &mut Ring::new(bug), &mut at_most_one_token)
}

#[test]
fn same_seed_same_run_and_seeds_differ() {
    let mut hashes = std::collections::BTreeSet::new();
    for seed in 0..common::seed_count() {
        let (a, b) = (run_seed(seed, false), run_seed(seed, false));
        assert_eq!(
            (a.hash, a.event_count, a.final_time),
            (b.hash, b.event_count, b.final_time)
        );
        assert_eq!(a.stop, Stop::MaxEvents);
        assert!(a.failure.is_none());
        hashes.insert(a.hash);
    }
    eprintln!(
        "distinct hashes: {} of {}",
        hashes.len(),
        common::seed_count()
    );
    let seeds = common::seed_count();
    assert!(hashes.len() as u64 * 100 >= seeds * 95);
}

#[test]
fn log_matches_event_count_and_does_not_change_hash() {
    let mut cfg = config();
    cfg.keep_log = true;
    let logged = run(5, &cfg, &mut Ring::new(false), &mut at_most_one_token);
    assert_eq!(logged.log.len() as u64, logged.event_count);
    assert_eq!(logged.hash, run_seed(5, false).hash);
}

#[test]
fn planted_duplication_is_caught_and_reproduces() {
    let failing: Vec<_> = (0..common::seed_count())
        .map(|s| run_seed(s, true))
        .filter(|r| r.failure.is_some())
        .collect();
    eprintln!(
        "violations in {} of {} seeds",
        failing.len(),
        common::seed_count()
    );
    let first = failing.first().unwrap();
    let failure = first.failure.clone().unwrap();
    eprintln!(
        "first: seed={} event_index={} message={}",
        first.seed, failure.event_index, failure.message
    );
    let again = run_seed(first.seed, true);
    assert_eq!(again.failure, first.failure);
    assert_eq!(again.stop, Stop::Violation);
    assert_eq!(again.hash, first.hash);
    assert_eq!(again.event_count, failure.event_index + 1);
    assert!((0..common::seed_count()).all(|s| run_seed(s, false).failure.is_none()));
}

#[test]
fn a_stalled_node_loses_nothing_and_resumes() {
    let cfg = SimConfig {
        stall_ppm: 100_000,
        stall_min: 20_000_000,
        stall_max: 50_000_000,
        max_events: 600,
        ..config()
    };
    let (mut stalls, mut hashes) = (0, std::collections::BTreeSet::new());
    for seed in 0..common::seed_count().min(200) {
        let a = run(seed, &cfg, &mut Ring::new(false), &mut at_most_one_token);
        let b = run(seed, &cfg, &mut Ring::new(false), &mut at_most_one_token);
        assert_eq!((a.hash, a.faults), (b.hash, b.faults), "seed {seed}");
        assert!(a.failure.is_none(), "seed {seed}: {:?}", a.failure);
        assert_eq!(a.stop, Stop::MaxEvents, "seed {seed}");
        assert!(a.faults.longest_stall <= cfg.stall_max, "seed {seed}");
        assert_eq!(a.faults.lost_while_down, 0);
        stalls += a.faults.stalled;
        hashes.insert(a.hash);
    }
    assert!(stalls > 0, "no stall happened");
    assert!(hashes.len() > 100);
}

#[test]
fn a_stall_ends_by_stall_until() {
    let cfg = SimConfig {
        stall_ppm: 1_000_000,
        stall_min: 30_000_000,
        stall_max: 30_000_000,
        stall_until: 100_000_000,
        max_time: 1_000_000_000,
        max_events: 100_000,
        ..config()
    };
    let r = run(1, &cfg, &mut Ring::new(false), &mut at_most_one_token);
    assert_eq!(r.stop, Stop::MaxTime);
    assert!(r.faults.stalled > 0 && r.faults.stalled < 40);
    assert_eq!(r.faults.longest_stall, 30_000_000);
}
