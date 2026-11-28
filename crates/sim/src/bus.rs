//! The simulated network: a time-ordered event queue driving a user-defined world.
use crate::Rng;
use pulicat_core::{Instant, Outbox};
use std::collections::BTreeMap;
use std::fmt::{self, Debug, Write};

/// The system under test. It owns every node (each a core `StateMachine`) and routes by address.
pub trait World {
    type Msg: Clone + Debug;
    type Addr: Copy + Ord + Debug;
    /// Every address that receives ticks. Read once when a run starts.
    fn addrs(&self) -> Vec<Self::Addr>;
    fn receive(
        &mut self,
        to: Self::Addr,
        msg: Self::Msg,
        now: Instant,
    ) -> Outbox<Self::Msg, Self::Addr>;
    fn tick(&mut self, to: Self::Addr, now: Instant) -> Outbox<Self::Msg, Self::Addr>;
}

/// One thing that happens at one moment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event<M, A> {
    Deliver { to: A, msg: M },
    Tick { to: A },
}

/// Which kind of event a log entry records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    Deliver,
    Tick,
}

/// All knobs of a run. Times are nanoseconds; probabilities are parts per million.
#[derive(Clone, Debug)]
pub struct SimConfig {
    /// Smallest and largest delivery delay of a message.
    pub min_delay: u64,
    pub max_delay: u64,
    /// Time between ticks of one node, plus a random extra in `0..=tick_jitter`.
    pub tick_interval: u64,
    pub tick_jitter: u64,
    /// The run stops before processing event number `max_events`, or an event later than `max_time`.
    pub max_events: u64,
    pub max_time: u64,
    /// Keep every processed event in `RunReport::log`. The hash is computed either way.
    pub keep_log: bool,
}

/// A broken invariant, reported by a checker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation(pub String);

/// Called after every event. Returning an error stops the run.
pub trait Checker<W: World> {
    fn check(
        &mut self,
        world: &W,
        event: &Event<W::Msg, W::Addr>,
        now: Instant,
    ) -> Result<(), Violation>;
}

impl<W: World, F> Checker<W> for F
where
    F: FnMut(&W, &Event<W::Msg, W::Addr>, Instant) -> Result<(), Violation>,
{
    fn check(
        &mut self,
        world: &W,
        event: &Event<W::Msg, W::Addr>,
        now: Instant,
    ) -> Result<(), Violation> {
        self(world, event, now)
    }
}

/// One processed event: `msg` is the message's `Debug` text, empty for a tick.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    pub time: Instant,
    pub kind: EventKind,
    pub to: String,
    pub msg: String,
}

/// Why a run ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    QueueEmpty,
    MaxEvents,
    MaxTime,
    Violation,
}

/// The violation that ended a run: the zero-based index of the event after which it was found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub event_index: u64,
    pub message: String,
}

/// What a run produced. Equal seeds and configs give equal reports.
#[derive(Clone, Debug)]
pub struct RunReport {
    pub seed: u64,
    pub stop: Stop,
    pub failure: Option<Failure>,
    /// FNV-1a 64-bit hash over the canonical text of every processed event.
    pub hash: u64,
    pub event_count: u64,
    pub final_time: Instant,
    /// Empty unless `SimConfig::keep_log` is set.
    pub log: Vec<LogEntry>,
}

/// Reads the seed from `DST_SEED`. `None` if it is unset or not a `u64`.
pub fn seed_from_env() -> Option<u64> {
    std::env::var("DST_SEED").ok()?.trim().parse().ok()
}

struct Fnv(u64);

impl Fnv {
    fn feed(&mut self, text: &str) {
        for b in text.bytes() {
            self.0 = (self.0 ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

struct Sim<M, A> {
    queue: BTreeMap<(Instant, u64), Event<M, A>>,
    seq: u64,
    rng: Rng,
    config: SimConfig,
}

impl<M, A> Sim<M, A> {
    fn push(&mut self, at: u64, event: Event<M, A>) {
        self.seq = self.seq.wrapping_add(1);
        self.queue.insert((Instant::new(at), self.seq), event);
    }

    fn send(&mut self, now: Instant, outbox: Outbox<M, A>) {
        for (msg, to) in outbox {
            let delay = self.rng.range(self.config.min_delay, self.config.max_delay);
            self.push(now.get().saturating_add(delay), Event::Deliver { to, msg });
        }
    }

    fn schedule_tick(&mut self, now: Instant, to: A) {
        let jitter = self.rng.range(0, self.config.tick_jitter);
        let delay = self.config.tick_interval.saturating_add(jitter);
        self.push(now.get().saturating_add(delay), Event::Tick { to });
    }
}

fn describe<M: Debug, A: Debug>(event: &Event<M, A>) -> (EventKind, String, String) {
    match event {
        Event::Deliver { to, msg } => (EventKind::Deliver, format!("{to:?}"), format!("{msg:?}")),
        Event::Tick { to } => (EventKind::Tick, format!("{to:?}"), String::new()),
    }
}

impl fmt::Display for EventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Deliver => "deliver",
            Self::Tick => "tick",
        })
    }
}

/// Runs `world` under `seed` until the queue is empty, a limit is reached or the checker objects.
/// Prints `sim seed=<seed>` first. Each node ticks forever, so without limits a run never ends.
pub fn run<W: World, C: Checker<W>>(
    seed: u64,
    config: &SimConfig,
    world: &mut W,
    checker: &mut C,
) -> RunReport {
    println!("sim seed={seed}");
    let mut sim: Sim<W::Msg, W::Addr> = Sim {
        queue: BTreeMap::new(),
        seq: 0,
        rng: Rng::new(seed),
        config: config.clone(),
    };
    for to in world.addrs() {
        sim.schedule_tick(Instant::new(0), to);
    }
    let mut hash = Fnv(0xcbf2_9ce4_8422_2325);
    let mut report = RunReport {
        seed,
        stop: Stop::QueueEmpty,
        failure: None,
        hash: 0,
        event_count: 0,
        final_time: Instant::new(0),
        log: Vec::new(),
    };
    let mut line = String::new();
    while let Some(entry) = sim.queue.first_entry() {
        if report.event_count >= config.max_events {
            report.stop = Stop::MaxEvents;
            break;
        }
        let now = entry.key().0;
        if now.get() > config.max_time {
            report.stop = Stop::MaxTime;
            break;
        }
        let event = entry.remove();
        report.final_time = now;
        let (kind, to, msg) = describe(&event);
        line.clear();
        let _ = writeln!(line, "{} {kind} {to} {msg}", now.get());
        hash.feed(&line);
        if config.keep_log {
            report.log.push(LogEntry {
                time: now,
                kind,
                to,
                msg,
            });
        }
        let outbox = match &event {
            Event::Deliver { to, msg } => world.receive(*to, msg.clone(), now),
            Event::Tick { to } => {
                sim.schedule_tick(now, *to);
                world.tick(*to, now)
            }
        };
        sim.send(now, outbox);
        let index = report.event_count;
        report.event_count = index.saturating_add(1);
        if let Err(Violation(message)) = checker.check(world, &event, now) {
            report.failure = Some(Failure {
                event_index: index,
                message,
            });
            report.stop = Stop::Violation;
            break;
        }
    }
    report.hash = hash.0;
    report
}
