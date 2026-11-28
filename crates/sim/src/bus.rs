//! The simulated network: a time-ordered event queue driving a user-defined world.
use crate::Rng;
use pulicat_core::{Instant, Outbox};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Debug, Write};

/// The system under test. It owns every node (each a core `StateMachine`) and routes by address.
pub trait World {
    type Msg: Clone + Debug;
    type Addr: Copy + Ord + Debug;
    /// Every address that receives ticks. Read once when a run starts.
    fn addrs(&self) -> Vec<Self::Addr>;
    /// Addresses that may crash. Durable components, such as the store, are left out.
    fn crashable(&self) -> Vec<Self::Addr>;
    /// Resets the node at `addr` to a fresh state: nothing is kept from before the crash.
    fn crash(&mut self, addr: Self::Addr);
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
    Deliver {
        to: A,
        msg: M,
    },
    Tick {
        to: A,
    },
    /// A crashed node comes back and resumes ticking.
    Restart {
        to: A,
    },
}

/// Which kind of event or fault a log entry records. `Drop`, `Dup` and `Delay` are decided when a
/// message is sent; `Lost` is a delivery to a node that is down; `Crash` replaces a tick.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    Deliver,
    Tick,
    Restart,
    Drop,
    Dup,
    Delay,
    Crash,
    Lost,
}

/// All knobs of a run. Times are nanoseconds; probabilities are parts per million.
/// The default has no faults.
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
    /// Per outgoing message: lose it, or deliver a second copy.
    pub drop_ppm: u32,
    pub dup_ppm: u32,
    /// Per delivered copy: add a random extra delay in `0..=extra_delay_max`, which reorders messages.
    pub delay_ppm: u32,
    pub extra_delay_max: u64,
    /// Per tick of a crashable node: crash it. It stays down for `down_min..=down_max`;
    /// messages and ticks addressed to it are lost meanwhile.
    pub crash_ppm: u32,
    pub down_min: u64,
    pub down_max: u64,
    /// From this time on the bus injects no network faults: no drops, duplicates, extra delays
    /// or new crashes. Nodes already down still restart on schedule.
    pub faults_until: u64,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            min_delay: 1_000_000,
            max_delay: 10_000_000,
            tick_interval: 5_000_000,
            tick_jitter: 2_000_000,
            max_events: 1000,
            max_time: u64::MAX,
            keep_log: false,
            drop_ppm: 0,
            dup_ppm: 0,
            delay_ppm: 0,
            extra_delay_max: 0,
            crash_ppm: 0,
            down_min: 0,
            down_max: 0,
            faults_until: u64::MAX,
        }
    }
}

/// How many times each fault fired in a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FaultCounts {
    pub dropped: u64,
    pub duplicated: u64,
    pub delayed: u64,
    pub crashed: u64,
    /// Deliveries discarded because the target was down.
    pub lost_while_down: u64,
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
    pub faults: FaultCounts,
    /// Empty unless `SimConfig::keep_log` is set.
    pub log: Vec<LogEntry>,
}

/// Reads the seed from `DST_SEED`. `None` if it is unset or not a `u64`.
pub fn seed_from_env() -> Option<u64> {
    std::env::var("DST_SEED").ok()?.trim().parse().ok()
}

struct Recorder {
    hash: u64,
    keep: bool,
    line: String,
    log: Vec<LogEntry>,
}

impl Recorder {
    fn add(&mut self, time: Instant, kind: EventKind, to: String, msg: String) {
        self.line.clear();
        let _ = writeln!(self.line, "{} {kind} {to} {msg}", time.get());
        for b in self.line.bytes() {
            self.hash = (self.hash ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3);
        }
        if self.keep {
            self.log.push(LogEntry {
                time,
                kind,
                to,
                msg,
            });
        }
    }
}

struct Sim<M, A> {
    queue: BTreeMap<(Instant, u64), Event<M, A>>,
    seq: u64,
    rng: Rng,
    config: SimConfig,
    down: BTreeSet<A>,
    faults: FaultCounts,
    rec: Recorder,
}

impl<M: Clone + Debug, A: Copy + Ord + Debug> Sim<M, A> {
    fn push(&mut self, at: u64, event: Event<M, A>) {
        self.seq = self.seq.wrapping_add(1);
        self.queue.insert((Instant::new(at), self.seq), event);
    }

    /// Delivery delay of one copy, with the chance of a long extra delay.
    fn delay(&mut self, now: Instant, to: A, msg: &M) -> u64 {
        let mut delay = self.rng.range(self.config.min_delay, self.config.max_delay);
        if now.get() < self.config.faults_until && self.rng.chance(self.config.delay_ppm) {
            delay = delay.saturating_add(self.rng.range(0, self.config.extra_delay_max));
            self.faults.delayed = self.faults.delayed.saturating_add(1);
            self.rec
                .add(now, EventKind::Delay, format!("{to:?}"), format!("{msg:?}"));
        }
        delay
    }

    fn send(&mut self, now: Instant, outbox: Outbox<M, A>) {
        let faulty = now.get() < self.config.faults_until;
        for (msg, to) in outbox {
            if faulty && self.rng.chance(self.config.drop_ppm) {
                self.faults.dropped = self.faults.dropped.saturating_add(1);
                self.rec
                    .add(now, EventKind::Drop, format!("{to:?}"), format!("{msg:?}"));
                continue;
            }
            let delay = self.delay(now, to, &msg);
            if faulty && self.rng.chance(self.config.dup_ppm) {
                self.faults.duplicated = self.faults.duplicated.saturating_add(1);
                self.rec
                    .add(now, EventKind::Dup, format!("{to:?}"), format!("{msg:?}"));
                let copy_delay = self.delay(now, to, &msg);
                self.push(
                    now.get().saturating_add(copy_delay),
                    Event::Deliver {
                        to,
                        msg: msg.clone(),
                    },
                );
            }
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
        Event::Restart { to } => (EventKind::Restart, format!("{to:?}"), String::new()),
    }
}

impl fmt::Display for EventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Deliver => "deliver",
            Self::Tick => "tick",
            Self::Restart => "restart",
            Self::Drop => "drop",
            Self::Dup => "dup",
            Self::Delay => "delay",
            Self::Crash => "crash",
            Self::Lost => "lost",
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
    let rec = Recorder {
        hash: 0xcbf2_9ce4_8422_2325,
        keep: config.keep_log,
        line: String::new(),
        log: Vec::new(),
    };
    let mut sim: Sim<W::Msg, W::Addr> = Sim {
        queue: BTreeMap::new(),
        seq: 0,
        rng: Rng::new(seed),
        config: config.clone(),
        down: BTreeSet::new(),
        faults: FaultCounts::default(),
        rec,
    };
    let crashable: BTreeSet<W::Addr> = world.crashable().into_iter().collect();
    for to in world.addrs() {
        sim.schedule_tick(Instant::new(0), to);
    }
    let mut stop = Stop::QueueEmpty;
    let mut failure = None;
    let mut event_count: u64 = 0;
    let mut final_time = Instant::new(0);
    while let Some(entry) = sim.queue.first_entry() {
        if event_count >= config.max_events {
            stop = Stop::MaxEvents;
            break;
        }
        let now = entry.key().0;
        if now.get() > config.max_time {
            stop = Stop::MaxTime;
            break;
        }
        let event = entry.remove();
        final_time = now;
        let (kind, to, msg) = describe(&event);
        sim.rec.add(now, kind, to, msg);
        let outbox = match &event {
            Event::Deliver { to, msg } if sim.down.contains(to) => {
                sim.faults.lost_while_down = sim.faults.lost_while_down.saturating_add(1);
                sim.rec
                    .add(now, EventKind::Lost, format!("{to:?}"), format!("{msg:?}"));
                Vec::new()
            }
            Event::Deliver { to, msg } => world.receive(*to, msg.clone(), now),
            Event::Tick { to }
                if crashable.contains(to)
                    && now.get() < config.faults_until
                    && sim.rng.chance(config.crash_ppm) =>
            {
                world.crash(*to);
                sim.down.insert(*to);
                sim.faults.crashed = sim.faults.crashed.saturating_add(1);
                sim.rec
                    .add(now, EventKind::Crash, format!("{to:?}"), String::new());
                let down = sim.rng.range(config.down_min, config.down_max);
                sim.push(now.get().saturating_add(down), Event::Restart { to: *to });
                Vec::new()
            }
            Event::Tick { to } => {
                sim.schedule_tick(now, *to);
                world.tick(*to, now)
            }
            Event::Restart { to } => {
                sim.down.remove(to);
                sim.schedule_tick(now, *to);
                Vec::new()
            }
        };
        sim.send(now, outbox);
        let index = event_count;
        event_count = index.saturating_add(1);
        if let Err(Violation(message)) = checker.check(world, &event, now) {
            failure = Some(Failure {
                event_index: index,
                message,
            });
            stop = Stop::Violation;
            break;
        }
    }
    RunReport {
        seed,
        stop,
        failure,
        hash: sim.rec.hash,
        event_count,
        final_time,
        faults: sim.faults,
        log: sim.rec.log,
    }
}
