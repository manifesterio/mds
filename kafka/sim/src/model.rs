//! One run of the model: the world, its clock and its step loop.

use std::collections::{BTreeMap, BTreeSet};

use crate::broker::Broker;
use crate::client::{Batch, Client};
use crate::config::ModelConfig;
use crate::facts::{EntryFact, Event, History, LogEntryView, ObjectKey, Outcome, StateView};
use crate::invariants::all_invariants;
use crate::rng::Rng;
use crate::s3::S3;
use crate::store::{Key, Op, Store, Submitted};

/// Ticks before a producer sends a batch again.
pub const CLIENT_TIMEOUT: u64 = 80;
/// A broker never commits a segment older than this.
pub const MAX_COMMIT_AGE: u64 = 40;
/// Cleanup deletes an unfenced run's orphan only when it is older than this.
pub const ORPHAN_AGE: u64 = 120;
/// Ticks a broker may be down before its run is fenced.
pub const DEATH_TIMEOUT: u64 = 15;
/// Ticks until a crashed broker comes back as a new run.
pub const RESTART_DELAY: u64 = 25;
/// Steps allowed for the drain after the load.
const DRAIN_STEPS: u32 = 3000;
const IDEMPOTENT_CLIENTS: u64 = 4;
const PLAIN_CLIENTS: u64 = 2;

pub struct World {
    pub cfg: ModelConfig,
    pub rng: Rng,
    pub tick: u64,
    pub store: Store,
    pub s3: S3,
    pub events: Vec<Event>,
    pub brokers: Vec<Broker>,
    pub clients: Vec<Client>,
    pub next_run: u64,
    pub next_txn: u64,
    pub next_record: u64,
    /// A quiet world takes no new batches and has no faults.
    quiet: bool,
}

/// What a transaction's ops did, read off the ops and their results.
pub struct Applied {
    pub seg: Option<ObjectKey>,
    pub fenced: Vec<u64>,
    pub watermarks: Vec<(u32, u64)>,
    pub entries: Vec<EntryFact>,
}

/// Reads the facts out of the ops of an applied transaction and the values it returned.
pub fn summarize(ops: &[Op], values: &[u64]) -> Applied {
    let mut applied = Applied {
        seg: None,
        fenced: Vec::new(),
        watermarks: Vec::new(),
        entries: Vec::new(),
    };
    let mut values = values.iter().copied();
    for op in ops {
        match op {
            Op::PutIfAbsent(Key::Seg(key), _) => applied.seg = Some(*key),
            Op::PutIfAbsent(Key::Fence(run), _) => applied.fenced.push(*run),
            Op::Append {
                partition,
                count,
                entry,
            } => {
                let end = values.next().unwrap_or(0);
                applied.watermarks.push((*partition, end));
                applied.entries.push(EntryFact {
                    partition: *partition,
                    base: end.saturating_sub(*count),
                    count: *count,
                    producer: entry.producer,
                });
            }
            Op::NextSeq { .. } => {
                values.next();
            }
            Op::Reserve { partition, .. } | Op::SetCounter { partition, .. } => {
                let value = values.next().unwrap_or(0);
                applied.watermarks.push((*partition, value));
            }
            Op::PutEntry {
                partition, entry, ..
            } => applied.entries.push(EntryFact {
                partition: *partition,
                base: entry.base,
                count: entry.count,
                producer: entry.producer,
            }),
            _ => {}
        }
    }
    applied
}

impl World {
    fn new(seed: u64, cfg: &ModelConfig) -> Self {
        let brokers = (1..=u64::try_from(cfg.brokers).unwrap_or(1))
            .map(Broker::new)
            .collect();
        let idempotent = (1..=IDEMPOTENT_CLIENTS).map(|p| Client::new(Some(p)));
        let plain = (0..PLAIN_CLIENTS).map(|_| Client::new(None));
        Self {
            cfg: cfg.clone(),
            rng: Rng::new(seed),
            tick: 0,
            store: Store::new(cfg.dedup_window),
            s3: S3::default(),
            events: Vec::new(),
            brokers,
            clients: idempotent.chain(plain).collect(),
            next_run: u64::try_from(cfg.brokers).unwrap_or(1).saturating_add(1),
            next_txn: 0,
            next_record: 0,
            quiet: false,
        }
    }

    /// A roll for a fault or a new batch: never true once the world is quiet.
    pub fn roll(&mut self, per_mille: u32) -> bool {
        !self.quiet && self.rng.chance(per_mille)
    }

    pub fn new_txn(&mut self) -> u64 {
        self.next_txn = self.next_txn.saturating_add(1);
        self.next_txn
    }

    /// Runs a transaction and records what it did.
    pub fn submit(&mut self, txn: u64, ops: &[Op]) -> Submitted {
        let submitted = self.store.submit(txn, ops);
        if submitted.fresh
            && let Ok(values) = &submitted.result
        {
            let applied = summarize(ops, values);
            for run in applied.fenced {
                self.events.push(Event::Fenced { run });
            }
            for (partition, value) in applied.watermarks {
                self.events.push(Event::HighWatermark { partition, value });
            }
            if let Some(key) = applied.seg {
                self.events.push(Event::Committed {
                    run: key.run,
                    seq: key.seq,
                    entries: applied.entries,
                });
            }
        }
        submitted
    }

    /// Tells a batch's producer that it is stored at `base`.
    pub fn ack(&mut self, batch: &Batch, base: u64) {
        self.events.push(Event::Acked {
            partition: batch.partition,
            producer: batch.producer,
            base,
            records: batch.records.clone(),
        });
        if let Some(client) = self.clients.get_mut(batch.client) {
            client.complete(batch);
        }
    }

    fn step(&mut self) {
        self.tick = self.tick.saturating_add(1);
        self.revive_brokers();
        self.death_job();
        if self.roll(self.cfg.faults.false_fence) {
            self.false_fence();
        }
        if self.roll(self.cfg.faults.cleanup) {
            self.cleanup();
        }
        if self.rng.chance(50) {
            self.consumer_fetch();
        }
        let brokers = self.brokers.len();
        let actors = u64::try_from(brokers.saturating_add(self.clients.len())).unwrap_or(1);
        let pick = usize::try_from(self.rng.below(actors)).unwrap_or(0);
        if pick < brokers {
            self.step_broker(pick);
        } else {
            self.step_client(pick.saturating_sub(brokers));
        }
    }

    /// Stops new batches and faults, then steps until the world settles or `DRAIN_STEPS` pass.
    fn drain(&mut self) {
        self.quiet = true;
        for _ in 0..DRAIN_STEPS {
            if self.settled() {
                break;
            }
            self.step();
        }
    }

    /// Nothing left to do: every producer is answered and every broker is idle.
    fn settled(&self) -> bool {
        self.clients.iter().all(Client::is_idle) && self.brokers.iter().all(Broker::is_idle)
    }

    /// The objects still stored, found by the exact key of every number a run handed out.
    fn stored_objects(&self) -> BTreeSet<ObjectKey> {
        let mut found = BTreeSet::new();
        for (run, count) in self.store.runs() {
            for seq in 0..count {
                let key = ObjectKey { run, seq };
                if self.s3.get(key).is_some() {
                    found.insert(key);
                }
            }
        }
        found
    }

    fn state_view(&self) -> StateView {
        let mut log = BTreeMap::new();
        let mut high_watermarks = BTreeMap::new();
        for partition in 0..self.cfg.partitions {
            let entries = self
                .store
                .entries_after(partition, 0)
                .into_iter()
                .map(|e| LogEntryView {
                    base: e.base,
                    count: e.count,
                    object: e.object,
                    producer: e.producer,
                })
                .collect();
            log.insert(partition, entries);
            high_watermarks.insert(partition, self.store.counter(partition));
        }
        StateView {
            log,
            objects: self.stored_objects(),
            fenced: self.store.fenced_runs(),
            high_watermarks,
        }
    }
}

/// Runs the model under `seed` and checks every invariant against what it did.
pub fn run(seed: u64, config: &ModelConfig) -> Outcome {
    let mut world = World::new(seed, config);
    for _ in 0..config.steps {
        world.step();
    }
    world.drain();
    for partition in 0..config.partitions {
        world.fetch(partition, 0);
    }
    let state = world.state_view();
    let history = History {
        events: world.events,
    };
    let violations = all_invariants()
        .iter()
        .filter_map(|i| i.check(&history, &state).err())
        .collect();
    Outcome {
        history,
        state,
        violations,
    }
}
