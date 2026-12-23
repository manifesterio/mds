//! The stores, seed, clock skew and history that every host of one run shares.
use super::{
    Bugs, EPOCH_MS, Fnv, LOGLET_LINK, META_LINK, Queued, ServerLinks, Start, elapsed_ms, trim_grace,
};
use crate::counters::Counters;
use crate::history::Event;
use crate::hooks::{Hooks, Probe};
use crate::invariants::ChainHistory;
use crate::stores::{
    Link, LinkControl, Referee, SimSnapshotStore, SimStore, SnapshotBugs, StoreBugs,
};
use pulicat_adapters::DynamoEndpoint;
use pulicat_core::{
    BucketName, LogletConfig, ReplicaId, SnapshotLocation, TableName, VirtualTableId,
};
use pulicat_server::config::{BackendConfig, Config};
use pulicat_server::env::{
    DynSnapshotStore, DynStore, Encoder, Env, Injected, ReplicaIds, WallClock,
};
use pulicat_sim::{Rng, sub_seed};
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What every host of one run shares: the stores, the seed, the clock skew and the history.
#[derive(Clone, Debug)]
pub struct World {
    pub seed: u64,
    meta: SimStore,
    loglets: SimStore,
    snapshots: SimSnapshotStore,
    /// Milliseconds added to every server's wall clock; a scenario can raise it.
    skew: Arc<AtomicU64>,
    /// Milliseconds added to one server's wall clock alone.
    lone_skew: Arc<Mutex<BTreeMap<u64, u64>>>,
    counters: Counters,
    bugs: Bugs,
    hooks: Arc<Hooks>,
    referee: Referee,
    /// Whether each server host has started serving since it last started.
    serving: Arc<Mutex<BTreeMap<u64, Arc<AtomicBool>>>>,
    admin_queue: Arc<Mutex<VecDeque<Queued>>>,
    admin_wake: Arc<tokio::sync::Notify>,
    links: Arc<Mutex<BTreeMap<u64, ServerLinks>>>,
    history: Arc<Mutex<Vec<Event>>>,
    /// How each server host last started.
    starts: Arc<Mutex<BTreeMap<u64, Start>>>,
    /// The host number of each server name.
    hosts: Arc<Mutex<BTreeMap<&'static str, u64>>>,
}

impl World {
    pub fn new(seed: u64) -> Self {
        Self::with_bugs(seed, Bugs::default())
    }

    /// The meta store of this run.
    pub fn meta(&self) -> SimStore {
        self.meta.clone()
    }

    /// The loglet store of this run.
    pub fn loglets(&self) -> SimStore {
        self.loglets.clone()
    }

    /// The snapshot store of this run.
    pub fn snapshots(&self) -> SimSnapshotStore {
        self.snapshots.clone()
    }

    /// Milliseconds added to every server's wall clock.
    pub fn skew(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.skew)
    }

    /// Milliseconds added to one server's wall clock alone.
    pub fn lone_skew(&self) -> Arc<Mutex<BTreeMap<u64, u64>>> {
        Arc::clone(&self.lone_skew)
    }

    /// Counts of what this run did.
    pub fn counters(&self) -> Counters {
        self.counters.clone()
    }

    /// The defects this run plants.
    pub fn bugs(&self) -> Bugs {
        self.bugs
    }

    /// The crash points armed for this run.
    pub fn hooks(&self) -> Arc<Hooks> {
        Arc::clone(&self.hooks)
    }

    /// Wakes the admin client when a call is queued.
    pub fn admin_wake(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.admin_wake)
    }

    /// A world whose stores and clients carry the defects in `bugs`.
    pub fn with_bugs(seed: u64, bugs: Bugs) -> Self {
        let counters = Counters::default();
        let loglet_bugs = StoreBugs {
            drop_acked_ppm: bugs.drop_acked_ppm,
            hide_slot_ppm: bugs.hide_slot_ppm,
            overwrite_ppm: bugs.overwrite_ppm,
            delete_overrun_ppm: bugs.loglet_delete_overrun_ppm,
        };
        let snapshot_bugs = SnapshotBugs {
            drop_part_ppm: bugs.snapshot_drops_parts_ppm,
            corrupt_read_ppm: bugs.snapshot_corrupt_read_ppm,
            delete_newest_ppm: bugs.snapshot_delete_newest_ppm,
        };
        let skew = Arc::new(AtomicU64::new(0));
        let meta = SimStore::new(sub_seed(seed ^ 1));
        let true_skew = Arc::clone(&skew);
        let grace_ms = u64::try_from(trim_grace(seed).as_millis()).unwrap_or(u64::MAX);
        let referee = Referee::new(meta.clone(), grace_ms, move || {
            elapsed_ms()
                .saturating_add(EPOCH_MS)
                .saturating_add(true_skew.load(Ordering::SeqCst))
        });
        let snapshots = SimSnapshotStore::with_bugs(
            sub_seed(seed ^ 3),
            snapshot_bugs,
            counters.clone(),
            Some(referee.clone()),
        );
        Self {
            seed,
            meta,
            loglets: SimStore::with_bugs(sub_seed(seed ^ 2), loglet_bugs, counters.clone())
                .watched(referee.clone()),
            snapshots,
            skew,
            lone_skew: Arc::default(),
            hooks: Arc::new(Hooks::new(counters.clone())),
            counters,
            bugs,
            referee,
            serving: Arc::default(),
            admin_queue: Arc::default(),
            admin_wake: Arc::default(),
            links: Arc::default(),
            history: Arc::default(),
            starts: Arc::default(),
            hosts: Arc::default(),
        }
    }

    /// Says that the server called `name` runs on host `host`.
    pub(crate) fn name_host(&self, name: &'static str, host: u64) {
        self.hosts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(name, host);
    }

    /// How the server called `name` last started, if it did.
    pub fn start_of(&self, name: &str) -> Option<Start> {
        let host = *self
            .hosts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)?;
        self.starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&host)
            .copied()
    }

    /// What the invariants that watch the stores found.
    pub fn violations(&self) -> Vec<crate::history::Violation> {
        self.referee.violations()
    }

    /// Every chain record the meta store held.
    ///
    /// # Errors
    /// If a record does not decode.
    pub fn chain_history(&self) -> Result<ChainHistory, pulicat_core::DecodeError> {
        ChainHistory::from_values(&self.meta.journal(&pulicat_core::chain_key()))
    }

    /// Whether each server host is serving.
    pub fn serving(&self) -> BTreeMap<u64, bool> {
        let serving = self
            .serving
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        serving
            .iter()
            .map(|(host, up)| (*host, up.load(Ordering::SeqCst)))
            .collect()
    }

    /// The flag that says whether server `host` serves.
    pub fn serving_flag(&self, host: u64) -> Arc<AtomicBool> {
        let mut serving = self
            .serving
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(serving.entry(host).or_default())
    }

    pub(crate) fn admin_queue(&self) -> std::sync::MutexGuard<'_, VecDeque<Queued>> {
        self.admin_queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The connections server `host` holds to the stores. Every incarnation of the host gets the
    /// same ones, so their random streams carry on where the last incarnation left them.
    pub fn links(&self, host: u64) -> ServerLinks {
        let mut links = self
            .links
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        links
            .entry(host)
            .or_insert_with(|| {
                let control = LinkControl::default();
                let seed =
                    |which: u64| sub_seed(sub_seed(self.seed ^ 0x6c69_6e6b) ^ (host << 8) ^ which);
                ServerLinks {
                    meta: Link::new(
                        control.clone(),
                        seed(1),
                        self.counters.clone(),
                        META_LINK,
                        40,
                    ),
                    loglets: Link::new(
                        control.clone(),
                        seed(2),
                        self.counters.clone(),
                        LOGLET_LINK,
                        1,
                    ),
                    snapshots: control.snapshot_link(seed(3), self.counters.clone(), 40),
                    control,
                }
            })
            .clone()
    }

    /// The simulated wall clock of server `host`: a fixed start, the simulated time elapsed, the
    /// skew every clock has and the skew of this clock alone.
    pub fn wall_clock(&self, host: u64) -> WallClock {
        let skew = Arc::clone(&self.skew);
        let lone = Arc::clone(&self.lone_skew);
        WallClock::from_fn(move || {
            let lone = lone
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&host)
                .copied()
                .unwrap_or(0);
            EPOCH_MS
                .saturating_add(elapsed_ms())
                .saturating_add(skew.load(Ordering::SeqCst))
                .saturating_add(lone)
        })
    }

    /// The environment of one run of a server: replica ids drawn from the seed, the host index
    /// and the number of times the host started before.
    pub fn env(&self, host: u64, incarnation: u64) -> Env {
        let snapshot = self
            .meta
            .peek(&pulicat_core::chain_key())
            .and_then(|s| pulicat_core::StoredChain::from_stored(&s).ok())
            .is_some_and(|c| c.chain().snapshot().is_some());
        self.starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                host,
                Start {
                    incarnation,
                    snapshot,
                },
            );
        let rng = Rng::new(sub_seed(sub_seed(sub_seed(self.seed) ^ host) ^ incarnation));
        let rng = Mutex::new(rng);
        let ids = ReplicaIds::from_fn(move || {
            let mut rng = rng
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let (high, low) = (rng.next_u64(), rng.next_u64());
            ReplicaId::new((u128::from(high) << 64) | u128::from(low))
        });
        let links = self.links(host);
        let probe = Arc::new(Probe::new(
            usize::try_from(host).unwrap_or(0),
            Arc::clone(&self.hooks),
            self.serving_flag(host),
        ));
        let loglets = self.loglets.via(links.loglets).probed(Arc::clone(&probe));
        let injected = Injected {
            meta: Arc::new(self.meta.via(links.meta)) as Arc<dyn DynStore>,
            loglets: Arc::new(move |config| match config {
                LogletConfig::Dynamo { .. } => Some(Arc::new(loglets.clone()) as Arc<dyn DynStore>),
                _ => None,
            }),
            snapshots: Some(
                Arc::new(self.snapshots.via(links.snapshots, probe)) as Arc<dyn DynSnapshotStore>
            ),
        };
        Env {
            wall: self.wall_clock(host),
            ids,
            encoder: Encoder::Task,
            backend: Some(injected),
        }
    }

    /// The configuration every server runs with. The backend is named only to say which kind of
    /// loglet the first one is; nothing connects to it.
    ///
    /// # Panics
    /// If a built-in name is not valid.
    pub fn config(&self) -> Config {
        let table = |name: &str| TableName::try_from(name.to_owned()).expect("a valid table name");
        let endpoint = DynamoEndpoint {
            endpoint_url: None,
            region: "sim".to_owned(),
            request_timeout: Duration::from_secs(1),
            static_credentials: None,
        };
        let mut config = Config::new(
            VirtualTableId::try_from("sim".to_owned()).expect("a valid virtual table"),
            table("meta"),
            table("loglet"),
            BackendConfig::Dynamo(endpoint),
        );
        config.tick = Duration::from_millis(20);
        config.snapshot_bucket =
            Some(BucketName::try_from("sim-snapshots".to_owned()).expect("a valid bucket"));
        config.trim_grace = trim_grace(self.seed);
        config.snapshot_bytes_per_sec = 1 << 30;
        config
    }

    /// Every call the clients made, in the order they finished.
    pub fn history(&self) -> Vec<Event> {
        self.lock_history().clone()
    }

    pub(crate) fn push_event(&self, event: Event) {
        self.lock_history().push(event);
    }

    fn lock_history(&self) -> std::sync::MutexGuard<'_, Vec<Event>> {
        self.history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A hash of the history and of everything in the stores. Two runs of one seed that agree
    /// on it did the same thing.
    ///
    /// # Panics
    /// If the configuration names no snapshot bucket.
    pub fn trace_hash(&self) -> u64 {
        let mut hash = Fnv::new();
        for event in self.history() {
            hash.add(format!("{event:?}").as_bytes());
        }
        for (name, count) in self.counters.all() {
            hash.add(name.as_bytes());
            hash.add(&count.to_le_bytes());
        }
        for store in [&self.meta, &self.loglets] {
            for (key, value, version) in store.contents() {
                hash.add(&key);
                hash.add(&value);
                hash.add(&version);
            }
        }
        let config = self.config();
        let location = SnapshotLocation {
            bucket: config.snapshot_bucket.clone().expect("the bucket is set"),
            prefix: config.snapshot_prefix.clone(),
        };
        for id in self.snapshots.object_ids() {
            hash.add(&id.get().to_le_bytes());
            hash.add(&self.snapshots.object(id, &location).unwrap_or_default());
        }
        hash.finish()
    }
}
