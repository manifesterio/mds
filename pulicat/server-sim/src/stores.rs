//! The simulated backends: the in-memory stores of `pulicat-sim` behind shared handles. The
//! state lives outside the simulated hosts, so it survives a server crash or restart, as a real
//! backend would.
use crate::counters::Counters;
use crate::harness::{EPOCH_MS, now_ms};
use crate::history::Violation;
use crate::hooks::{Probe, Reached};
use crate::invariants::{Call, Item, check_delete, check_grace, check_snapshot_delete};
use pulicat_core::{
    CasStore, Chain, ListLimit, LogPos, LogletId, Page, PutIfAbsentOutcome, PutIfVersionOutcome,
    ReadError, SnapshotId, SnapshotLocation, SnapshotStore, SnapshotUpload, StoreKey, StoreRequest,
    StoreResponse, StoreValue, StoreVersion, Stored, Timed, TrimError, TrimStore, WallTime,
    WriteError, chain_key, decode_chain,
};
use pulicat_sim::{
    MemSnapshotStore, MemStore, Rng, SnapRequest, SnapResponse, SnapshotFaults, StoreFaults,
    sub_seed,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

fn locked<T>(state: &Mutex<T>) -> MutexGuard<'_, T> {
    state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The clock of a store, in Unix milliseconds: a fixed start, the simulated time elapsed, and how
/// far a scenario moved it. The clones of a clock move together.
#[derive(Clone, Debug, Default)]
pub struct StoreClock {
    skew: Arc<AtomicU64>,
    /// How much further this clock alone was moved.
    own_skew: Arc<AtomicU64>,
}

impl StoreClock {
    /// A clock that moves with this one and can also be moved alone.
    #[must_use]
    pub fn separate(&self) -> Self {
        Self {
            skew: Arc::clone(&self.skew),
            own_skew: Arc::default(),
        }
    }

    pub fn now(&self) -> u64 {
        EPOCH_MS
            .saturating_add(now_ms())
            .saturating_add(self.skew.load(Ordering::SeqCst))
            .saturating_add(self.own_skew.load(Ordering::SeqCst))
    }

    /// Moves this clock and every clock that moves with it forward.
    pub fn jump(&self, ms: u64) {
        self.skew.fetch_add(ms, Ordering::SeqCst);
    }

    /// Moves this clock alone forward.
    pub fn jump_alone(&self, ms: u64) {
        self.own_skew.fetch_add(ms, Ordering::SeqCst);
    }
}

/// How long a real adapter waits for a backend before it gives up on a call.
pub const ADAPTER_TIMEOUT: Duration = Duration::from_secs(5);
/// How long every call to a store takes at least.
const BASE_DELAY: Duration = Duration::from_millis(1);
/// The longest extra delay a slow call takes.
const MAX_DELAY_MS: u64 = 150;

/// What goes wrong between one server and the stores, as chances per call in parts per million.
/// Every kind is drawn from the link's own random stream, in call order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LinkFaults {
    /// The call takes up to 150 ms longer.
    pub delay_ppm: u32,
    /// The call fails at once, nothing applied: unavailable or throttled.
    pub error_ppm: u32,
    /// A write is applied, then reports an indeterminate error.
    pub indeterminate_ppm: u32,
    /// The call is applied but its answer is lost: the caller hears nothing until the adapter
    /// times out.
    pub lost_answer_ppm: u32,
    /// The call is never applied and nothing comes back until the adapter times out.
    pub stall_ppm: u32,
}

/// The switches for a link, shared by every connection one server holds.
#[derive(Clone, Debug, Default)]
pub struct LinkControl {
    faults: Arc<Mutex<LinkFaults>>,
    partitioned: Arc<AtomicBool>,
    /// Only the snapshot store is out of reach.
    snapshots_cut: Arc<AtomicBool>,
}

impl LinkControl {
    pub fn set_faults(&self, faults: LinkFaults) {
        *locked(&self.faults) = faults;
    }

    /// While partitioned, every call stalls until the adapter times out.
    pub fn set_partitioned(&self, on: bool) {
        self.partitioned.store(on, Ordering::SeqCst);
    }

    /// While cut, every call to the snapshot store stalls until the adapter times out.
    pub fn set_snapshots_cut(&self, on: bool) {
        self.snapshots_cut.store(on, Ordering::SeqCst);
    }

    /// The link to the snapshot store.
    pub(crate) fn snapshot_link(&self, seed: u64, counters: Counters, boost: u32) -> Link {
        let mut link = Link::new(self.clone(), seed, counters, SNAPSHOT_LINK, boost);
        link.also_cut_by = Some(Arc::clone(&self.snapshots_cut));
        link
    }
}

/// What a link does to one call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Pass,
    Error { throttled: bool },
    Indeterminate,
    LostAnswer,
    Stall,
}

/// How a call to a store failed, before it is put in the words of the trait it came through.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Failure {
    Unavailable,
    Throttled,
    Indeterminate,
    /// The adapter gave up waiting.
    TimedOut,
}

impl Failure {
    pub(crate) fn write(self) -> WriteError {
        match self {
            Self::Unavailable => WriteError::Unavailable,
            Self::Throttled => WriteError::Throttled,
            Self::Indeterminate | Self::TimedOut => WriteError::Indeterminate,
        }
    }

    pub(crate) fn read(self) -> ReadError {
        match self {
            Self::Throttled => ReadError::Throttled,
            _ => ReadError::Unavailable,
        }
    }

    pub(crate) fn trim(self) -> TrimError {
        match self {
            Self::Throttled => TrimError::Throttled,
            _ => TrimError::Unavailable,
        }
    }
}

/// The names a link counts its faults under: delay, error, indeterminate, lost answer, stall and
/// a call made while partitioned.
pub type LinkNames = [&'static str; 6];

/// One server's connection to one store.
#[derive(Clone, Debug)]
pub struct Link {
    control: LinkControl,
    rng: Arc<Mutex<Rng>>,
    counters: Counters,
    names: LinkNames,
    /// Lost answers and stalls are this many times likelier on this link: a store a server
    /// rarely calls would otherwise seldom see them.
    boost: u32,
    also_cut_by: Option<Arc<AtomicBool>>,
}

impl Link {
    pub fn new(
        control: LinkControl,
        seed: u64,
        counters: Counters,
        names: LinkNames,
        boost: u32,
    ) -> Self {
        Self {
            control,
            rng: Arc::new(Mutex::new(Rng::new(seed))),
            counters,
            names,
            boost,
            also_cut_by: None,
        }
    }

    /// Runs `apply` the way the link allows: after a delay, or not at all, or and then the answer
    /// is lost. A `write` that the link makes indeterminate is applied; any other call that
    /// fails is not.
    pub(crate) async fn run<T>(
        &self,
        write: bool,
        apply: impl FnOnce() -> T,
    ) -> Result<T, Failure> {
        let (delay, fate) = self.decide();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        match fate {
            Fate::Pass => Ok(apply()),
            Fate::Error { throttled } => Err(if throttled {
                Failure::Throttled
            } else {
                Failure::Unavailable
            }),
            Fate::Indeterminate => {
                if write {
                    apply();
                    Err(Failure::Indeterminate)
                } else {
                    Err(Failure::Unavailable)
                }
            }
            Fate::LostAnswer => {
                apply();
                tokio::time::sleep(ADAPTER_TIMEOUT).await;
                Err(Failure::TimedOut)
            }
            Fate::Stall => {
                tokio::time::sleep(ADAPTER_TIMEOUT).await;
                Err(Failure::TimedOut)
            }
        }
    }

    fn count(&self, which: usize) {
        if let Some(name) = self.names.get(which) {
            self.counters.bump(name);
        }
    }

    /// How long the call is delayed and what happens to it.
    fn decide(&self) -> (Duration, Fate) {
        let mut faults = *locked(&self.control.faults);
        faults.lost_answer_ppm = faults.lost_answer_ppm.saturating_mul(self.boost);
        faults.stall_ppm = faults.stall_ppm.saturating_mul(self.boost);
        let mut rng = locked(&self.rng);
        // A call to a real store takes some time, which also keeps a server that retries at once
        // from looping without the simulated time moving on.
        let delay = if rng.chance(faults.delay_ppm) {
            self.count(0);
            BASE_DELAY + Duration::from_millis(rng.range(1, MAX_DELAY_MS))
        } else {
            BASE_DELAY
        };
        let roll = u32::try_from(rng.below(1_000_000)).unwrap_or(u32::MAX);
        let mut edge = faults.error_ppm;
        let cut = self
            .also_cut_by
            .as_ref()
            .is_some_and(|cut| cut.load(Ordering::SeqCst));
        let fate = if cut || self.control.partitioned.load(Ordering::SeqCst) {
            self.count(5);
            Fate::Stall
        } else if roll < edge {
            self.count(1);
            Fate::Error {
                throttled: rng.chance(500_000),
            }
        } else if roll < {
            edge = edge.saturating_add(faults.indeterminate_ppm);
            edge
        } {
            self.count(2);
            Fate::Indeterminate
        } else if roll < {
            edge = edge.saturating_add(faults.lost_answer_ppm);
            edge
        } {
            self.count(3);
            Fate::LostAnswer
        } else if roll < edge.saturating_add(faults.stall_ppm) {
            self.count(4);
            Fate::Stall
        } else {
            Fate::Pass
        };
        (delay, fate)
    }
}

/// Watches the stores for deletes the chain does not allow. It reads the chain from the meta
/// store at the moment of each delete, and keeps the violations it finds.
#[derive(Clone)]
pub struct Referee {
    meta: SimStore,
    found: Arc<Mutex<Vec<Violation>>>,
    grace_ms: u64,
    /// The true time: what the clocks of the stores read when none of them is wrong.
    clock: StoreClock,
}

impl std::fmt::Debug for Referee {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Referee")
    }
}

impl Referee {
    pub fn new(meta: SimStore, grace_ms: u64, clock: StoreClock) -> Self {
        Self {
            meta,
            found: Arc::default(),
            grace_ms,
            clock,
        }
    }

    /// The chain record as the meta store holds it now.
    fn chain(&self) -> Option<Chain> {
        let stored = self.meta.peek(&chain_key())?;
        decode_chain(stored.value().as_bytes()).ok()
    }

    fn flag(&self, violation: Result<(), Violation>) {
        if let Err(violation) = violation {
            locked(&self.found).push(violation);
        }
    }

    /// Slots of loglets are about to be deleted.
    fn loglet_delete(&self, keys: &[StoreKey]) {
        let Some(chain) = self.chain() else { return };
        self.flag(check_delete(&chain, keys));
        let mut loglets: Vec<LogletId> = keys
            .iter()
            .filter_map(StoreKey::slot)
            .map(|s| s.0)
            .collect();
        loglets.dedup();
        for loglet in loglets {
            let now = self.clock.now();
            self.flag(check_grace(
                &chain,
                Item::Loglet(loglet),
                now,
                self.grace_ms,
            ));
        }
    }

    /// A snapshot object is about to be deleted.
    fn snapshot_delete(&self, id: SnapshotId) {
        let Some(chain) = self.chain() else { return };
        self.flag(check_snapshot_delete(&chain, id));
        let now = self.clock.now();
        self.flag(check_grace(&chain, Item::Snapshot(id), now, self.grace_ms));
    }

    /// Records a violation another part of the simulation found.
    pub fn report(&self, violation: Violation) {
        locked(&self.found).push(violation);
    }

    pub fn violations(&self) -> Vec<Violation> {
        locked(&self.found).clone()
    }
}

/// Deliberate defects in the backend, for checking that the checkers see them.
#[derive(Clone, Copy, Debug, Default)]
pub struct StoreBugs {
    /// A slot write is acknowledged and then dropped.
    pub drop_acked_ppm: u32,
    /// A read of a slot, or a listing, does not see the newest slot.
    pub hide_slot_ppm: u32,
    /// A put-if-absent on a slot that exists overwrites it.
    pub overwrite_ppm: u32,
    /// A delete of a run of slots also deletes every slot of the next loglet.
    pub delete_overrun_ppm: u32,
}

#[derive(Debug)]
struct Inner {
    mem: MemStore,
    rng: Rng,
    bugs: StoreBugs,
    counters: Counters,
    clock: StoreClock,
    /// Every value that was written under each key and took effect, oldest first. Deletes do not
    /// touch it: it is what the log held, whatever trim removed since.
    journal: BTreeMap<StoreKey, Vec<Vec<u8>>>,
    /// The slots trim deleted from a watched store. A late write into one of them is not in the
    /// log, so it stays out of the journal.
    trimmed: BTreeSet<StoreKey>,
    referee: Option<Referee>,
}

impl Inner {
    fn is_slot(key: &StoreKey) -> bool {
        key.slot().is_some()
    }

    /// Runs `req` and gives the answer the store's time at that moment.
    fn handle(&mut self, req: StoreRequest) -> Timed<StoreResponse> {
        let at = Some(WallTime::new(self.clock.now()));
        let value = self.apply(req);
        Timed { value, at }
    }

    fn apply(&mut self, req: StoreRequest) -> StoreResponse {
        let slot_write = match &req {
            StoreRequest::PutIfAbsent { key, .. } if Self::is_slot(key) => Some(key.clone()),
            _ => None,
        };
        let written = match &req {
            StoreRequest::PutIfAbsent { key, value }
            | StoreRequest::PutIfVersion { key, value, .. } => {
                Some((key.clone(), value.as_bytes().to_vec()))
            }
            _ => None,
        };
        let hidden = match &req {
            StoreRequest::Get { key } => {
                Self::is_slot(key) && self.rng.chance(self.bugs.hide_slot_ppm)
            }
            StoreRequest::ListFrom { .. } => self.rng.chance(self.bugs.hide_slot_ppm),
            _ => false,
        };
        let response = self.mem.handle(req);
        let took_effect = matches!(
            response,
            StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_)))
                | StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_)))
        );
        if took_effect
            && let Some((key, value)) = written
            && !self.trimmed.contains(&key)
        {
            self.journal.entry(key).or_default().push(value);
        }
        match response {
            StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_)))
                if self.rng.chance(self.bugs.drop_acked_ppm) =>
            {
                if let Some(key) = slot_write {
                    self.counters.bump("bug.dropped_writes");
                    let _ = self.mem.delete_run(&key, &key);
                    if let Some(values) = self.journal.get_mut(&key) {
                        values.pop();
                    }
                }
                response
            }
            StoreResponse::Get(Ok(Some(_))) if hidden => {
                self.counters.bump("bug.hidden_slots");
                StoreResponse::Get(Ok(None))
            }
            StoreResponse::ListFrom(Ok(page)) if hidden && !page.items().is_empty() => {
                self.counters.bump("bug.hidden_slots");
                let mut items = page.into_items();
                items.pop();
                StoreResponse::ListFrom(Ok(Page::new(items, true)))
            }
            other => other,
        }
    }

    /// Deletes a run of slots, after the referee has seen what goes.
    fn delete_run(&mut self, from: &StoreKey, to: &StoreKey) -> Result<usize, TrimError> {
        let overrun = match from.slot() {
            Some((loglet, _)) if self.rng.chance(self.bugs.delete_overrun_ppm) => {
                loglet.get().checked_add(1).map(|next| {
                    let next = LogletId::new(next);
                    (
                        StoreKey::for_slot(next, LogPos::new(0)),
                        StoreKey::for_slot(next, LogPos::new(u64::MAX)),
                    )
                })
            }
            _ => None,
        };
        if let Some(referee) = &self.referee {
            let mut doomed = self.mem.keys_between(from, to);
            self.trimmed.extend(doomed.iter().cloned());
            if let Some((low, high)) = &overrun {
                doomed.extend(self.mem.keys_between(low, high));
            }
            referee.loglet_delete(&doomed);
        }
        let deleted = self.mem.delete_run(from, to);
        if let Some((low, high)) = overrun {
            self.counters.bump("bug.delete_overruns");
            let _ = self.mem.delete_run(&low, &high);
        }
        deleted
    }
}

/// A key-value store, shared by every server of a run. A handle made with [`SimStore::via`] goes
/// through one server's link.
#[derive(Clone, Debug)]
pub struct SimStore {
    state: Arc<Mutex<Inner>>,
    link: Option<Link>,
    probe: Option<Arc<Probe>>,
}

impl SimStore {
    /// A store that never fails.
    pub fn new(seed: u64) -> Self {
        Self::with_bugs(seed, StoreBugs::default(), Counters::default())
    }

    /// A store with deliberate defects.
    pub fn with_bugs(seed: u64, bugs: StoreBugs, counters: Counters) -> Self {
        let faults = StoreFaults {
            overwrite_ppm: bugs.overwrite_ppm,
            ..StoreFaults::default()
        };
        let inner = Inner {
            mem: MemStore::new(seed, faults),
            rng: Rng::new(sub_seed(seed ^ 0xb06)),
            bugs,
            counters,
            clock: StoreClock::default(),
            journal: BTreeMap::new(),
            trimmed: BTreeSet::new(),
            referee: None,
        };
        Self {
            state: Arc::new(Mutex::new(inner)),
            link: None,
            probe: None,
        }
    }

    /// The same store, with the time of its answers from `clock`.
    #[must_use]
    pub fn timed_by(self, clock: StoreClock) -> Self {
        locked(&self.state).clock = clock;
        self
    }

    /// The same store, with deletes checked by `referee`.
    #[must_use]
    pub fn watched(self, referee: Referee) -> Self {
        locked(&self.state).referee = Some(referee);
        self
    }

    /// The same store, reached through `link`.
    #[must_use]
    pub fn via(&self, link: Link) -> Self {
        Self {
            state: Arc::clone(&self.state),
            link: Some(link),
            probe: self.probe.clone(),
        }
    }

    /// The same handle, reporting what it does to `probe`.
    #[must_use]
    pub fn probed(mut self, probe: Arc<Probe>) -> Self {
        self.probe = Some(probe);
        self
    }

    /// Every stored item, in key order: key, value and version bytes.
    pub fn contents(&self) -> Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> {
        locked(&self.state)
            .mem
            .entries()
            .map(|e| {
                let (k, v, ver) = (e.key(), e.value(), e.version());
                (
                    k.as_bytes().to_vec(),
                    v.as_bytes().to_vec(),
                    ver.as_bytes().to_vec(),
                )
            })
            .collect()
    }

    /// The item stored under `key`, if any, as the store holds it (the link and the bugs are not
    /// involved).
    pub fn peek(&self, key: &StoreKey) -> Option<Stored> {
        locked(&self.state).mem.peek(key).cloned()
    }

    /// Every value written under `key` that took effect, oldest first, including those a
    /// delete removed since, but not one written into a slot after a delete.
    pub fn journal(&self, key: &StoreKey) -> Vec<Vec<u8>> {
        locked(&self.state)
            .journal
            .get(key)
            .cloned()
            .unwrap_or_default()
    }

    /// How many versions the store has issued; it changes whenever the stored data does.
    pub fn writes(&self) -> u64 {
        locked(&self.state).mem.writes()
    }

    /// Runs `req` on the store: through the link if there is one, which may delay it, fail it,
    /// apply it and lose the answer, or never apply it.
    async fn call(&self, req: StoreRequest) -> Result<Timed<StoreResponse>, Failure> {
        let write = matches!(
            req,
            StoreRequest::PutIfAbsent { .. } | StoreRequest::PutIfVersion { .. }
        );
        let apply = || locked(&self.state).handle(req);
        match &self.link {
            None => Ok(apply()),
            Some(link) => link.run(write, apply).await,
        }
    }
}

/// A call that failed on the way: the store gave no answer, so there is no time either.
fn failed<T, E>(error: E) -> Timed<Result<T, E>> {
    Timed {
        value: Err(error),
        at: None,
    }
}

impl CasStore for SimStore {
    async fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> Timed<Result<PutIfAbsentOutcome, WriteError>> {
        match self.call(StoreRequest::PutIfAbsent { key, value }).await {
            Ok(Timed {
                value: StoreResponse::PutIfAbsent(value),
                at,
            }) => Timed { value, at },
            Ok(other) => unreachable!("a put-if-absent was answered with {other:?}"),
            Err(failure) => failed(failure.write()),
        }
    }

    async fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> Timed<Result<PutIfVersionOutcome, WriteError>> {
        let req = StoreRequest::PutIfVersion {
            key,
            value,
            expected,
        };
        match self.call(req).await {
            Ok(Timed {
                value: StoreResponse::PutIfVersion(value),
                at,
            }) => Timed { value, at },
            Ok(other) => unreachable!("a put-if-version was answered with {other:?}"),
            Err(failure) => failed(failure.write()),
        }
    }

    async fn get(&self, key: StoreKey) -> Timed<Result<Option<Stored>, ReadError>> {
        match self.call(StoreRequest::Get { key }).await {
            Ok(Timed {
                value: StoreResponse::Get(value),
                at,
            }) => Timed { value, at },
            Ok(other) => unreachable!("a get was answered with {other:?}"),
            Err(failure) => failed(failure.read()),
        }
    }

    async fn list_from(&self, from: StoreKey, limit: ListLimit) -> Timed<Result<Page, ReadError>> {
        match self.call(StoreRequest::ListFrom { from, limit }).await {
            Ok(Timed {
                value: StoreResponse::ListFrom(value),
                at,
            }) => Timed { value, at },
            Ok(other) => unreachable!("a list was answered with {other:?}"),
            Err(failure) => failed(failure.read()),
        }
    }
}

impl TrimStore for SimStore {
    async fn delete_run(&self, from: StoreKey, to: StoreKey) -> Result<(), TrimError> {
        let mut crash = false;
        let mut apply = || {
            let deleted = locked(&self.state).delete_run(&from, &to);
            if let Some(probe) = &self.probe {
                let count = probe.deleted();
                let serving = probe.serving();
                crash = probe
                    .hooks
                    .reached(probe.host, Reached::Deletes(count), serving);
            }
            deleted
        };
        let result = match &self.link {
            None => Ok(apply()),
            Some(link) => link.run(true, apply).await,
        };
        if crash {
            std::future::pending::<()>().await;
        }
        match result {
            Ok(deleted) => deleted.map(|_| ()),
            Err(failure) => Err(failure.trim()),
        }
    }
}

/// Deliberate defects in the snapshot store.
#[derive(Clone, Copy, Debug, Default)]
pub struct SnapshotBugs {
    /// A part is acknowledged and not kept.
    pub drop_part_ppm: u32,
    /// A read returns its first byte flipped.
    pub corrupt_read_ppm: u32,
    /// A delete removes the newest object instead of the one named.
    pub delete_newest_ppm: u32,
}

#[derive(Debug)]
struct Snaps {
    mem: MemSnapshotStore,
    rng: Rng,
    bugs: SnapshotBugs,
    counters: Counters,
    /// Every object that was completed, as stored then: deletes do not touch it.
    shadow: BTreeMap<SnapshotId, Vec<Vec<u8>>>,
    referee: Option<Referee>,
}

/// What a server's connection to the snapshot store adds to the store.
#[derive(Clone, Debug)]
struct Tap {
    link: Link,
    probe: Arc<Probe>,
}

/// A snapshot store, shared by every server of a run.
#[derive(Clone, Debug)]
pub struct SimSnapshotStore {
    state: Arc<Mutex<Snaps>>,
    tap: Option<Tap>,
}

/// The names a snapshot link counts its faults under.
pub const SNAPSHOT_LINK: LinkNames = [
    "snapshots.delay",
    "snapshots.error",
    "snapshots.indeterminate",
    "snapshots.lost_answer",
    "snapshots.stall",
    "snapshots.partitioned",
];

impl SimSnapshotStore {
    /// A store that never fails.
    pub fn new(seed: u64) -> Self {
        Self::with_bugs(seed, SnapshotBugs::default(), Counters::default(), None)
    }

    /// A store with deliberate defects, whose deletes `referee` watches.
    pub fn with_bugs(
        seed: u64,
        bugs: SnapshotBugs,
        counters: Counters,
        referee: Option<Referee>,
    ) -> Self {
        let state = Snaps {
            mem: MemSnapshotStore::new(seed, SnapshotFaults::default()),
            rng: Rng::new(sub_seed(seed ^ 0x5b06)),
            bugs,
            counters,
            shadow: BTreeMap::new(),
            referee,
        };
        Self {
            state: Arc::new(Mutex::new(state)),
            tap: None,
        }
    }

    /// The same store, reached through one server's `link`.
    #[must_use]
    pub fn via(&self, link: Link, probe: Arc<Probe>) -> Self {
        Self {
            state: Arc::clone(&self.state),
            tap: Some(Tap { link, probe }),
        }
    }

    /// The ids of the completed objects that are still stored.
    pub fn object_ids(&self) -> Vec<SnapshotId> {
        locked(&self.state).mem.object_ids().collect()
    }

    /// The bytes of a completed object.
    pub fn object(&self, id: SnapshotId, at: &SnapshotLocation) -> Option<Vec<u8>> {
        let state = locked(&self.state);
        state.mem.object(id, at).map(<[Vec<u8>]>::concat)
    }

    /// Every object that was ever completed, as parts, whether it was deleted since or not.
    pub fn completed(&self) -> BTreeMap<SnapshotId, Vec<Vec<u8>>> {
        locked(&self.state).shadow.clone()
    }

    /// Runs `req` on the store, as the server's link and the hooks allow.
    async fn call(&self, req: SnapRequest) -> Result<SnapResponse, Failure> {
        let Some(tap) = &self.tap else {
            return Ok(self.apply(req, None).0);
        };
        let (call, id) = match &req {
            SnapRequest::Begin { id, .. } => (Some(Call::Begin), *id),
            SnapRequest::PutPart { up, .. } => (Some(Call::PutPart), up.id()),
            SnapRequest::Complete { up } => (Some(Call::Complete), up.id()),
            SnapRequest::Read { id, .. } | SnapRequest::Delete { id, .. } => (None, *id),
        };
        // The guard lives to the end of the call, or to the moment the caller drops it.
        let _flight = call.map(|call| {
            let (flight, violation) = tap.probe.enter(call, id);
            if let Some(violation) = violation {
                self.report(violation);
            }
            flight
        });
        if let SnapRequest::Read { offset: 0, .. } = &req {
            self.count_load(&tap.probe);
            let (host, serving) = (tap.probe.host, tap.probe.serving());
            if tap.probe.hooks.reached(host, Reached::LoadStart, serving) {
                std::future::pending::<()>().await;
            }
        }
        let write = !matches!(req, SnapRequest::Read { .. });
        let mut crash = false;
        let result = tap
            .link
            .run(write, || {
                let (response, crashes) = self.apply(req, Some(&tap.probe));
                crash = crashes;
                response
            })
            .await;
        if crash {
            std::future::pending::<()>().await;
        }
        result
    }

    fn report(&self, violation: Violation) {
        let referee = locked(&self.state).referee.clone();
        if let Some(referee) = referee {
            referee.report(violation);
        }
    }

    /// A server starts reading a snapshot object: at startup, or to catch up.
    fn count_load(&self, probe: &Probe) {
        let name = if probe.serving() {
            "snapshots.reloads"
        } else {
            "snapshots.startup_loads"
        };
        locked(&self.state).counters.bump(name);
    }

    /// Applies `req` to the store, with the bugs, and tells whether a crash is armed where the
    /// call got to.
    fn apply(&self, req: SnapRequest, probe: Option<&Arc<Probe>>) -> (SnapResponse, bool) {
        let mut state = locked(&self.state);
        let s = &mut *state;
        let mut reached = None;
        let response = match req {
            SnapRequest::PutPart { up, n, bytes } => {
                if s.rng.chance(s.bugs.drop_part_ppm) {
                    s.counters.bump("bug.dropped_parts");
                    reached = Some(Reached::Part(n));
                    SnapResponse::PutPart(Ok(()))
                } else {
                    let out = s.mem.handle(SnapRequest::PutPart { up, n, bytes });
                    reached = Some(Reached::Part(n));
                    out
                }
            }
            SnapRequest::Complete { up } => {
                let (id, at) = (up.id(), up.location().clone());
                let out = s.mem.handle(SnapRequest::Complete { up });
                if matches!(out, SnapResponse::Complete(Ok(()))) {
                    if let Some(parts) = s.mem.object(id, &at) {
                        s.shadow.insert(id, parts.to_vec());
                    }
                    reached = Some(Reached::Completed);
                }
                out
            }
            SnapRequest::Read {
                id,
                at,
                offset,
                len,
            } => {
                let out = s.mem.handle(SnapRequest::Read {
                    id,
                    at,
                    offset,
                    len,
                });
                match out {
                    SnapResponse::Read(Ok(Some(mut bytes)))
                        if !bytes.is_empty() && s.rng.chance(s.bugs.corrupt_read_ppm) =>
                    {
                        s.counters.bump("bug.corrupt_reads");
                        if let Some(first) = bytes.first_mut() {
                            *first ^= 0xff;
                        }
                        SnapResponse::Read(Ok(Some(bytes)))
                    }
                    other => other,
                }
            }
            SnapRequest::Delete { id, at } => {
                let newest = s.mem.object_ids().max();
                let id = match newest {
                    Some(newest) if s.rng.chance(s.bugs.delete_newest_ppm) => {
                        s.counters.bump("bug.delete_newest");
                        newest
                    }
                    _ => id,
                };
                if s.mem.holds(id, &at)
                    && let Some(referee) = &s.referee
                {
                    referee.snapshot_delete(id);
                }
                let out = s.mem.handle(SnapRequest::Delete { id, at });
                if let Some(probe) = probe {
                    reached = Some(Reached::Deletes(probe.deleted()));
                }
                out
            }
            other @ SnapRequest::Begin { .. } => s.mem.handle(other),
        };
        let crash = match (probe, reached) {
            (Some(probe), Some(reached)) => {
                probe.hooks.reached(probe.host, reached, probe.serving())
            }
            _ => false,
        };
        (response, crash)
    }
}

impl SnapshotStore for SimSnapshotStore {
    async fn begin(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
    ) -> Result<SnapshotUpload, WriteError> {
        match self.call(SnapRequest::Begin { id, at: at.clone() }).await {
            Ok(SnapResponse::Begin(r)) => r,
            Ok(other) => unreachable!("a begin was answered with {other:?}"),
            Err(failure) => Err(failure.write()),
        }
    }

    async fn put_part(
        &self,
        up: &SnapshotUpload,
        n: u32,
        bytes: Vec<u8>,
    ) -> Result<(), WriteError> {
        let req = SnapRequest::PutPart {
            up: up.clone(),
            n,
            bytes,
        };
        match self.call(req).await {
            Ok(SnapResponse::PutPart(r)) => r,
            Ok(other) => unreachable!("a put-part was answered with {other:?}"),
            Err(failure) => Err(failure.write()),
        }
    }

    async fn complete(&self, up: SnapshotUpload) -> Result<(), WriteError> {
        match self.call(SnapRequest::Complete { up }).await {
            Ok(SnapResponse::Complete(r)) => r,
            Ok(other) => unreachable!("a complete was answered with {other:?}"),
            Err(failure) => Err(failure.write()),
        }
    }

    async fn read(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
        offset: u64,
        len: u32,
    ) -> Result<Option<Vec<u8>>, ReadError> {
        let req = SnapRequest::Read {
            id,
            at: at.clone(),
            offset,
            len,
        };
        match self.call(req).await {
            Ok(SnapResponse::Read(r)) => r,
            Ok(other) => unreachable!("a read was answered with {other:?}"),
            Err(failure) => Err(failure.read()),
        }
    }

    async fn delete(&self, id: SnapshotId, at: &SnapshotLocation) -> Result<(), WriteError> {
        match self.call(SnapRequest::Delete { id, at: at.clone() }).await {
            Ok(SnapResponse::Delete(r)) => r,
            Ok(other) => unreachable!("a delete was answered with {other:?}"),
            Err(failure) => Err(failure.write()),
        }
    }
}
