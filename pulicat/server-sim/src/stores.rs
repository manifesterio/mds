//! The simulated backends: the in-memory stores of `pulicat-sim` behind shared handles. The
//! state lives outside the simulated hosts, so it survives a server crash or restart, as a real
//! backend would.
use crate::counters::Counters;
use pulicat_core::{
    CasStore, ListLimit, Page, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, SnapshotId,
    SnapshotLocation, SnapshotStore, SnapshotUpload, StoreKey, StoreRequest, StoreResponse,
    StoreValue, StoreVersion, Stored, TrimError, TrimStore, WriteError,
};
use pulicat_sim::{
    MemSnapshotStore, MemStore, Rng, SnapRequest, SnapResponse, SnapshotFaults, StoreFaults,
    sub_seed,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

fn locked<T>(state: &Mutex<T>) -> MutexGuard<'_, T> {
    state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// How long a real adapter waits for a backend before it gives up on a call.
pub const ADAPTER_TIMEOUT: Duration = Duration::from_secs(5);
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
}

impl LinkControl {
    pub fn set_faults(&self, faults: LinkFaults) {
        *locked(&self.faults) = faults;
    }

    /// While partitioned, every call stalls until the adapter times out.
    pub fn set_partitioned(&self, on: bool) {
        self.partitioned.store(on, Ordering::SeqCst);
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
enum Failure {
    Unavailable,
    Throttled,
    Indeterminate,
    /// The adapter gave up waiting.
    TimedOut,
}

impl Failure {
    fn write(self) -> WriteError {
        match self {
            Self::Unavailable => WriteError::Unavailable,
            Self::Throttled => WriteError::Throttled,
            Self::Indeterminate | Self::TimedOut => WriteError::Indeterminate,
        }
    }

    fn read(self) -> ReadError {
        match self {
            Self::Throttled => ReadError::Throttled,
            _ => ReadError::Unavailable,
        }
    }

    fn trim(self) -> TrimError {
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
        let delay = if rng.chance(faults.delay_ppm) {
            self.count(0);
            Duration::from_millis(rng.range(1, MAX_DELAY_MS))
        } else {
            Duration::ZERO
        };
        let roll = u32::try_from(rng.below(1_000_000)).unwrap_or(u32::MAX);
        let mut edge = faults.error_ppm;
        let fate = if self.control.partitioned.load(Ordering::SeqCst) {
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

/// Deliberate defects in the backend, for checking that the checkers see them.
#[derive(Clone, Copy, Debug, Default)]
pub struct StoreBugs {
    /// A slot write is acknowledged and then dropped.
    pub drop_acked_ppm: u32,
    /// A read of a slot, or a listing, does not see the newest slot.
    pub hide_slot_ppm: u32,
    /// A put-if-absent on a slot that exists overwrites it.
    pub overwrite_ppm: u32,
}

#[derive(Debug)]
struct Inner {
    mem: MemStore,
    rng: Rng,
    bugs: StoreBugs,
    counters: Counters,
}

impl Inner {
    fn is_slot(key: &StoreKey) -> bool {
        key.slot().is_some()
    }

    fn handle(&mut self, req: StoreRequest) -> StoreResponse {
        let slot_write = match &req {
            StoreRequest::PutIfAbsent { key, .. } if Self::is_slot(key) => Some(key.clone()),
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
        match response {
            StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_)))
                if self.rng.chance(self.bugs.drop_acked_ppm) =>
            {
                if let Some(key) = slot_write {
                    self.counters.bump("bug.dropped_writes");
                    let _ = self.mem.delete_run(&key, &key);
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
}

/// A key-value store, shared by every server of a run. A handle made with [`SimStore::via`] goes
/// through one server's link.
#[derive(Clone, Debug)]
pub struct SimStore {
    state: Arc<Mutex<Inner>>,
    link: Option<Link>,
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
        };
        Self {
            state: Arc::new(Mutex::new(inner)),
            link: None,
        }
    }

    /// The same store, reached through `link`.
    #[must_use]
    pub fn via(&self, link: Link) -> Self {
        Self {
            state: Arc::clone(&self.state),
            link: Some(link),
        }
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

    /// How many versions the store has issued; it changes whenever the stored data does.
    pub fn writes(&self) -> u64 {
        locked(&self.state).mem.writes()
    }

    /// Runs `req` on the store: through the link if there is one, which may delay it, fail it,
    /// apply it and lose the answer, or never apply it.
    async fn call(&self, req: StoreRequest) -> Result<StoreResponse, Failure> {
        let Some(link) = &self.link else {
            return Ok(locked(&self.state).handle(req));
        };
        let write = matches!(
            req,
            StoreRequest::PutIfAbsent { .. } | StoreRequest::PutIfVersion { .. }
        );
        let (delay, fate) = link.decide();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        match fate {
            Fate::Pass => Ok(locked(&self.state).handle(req)),
            Fate::Error { throttled } => Err(if throttled {
                Failure::Throttled
            } else {
                Failure::Unavailable
            }),
            Fate::Indeterminate => {
                if write {
                    locked(&self.state).handle(req);
                    Err(Failure::Indeterminate)
                } else {
                    Err(Failure::Unavailable)
                }
            }
            Fate::LostAnswer => {
                locked(&self.state).handle(req);
                tokio::time::sleep(ADAPTER_TIMEOUT).await;
                Err(Failure::TimedOut)
            }
            Fate::Stall => {
                tokio::time::sleep(ADAPTER_TIMEOUT).await;
                Err(Failure::TimedOut)
            }
        }
    }
}

impl CasStore for SimStore {
    async fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> Result<PutIfAbsentOutcome, WriteError> {
        match self.call(StoreRequest::PutIfAbsent { key, value }).await {
            Ok(StoreResponse::PutIfAbsent(r)) => r,
            Ok(other) => unreachable!("a put-if-absent was answered with {other:?}"),
            Err(failure) => Err(failure.write()),
        }
    }

    async fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> Result<PutIfVersionOutcome, WriteError> {
        let req = StoreRequest::PutIfVersion {
            key,
            value,
            expected,
        };
        match self.call(req).await {
            Ok(StoreResponse::PutIfVersion(r)) => r,
            Ok(other) => unreachable!("a put-if-version was answered with {other:?}"),
            Err(failure) => Err(failure.write()),
        }
    }

    async fn get(&self, key: StoreKey) -> Result<Option<Stored>, ReadError> {
        match self.call(StoreRequest::Get { key }).await {
            Ok(StoreResponse::Get(r)) => r,
            Ok(other) => unreachable!("a get was answered with {other:?}"),
            Err(failure) => Err(failure.read()),
        }
    }

    async fn list_from(&self, from: StoreKey, limit: ListLimit) -> Result<Page, ReadError> {
        match self.call(StoreRequest::ListFrom { from, limit }).await {
            Ok(StoreResponse::ListFrom(r)) => r,
            Ok(other) => unreachable!("a list was answered with {other:?}"),
            Err(failure) => Err(failure.read()),
        }
    }
}

impl TrimStore for SimStore {
    async fn delete_run(&self, from: StoreKey, to: StoreKey) -> Result<(), TrimError> {
        let fate = self.link.as_ref().map(Link::decide);
        if let Some((delay, fate)) = fate {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            match fate {
                Fate::Pass => {}
                Fate::Error { throttled } => {
                    return Err(if throttled {
                        Failure::Throttled.trim()
                    } else {
                        Failure::Unavailable.trim()
                    });
                }
                Fate::Indeterminate => {
                    let _ = locked(&self.state).mem.delete_run(&from, &to);
                    return Err(Failure::Indeterminate.trim());
                }
                Fate::LostAnswer => {
                    let _ = locked(&self.state).mem.delete_run(&from, &to);
                    tokio::time::sleep(ADAPTER_TIMEOUT).await;
                    return Err(Failure::TimedOut.trim());
                }
                Fate::Stall => {
                    tokio::time::sleep(ADAPTER_TIMEOUT).await;
                    return Err(Failure::TimedOut.trim());
                }
            }
        }
        locked(&self.state).mem.delete_run(&from, &to).map(|_| ())
    }
}

/// A snapshot store, shared by every server of a run.
#[derive(Clone, Debug)]
pub struct SimSnapshotStore {
    state: Arc<Mutex<MemSnapshotStore>>,
}

impl SimSnapshotStore {
    /// A store that never fails.
    pub fn new(seed: u64) -> Self {
        let state = MemSnapshotStore::new(seed, SnapshotFaults::default());
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    /// Every call to the store goes through here, like [`SimStore`]'s.
    fn run(&self, req: SnapRequest) -> SnapResponse {
        locked(&self.state).handle(req)
    }

    /// The ids of the completed objects.
    pub fn object_ids(&self) -> Vec<SnapshotId> {
        locked(&self.state).object_ids().collect()
    }

    /// The bytes of a completed object.
    pub fn object(&self, id: SnapshotId, at: &SnapshotLocation) -> Option<Vec<u8>> {
        let state = locked(&self.state);
        state.object(id, at).map(<[Vec<u8>]>::concat)
    }
}

impl SnapshotStore for SimSnapshotStore {
    async fn begin(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
    ) -> Result<SnapshotUpload, WriteError> {
        match self.run(SnapRequest::Begin { id, at: at.clone() }) {
            SnapResponse::Begin(r) => r,
            other => unreachable!("a begin was answered with {other:?}"),
        }
    }

    async fn put_part(
        &self,
        up: &SnapshotUpload,
        n: u32,
        bytes: Vec<u8>,
    ) -> Result<(), WriteError> {
        match self.run(SnapRequest::PutPart {
            up: up.clone(),
            n,
            bytes,
        }) {
            SnapResponse::PutPart(r) => r,
            other => unreachable!("a put-part was answered with {other:?}"),
        }
    }

    async fn complete(&self, up: SnapshotUpload) -> Result<(), WriteError> {
        match self.run(SnapRequest::Complete { up }) {
            SnapResponse::Complete(r) => r,
            other => unreachable!("a complete was answered with {other:?}"),
        }
    }

    async fn read(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
        offset: u64,
        len: u32,
    ) -> Result<Option<Vec<u8>>, ReadError> {
        match self.run(SnapRequest::Read {
            id,
            at: at.clone(),
            offset,
            len,
        }) {
            SnapResponse::Read(r) => r,
            other => unreachable!("a read was answered with {other:?}"),
        }
    }

    async fn delete(&self, id: SnapshotId, at: &SnapshotLocation) -> Result<(), WriteError> {
        match self.run(SnapRequest::Delete { id, at: at.clone() }) {
            SnapResponse::Delete(r) => r,
            other => unreachable!("a delete was answered with {other:?}"),
        }
    }
}
