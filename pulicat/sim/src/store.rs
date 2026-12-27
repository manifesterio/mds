//! An in-memory backend with the semantics of the storage contract, plus injectable faults.
use crate::{Rng, sub_seed};
use pulicat_core::{
    Page, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, StoreKey, StoreRequest,
    StoreResponse, StoreValue, StoreVersion, Stored, Timed, TrimError, WallTime, WriteError,
    chain_key,
};
use std::collections::BTreeMap;

/// Fault rates in parts per million, each drawn independently per request.
#[derive(Clone, Copy, Debug, Default)]
pub struct StoreFaults {
    /// A write fails before applying.
    pub write_unavailable_ppm: u32,
    pub write_throttled_ppm: u32,
    /// A write is applied, then reports `Indeterminate`.
    pub write_indeterminate_ppm: u32,
    /// A read fails.
    pub read_unavailable_ppm: u32,
    pub read_throttled_ppm: u32,
    /// Deliberate defect for checking invariant checkers: a `PutIfAbsent` on an existing key
    /// overwrites it and reports `Written`.
    pub overwrite_ppm: u32,
}

/// How many times each store fault fired.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreFaultCounts {
    pub unavailable: u64,
    pub throttled: u64,
    pub indeterminate: u64,
    pub overwrites: u64,
}

/// The store: a plain component. A world routes `StoreRequest`s to `handle` and sends the
/// `StoreResponse` back to whoever asked.
#[derive(Debug)]
pub struct MemStore {
    data: BTreeMap<StoreKey, Stored>,
    next_version: u64,
    rng: Rng,
    faults: StoreFaults,
    counts: StoreFaultCounts,
    short_page_ppm: u32,
    short_pages: u64,
}

fn bump(n: &mut u64) {
    *n = n.saturating_add(1);
}

impl MemStore {
    /// Fault decisions come from their own stream, derived from the run seed.
    pub fn new(seed: u64, faults: StoreFaults) -> Self {
        Self {
            data: BTreeMap::new(),
            next_version: 1,
            rng: Rng::new(sub_seed(seed)),
            faults,
            counts: StoreFaultCounts::default(),
            short_page_ppm: 0,
            short_pages: 0,
        }
    }

    /// Sets how often a listing that has more items than it returns cuts its page short, in parts
    /// per million. A short page is legal behaviour, not a fault, so `set_faults` leaves it alone.
    #[must_use]
    pub const fn with_short_pages(mut self, ppm: u32) -> Self {
        self.short_page_ppm = ppm;
        self
    }

    /// How many listings returned fewer items than they could have.
    pub const fn short_pages(&self) -> u64 {
        self.short_pages
    }

    /// Replaces the fault rates from now on.
    pub fn set_faults(&mut self, faults: StoreFaults) {
        self.faults = faults;
    }

    pub fn counts(&self) -> StoreFaultCounts {
        self.counts
    }

    /// How many versions have been issued; it changes whenever the stored data does.
    pub fn writes(&self) -> u64 {
        self.next_version
    }

    pub fn entries(&self) -> impl Iterator<Item = &Stored> {
        self.data.values()
    }

    /// The keys held from `from` through `to` inclusive.
    pub fn keys_between(&self, from: &StoreKey, to: &StoreKey) -> Vec<StoreKey> {
        self.data
            .range(from.clone()..=to.clone())
            .map(|(k, _)| k.clone())
            .collect()
    }

    pub fn peek(&self, key: &StoreKey) -> Option<&Stored> {
        self.data.get(key)
    }

    pub fn handle(&mut self, req: StoreRequest) -> StoreResponse {
        match req {
            StoreRequest::PutIfAbsent { key, value } => {
                StoreResponse::PutIfAbsent(self.write(|s| s.put_if_absent(key, value)))
            }
            StoreRequest::PutIfVersion {
                key,
                value,
                expected,
            } => {
                StoreResponse::PutIfVersion(self.write(|s| s.put_if_version(key, value, &expected)))
            }
            StoreRequest::Get { key } => {
                StoreResponse::Get(self.read().map(|()| self.data.get(&key).cloned()))
            }
            StoreRequest::ListFrom { from, limit } => {
                StoreResponse::ListFrom(self.read().map(|()| self.list(&from, limit.get().get())))
            }
        }
    }

    /// [`Self::handle`] at time `at` of the store's clock, which a definite answer carries.
    pub fn handle_at(&mut self, req: StoreRequest, at: WallTime) -> Timed<StoreResponse> {
        let value = self.handle(req);
        let failed = matches!(
            value,
            StoreResponse::PutIfAbsent(Err(_))
                | StoreResponse::PutIfVersion(Err(_))
                | StoreResponse::Get(Err(_))
                | StoreResponse::ListFrom(Err(_))
        );
        Timed {
            value,
            at: (!failed).then_some(at),
        }
    }

    /// One page: up to `limit` items at consecutive positions, starting exactly at `from`.
    /// Sometimes a non-empty prefix of what would fit. A page whose run ends at a missing
    /// position is exhausted.
    fn list(&mut self, from: &StoreKey, limit: u32) -> Page {
        let take = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut items: Vec<Stored> = Vec::new();
        let mut want = Some(from.clone());
        while items.len() <= take {
            let Some(item) = want.as_ref().and_then(|key| self.data.get(key)) else {
                break;
            };
            want = item.key().next_slot();
            items.push(item.clone());
        }
        let mut more = items.len() > take;
        if more {
            items.pop();
        }
        if items.len() > 1 && self.rng.chance(self.short_page_ppm) {
            bump(&mut self.short_pages);
            // Keep between one item and all but one.
            let spare = u64::try_from(items.len().saturating_sub(1)).unwrap_or(1);
            let keep = self.rng.below(spare).saturating_add(1);
            items.truncate(usize::try_from(keep).unwrap_or(1));
            more = true;
        }
        Page::new(items, !more)
    }

    /// Deletes every key from `from` through `to` inclusive; keys that are not there are fine.
    /// Both ends must be slot keys of one loglet, the first not after the last, else the call is refused and deletes nothing.
    /// Fails like a write does, where an indeterminate answer is `Unavailable` since deleting
    /// again is harmless. Returns how many keys were removed.
    pub fn delete_run(&mut self, from: &StoreKey, to: &StoreKey) -> Result<usize, TrimError> {
        match (from.slot(), to.slot()) {
            (Some((a, low)), Some((b, high))) if a == b && low <= high => {}
            _ => return Err(TrimError::Refused),
        }
        self.write(|s| {
            let doomed: Vec<StoreKey> = s
                .data
                .range(from.clone()..=to.clone())
                .map(|(k, _)| k.clone())
                .collect();
            for key in &doomed {
                s.data.remove(key);
            }
            if !doomed.is_empty() {
                // Versions double as a change counter, so a delete moves it too.
                s.next_version = s.next_version.saturating_add(1);
            }
            Ok(doomed.len())
        })
        .map_err(|e| match e {
            WriteError::Throttled => TrimError::Throttled,
            WriteError::Unavailable | WriteError::Indeterminate => TrimError::Unavailable,
        })
    }

    /// Fails before applying, or applies and then maybe reports `Indeterminate`.
    fn write<T>(
        &mut self,
        apply: impl FnOnce(&mut Self) -> Result<T, WriteError>,
    ) -> Result<T, WriteError> {
        if self.rng.chance(self.faults.write_unavailable_ppm) {
            bump(&mut self.counts.unavailable);
            return Err(WriteError::Unavailable);
        }
        if self.rng.chance(self.faults.write_throttled_ppm) {
            bump(&mut self.counts.throttled);
            return Err(WriteError::Throttled);
        }
        let out = apply(self)?;
        if self.rng.chance(self.faults.write_indeterminate_ppm) {
            bump(&mut self.counts.indeterminate);
            return Err(WriteError::Indeterminate);
        }
        Ok(out)
    }

    fn read(&mut self) -> Result<(), ReadError> {
        if self.rng.chance(self.faults.read_unavailable_ppm) {
            bump(&mut self.counts.unavailable);
            return Err(ReadError::Unavailable);
        }
        if self.rng.chance(self.faults.read_throttled_ppm) {
            bump(&mut self.counts.throttled);
            return Err(ReadError::Throttled);
        }
        Ok(())
    }

    /// Stores `value` under a fresh version. Versions are an increasing counter in big-endian bytes.
    fn store(&mut self, key: StoreKey, value: StoreValue) -> Result<StoreVersion, WriteError> {
        let version = StoreVersion::try_from(self.next_version.to_be_bytes().to_vec())
            .map_err(|_| WriteError::Unavailable)?;
        self.next_version = self.next_version.saturating_add(1);
        self.data
            .insert(key.clone(), Stored::new(key, value, version.clone()));
        Ok(version)
    }

    fn put_if_absent(
        &mut self,
        key: StoreKey,
        value: StoreValue,
    ) -> Result<PutIfAbsentOutcome, WriteError> {
        if self.data.contains_key(&key) {
            if !self.rng.chance(self.faults.overwrite_ppm) {
                return Ok(PutIfAbsentOutcome::AlreadyExists);
            }
            bump(&mut self.counts.overwrites);
        }
        self.store(key, value).map(PutIfAbsentOutcome::Written)
    }

    /// Only the chain key is replaced: a slot is write-once, so a replace on any other key is
    /// refused as `Unavailable` and changes nothing. A missing chain counts as a version mismatch.
    fn put_if_version(
        &mut self,
        key: StoreKey,
        value: StoreValue,
        expected: &StoreVersion,
    ) -> Result<PutIfVersionOutcome, WriteError> {
        if key != chain_key() {
            return Err(WriteError::Unavailable);
        }
        match self.data.get(&key) {
            Some(stored) if stored.version() == expected => {
                self.store(key, value).map(PutIfVersionOutcome::Written)
            }
            _ => Ok(PutIfVersionOutcome::VersionMismatch),
        }
    }
}
