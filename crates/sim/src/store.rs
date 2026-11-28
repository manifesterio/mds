//! An in-memory backend with the semantics of the storage contract, plus injectable faults.
use crate::{Rng, sub_seed};
use pulicat_core::{
    PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, StoreKey, StoreRequest, StoreResponse,
    StoreValue, StoreVersion, Stored, WriteError,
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
        }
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
                StoreResponse::ListFrom(self.read().map(|()| {
                    let take = usize::try_from(limit.get().get()).unwrap_or(usize::MAX);
                    self.data
                        .range(from..)
                        .take(take)
                        .map(|(_, v)| v.clone())
                        .collect()
                }))
            }
        }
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

    /// A missing key counts as a version mismatch.
    fn put_if_version(
        &mut self,
        key: StoreKey,
        value: StoreValue,
        expected: &StoreVersion,
    ) -> Result<PutIfVersionOutcome, WriteError> {
        match self.data.get(&key) {
            Some(stored) if stored.version() == expected => {
                self.store(key, value).map(PutIfVersionOutcome::Written)
            }
            _ => Ok(PutIfVersionOutcome::VersionMismatch),
        }
    }
}
