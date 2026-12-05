//! The simulated backends: the in-memory stores of `pulicat-sim` behind shared handles. The
//! state lives outside the simulated hosts, so it survives a server crash or restart, as a real
//! backend would.
use pulicat_core::{
    CasStore, ListLimit, Page, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, SnapshotId,
    SnapshotLocation, SnapshotStore, SnapshotUpload, StoreKey, StoreRequest, StoreResponse,
    StoreValue, StoreVersion, Stored, TrimError, TrimStore, WriteError,
};
use pulicat_sim::{
    MemSnapshotStore, MemStore, SnapRequest, SnapResponse, SnapshotFaults, StoreFaults,
};
use std::sync::{Arc, Mutex, MutexGuard};

fn locked<T>(state: &Mutex<T>) -> MutexGuard<'_, T> {
    state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A key-value store, shared by every server of a run.
#[derive(Clone, Debug)]
pub struct SimStore {
    state: Arc<Mutex<MemStore>>,
}

impl SimStore {
    /// A store that never fails.
    pub fn new(seed: u64) -> Self {
        let state = MemStore::new(seed, StoreFaults::default());
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    /// Every call to the store goes through here: this is where the link between a server and
    /// its store (delay, errors, lost answers, partitions) is applied.
    fn run<T>(&self, call: impl FnOnce(&mut MemStore) -> T) -> T {
        call(&mut locked(&self.state))
    }

    /// Every stored item, in key order: key, value and version bytes.
    pub fn contents(&self) -> Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> {
        self.run(|s| {
            s.entries()
                .map(|e| {
                    let (k, v, ver) = (e.key(), e.value(), e.version());
                    (
                        k.as_bytes().to_vec(),
                        v.as_bytes().to_vec(),
                        ver.as_bytes().to_vec(),
                    )
                })
                .collect()
        })
    }

    fn handle(&self, req: StoreRequest) -> StoreResponse {
        self.run(|s| s.handle(req))
    }
}

impl CasStore for SimStore {
    async fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> Result<PutIfAbsentOutcome, WriteError> {
        match self.handle(StoreRequest::PutIfAbsent { key, value }) {
            StoreResponse::PutIfAbsent(r) => r,
            other => unreachable!("a put-if-absent was answered with {other:?}"),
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
        match self.handle(req) {
            StoreResponse::PutIfVersion(r) => r,
            other => unreachable!("a put-if-version was answered with {other:?}"),
        }
    }

    async fn get(&self, key: StoreKey) -> Result<Option<Stored>, ReadError> {
        match self.handle(StoreRequest::Get { key }) {
            StoreResponse::Get(r) => r,
            other => unreachable!("a get was answered with {other:?}"),
        }
    }

    async fn list_from(&self, from: StoreKey, limit: ListLimit) -> Result<Page, ReadError> {
        match self.handle(StoreRequest::ListFrom { from, limit }) {
            StoreResponse::ListFrom(r) => r,
            other => unreachable!("a list was answered with {other:?}"),
        }
    }
}

impl TrimStore for SimStore {
    async fn delete_run(&self, from: StoreKey, to: StoreKey) -> Result<(), TrimError> {
        self.run(|s| s.delete_run(&from, &to)).map(|_| ())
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
