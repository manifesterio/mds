//! What a server takes from its surroundings: the wall clock, the source of replica ids, how
//! snapshot parts are encoded and, optionally, ready-made stores instead of backend clients.
//! [`Env::real`] is what production uses; a test or a simulation supplies its own.
use pulicat_core::{
    CasStore, LogletConfig, ReadError, ReplicaId, SnapshotId, SnapshotLocation, SnapshotStore,
    SnapshotUpload, StoreKey, StoreRequest, StoreResponse, TrimError, TrimStore, WallTime,
    WriteError,
};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// A boxed future, so a store can be called through a trait object.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The server's view of the outside world.
#[derive(Clone, Debug)]
pub struct Env {
    pub wall: WallClock,
    pub ids: ReplicaIds,
    pub encoder: Encoder,
    /// Stores to run on. `None` connects to the backend the configuration names.
    pub backend: Option<Injected>,
}

impl Env {
    /// The system clock, operating-system randomness, an encoder thread and a real backend.
    pub fn real() -> Self {
        Self {
            wall: WallClock::system(),
            ids: ReplicaIds::random(),
            encoder: Encoder::Thread,
            backend: None,
        }
    }
}

/// The wall clock, in milliseconds since the Unix epoch.
#[derive(Clone)]
pub struct WallClock(Arc<dyn Fn() -> u64 + Send + Sync>);

impl WallClock {
    pub fn system() -> Self {
        Self::from_fn(|| {
            let since = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
    }

    pub fn from_fn(f: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }

    pub fn now(&self) -> WallTime {
        WallTime::new((self.0)())
    }
}

/// Where the ids of replicas come from.
#[derive(Clone)]
pub struct ReplicaIds(Arc<dyn Fn() -> ReplicaId + Send + Sync>);

impl ReplicaIds {
    pub fn random() -> Self {
        Self::from_fn(random_replica_id)
    }

    pub fn from_fn(f: impl Fn() -> ReplicaId + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }

    pub fn next(&self) -> ReplicaId {
        (self.0)()
    }
}

/// A random id for this run of the process. Uses the `getrandom` crate (operating-system
/// randomness, 16 bytes).
///
/// # Panics
/// If the operating system cannot provide random bytes.
pub fn random_replica_id() -> ReplicaId {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).expect("the operating system provides random bytes");
    ReplicaId::new(u128::from_le_bytes(bytes))
}

/// How the parts of a snapshot are built while the previous one uploads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encoder {
    /// On an operating-system thread of its own.
    Thread,
    /// On a task of the async runtime, for a runtime that has no threads to spare.
    Task,
}

/// A store whose calls can be made through a trait object.
pub trait DynStore: Send + Sync {
    fn execute(&self, req: StoreRequest) -> BoxFuture<'_, StoreResponse>;
    fn delete_run(&self, from: StoreKey, to: StoreKey) -> BoxFuture<'_, Result<(), TrimError>>;
}

impl<T: CasStore + TrimStore + 'static> DynStore for T {
    fn execute(&self, req: StoreRequest) -> BoxFuture<'_, StoreResponse> {
        Box::pin(pulicat_adapters::execute(self, req))
    }

    fn delete_run(&self, from: StoreKey, to: StoreKey) -> BoxFuture<'_, Result<(), TrimError>> {
        Box::pin(TrimStore::delete_run(self, from, to))
    }
}

/// A snapshot store whose calls can be made through a trait object.
pub trait DynSnapshotStore: Send + Sync {
    fn begin<'a>(
        &'a self,
        id: SnapshotId,
        at: &'a SnapshotLocation,
    ) -> BoxFuture<'a, Result<SnapshotUpload, WriteError>>;
    fn put_part<'a>(
        &'a self,
        up: &'a SnapshotUpload,
        n: u32,
        bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), WriteError>>;
    fn complete(&self, up: SnapshotUpload) -> BoxFuture<'_, Result<(), WriteError>>;
    fn read<'a>(
        &'a self,
        id: SnapshotId,
        at: &'a SnapshotLocation,
        offset: u64,
        len: u32,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>, ReadError>>;
    fn delete<'a>(
        &'a self,
        id: SnapshotId,
        at: &'a SnapshotLocation,
    ) -> BoxFuture<'a, Result<(), WriteError>>;
}

impl<T: SnapshotStore + 'static> DynSnapshotStore for T {
    fn begin<'a>(
        &'a self,
        id: SnapshotId,
        at: &'a SnapshotLocation,
    ) -> BoxFuture<'a, Result<SnapshotUpload, WriteError>> {
        Box::pin(SnapshotStore::begin(self, id, at))
    }

    fn put_part<'a>(
        &'a self,
        up: &'a SnapshotUpload,
        n: u32,
        bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), WriteError>> {
        Box::pin(SnapshotStore::put_part(self, up, n, bytes))
    }

    fn complete(&self, up: SnapshotUpload) -> BoxFuture<'_, Result<(), WriteError>> {
        Box::pin(SnapshotStore::complete(self, up))
    }

    fn read<'a>(
        &'a self,
        id: SnapshotId,
        at: &'a SnapshotLocation,
        offset: u64,
        len: u32,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>, ReadError>> {
        Box::pin(SnapshotStore::read(self, id, at, offset, len))
    }

    fn delete<'a>(
        &'a self,
        id: SnapshotId,
        at: &'a SnapshotLocation,
    ) -> BoxFuture<'a, Result<(), WriteError>> {
        Box::pin(SnapshotStore::delete(self, id, at))
    }
}

/// Which store serves a loglet; `None` when this process does not serve the loglet's backend.
pub type LogletStores = Arc<dyn Fn(&LogletConfig) -> Option<Arc<dyn DynStore>> + Send + Sync>;

/// Stores a server runs on in place of backend clients.
#[derive(Clone)]
pub struct Injected {
    /// Holds the chain record.
    pub meta: Arc<dyn DynStore>,
    pub loglets: LogletStores,
    /// Where snapshots go; `None` means snapshots are not configured.
    pub snapshots: Option<Arc<dyn DynSnapshotStore>>,
}

macro_rules! opaque_debug {
    ($($name:ty),*) => {$(
        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(stringify!($name))
            }
        }
    )*};
}
opaque_debug! { WallClock, ReplicaIds, Injected, dyn DynStore, dyn DynSnapshotStore }
