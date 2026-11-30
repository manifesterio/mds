//! The storage contract: the only IO boundary. Requests and responses are plain data,
//! so the simulator can inject faults on any call without knowing the backend.
use std::num::NonZeroU32;

bounded_bytes!(
    /// Backend key, 1..=1024 bytes.
    StoreKey, 1, 1024
);
bounded_bytes!(
    /// Backend value, up to 400 KiB (Dynamo's item limit; entries stay under ~350 KB).
    StoreValue, 0, 400 * 1024
);
bounded_bytes!(
    /// Opaque version token: an S3 entity tag, a Dynamo `version` attribute, a Postgres version column.
    StoreVersion, 1, 1024
);

impl StoreValue {
    /// A value from a fixed-size array. The length is checked when the code is compiled, so this
    /// cannot produce an out-of-bounds value.
    pub(crate) fn from_array<const N: usize>(bytes: [u8; N]) -> Self {
        const { assert!(N <= 400 * 1024) };
        Self(bytes.to_vec())
    }
}

impl StoreKey {
    /// A key from a fixed-size array. The length is checked when the code is compiled, so this
    /// cannot produce an out-of-bounds key.
    pub(crate) fn from_array<const N: usize>(bytes: [u8; N]) -> Self {
        const { assert!(N >= 1 && N <= 1024) };
        Self(bytes.to_vec())
    }
}

newtype!(
    /// Maximum number of items a `ListFrom` may return; always at least 1.
    ListLimit(NonZeroU32)
);

/// A value as stored, with the version token the backend gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    key: StoreKey,
    value: StoreValue,
    version: StoreVersion,
}

impl Stored {
    pub fn new(key: StoreKey, value: StoreValue, version: StoreVersion) -> Self {
        Self {
            key,
            value,
            version,
        }
    }
    pub fn key(&self) -> &StoreKey {
        &self.key
    }
    pub fn value(&self) -> &StoreValue {
        &self.value
    }
    pub fn version(&self) -> &StoreVersion {
        &self.version
    }
}

/// One call to the backend, as data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreRequest {
    PutIfAbsent {
        key: StoreKey,
        value: StoreValue,
    },
    PutIfVersion {
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    },
    Get {
        key: StoreKey,
    },
    /// Items with key >= `from`, ascending, at most `limit`.
    ListFrom {
        from: StoreKey,
        limit: ListLimit,
    },
}

/// Definite results of `PutIfAbsent`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutIfAbsentOutcome {
    Written(StoreVersion),
    AlreadyExists,
}

/// Definite results of `PutIfVersion`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutIfVersionOutcome {
    Written(StoreVersion),
    VersionMismatch,
}

/// Why a write produced no definite answer. Callers must match on every variant:
/// ```compile_fail
/// use pulicat_core::WriteError;
/// fn f(e: WriteError) { match e { WriteError::Unavailable => {}, WriteError::Throttled => {} } }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteError {
    /// Definitely not applied; safe to retry.
    Unavailable,
    /// Definitely not applied; back off, then retry.
    Throttled,
    /// A write may or may not have been applied (timeout, connection loss). The caller must
    /// read back to find out; it must never treat this as a failure.
    Indeterminate,
}

/// Why a read failed. A read changes nothing, so it can never be indeterminate:
/// ```compile_fail
/// use pulicat_core::ReadError;
/// let _ = ReadError::Indeterminate;
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadError {
    /// The backend could not be reached; safe to retry.
    Unavailable,
    /// The backend asked us to slow down; back off, then retry.
    Throttled,
}

/// A backend reply, one variant per request kind (used by the simulator's message layer).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreResponse {
    PutIfAbsent(Result<PutIfAbsentOutcome, WriteError>),
    PutIfVersion(Result<PutIfVersionOutcome, WriteError>),
    Get(Result<Option<Stored>, ReadError>),
    ListFrom(Result<Vec<Stored>, ReadError>),
}

/// What every backend adapter implements; the four methods mirror [`StoreRequest`].
pub trait CasStore: Send + Sync {
    fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> impl Future<Output = Result<PutIfAbsentOutcome, WriteError>> + Send;
    fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> impl Future<Output = Result<PutIfVersionOutcome, WriteError>> + Send;
    fn get(&self, key: StoreKey) -> impl Future<Output = Result<Option<Stored>, ReadError>> + Send;
    fn list_from(
        &self,
        from: StoreKey,
        limit: ListLimit,
    ) -> impl Future<Output = Result<Vec<Stored>, ReadError>> + Send;
}
