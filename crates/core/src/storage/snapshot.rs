//! Snapshots of the state machine and the rule for trimming the log.
use crate::{LogPos, ReadError, WriteError};

newtype!(
    /// A checksum of a snapshot's stored bytes.
    SnapshotChecksum(u64)
);

/// Proof that a snapshot covering every position below `at` is durably stored. Only a
/// [`SnapshotStore`] can produce one, so the log cannot be trimmed past what a snapshot covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotRef {
    at: LogPos,
}

impl SnapshotRef {
    #[allow(dead_code)]
    pub(crate) const fn new(at: LogPos) -> Self {
        Self { at }
    }
    /// The snapshot covers every position below this one.
    pub const fn at(&self) -> LogPos {
        self.at
    }
    /// The checksum of the stored snapshot bytes.
    pub fn checksum(&self) -> SnapshotChecksum {
        unimplemented!("computing the checksum of a stored snapshot")
    }
}

/// Durable storage for immutable snapshots, keyed by the position they cover. Snapshot bytes are
/// a `Vec<u8>` because a snapshot may be larger than one stored value.
pub trait SnapshotStore: Send + Sync {
    /// Stores `bytes` as the snapshot covering every position below `at`. Writing the same
    /// position again with the same bytes succeeds; a stored snapshot is never replaced.
    fn put(
        &self,
        at: LogPos,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<SnapshotRef, WriteError>> + Send;
    /// The snapshot with the highest position, or `None` when there is none.
    fn latest(
        &self,
    ) -> impl Future<Output = Result<Option<(SnapshotRef, Vec<u8>)>, ReadError>> + Send;
}

/// Removes log entries that a snapshot makes unnecessary.
pub trait TrimLog: Send + Sync {
    /// Removes every entry below `snapshot.at()`, and nothing else. Trimming takes a
    /// [`SnapshotRef`], never a bare position. Trimming below an earlier trim point changes nothing.
    fn trim(&self, snapshot: SnapshotRef) -> impl Future<Output = Result<(), WriteError>> + Send;
}
