//! Snapshots of the state machine: the framed byte format, the traits that store snapshot
//! objects, and the trait that deletes the keys of a trimmed loglet.
use crate::{
    KvState, ReadError, SnapshotChecksum, SnapshotId, SnapshotLocation, SnapshotManifest, StoreKey,
    WriteError,
};

/// The largest part of a snapshot's multipart upload, in bytes.
pub const SNAPSHOT_PART_BYTES: usize = 64 * 1024 * 1024;

/// The most rows or keys deleted in one batch.
pub const TRIM_BATCH: usize = 50;

/// Why a snapshot could not be written or read back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotError {
    /// A part arrived out of order, or after the last part.
    WrongPart,
    /// A part's own checksum does not match its bytes.
    PartChecksum,
    /// The checksum of the whole object does not match the manifest.
    Checksum,
    /// The bytes do not decode to a state.
    Malformed,
    /// The decoded entries do not match the counts the object states.
    Count,
}

display_as_debug!(SnapshotError);

/// Turns a state into the framed parts of a snapshot object, one part at a time, so the whole
/// object is never held in memory. Each part holds at most `part_bytes` bytes.
#[derive(Debug)]
pub struct SnapshotWriter {
    state: KvState,
    id: SnapshotId,
    part_bytes: usize,
}

impl SnapshotWriter {
    pub fn new(state: KvState, id: SnapshotId, part_bytes: usize) -> Self {
        Self {
            state,
            id,
            part_bytes,
        }
    }

    /// The object's size in bytes, its number of parts and the checksum of the whole object.
    /// Call it after the last part was yielded.
    pub fn finish(self) -> (u64, u32, SnapshotChecksum) {
        let _ = (&self.state, self.id, self.part_bytes);
        unimplemented!("totalling the bytes, parts and checksum of a written snapshot")
    }

    /// Bytes held in memory for the part being built.
    pub fn buffered(&self) -> usize {
        unimplemented!("measuring the part being built")
    }
}

impl Iterator for SnapshotWriter {
    type Item = Vec<u8>;
    fn next(&mut self) -> Option<Vec<u8>> {
        unimplemented!("framing the next part of a snapshot")
    }
}

/// Rebuilds a state from the parts of a snapshot object, pushed in order.
#[derive(Debug)]
pub struct SnapshotReader {
    manifest: SnapshotManifest,
    buffered: usize,
}

impl SnapshotReader {
    pub fn new(manifest: &SnapshotManifest) -> Self {
        Self {
            manifest: manifest.clone(),
            buffered: 0,
        }
    }

    /// Takes the next part of the object.
    pub fn push(&mut self, part: &[u8]) -> Result<(), SnapshotError> {
        let _ = (part, &self.manifest);
        unimplemented!("decoding one part of a snapshot")
    }

    /// Checks the whole object against the manifest and returns the state it holds.
    pub fn finish(self) -> Result<KvState, SnapshotError> {
        unimplemented!("checking a snapshot and building its state")
    }

    /// Bytes held in memory for a part that is not yet complete.
    pub fn buffered(&self) -> usize {
        self.buffered
    }
}

bounded_bytes!(
    /// The store's handle for a multipart upload in progress: 1..=1024 bytes, opaque to core.
    UploadToken, 1, 1024
);

/// A multipart upload of one snapshot object that has begun and not yet completed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotUpload {
    id: SnapshotId,
    location: SnapshotLocation,
    token: UploadToken,
}

impl SnapshotUpload {
    pub fn new(id: SnapshotId, location: SnapshotLocation, token: UploadToken) -> Self {
        Self {
            id,
            location,
            token,
        }
    }
    pub fn id(&self) -> SnapshotId {
        self.id
    }
    pub fn location(&self) -> &SnapshotLocation {
        &self.location
    }
    pub fn token(&self) -> &UploadToken {
        &self.token
    }
}

/// Durable storage for snapshot objects. An object is written once, by a multipart upload, and
/// never replaced.
pub trait SnapshotStore: Send + Sync {
    /// Starts the upload of the object for snapshot `id` under `at`.
    fn begin(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
    ) -> impl Future<Output = Result<SnapshotUpload, WriteError>> + Send;
    /// Uploads part `n` (counted from 1) of the object. Uploading the same part again is fine.
    fn put_part(
        &self,
        up: &SnapshotUpload,
        n: u32,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<(), WriteError>> + Send;
    /// Completes the upload and makes the object visible. Refuses to overwrite an existing
    /// object.
    fn complete(&self, up: SnapshotUpload) -> impl Future<Output = Result<(), WriteError>> + Send;
    /// `len` bytes of the object from `offset`; `None` if the object is gone.
    fn read(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
        offset: u64,
        len: u32,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, ReadError>> + Send;
    /// Deletes the object. A missing object is fine.
    fn delete(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
    ) -> impl Future<Output = Result<(), WriteError>> + Send;
}

/// Deletes the keys of a trimmed loglet.
pub trait TrimStore: Send + Sync {
    /// Deletes the keys of one group from `from` through `to` inclusive, highest first, in
    /// batches of at most [`TRIM_BATCH`]. Missing keys are fine. Never touches another group or
    /// the chain key.
    fn delete_run(
        &self,
        from: StoreKey,
        to: StoreKey,
    ) -> impl Future<Output = Result<(), WriteError>> + Send;
}
