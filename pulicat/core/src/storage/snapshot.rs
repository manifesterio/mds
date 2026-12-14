//! Snapshots of the state machine: the framed byte format, the traits that store snapshot
//! objects, and the trait that deletes the keys of a trimmed loglet.
use crate::{
    AbortReason, Groups, Key, KvState, LogPos, OpIndex, ReadError, SnapshotChecksum, SnapshotId,
    SnapshotLocation, SnapshotManifest, StoreKey, TxnId, TxnOutcome, Version, WriteError,
};
use crc_fast::{CrcAlgorithm, Digest};

/// The largest part of a snapshot's multipart upload, in bytes.
pub const SNAPSHOT_PART_BYTES: usize = 64 * 1024 * 1024;

/// An upper bound on one encoded record of a snapshot: the largest key, the largest value and
/// the framing around them. A writer or reader holds at most one part plus one record.
pub const MAX_RECORD_BYTES: usize = 1024 + 64 * 1024 + 256;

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

/// Bytes a frame adds around its payload, at most.
const FRAME_OVERHEAD: usize = 32;

/// One part of a snapshot object on the wire.
#[derive(serde::Serialize, serde::Deserialize)]
struct Frame {
    id: SnapshotId,
    index: u32,
    payload: Vec<u8>,
    crc: u64,
}

fn crc(bytes: &[u8]) -> u64 {
    crc_fast::checksum(CrcAlgorithm::Crc64Nvme, bytes)
}

fn encode<T: serde::Serialize>(value: &T) -> Vec<u8> {
    postcard::to_allocvec(value).unwrap_or_default()
}

/// The snapshot format written. Format 2 records each commit's Append counters; format 1, which
/// has none, is still read.
const FORMAT: u8 = 2;

/// The stream of payloads starts with a record of format, applied position, dedup window, key
/// count and group count. Then come the keys with their versions and values in key order, then
/// the dedup groups oldest first: a position and the outcome of each transaction applied there.
type Group = (LogPos, Vec<(TxnId, TxnOutcome)>);

/// An outcome as format 1 stored it: a commit had no counters.
#[derive(serde::Deserialize)]
enum LegacyOutcome {
    Committed(Version),
    Aborted {
        failed_op: OpIndex,
        reason: AbortReason,
    },
}

impl From<LegacyOutcome> for TxnOutcome {
    fn from(old: LegacyOutcome) -> Self {
        match old {
            LegacyOutcome::Committed(version) => Self::Committed {
                version,
                counters: Vec::new(),
            },
            LegacyOutcome::Aborted { failed_op, reason } => Self::Aborted { failed_op, reason },
        }
    }
}

/// The next group in `rest`, in format 1 if `legacy`.
fn take_group(rest: &[u8], legacy: bool) -> Result<Option<(Group, usize)>, SnapshotError> {
    if !legacy {
        return take(rest);
    }
    let old = take::<(LogPos, Vec<(TxnId, LegacyOutcome)>)>(rest)?;
    Ok(old.map(|((pos, group), used)| {
        let group = group.into_iter().map(|(id, o)| (id, o.into())).collect();
        ((pos, group), used)
    }))
}

/// Turns a state into the framed parts of a snapshot object, one part at a time. It encodes
/// records only until a part is full, resumes after the last key it wrote and takes the groups
/// off its own copy of the queue, so it holds at most one part and one record.
#[derive(Debug)]
pub struct SnapshotWriter {
    state: KvState,
    id: SnapshotId,
    room: usize,
    last: Option<Key>,
    keys_done: bool,
    groups: Groups,
    pending: Vec<u8>,
    index: u32,
    bytes: u64,
    digest: Digest,
}

impl SnapshotWriter {
    pub fn new(state: KvState, id: SnapshotId, part_bytes: usize) -> Self {
        let (window, keys, groups) = state.shape();
        let head = (FORMAT, state.applied(), window, keys, groups.len() as u64);
        Self {
            state,
            id,
            room: part_bytes.saturating_sub(FRAME_OVERHEAD).max(1),
            last: None,
            keys_done: false,
            groups,
            pending: encode(&head),
            index: 0,
            bytes: 0,
            digest: Digest::new(CrcAlgorithm::Crc64Nvme),
        }
    }

    /// The object's size in bytes, its number of parts and the checksum of the whole object.
    /// Call it after the last part was yielded.
    pub fn finish(self) -> (u64, u32, SnapshotChecksum) {
        let sum = self.digest.finalize();
        (self.bytes, self.index, SnapshotChecksum::new(sum))
    }

    /// Bytes held for records encoded but not yet in a part.
    pub fn buffered(&self) -> usize {
        self.pending.capacity()
    }

    fn record(&mut self) -> Option<Vec<u8>> {
        if !self.keys_done {
            let next = self.state.entries_after(self.last.as_ref()).next();
            if let Some((key, (version, value))) = next {
                let record = encode(&(key, version, value));
                self.last = Some(key.clone());
                return Some(record);
            }
            self.keys_done = true;
        }
        let (pos, ids) = self.groups.peek()?;
        let outcome = |id: &TxnId| Some((*id, self.state.outcome(id)?));
        let group: Group = (*pos, ids.iter().filter_map(outcome).collect());
        self.groups = self.groups.dequeue()?;
        Some(encode(&group))
    }
}

impl Iterator for SnapshotWriter {
    type Item = Vec<u8>;
    fn next(&mut self) -> Option<Vec<u8>> {
        while self.pending.len() < self.room {
            let Some(record) = self.record() else { break };
            self.pending.extend_from_slice(&record);
        }
        if self.pending.is_empty() {
            return None;
        }
        let rest = self.pending.split_off(self.room.min(self.pending.len()));
        let payload = std::mem::replace(&mut self.pending, rest);
        self.digest.update(&payload);
        let crc = crc(&payload);
        let frame = Frame {
            id: self.id,
            index: self.index,
            payload,
            crc,
        };
        let part = encode(&frame);
        self.index = self.index.saturating_add(1);
        self.bytes = self.bytes.saturating_add(part.len() as u64);
        Some(part)
    }
}

/// Rebuilds a state from the parts of a snapshot object, pushed in order. It decodes each
/// record as soon as it is complete and keeps only the unfinished end of the stream.
#[derive(Debug)]
pub struct SnapshotReader {
    manifest: SnapshotManifest,
    kv: KvState,
    started: bool,
    /// The snapshot is in format 1.
    legacy: bool,
    keys: u64,
    groups: u64,
    buf: Vec<u8>,
    index: u32,
    digest: Digest,
}

/// The next record in `rest` and its length, or `None` if `rest` ends inside it.
fn take<'a, T: serde::Deserialize<'a>>(
    rest: &'a [u8],
) -> Result<Option<(T, usize)>, SnapshotError> {
    match postcard::take_from_bytes(rest) {
        Ok((value, after)) => Ok(Some((value, rest.len().saturating_sub(after.len())))),
        Err(postcard::Error::DeserializeUnexpectedEnd) => Ok(None),
        Err(_) => Err(SnapshotError::Malformed),
    }
}

/// The length of the frame at the start of `bytes`, or `None` if `bytes` ends inside it. A frame
/// has no fixed header, so a reader that fetches an object in ranges learns where a frame ends
/// by asking this of what it holds so far.
pub fn frame_len(bytes: &[u8]) -> Result<Option<usize>, SnapshotError> {
    Ok(take::<Frame>(bytes)?.map(|(_, used)| used))
}

impl SnapshotReader {
    pub fn new(manifest: &SnapshotManifest) -> Self {
        Self {
            manifest: manifest.clone(),
            kv: KvState::default(),
            started: false,
            legacy: false,
            keys: 0,
            groups: 0,
            buf: Vec::new(),
            index: 0,
            digest: Digest::new(CrcAlgorithm::Crc64Nvme),
        }
    }

    /// Takes the next part of the object.
    pub fn push(&mut self, part: &[u8]) -> Result<(), SnapshotError> {
        let frame: Frame = postcard::from_bytes(part).map_err(|_| SnapshotError::Malformed)?;
        if self.index >= self.manifest.parts() {
            return Err(SnapshotError::Count);
        }
        if frame.id != self.manifest.id() || frame.index != self.index {
            return Err(SnapshotError::WrongPart);
        }
        if frame.crc != crc(&frame.payload) {
            return Err(SnapshotError::PartChecksum);
        }
        self.digest.update(&frame.payload);
        self.index = self.index.saturating_add(1);
        self.buf.extend_from_slice(&frame.payload);
        let mut at = 0;
        while let Some(rest) = self.buf.get(at..).filter(|r| !r.is_empty()) {
            let used = if !self.started {
                let Some(((format, covers, window, keys, groups), used)) =
                    take::<(u8, LogPos, u64, u64, u64)>(rest)?
                else {
                    break;
                };
                if !matches!(format, 1 | FORMAT) || covers != self.manifest.covers() {
                    return Err(SnapshotError::Malformed);
                }
                self.legacy = format == 1;
                self.kv = KvState::restoring(window, covers);
                (self.started, self.keys, self.groups) = (true, keys, groups);
                used
            } else if self.keys > 0 {
                let Some(((key, version, value), used)) = take(rest)? else {
                    break;
                };
                self.kv.restore_key(key, version, value);
                self.keys = self.keys.saturating_sub(1);
                used
            } else if self.groups > 0 {
                let Some(((pos, group), used)) = take_group(rest, self.legacy)? else {
                    break;
                };
                self.kv.restore_group(pos, group);
                self.groups = self.groups.saturating_sub(1);
                used
            } else {
                return Err(SnapshotError::Malformed);
            };
            at = at.saturating_add(used);
        }
        self.buf.drain(..at);
        self.buf.shrink_to_fit();
        Ok(())
    }

    /// Checks the whole object against the manifest and returns the state it holds.
    pub fn finish(self) -> Result<KvState, SnapshotError> {
        let whole = self.digest.finalize() == self.manifest.checksum().get();
        if self.index != self.manifest.parts() {
            Err(SnapshotError::Count)
        } else if !whole {
            Err(SnapshotError::Checksum)
        } else if !self.started || self.keys > 0 || self.groups > 0 {
            Err(SnapshotError::Count)
        } else if !self.buf.is_empty() {
            Err(SnapshotError::Malformed)
        } else {
            Ok(self.kv)
        }
    }

    /// Bytes held for a record that is not yet complete.
    pub fn buffered(&self) -> usize {
        self.buf.capacity()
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
    /// Uploads part `n` (counted from 0) of the object. Uploading the same part again is fine.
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

/// Why keys could not be deleted. Deleting is idempotent, so a caller retries any of these but
/// `Denied` and `Refused`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrimError {
    /// The backend could not be reached or did not answer; safe to retry.
    Unavailable,
    /// The backend asked us to slow down; back off, then retry.
    Throttled,
    /// The backend refuses the permission to delete.
    Denied,
    /// The range is not a run of slot keys of one loglet, or it names the chain key. Nothing was
    /// deleted.
    Refused,
}

display_as_debug!(TrimError);

/// Deletes the keys of a trimmed loglet.
pub trait TrimStore: Send + Sync {
    /// Deletes the keys of one group from `from` through `to` inclusive, highest first, in
    /// batches of at most [`TRIM_BATCH`]. Missing keys are fine. Never touches another group or
    /// the chain key. A range whose ends are not slot keys of the same loglet, that run backwards, or that names the
    /// chain key, is `Refused` and deletes nothing.
    fn delete_run(
        &self,
        from: StoreKey,
        to: StoreKey,
    ) -> impl Future<Output = Result<(), TrimError>> + Send;
}

#[cfg(test)]
#[allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]
mod tests {
    use super::*;
    use crate::{
        BatchId, BucketName, Condition, DataEntry, Key, KeyPrefix, LogPos, Op, ReplicaId, Txn,
        TxnId, TxnOutcome, Value,
    };

    fn key(n: u32) -> Key {
        Key::try_from(n.to_be_bytes().to_vec()).unwrap()
    }
    fn put(n: u32, len: usize) -> Op {
        let fill = u8::try_from(n % 251).unwrap();
        Op::Put {
            key: key(n),
            value: Value::try_from(vec![fill; len]).unwrap(),
            cond: None,
        }
    }
    fn txn(id: u64, ops: Vec<Op>) -> Txn {
        let mut raw = [0; 16];
        raw[..8].copy_from_slice(&id.to_le_bytes());
        Txn::new(TxnId::new(raw), ops).unwrap()
    }
    fn apply(kv: &mut KvState, pos: u64, txns: Vec<Txn>) -> Vec<TxnOutcome> {
        let entry = DataEntry::new(BatchId::new(ReplicaId::new(1), pos), txns).unwrap();
        kv.apply_entry(LogPos::new(pos), &entry).unwrap()
    }

    fn empty() -> KvState {
        KvState::default()
    }
    fn one_key() -> KvState {
        let mut kv = KvState::default();
        apply(&mut kv, 0, vec![txn(1, vec![put(1, 10)])]);
        kv
    }
    fn many_keys() -> KvState {
        let sizes = [0, 1, 100, 4096, 65536];
        let mut kv = KvState::default();
        for i in 0..2000_u32 {
            let len = sizes[usize::try_from(i).unwrap() % sizes.len()];
            apply(
                &mut kv,
                u64::from(i),
                vec![txn(u64::from(i), vec![put(i, len)])],
            );
        }
        kv
    }
    /// Window 10, 30 entries of two transactions each: writes, deletes and aborts.
    fn with_dedup() -> KvState {
        let mut kv = KvState::new(10);
        for pos in 0..30_u64 {
            let n = u32::try_from(pos).unwrap();
            let delete = Op::Delete {
                key: key(if n >= 3 { n - 3 } else { 500 + n }),
                cond: None,
            };
            let missing = Op::Check {
                key: key(1000 + n),
                cond: Condition::Exists,
            };
            apply(
                &mut kv,
                pos,
                vec![
                    txn(pos * 2, vec![put(n, 20), delete]),
                    txn(pos * 2 + 1, vec![missing]),
                ],
            );
        }
        kv
    }

    fn location() -> SnapshotLocation {
        SnapshotLocation {
            bucket: BucketName::try_from("pulicat-snapshots".to_string()).unwrap(),
            prefix: KeyPrefix::try_from("pulicat".to_string()).unwrap(),
        }
    }

    /// Writes `state` as snapshot `id`, checking the size limits on the way.
    fn write(state: &KvState, id: u64, part_bytes: usize) -> (Vec<Vec<u8>>, SnapshotManifest) {
        let mut writer = SnapshotWriter::new(state.clone(), SnapshotId::new(id), part_bytes);
        let mut parts = Vec::new();
        while let Some(part) = writer.next() {
            assert!(part.len() <= part_bytes, "part of {} bytes", part.len());
            assert!(writer.buffered() <= part_bytes + MAX_RECORD_BYTES);
            parts.push(part);
        }
        let (bytes, count, checksum) = writer.finish();
        let total: usize = parts.iter().map(Vec::len).sum();
        assert_eq!(bytes, u64::try_from(total).unwrap());
        assert_eq!(count, u32::try_from(parts.len()).unwrap());
        let manifest = SnapshotManifest::new(
            SnapshotId::new(id),
            state.applied(),
            location(),
            bytes,
            count,
            checksum,
        );
        (parts, manifest)
    }

    /// Feeds every part to a reader, checking its memory limit, and finishes it.
    fn read(
        parts: &[Vec<u8>],
        manifest: &SnapshotManifest,
        part_bytes: usize,
    ) -> Result<KvState, SnapshotError> {
        let mut reader = SnapshotReader::new(manifest);
        for part in parts {
            reader.push(part)?;
            assert!(reader.buffered() <= part_bytes + MAX_RECORD_BYTES);
        }
        reader.finish()
    }

    fn round_trip(state: &KvState, part_bytes: usize) {
        let (parts, manifest) = write(state, 9, part_bytes);
        assert_eq!(read(&parts, &manifest, part_bytes).as_ref(), Ok(state));
    }

    #[derive(serde::Deserialize)]
    struct Frame {
        id: u64,
        index: u32,
        payload: Vec<u8>,
        crc: u64,
    }
    fn crc(bytes: &[u8]) -> u64 {
        crc_fast::checksum(crc_fast::CrcAlgorithm::Crc64Nvme, bytes)
    }

    #[test]
    fn parts_are_frames_with_payload_checksums() {
        let (parts, manifest) = write(&many_keys(), 9, 4096);
        assert!(parts.len() > 1);
        let mut all = Vec::new();
        for (i, part) in parts.iter().enumerate() {
            let frame: Frame = postcard::from_bytes(part).unwrap();
            assert_eq!(frame.id, 9);
            assert_eq!(usize::try_from(frame.index).unwrap(), i);
            assert_eq!(frame.crc, crc(&frame.payload));
            all.extend_from_slice(&frame.payload);
        }
        assert_eq!(manifest.checksum().get(), crc(&all));
    }

    #[test]
    fn a_frame_length_is_known_once_the_whole_frame_is_held() {
        let (parts, _) = write(&many_keys(), 9, 4096);
        let joined: Vec<u8> = parts.iter().flatten().copied().collect();
        let mut at = 0;
        for part in &parts {
            let rest = &joined[at..];
            assert_eq!(frame_len(rest), Ok(Some(part.len())));
            assert_eq!(frame_len(&rest[..part.len() - 1]), Ok(None));
            assert_eq!(frame_len(&part[..1]), Ok(None));
            at += part.len();
        }
        assert_eq!(frame_len(&[]), Ok(None));
    }

    #[test]
    fn an_empty_state_round_trips() {
        round_trip(&empty(), 4096);
        round_trip(&empty(), SNAPSHOT_PART_BYTES);
    }

    #[test]
    fn one_key_round_trips() {
        round_trip(&one_key(), 4096);
        round_trip(&one_key(), SNAPSHOT_PART_BYTES);
    }

    #[test]
    fn many_large_values_round_trip_in_small_parts() {
        round_trip(&many_keys(), 4096);
    }

    #[test]
    fn many_large_values_round_trip_in_one_part() {
        let state = many_keys();
        round_trip(&state, SNAPSHOT_PART_BYTES);
        let (parts, _) = write(&state, 9, SNAPSHOT_PART_BYTES);
        assert_eq!(parts.len(), 1);
    }

    #[test]
    fn dedup_state_round_trips() {
        round_trip(&with_dedup(), 4096);
        round_trip(&with_dedup(), 128);
    }

    #[test]
    fn equal_states_give_identical_parts() {
        let a = write(&with_dedup(), 9, 512);
        let b = write(&with_dedup(), 9, 512);
        assert_eq!(a.0, b.0);
        assert_eq!(a.1, b.1);
    }

    #[test]
    fn the_writer_is_not_affected_by_entries_applied_after_it_took_its_copy() {
        let mut state = with_dedup();
        let (before, _) = write(&state, 9, 512);
        let mut writer = SnapshotWriter::new(state.clone(), SnapshotId::new(9), 512);
        apply(&mut state, 30, vec![txn(500, vec![put(77, 5)])]);
        let parts: Vec<Vec<u8>> = writer.by_ref().collect();
        assert_eq!(parts, before);
    }

    #[test]
    fn a_restored_state_answers_and_expires_dedup_like_the_original() {
        let mut original = with_dedup();
        let (parts, manifest) = write(&original, 9, 512);
        let mut restored = read(&parts, &manifest, 512).unwrap();
        assert_eq!(restored.dedup_len(), original.dedup_len());
        for pos in 30..60_u64 {
            let n = u32::try_from(pos).unwrap();
            // A repeat of the transaction applied at the previous position is inside the
            // window; a repeat of one from position 0 is long expired.
            let again = txn((pos - 1) * 2, vec![put(n, 5)]);
            let old = txn(0, vec![put(n + 5000, 5)]);
            let fresh = txn(pos * 2, vec![put(n, 7)]);
            let txns = vec![again, old, fresh];
            let a = apply(&mut original, pos, txns.clone());
            let b = apply(&mut restored, pos, txns);
            assert_eq!(a, b, "position {pos}");
            assert_eq!(original, restored, "position {pos}");
        }
        assert_eq!(original.dedup_len(), restored.dedup_len());
    }

    #[test]
    fn a_repeat_inside_the_window_answers_the_recorded_outcome_after_a_round_trip() {
        let original = with_dedup();
        let (parts, manifest) = write(&original, 9, 4096);
        let mut restored = read(&parts, &manifest, 4096).unwrap();
        let recorded = restored.outcome(&txn(58, vec![put(1, 1)]).id());
        assert!(recorded.is_some());
        let out = apply(&mut restored, 30, vec![txn(58, vec![put(1, 1)])]);
        assert_eq!(out.first(), recorded.as_ref());
    }

    #[test]
    fn a_part_of_another_snapshot_is_the_wrong_part() {
        let (parts, manifest) = write(&many_keys(), 10, 4096);
        let other = SnapshotManifest::new(
            SnapshotId::new(11),
            manifest.covers(),
            location(),
            manifest.bytes(),
            manifest.parts(),
            manifest.checksum(),
        );
        assert_eq!(read(&parts, &other, 4096), Err(SnapshotError::WrongPart));
    }

    #[test]
    fn parts_out_of_order_are_the_wrong_part() {
        let (mut parts, manifest) = write(&many_keys(), 9, 4096);
        parts.swap(0, 1);
        assert_eq!(read(&parts, &manifest, 4096), Err(SnapshotError::WrongPart));
        let (parts, manifest) = write(&many_keys(), 9, 4096);
        let skipped: Vec<Vec<u8>> = parts.into_iter().skip(1).collect();
        assert_eq!(
            read(&skipped, &manifest, 4096),
            Err(SnapshotError::WrongPart)
        );
    }

    #[test]
    fn a_flipped_payload_byte_fails_the_part_checksum() {
        let mut state = KvState::default();
        apply(&mut state, 0, vec![txn(1, vec![put(1, 1000)])]);
        let (mut parts, manifest) = write(&state, 9, 4096);
        let part = &mut parts[0];
        let middle = part.len() / 2;
        part[middle] ^= 0x01;
        assert_eq!(
            read(&parts, &manifest, 4096),
            Err(SnapshotError::PartChecksum)
        );
    }

    #[test]
    fn a_wrong_manifest_checksum_fails_the_whole_object_check() {
        let (parts, manifest) = write(&many_keys(), 9, 4096);
        let wrong = SnapshotManifest::new(
            manifest.id(),
            manifest.covers(),
            location(),
            manifest.bytes(),
            manifest.parts(),
            SnapshotChecksum::new(manifest.checksum().get() ^ 1),
        );
        assert_eq!(read(&parts, &wrong, 4096), Err(SnapshotError::Checksum));
    }

    #[test]
    fn finishing_before_the_last_part_is_a_count_error() {
        let (parts, manifest) = write(&many_keys(), 9, 4096);
        let short = &parts[..parts.len() - 1];
        assert_eq!(read(short, &manifest, 4096), Err(SnapshotError::Count));
    }

    #[test]
    fn a_part_beyond_the_manifest_is_a_count_error() {
        let (parts, manifest) = write(&many_keys(), 9, 4096);
        let fewer = SnapshotManifest::new(
            manifest.id(),
            manifest.covers(),
            location(),
            manifest.bytes(),
            manifest.parts() - 1,
            manifest.checksum(),
        );
        assert_eq!(read(&parts, &fewer, 4096), Err(SnapshotError::Count));
    }

    #[test]
    fn a_manifest_covering_another_position_is_malformed() {
        let (parts, manifest) = write(&many_keys(), 9, 4096);
        let other = SnapshotManifest::new(
            manifest.id(),
            LogPos::new(manifest.covers().get() + 1),
            location(),
            manifest.bytes(),
            manifest.parts(),
            manifest.checksum(),
        );
        assert_eq!(read(&parts, &other, 4096), Err(SnapshotError::Malformed));
    }

    #[test]
    fn writer_and_reader_hold_at_most_a_part_and_a_record() {
        // The checks run inside `write` and `read` after every part.
        let state = many_keys();
        for part_bytes in [1024, 4096, 64 * 1024] {
            round_trip(&state, part_bytes);
        }
    }

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    /// A snapshot written by the code before Appends existed (format 1), from a state of window
    /// 10 with two entries: a put, an aborted check, then a put and a delete.
    const FORMAT_ONE_PART: &str = "05004c01020a01020400000002010002020200020100000000000000000000000000000000000002000000000000000000000000000000010001010103000000000000000000000000000000000100f7fec0f8beb9df81ff01";

    fn format_one_manifest() -> SnapshotManifest {
        SnapshotManifest::new(
            SnapshotId::new(5),
            LogPos::new(2),
            location(),
            89,
            1,
            SnapshotChecksum::new(18_375_669_219_444_408_183),
        )
    }

    #[test]
    fn a_format_one_snapshot_loads_with_empty_counters() {
        let restored = read(&[unhex(FORMAT_ONE_PART)], &format_one_manifest(), 4096).unwrap();
        let mut expected = KvState::new(10);
        apply(
            &mut expected,
            0,
            vec![
                txn(1, vec![put(1, 3)]),
                txn(
                    2,
                    vec![Op::Check {
                        key: key(9),
                        cond: Condition::Exists,
                    }],
                ),
            ],
        );
        let delete = Op::Delete {
            key: key(1),
            cond: None,
        };
        apply(&mut expected, 1, vec![txn(3, vec![put(2, 2), delete])]);
        assert_eq!(restored, expected);
        let id = |n: u64| txn(n, vec![put(1, 1)]).id();
        let first = crate::Version::new(LogPos::new(0), 0);
        assert_eq!(
            restored.outcome(&id(1)),
            Some(TxnOutcome::Committed {
                version: first,
                counters: vec![]
            })
        );
        assert!(matches!(
            restored.outcome(&id(2)),
            Some(TxnOutcome::Aborted { .. })
        ));
    }

    #[test]
    fn a_state_with_counters_round_trips() {
        let mut kv = KvState::new(10);
        let append = Op::Append {
            key: crate::CounterKey::try_from(b"k".to_vec()).unwrap(),
            value: Value::try_from(vec![1]).unwrap(),
            n: std::num::NonZeroU64::new(7).unwrap(),
            also: vec![],
            put_if: vec![],
        };
        let out = apply(&mut kv, 0, vec![txn(1, vec![append])]);
        assert!(matches!(
            out.first(),
            Some(TxnOutcome::Committed { counters, .. }) if *counters == [7]
        ));
        for part_bytes in [64, 4096] {
            round_trip(&kv, part_bytes);
        }
        let (parts, manifest) = write(&kv, 9, 4096);
        let restored = read(&parts, &manifest, 4096).unwrap();
        assert_eq!(
            restored.outcome(&txn(1, vec![put(1, 1)]).id()),
            out.first().cloned()
        );
    }

    #[test]
    fn an_append_with_extras_round_trips_and_answers_a_retry() {
        let counter = |k: &[u8], n: u64| {
            (
                crate::CounterKey::try_from(k.to_vec()).unwrap(),
                std::num::NonZeroU64::new(n).unwrap(),
            )
        };
        let append = Op::Append {
            key: counter(b"i", 1).0,
            value: Value::try_from(vec![1]).unwrap(),
            n: std::num::NonZeroU64::MIN,
            also: vec![counter(b"x", 50), counter(b"y", 30)],
            put_if: vec![crate::PutIf {
                key: Key::try_from(b"s".to_vec()).unwrap(),
                cond: crate::Condition::NotExists,
                value: Value::try_from(vec![2]).unwrap(),
            }],
        };
        let mut kv = KvState::new(10);
        let out = apply(&mut kv, 0, vec![txn(1, vec![append.clone()])]);
        assert!(matches!(
            out.first(),
            Some(TxnOutcome::Committed { counters, .. }) if *counters == [1, 50, 30]
        ));
        let (parts, manifest) = write(&kv, 9, 64);
        let mut restored = read(&parts, &manifest, 64).unwrap();
        assert!(restored.iter().eq(kv.iter()));
        let retry = apply(&mut restored, 1, vec![txn(1, vec![append])]);
        assert_eq!(retry, out);
        assert!(restored.iter().eq(kv.iter()));
    }
}
