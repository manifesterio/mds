//! An in-memory store of snapshot objects with the semantics of the snapshot store contract:
//! multipart uploads, an object that appears only on completion and is never overwritten, and
//! injectable faults.
use crate::{Rng, sub_seed};
use pulicat_core::{
    ReadError, SnapshotId, SnapshotLocation, SnapshotUpload, UploadToken, WriteError,
};
use std::collections::BTreeMap;

/// Fault rates in parts per million, each drawn independently per request.
#[derive(Clone, Copy, Debug, Default)]
pub struct SnapshotFaults {
    /// A write fails before applying.
    pub write_unavailable_ppm: u32,
    /// A write is applied, then reports `Indeterminate`.
    pub write_indeterminate_ppm: u32,
    /// A read fails.
    pub read_unavailable_ppm: u32,
}

/// One call to the snapshot store, as a world carries it over the bus.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapRequest {
    Begin {
        id: SnapshotId,
        at: SnapshotLocation,
    },
    PutPart {
        up: SnapshotUpload,
        n: u32,
        bytes: Vec<u8>,
    },
    Complete {
        up: SnapshotUpload,
    },
    Read {
        id: SnapshotId,
        at: SnapshotLocation,
        offset: u64,
        len: u32,
    },
    Delete {
        id: SnapshotId,
        at: SnapshotLocation,
    },
}

/// The answer to one [`SnapRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapResponse {
    Begin(Result<SnapshotUpload, WriteError>),
    PutPart(Result<(), WriteError>),
    Complete(Result<(), WriteError>),
    Read(Result<Option<Vec<u8>>, ReadError>),
    Delete(Result<(), WriteError>),
}

type ObjectKey = (SnapshotLocation, SnapshotId);

/// How many times each snapshot-store fault fired.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SnapshotFaultCounts {
    pub unavailable: u64,
    pub indeterminate: u64,
    /// `Complete` calls refused because the object already existed.
    pub refused_overwrites: u64,
}

/// The store: a plain component. A world routes `SnapRequest`s to `handle`.
#[derive(Debug)]
pub struct MemSnapshotStore {
    /// Parts of uploads in progress, by part number.
    uploads: BTreeMap<ObjectKey, BTreeMap<u32, Vec<u8>>>,
    /// Completed objects, as the parts they were uploaded in.
    objects: BTreeMap<ObjectKey, Vec<Vec<u8>>>,
    /// How many requests changed the stored data.
    changes: u64,
    rng: Rng,
    faults: SnapshotFaults,
    counts: SnapshotFaultCounts,
}

fn bump(n: &mut u64) {
    *n = n.saturating_add(1);
}

impl MemSnapshotStore {
    pub fn new(seed: u64, faults: SnapshotFaults) -> Self {
        Self {
            uploads: BTreeMap::new(),
            objects: BTreeMap::new(),
            changes: 0,
            rng: Rng::new(sub_seed(seed ^ 0x5a97)),
            faults,
            counts: SnapshotFaultCounts::default(),
        }
    }

    pub fn set_faults(&mut self, faults: SnapshotFaults) {
        self.faults = faults;
    }

    pub fn counts(&self) -> SnapshotFaultCounts {
        self.counts
    }

    /// How many requests have changed the stored data so far.
    pub const fn changes(&self) -> u64 {
        self.changes
    }

    /// The parts of a completed object, in order.
    pub fn object(&self, id: SnapshotId, at: &SnapshotLocation) -> Option<&[Vec<u8>]> {
        self.objects.get(&(at.clone(), id)).map(Vec::as_slice)
    }

    /// True if the object is complete or an upload of it has begun.
    pub fn holds(&self, id: SnapshotId, at: &SnapshotLocation) -> bool {
        let key = (at.clone(), id);
        self.objects.contains_key(&key) || self.uploads.contains_key(&key)
    }

    /// The ids of every completed object.
    pub fn object_ids(&self) -> impl Iterator<Item = SnapshotId> + '_ {
        self.objects.keys().map(|(_, id)| *id)
    }

    pub fn handle(&mut self, req: SnapRequest) -> SnapResponse {
        match req {
            SnapRequest::Begin { id, at } => {
                let token = UploadToken::try_from(id.get().to_be_bytes().to_vec());
                SnapResponse::Begin(self.write(|s| {
                    let token = token.map_err(|_| WriteError::Unavailable)?;
                    s.uploads.entry((at.clone(), id)).or_default();
                    Ok(SnapshotUpload::new(id, at, token))
                }))
            }
            SnapRequest::PutPart { up, n, bytes } => SnapResponse::PutPart(self.write(|s| {
                s.uploads
                    .entry((up.location().clone(), up.id()))
                    .or_default()
                    .insert(n, bytes);
                Ok(())
            })),
            SnapRequest::Complete { up } => SnapResponse::Complete(self.write(|s| {
                let key = (up.location().clone(), up.id());
                if s.objects.contains_key(&key) {
                    bump(&mut s.counts.refused_overwrites);
                    return Err(WriteError::Unavailable);
                }
                let parts: Vec<Vec<u8>> = s
                    .uploads
                    .remove(&key)
                    .map(|p| p.into_values().collect())
                    .unwrap_or_default();
                s.objects.insert(key, parts);
                Ok(())
            })),
            SnapRequest::Read {
                id,
                at,
                offset,
                len,
            } => SnapResponse::Read(self.read().map(|()| self.range(id, &at, offset, len))),
            SnapRequest::Delete { id, at } => SnapResponse::Delete(self.write(|s| {
                let key = (at, id);
                let gone = s.objects.remove(&key).is_some() | s.uploads.remove(&key).is_some();
                if gone {
                    bump(&mut s.changes);
                }
                Ok(())
            })),
        }
    }

    /// `len` bytes of the completed object from `offset`, or fewer at its end.
    fn range(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
        offset: u64,
        len: u32,
    ) -> Option<Vec<u8>> {
        let parts = self.objects.get(&(at.clone(), id))?;
        let all: Vec<u8> = parts.iter().flatten().copied().collect();
        let start = usize::try_from(offset).unwrap_or(usize::MAX).min(all.len());
        let end = start
            .saturating_add(usize::try_from(len).unwrap_or(usize::MAX))
            .min(all.len());
        Some(all.get(start..end).unwrap_or_default().to_vec())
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
        let before = self.objects.len();
        let out = apply(self)?;
        if self.objects.len() != before {
            bump(&mut self.changes);
        }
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
        Ok(())
    }
}
