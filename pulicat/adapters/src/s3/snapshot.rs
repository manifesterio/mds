//! Snapshot objects in S3: one object per snapshot at `<prefix>/vt:<virtual table>/snap:<id>`,
//! written once by multipart upload and never replaced.
//!
//! | call | request | result |
//! |---|---|---|
//! | `begin` | `CreateMultipartUpload` | the upload id, as the upload's token |
//! | `put_part(n)` | `UploadPart`, part number `n + 1` | the part's entity tag is kept for `complete` |
//! | `complete` | `CompleteMultipartUpload` with `If-None-Match: *` | `Ok`; refused as `Unavailable` when the object exists |
//! | `read` | one GET with a `Range` | the bytes there, `None` when the object is gone |
//! | `delete` | `DeleteObject` | `Ok`, also when the object is gone |
//!
//! Every part but the last must be at least 5 MiB, which S3 enforces at `complete`. The entity
//! tags of the parts are kept in memory, so `complete` must be called on the store that began
//! the upload. An upload that never completes leaves its parts in the bucket.
//!
//! A location whose bucket is not the client's bucket is refused: writes answer `Unavailable`,
//! reads answer `Unavailable`, and nothing is sent.
//!
//! # Permissions
//!
//! `s3:PutObject` (which covers multipart uploads), `s3:GetObject` and `s3:DeleteObject` on
//! `<prefix>/vt:<virtual table>/snap:*`, and `s3:AbortMultipartUpload` for cleaning up uploads.
//! Add a bucket lifecycle rule `AbortIncompleteMultipartUpload` so that uploads that never
//! complete are removed.
use super::S3Client;
use super::errors::{Call, classify};
use super::keys::ObjectKeys;
use crate::errors::{Failure, read_error, write_error};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutPayload};
use pulicat_core::{
    ReadError, SnapshotId, SnapshotLocation, SnapshotStore, SnapshotUpload, UploadToken,
    VirtualTableId, WriteError,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

/// The entity tags of the parts uploaded so far, by part index, for each upload in progress.
type Parts = Arc<Mutex<HashMap<String, BTreeMap<u32, PartId>>>>;

/// Snapshot objects in the bucket of one client, for one virtual table.
#[derive(Clone, Debug)]
pub struct S3SnapshotStore {
    client: S3Client,
    virtual_table: VirtualTableId,
    parts: Parts,
}

impl S3SnapshotStore {
    pub fn new(client: S3Client, virtual_table: VirtualTableId) -> Self {
        Self {
            client,
            virtual_table,
            parts: Parts::default(),
        }
    }

    /// The object of snapshot `id` at `at`, or `None` (after a warning) when `at` is not usable
    /// with this client.
    fn path(&self, id: SnapshotId, at: &SnapshotLocation) -> Option<Path> {
        if at.bucket != *self.client.bucket() {
            tracing::warn!(
                bucket = at.bucket.as_str(),
                "snapshot location is in another bucket than the client's"
            );
            return None;
        }
        ObjectKeys::new(&at.prefix, &self.virtual_table)
            .map(|keys| keys.snapshot(id.get()))
            .map_err(|e| tracing::warn!(error = %e, "snapshot prefix is unusable"))
            .ok()
    }
}

impl SnapshotStore for S3SnapshotStore {
    async fn begin(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
    ) -> Result<SnapshotUpload, WriteError> {
        let path = self.path(id, at).ok_or(WriteError::Unavailable)?;
        let upload = self
            .client
            .store()
            .create_multipart(&path)
            .await
            .map_err(|e| write_error(classify(Call::Create, &e)))?;
        let token = UploadToken::try_from(upload.clone().into_bytes()).map_err(|_| {
            tracing::warn!("s3 upload id does not fit a token");
            WriteError::Unavailable
        })?;
        self.parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(upload, BTreeMap::new());
        Ok(SnapshotUpload::new(id, at.clone(), token))
    }

    async fn put_part(
        &self,
        up: &SnapshotUpload,
        n: u32,
        bytes: Vec<u8>,
    ) -> Result<(), WriteError> {
        let path = self
            .path(up.id(), up.location())
            .ok_or(WriteError::Unavailable)?;
        let upload = upload_id(up)?;
        let index = usize::try_from(n).map_err(|_| WriteError::Unavailable)?;
        let part = self
            .client
            .store()
            .put_part(&path, &upload, index, PutPayload::from(bytes))
            .await
            .map_err(|e| write_error(classify(Call::Create, &e)))?;
        self.parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(upload)
            .or_default()
            .insert(n, part);
        Ok(())
    }

    async fn complete(&self, up: SnapshotUpload) -> Result<(), WriteError> {
        let path = self
            .path(up.id(), up.location())
            .ok_or(WriteError::Unavailable)?;
        let upload = upload_id(&up)?;
        let parts: Vec<PartId> = self
            .parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&upload)
            .map(|held| held.values().cloned().collect())
            .unwrap_or_default();
        if parts.is_empty() {
            tracing::warn!("completing an upload this store holds no parts of");
            return Err(WriteError::Unavailable);
        }
        match self
            .client
            .store()
            .complete_multipart(&path, &upload, parts)
            .await
        {
            Ok(_) => {
                self.forget(&upload);
                Ok(())
            }
            Err(e) => {
                let failure = classify(Call::Create, &e);
                if !matches!(failure, Failure::MaybeSent | Failure::Throttled) {
                    self.forget(&upload);
                }
                Err(write_error(failure))
            }
        }
    }

    async fn read(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
        offset: u64,
        len: u32,
    ) -> Result<Option<Vec<u8>>, ReadError> {
        let path = self.path(id, at).ok_or(ReadError::Unavailable)?;
        let end = offset.saturating_add(u64::from(len));
        let options = GetOptions {
            range: Some(GetRange::Bounded(offset..end)),
            ..GetOptions::default()
        };
        let fetched = async {
            let result = self.client.store().get_opts(&path, options).await?;
            result.bytes().await
        }
        .await;
        match fetched {
            Ok(bytes) => Ok(Some(bytes.to_vec())),
            Err(e) => match classify(Call::Get, &e) {
                Failure::ConditionFailed => Ok(None),
                failure => Err(read_error(failure)),
            },
        }
    }

    #[allow(clippy::disallowed_methods)]
    async fn delete(&self, id: SnapshotId, at: &SnapshotLocation) -> Result<(), WriteError> {
        let path = self.path(id, at).ok_or(WriteError::Unavailable)?;
        match self.client.store().delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(write_error(classify(Call::Delete, &e))),
        }
    }
}

impl S3SnapshotStore {
    fn forget(&self, upload: &str) {
        self.parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(upload);
    }
}

fn upload_id(up: &SnapshotUpload) -> Result<String, WriteError> {
    String::from_utf8(up.token().as_bytes().to_vec()).map_err(|_| WriteError::Unavailable)
}
