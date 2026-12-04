//! Snapshot objects as local files, for tests and for a server that keeps them on disk.
//!
//! The object of snapshot `id` is the file `<dir>/<prefix>/vt:<virtual table>/snap:<id>`. Parts
//! are appended to a temporary file next to it. Completing links the temporary file to the final
//! path, which fails when the path exists, and removes the temporary file. The bucket of a
//! location is ignored.
use pulicat_core::{
    ReadError, SnapshotId, SnapshotLocation, SnapshotStore, SnapshotUpload, UploadToken,
    VirtualTableId, WriteError,
};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

/// Snapshot objects as files under one directory, for one virtual table.
#[derive(Clone, Debug)]
pub struct LocalSnapshotStore {
    dir: PathBuf,
    virtual_table: VirtualTableId,
}

/// Tells the temporary files of uploads apart within a process.
static UPLOADS: AtomicU64 = AtomicU64::new(0);

impl LocalSnapshotStore {
    pub fn new(dir: PathBuf, virtual_table: VirtualTableId) -> Self {
        Self { dir, virtual_table }
    }

    /// The directory of the snapshots under `at`, or `None` when its prefix has a `.` or `..`
    /// segment.
    fn folder(&self, at: &SnapshotLocation) -> Option<PathBuf> {
        let mut folder = self.dir.clone();
        for segment in at.prefix.as_str().split('/').filter(|s| !s.is_empty()) {
            if segment == "." || segment == ".." {
                return None;
            }
            folder.push(segment);
        }
        folder.push(format!("vt:{}", self.virtual_table.as_str()));
        Some(folder)
    }

    fn object(&self, id: SnapshotId, at: &SnapshotLocation) -> Option<PathBuf> {
        self.folder(at)
            .map(|folder| folder.join(format!("snap:{}", id.get())))
    }

    /// The temporary file an upload writes to.
    fn temporary(&self, up: &SnapshotUpload) -> Result<PathBuf, WriteError> {
        let folder = self.folder(up.location()).ok_or(WriteError::Unavailable)?;
        let name = String::from_utf8(up.token().as_bytes().to_vec())
            .map_err(|_| WriteError::Unavailable)?;
        Ok(folder.join(name))
    }
}

fn unavailable(error: &std::io::Error) -> WriteError {
    tracing::warn!(%error, "local snapshot file failed");
    WriteError::Unavailable
}

impl SnapshotStore for LocalSnapshotStore {
    async fn begin(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
    ) -> Result<SnapshotUpload, WriteError> {
        let folder = self.folder(at).ok_or(WriteError::Unavailable)?;
        std::fs::create_dir_all(&folder).map_err(|e| unavailable(&e))?;
        let name = format!(
            "upload.{}.{}.{}",
            id.get(),
            std::process::id(),
            UPLOADS.fetch_add(1, Ordering::Relaxed)
        );
        std::fs::File::create(folder.join(&name)).map_err(|e| unavailable(&e))?;
        let token =
            UploadToken::try_from(name.into_bytes()).map_err(|_| WriteError::Unavailable)?;
        Ok(SnapshotUpload::new(id, at.clone(), token))
    }

    async fn put_part(
        &self,
        up: &SnapshotUpload,
        _n: u32,
        bytes: Vec<u8>,
    ) -> Result<(), WriteError> {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(self.temporary(up)?)
            .map_err(|e| unavailable(&e))?;
        file.write_all(&bytes).map_err(|e| unavailable(&e))
    }

    async fn complete(&self, up: SnapshotUpload) -> Result<(), WriteError> {
        let temporary = self.temporary(&up)?;
        let object = self
            .object(up.id(), up.location())
            .ok_or(WriteError::Unavailable)?;
        let linked = std::fs::hard_link(&temporary, &object);
        let _ = std::fs::remove_file(&temporary);
        linked.map_err(|e| unavailable(&e))
    }

    async fn read(
        &self,
        id: SnapshotId,
        at: &SnapshotLocation,
        offset: u64,
        len: u32,
    ) -> Result<Option<Vec<u8>>, ReadError> {
        let path = self.object(id, at).ok_or(ReadError::Unavailable)?;
        let mut file = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(ReadError::Unavailable),
        };
        let mut bytes = Vec::new();
        file.seek(SeekFrom::Start(offset))
            .and_then(|_| file.take(u64::from(len)).read_to_end(&mut bytes))
            .map_err(|_| ReadError::Unavailable)?;
        Ok(Some(bytes))
    }

    async fn delete(&self, id: SnapshotId, at: &SnapshotLocation) -> Result<(), WriteError> {
        let path = self.object(id, at).ok_or(WriteError::Unavailable)?;
        match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(unavailable(&e)),
        }
    }
}
