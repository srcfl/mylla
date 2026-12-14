use std::{
    fs, io,
    path::{Path, PathBuf},
};

use async_trait::async_trait;
use bytes::Bytes;
use iroh_blobs::{
    api::{ExportBaoError, blobs::BlobStatus},
    store::fs::FsStore,
};
use mylla_core::{chunk::ContentError, id::Hash};
use tokio::task::spawn_blocking;

use super::{ContentStore, Result, StoreError};

/// A content store on disk.
///
/// Nothing is ever deleted: garbage collection stays off until we can tell it what is live (D19).
pub struct IrohStore {
    blobs: FsStore,
    dir: PathBuf,
}

impl IrohStore {
    /// Opens the store in `dir`, and creates it if needed.
    pub async fn open(dir: &Path) -> Result<Self> {
        let blobs = FsStore::load(dir).await.map_err(backend)?;
        Ok(Self {
            blobs,
            dir: dir.to_owned(),
        })
    }

    /// Writes everything down and releases the directory.
    pub async fn close(self) -> Result<()> {
        self.blobs.shutdown().await.map_err(backend)
    }
}

#[async_trait]
impl ContentStore for IrohStore {
    async fn put(&self, blob: Bytes) -> Result<Hash> {
        let id = Hash::of(&blob);
        // Not `has`: a damaged blob still counts as complete, and storing it again repairs it.
        if !matches!(self.get(id, blob.len() as u64).await, Ok(Some(_))) {
            // Without garbage collection, the blob stays when this temporary tag goes. A permanent
            // tag for each blob would only fill the database.
            let _ = self
                .blobs
                .add_bytes(blob)
                .temp_tag()
                .await
                .map_err(backend)?;
        }
        Ok(id)
    }

    async fn get(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
        match self.blobs.status(id.0).await.map_err(backend)? {
            BlobStatus::Complete { size } if size > max => Err(StoreError::TooLarge(max)),
            BlobStatus::Complete { .. } => match self.blobs.get_bytes(id.0).await {
                Ok(blob) => Ok(Some(blob)),
                Err(ExportBaoError::ExportBaoInner { .. }) => Err(ContentError::BadBlob(id).into()),
                Err(error) => Err(backend(error)),
            },
            BlobStatus::Partial { .. } | BlobStatus::NotFound => Ok(None),
        }
    }

    async fn has(&self, id: Hash) -> Result<bool> {
        self.blobs.has(id.0).await.map_err(backend)
    }

    async fn flush(&self) -> Result<()> {
        self.blobs.sync_db().await.map_err(backend)
    }

    async fn size(&self) -> Result<u64> {
        let dir = self.dir.clone();
        Ok(spawn_blocking(move || disk_usage(&dir))
            .await
            .map_err(io::Error::from)??)
    }
}

fn backend(error: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(error.to_string())
}

fn disk_usage(dir: &Path) -> io::Result<u64> {
    let mut total = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        total += match entry.metadata() {
            Ok(meta) if meta.is_dir() => disk_usage(&entry.path())?,
            Ok(meta) => meta.len(),
            // A temporary file that was moved or removed meanwhile.
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error),
        };
    }
    Ok(total)
}
