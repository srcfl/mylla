use std::{
    fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use ::iroh::endpoint::{RecvStream, SendStream};
use async_trait::async_trait;
use bytes::Bytes;
use iroh_blobs::{
    api::{ExportBaoError, blobs::BlobStatus},
    store::fs::FsStore,
};
use mylla_core::{chunk::ContentError, id::Hash};
use tokio::{task::spawn_blocking, time::sleep};

use super::{ContentStore, Disk, Result, StoreError, transfer};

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

    /// Writes everything down and releases the directory. After this, every other call fails.
    pub async fn close(&self) -> Result<()> {
        self.blobs.shutdown().await.map_err(backend)
    }

    /// Returns when a blob that was damaged can be read again.
    ///
    /// Storing it has replaced the file, but while anyone is reading the blob, iroh-blobs keeps the
    /// damaged file open and uses that one.
    async fn wait_for_repair(&self, id: Hash, len: u64) -> Result<()> {
        for _ in 0..100 {
            if let Ok(Some(_)) = self.get(id, len).await {
                return Ok(());
            }
            sleep(Duration::from_millis(10)).await;
        }
        Err(ContentError::BadBlob(id).into())
    }

    /// The size of a blob, or `None` if any of it is missing.
    async fn complete_size(&self, id: Hash) -> Result<Option<u64>> {
        let mut status = self.blobs.status(id.0).await.map_err(backend)?;
        if let BlobStatus::Partial { .. } = status {
            // If the machine went down while the store was open, iroh-blobs calls every blob that
            // has a file partial until it is loaded, which checks the file. `status` does not load
            // it, but `observe` does. If that fails, the blob stays partial, and is fetched again.
            let _ = self.blobs.observe(id.0).await;
            status = self.blobs.status(id.0).await.map_err(backend)?;
        }
        Ok(match status {
            BlobStatus::Complete { size } => Some(size),
            BlobStatus::Partial { .. } | BlobStatus::NotFound => None,
        })
    }
}

#[async_trait]
impl ContentStore for IrohStore {
    async fn put(&self, blob: Bytes) -> Result<Hash> {
        let (id, len) = (Hash::of(&blob), blob.len() as u64);
        // Not `has`: a damaged blob still counts as complete, and storing it again repairs it.
        let found = self.get(id, len).await;
        if let Ok(Some(_)) = found {
            return Ok(id);
        }
        // Without garbage collection, the blob stays when this temporary tag goes. A permanent tag
        // for each blob would only fill the database.
        let _ = self
            .blobs
            .add_bytes(blob)
            .temp_tag()
            .await
            .map_err(backend)?;
        if found.is_err() {
            self.wait_for_repair(id, len).await?;
        }
        Ok(id)
    }

    async fn get(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
        match self.complete_size(id).await? {
            None => Ok(None),
            Some(size) if size > max => Err(StoreError::TooLarge(max)),
            Some(_) => match self.blobs.get_bytes(id.0).await {
                Ok(blob) => Ok(Some(blob)),
                Err(ExportBaoError::ExportBaoInner { .. }) => Err(ContentError::BadBlob(id).into()),
                Err(error) => Err(backend(error)),
            },
        }
    }

    async fn has(&self, id: Hash) -> Result<bool> {
        Ok(self.complete_size(id).await?.is_some())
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

    async fn disk(&self) -> Result<Option<Disk>> {
        let dir = self.dir.clone();
        let disk = spawn_blocking(move || Disk::at(&dir)).await;
        Ok(Some(disk.map_err(io::Error::from)??))
    }

    async fn serve(&self, to: SendStream, from: RecvStream) -> Result<()> {
        let request = transfer::Request::read(from).await?;
        match self.has(request.id()).await? {
            true => request.answer(to, &self.blobs).await,
            // To end the stream here means that there is no such blob. iroh-blobs would call it an
            // internal error.
            false => Ok(()),
        }
    }
}

fn backend(error: impl std::fmt::Display) -> StoreError {
    // With its causes: on its own, it says little.
    StoreError::Backend(format!("{error:#}"))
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
