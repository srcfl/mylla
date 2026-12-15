//! The content store: the chunks and chunk lists of one folder, each under its hash.
//!
//! Every folder has its own store, so a hash seen in one folder opens nothing in another
//! (decision D10). No `iroh_blobs` type leaves this module, so the store can be replaced (D19).

mod iroh;
mod mem;
mod transfer;

use std::{
    collections::BTreeSet,
    io::{self, Read},
};

use ::iroh::endpoint::{RecvStream, SendStream};
use async_trait::async_trait;
use bytes::Bytes;
use mylla_core::{
    chunk::{ChunkList, Content, ContentError, MAX_CHUNK, Verifier, split},
    id::Hash,
};
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    task::spawn_blocking,
};

pub(crate) use self::transfer::request_and_listen;
pub use self::{iroh::IrohStore, mem::MemStore, transfer::request};

/// What to import: an open file or bytes from the API.
pub type Source = Box<dyn Read + Send>;

pub type Result<T> = std::result::Result<T, StoreError>;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("blob {0} is not in the store")]
    Missing(Hash),
    #[error("larger than the limit of {0} bytes")]
    TooLarge(u64),
    #[error(transparent)]
    Content(#[from] ContentError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("the content store failed: {0}")]
    Backend(String),
    #[error("a transfer failed: {0}")]
    Transfer(String),
}

/// A backend stores blobs. Chunking and checking are the same for all of them.
#[async_trait]
pub trait ContentStore: Send + Sync + 'static {
    /// Stores a blob and returns its id. A blob that is already there is not stored again, unless
    /// it is damaged.
    async fn put(&self, blob: Bytes) -> Result<Hash>;

    /// Returns a blob, or `None` if any of it is missing. Refuses one longer than `max`.
    async fn get(&self, id: Hash, max: u64) -> Result<Option<Bytes>>;

    /// Whether all of a blob is there. Does not notice damage, which only [`get`](Self::get) does.
    async fn has(&self, id: Hash) -> Result<bool>;

    /// Returns when every blob stored so far survives a crash of this process.
    async fn flush(&self) -> Result<()>;

    /// The number of bytes that the store takes up.
    async fn size(&self) -> Result<u64>;

    /// Answers one [`request`]. Whether the peer may have the blob is for the caller to check.
    async fn serve(&self, to: SendStream, from: RecvStream) -> Result<()>;

    /// Reads `source` to its end and stores it. The result survives a crash of this process, so an
    /// op may refer to it.
    ///
    /// What was stored before an error stays in the store. Check the size of a file against
    /// [`MAX_FILE`](mylla_core::chunk::MAX_FILE) before importing it.
    async fn import(&self, source: Source, exec: bool) -> Result<Content> {
        let (tx, mut chunks) = mpsc::channel(4);
        let splitter = spawn_blocking(move || {
            // Sending fails only when storing a chunk has failed, which is the error we return.
            let closed = |_| io::Error::from(io::ErrorKind::BrokenPipe).into();
            split::<StoreError>(source, exec, |chunk| {
                tx.blocking_send(chunk).map_err(closed)
            })
        });
        while let Some(chunk) = chunks.recv().await {
            self.put(chunk).await?;
        }
        let (content, list) = splitter.await.map_err(io::Error::from)??;
        self.put(list.encode()).await?;
        self.flush().await?;
        Ok(content)
    }

    /// The blobs to fetch before `content` can be read. While the chunk list is missing or damaged,
    /// that is the only one we know of.
    ///
    /// A chunk that was damaged on disk is not among them, since finding it means reading the whole
    /// file. That is what [`damaged`](Self::damaged) does.
    async fn missing(&self, content: &Content) -> Result<Vec<Hash>> {
        let list = match chunk_list(self, content).await {
            Err(StoreError::Missing(id) | StoreError::Content(ContentError::BadBlob(id))) => {
                return Ok(vec![id]);
            }
            list => list?,
        };
        let (mut seen, mut missing) = (BTreeSet::new(), Vec::new());
        for &id in list.ids() {
            if seen.insert(id) && !self.has(id).await? {
                missing.push(id);
            }
        }
        Ok(missing)
    }

    /// The same as [`missing`](Self::missing), and also the chunks that cannot be read as they were
    /// stored. To [`put`](Self::put) such a chunk repairs it.
    async fn damaged(&self, content: &Content) -> Result<Vec<Hash>> {
        let mut damaged = self.missing(content).await?;
        if damaged != [content.chunks] {
            let (list, mut seen) = (chunk_list(self, content).await?, BTreeSet::new());
            for &id in list.ids().iter().filter(|id| seen.insert(**id)) {
                match self.get(id, MAX_CHUNK as u64).await {
                    Err(StoreError::Content(ContentError::BadBlob(_))) => damaged.push(id),
                    chunk => drop(chunk?),
                }
            }
        }
        Ok(damaged)
    }

    /// Writes the file to `to` and checks all of it. After an error, throw away what was written.
    async fn export(
        &self,
        content: &Content,
        to: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<()> {
        let mut verifier = Verifier::new(content);
        for &id in chunk_list(self, content).await?.ids() {
            let chunk = self
                .get(id, MAX_CHUNK as u64)
                .await?
                .ok_or(StoreError::Missing(id))?;
            verifier.chunk(id, &chunk)?;
            to.write_all(&chunk).await?;
        }
        verifier.finish()?;
        Ok(to.flush().await?)
    }

    /// Returns the whole file, if it is not larger than `max`.
    async fn read(&self, content: &Content, max: u64) -> Result<Bytes> {
        if content.size > max {
            return Err(StoreError::TooLarge(max));
        }
        let mut file = Vec::new();
        self.export(content, &mut file).await?;
        Ok(file.into())
    }

    /// Returns the first `max` bytes of the file, or all of it if it is not larger. Only what is
    /// returned is read and checked.
    async fn read_start(&self, content: &Content, max: u64) -> Result<Bytes> {
        if content.size <= max {
            return self.read(content, max).await;
        }
        let (mut verifier, mut start) = (Verifier::new(content), Vec::new());
        for &id in chunk_list(self, content).await?.ids() {
            if start.len() as u64 >= max {
                break;
            }
            let chunk = self
                .get(id, MAX_CHUNK as u64)
                .await?
                .ok_or(StoreError::Missing(id))?;
            verifier.chunk(id, &chunk)?;
            start.extend_from_slice(&chunk);
        }
        if (start.len() as u64) < max {
            return Err(ContentError::BadFile.into());
        }
        start.truncate(usize::try_from(max).unwrap_or(usize::MAX));
        Ok(start.into())
    }
}

async fn chunk_list<S: ContentStore + ?Sized>(store: &S, content: &Content) -> Result<ChunkList> {
    let max = ChunkList::max_len(content)? as u64;
    let list = match max {
        0 => Bytes::new(),
        _ => store
            .get(content.chunks, max)
            .await?
            .ok_or(StoreError::Missing(content.chunks))?,
    };
    Ok(ChunkList::decode(content, &list)?)
}
