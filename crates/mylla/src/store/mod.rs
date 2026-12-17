//! The content store: the chunks and the nodes of the chunk trees of one folder, each under its hash.
//!
//! Every folder has its own store, so a hash seen in one folder opens nothing in another
//! (decision D10). No `iroh_blobs` type leaves this module, so the store can be replaced (D19).

mod disk;
mod gc;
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
    chunk::{Content, ContentError, Part, Verifier, Walk, split},
    id::Hash,
};
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    task::spawn_blocking,
};

pub(crate) use self::transfer::request_and_listen;
pub use self::{
    disk::{Disk, NoRoom},
    gc::{Gc, PIN, Plan, Planner, REPAIR},
    iroh::IrohStore,
    mem::MemStore,
    transfer::request,
};

/// What to import: an open file or bytes from the API.
pub type Source = Box<dyn Read + Send>;

/// How often an import looks whether the disk of the store has room for more. The 1% that stays
/// free takes what it reads in between, on a disk of 1.6 GB or more.
const ROOM_EVERY: u64 = 16 * 1024 * 1024;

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
    #[error(transparent)]
    NoRoom(#[from] NoRoom),
    #[error("the content store failed: {0}")]
    Backend(String),
    #[error("a transfer failed: {0}")]
    Transfer(String),
    #[error("the store cannot collect garbage: {0}")]
    Collect(&'static str),
}

impl StoreError {
    /// What is wrong with the record of the file, if that is what failed: its tree or its chunks
    /// cannot be the file's. Then no copy of its blobs helps, and nor does trying again.
    pub fn bad_record(&self) -> Option<ContentError> {
        match self {
            Self::Content(error @ (ContentError::BadTree | ContentError::BadFile)) => Some(*error),
            _ => None,
        }
    }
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

    /// Writes everything down and lets the store's files go, so that it can be opened again at
    /// once. After this, every other call fails.
    async fn close(&self) -> Result<()> {
        Ok(())
    }

    /// The room on the disk that the store is on. `None` for one in memory.
    async fn disk(&self) -> Result<Option<Disk>> {
        Ok(None)
    }

    /// Answers one [`request`]. Whether the peer may have the blob is for the caller to check. A
    /// blob of a purged file is not sent.
    async fn serve(&self, to: SendStream, from: RecvStream) -> Result<()>;

    /// What garbage collection needs. `None` for a store that collects none.
    fn gc(&self) -> Option<&Gc> {
        None
    }

    /// Deletes every blob that the plan does not keep, and that no import of the last
    /// [`PIN`] has stored. Waits for imports that run, and holds back every `put` until it is done.
    /// A crash halfway deletes less, never more.
    async fn retain(&self, planner: Planner) -> Result<()> {
        drop(planner);
        Err(StoreError::Collect("not for this store"))
    }

    /// Reads `source` to its end and stores it. The result survives a crash of this process, so an
    /// op may refer to it. It is kept for [`PIN`], for that op.
    ///
    /// Stops when the disk of the store has no room for more (Q11). What was stored before an
    /// error stays in the store until the next garbage collection.
    async fn import(&self, source: Source, exec: bool) -> Result<Content> {
        let gc = self.gc();
        let _importing = gc.map(Gc::importing);
        // Whether it stored a blob that the store refuses. No collection starts while it runs, so
        // what the store refuses does not change meanwhile.
        let mut is_refused = false;
        let imported = async {
            let (tx, mut blobs) = mpsc::channel(4);
            let splitter = spawn_blocking(move || {
                // Sending fails only when storing a blob has failed, which is the error we return.
                let closed = |_| io::Error::from(io::ErrorKind::BrokenPipe).into();
                split::<StoreError>(source, exec, |blob| tx.blocking_send(blob).map_err(closed))
            });
            let (mut read, mut checked) = (0, 0);
            while let Some(blob) = blobs.recv().await {
                read += blob.len() as u64;
                if read >= checked
                    && let Some(disk) = self.disk().await?
                {
                    disk.fits(blob.len() as u64)?;
                    checked = read + ROOM_EVERY;
                }
                let id = self.put(blob).await?;
                is_refused |= gc.is_some_and(|gc| gc.refuses(id));
            }
            let content = splitter.await.map_err(io::Error::from)??;
            self.flush().await?;
            Ok(content)
        };
        let imported = imported.await;
        if let Some(gc) = gc {
            match &imported {
                Ok(content) => {
                    gc.pin(*content);
                    if is_refused {
                        gc.imported_refused(content);
                    }
                }
                Err(_) => gc.waste(),
            }
        }
        imported
    }

    /// Stores a blob that a peer sent, as [`put`](Self::put) does. One that the store refuses
    /// starts a collection soon, which works out again what to refuse.
    async fn receive(&self, blob: Bytes) -> Result<Hash> {
        let id = self.put(blob).await?;
        if let Some(gc) = self.gc() {
            gc.fetched(id);
        }
        Ok(id)
    }

    /// At most `limit` of the blobs to fetch before `content` can be read, in the order of the
    /// file. While a node is missing or damaged, what is below it is not known, so it is not among
    /// them.
    ///
    /// A chunk that was damaged on disk is not among them either, since finding it means reading the
    /// whole file. [`next_missing`] with `repair` does that.
    async fn missing(&self, content: &Content, limit: usize) -> Result<Vec<Hash>> {
        let mut walk = Walk::new(content)?;
        let missing = next_missing(self, &mut walk, limit, false, None).await?;
        Ok(missing.into_iter().map(Part::id).collect())
    }

    /// Writes the file to `to` and checks all of it. After an error, throw away what was written.
    async fn export(
        &self,
        content: &Content,
        to: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<()> {
        let mut chunks = Chunks::new(self, content)?;
        while let Some(chunk) = chunks.next().await? {
            to.write_all(&chunk).await?;
        }
        chunks.finish()?;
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
        let (mut chunks, mut start) = (Chunks::new(self, content)?, Vec::new());
        while (start.len() as u64) < max {
            let chunk = chunks.next().await?.ok_or(ContentError::BadFile)?;
            start.extend_from_slice(&chunk);
        }
        start.truncate(usize::try_from(max).unwrap_or(usize::MAX));
        Ok(start.into())
    }
}

/// The chunks of a file, in order, each checked before it is returned. Holds a node per level of
/// its tree.
struct Chunks<'a, S: ?Sized> {
    store: &'a S,
    walk: Walk,
    verifier: Verifier,
}

impl<'a, S: ContentStore + ?Sized> Chunks<'a, S> {
    fn new(store: &'a S, content: &Content) -> Result<Self> {
        Ok(Self {
            store,
            walk: Walk::new(content)?,
            verifier: Verifier::new(content),
        })
    }

    async fn next(&mut self) -> Result<Option<Bytes>> {
        while let Some(part) = self.walk.next_part() {
            let blob = get(self.store, part).await?;
            let blob = blob.ok_or(StoreError::Missing(part.id()))?;
            match part {
                Part::Node(_) => self.walk.enter(blob)?,
                Part::Chunk(id) => {
                    self.verifier.chunk(id, &blob)?;
                    return Ok(Some(blob));
                }
            }
        }
        Ok(None)
    }

    /// Until this returns `Ok`, what came is not the file.
    fn finish(self) -> Result<()> {
        Ok(self.verifier.finish()?)
    }
}

/// Goes on with `walk`, and returns the next blobs of the file that are not here, in the order of
/// the file, each once. The walk skips a node that is not here, and goes through what is below it
/// after [`Walk::resume`].
///
/// It stops after `limit` places in the tree where a blob is not here, the same one counted each
/// time. The walk keeps every node that it skips until it resumes, and a tree can name one node any
/// number of times (decision D13).
///
/// With `repair`, every chunk is read, so one that was damaged on disk counts as not here. A damaged
/// node always does.
///
/// A fetch, of a file that this device keeps, passes the store's `gc`, and it hears of each blob
/// that is here: one that the store refuses asks for a collection.
pub async fn next_missing<S: ContentStore + ?Sized>(
    store: &S,
    walk: &mut Walk,
    limit: usize,
    repair: bool,
    gc: Option<&Gc>,
) -> Result<Vec<Part>> {
    let (mut missing, mut seen, mut places) = (Vec::new(), BTreeSet::new(), 0);
    while places < limit
        && let Some(part) = walk.next_part()
    {
        match look_at(store, walk, part, repair).await? {
            true => {
                if let Some(gc) = gc {
                    gc.fetched(part.id());
                }
            }
            false => {
                places += 1;
                if seen.insert(part.id()) {
                    missing.push(part);
                }
            }
        }
    }
    Ok(missing)
}

/// Whether all blobs of a file are here, as far as `most` lookups can tell. `false` if one is not
/// here, or if it takes more. With `repair`, a chunk that was damaged on disk is not here.
///
/// A tree can name one node any number of times, so a file whose blobs are all here can still take
/// any number of lookups (decision D13).
pub async fn is_all_here<S: ContentStore + ?Sized>(
    store: &S,
    content: &Content,
    repair: bool,
    most: u64,
) -> Result<bool> {
    let mut walk = Walk::new(content)?;
    for _ in 0..most {
        let Some(part) = walk.next_part() else {
            return Ok(true);
        };
        if !look_at(store, &mut walk, part, repair).await? {
            return Ok(false);
        }
    }
    Ok(walk.next_part().is_none())
}

/// Whether the part that `walk` asked for is here. Enters a node that is, and skips one that is not.
async fn look_at<S: ContentStore + ?Sized>(
    store: &S,
    walk: &mut Walk,
    part: Part,
    repair: bool,
) -> Result<bool> {
    Ok(match part {
        Part::Node(_) => match is_good(store, part).await? {
            Some(node) => {
                walk.enter(node)?;
                true
            }
            None => {
                walk.skip();
                false
            }
        },
        Part::Chunk(_) if repair => is_good(store, part).await?.is_some(),
        Part::Chunk(id) => store.has(id).await?,
    })
}

/// A blob that is here and can be read as it was stored.
async fn is_good<S: ContentStore + ?Sized>(store: &S, part: Part) -> Result<Option<Bytes>> {
    match get(store, part).await {
        Err(StoreError::Content(ContentError::BadBlob(_))) => Ok(None),
        blob => blob,
    }
}

/// A blob of a file, or `None` if it is not here. One that is longer than its part can be, such as a
/// chunk that the tree names as a node, is the record's fault. What is here was checked, so that is
/// not a damaged copy.
async fn get<S: ContentStore + ?Sized>(store: &S, part: Part) -> Result<Option<Bytes>> {
    match store.get(part.id(), part.max_len()).await {
        Err(StoreError::TooLarge(_)) => Err(ContentError::BadTree.into()),
        blob => blob,
    }
}
