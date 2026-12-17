use std::{
    collections::HashSet,
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use ::iroh::endpoint::{RecvStream, SendStream};
use async_trait::async_trait;
use bytes::Bytes;
use iroh_blobs::{
    api::{ExportBaoError, blobs::BlobStatus},
    store::{
        GcConfig, ProtectCb, ProtectOutcome,
        fs::{
            FsStore,
            options::{InlineOptions, Options},
        },
    },
};
use mylla_core::{chunk::ContentError, id::Hash};
use tokio::{
    sync::{Notify, oneshot},
    task::spawn_blocking,
    time::{Instant, sleep, timeout},
};

use super::{ContentStore, Disk, Gc, Planner, Result, StoreError, transfer};

/// How long iroh-blobs waits before it offers to collect garbage again, after an offer that came to
/// nothing and after a deletion. It deletes only when [`IrohStore::retain`] has asked it to, and
/// says what to keep.
const TICK: Duration = Duration::from_secs(1);
/// How long an offer waits for a collection to ask, if none does yet. So an idle store makes
/// iroh-blobs go through its tags once a minute, rather than once a [`TICK`] (T7).
const IDLE: Duration = Duration::from_secs(60);
/// How long a collection waits for imports to end, for iroh-blobs to offer, and for its deletion
/// to end. It offers a [`TICK`] after it is asked and after each deletion, unless it stopped after
/// an error.
const IMPORTS: Duration = Duration::from_secs(600);
const OFFER: Duration = Duration::from_secs(30);
const SWEEP: Duration = Duration::from_secs(600);

/// The ids to keep, or `None` to delete nothing this time.
type Answer = oneshot::Sender<Option<HashSet<iroh_blobs::Hash>>>;

/// Between [`IrohStore::retain`] and the collection that iroh-blobs runs on its timer.
#[derive(Default)]
struct Shared {
    turn: Mutex<Turn>,
    /// Told when a collection waits for its turn.
    asked: Notify,
}

#[derive(Default)]
struct Turn {
    /// A collection that waits for iroh-blobs to offer.
    waiting: Option<oneshot::Sender<Answer>>,
    /// A collection whose deletion runs. It is done when iroh-blobs offers again.
    sweeping: Option<oneshot::Sender<()>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A content store on disk.
///
/// iroh-blobs deletes only in its own garbage collection, on a timer, and asks what to keep just
/// before it deletes the rest (D19). So the timer runs, and each time, iroh-blobs deletes nothing
/// unless a [`retain`](ContentStore::retain) waits for its turn. Until one does, it waits in the
/// callback for up to [`IDLE`].
pub struct IrohStore {
    blobs: FsStore,
    dir: PathBuf,
    gc: Gc,
    shared: Arc<Shared>,
    /// One collection at a time.
    collecting: tokio::sync::Mutex<()>,
    /// Cached byte size of `dir`, incremented on new blobs and cleared after GC or repairs.
    size_cache: Mutex<Option<u64>>,
}

impl IrohStore {
    /// Opens the store in `dir`, and creates it if needed.
    pub async fn open(dir: &Path) -> Result<Self> {
        let shared = Arc::new(Shared::default());
        let offered = shared.clone();
        let protect: ProtectCb = Arc::new(move |live| {
            let shared = offered.clone();
            Box::pin(async move { offer(&shared, live).await })
        });
        let mut options = Options::new(dir);
        // Each blob in a file of its own, none in the database. A deleted blob is then a deleted
        // file, while a page of the database could keep a purged secret after it was deleted.
        options.inline = InlineOptions {
            max_data_inlined: 0,
            ..InlineOptions::default()
        };
        options.gc = Some(GcConfig {
            interval: TICK,
            add_protected: Some(protect),
        });
        let blobs = FsStore::load_with_opts(dir.join("blobs.db"), options).await;
        Ok(Self {
            blobs: blobs.map_err(backend)?,
            dir: dir.to_owned(),
            gc: Gc::default(),
            shared,
            collecting: tokio::sync::Mutex::default(),
            size_cache: Mutex::new(None),
        })
    }

    /// Writes everything down and releases the directory. After this, every other call fails.
    pub async fn close(&self) -> Result<()> {
        // An offer that waits holds the store open.
        self.shared.asked.notify_one();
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

    /// Whether iroh-blobs may be deleting: a collection gave it what to keep, and it has not offered
    /// again since. Only while no `put` runs can a collection begin and make this true.
    fn may_sweep(&self) -> bool {
        lock(&self.shared.turn).sweeping.is_some()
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

impl Drop for IrohStore {
    fn drop(&mut self) {
        self.shared.asked.notify_one();
    }
}

/// What iroh-blobs runs before each of its deletions. Says done to the collection whose deletion
/// came before, and lets one that waits say what to keep.
async fn offer(shared: &Shared, live: &mut HashSet<iroh_blobs::Hash>) -> ProtectOutcome {
    let (sweeping, waiting) = {
        let mut turn = lock(&shared.turn);
        (turn.sweeping.take(), turn.waiting.take())
    };
    if let Some(done) = sweeping {
        let _ = done.send(());
    }
    let Some(waiting) = waiting else {
        // Wait for a collection, for a while. One that comes gets the next offer, not this one:
        // iroh-blobs does not delete what was stored since it began this pass, and that may be
        // what a failed import left.
        let _ = timeout(IDLE, shared.asked.notified()).await;
        return ProtectOutcome::Abort;
    };
    let (answer, keep) = oneshot::channel();
    if waiting.send(answer).is_err() {
        return ProtectOutcome::Abort;
    }
    match keep.await {
        Ok(Some(keep)) => {
            live.extend(keep);
            ProtectOutcome::Continue
        }
        _ => ProtectOutcome::Abort,
    }
}

#[async_trait]
impl ContentStore for IrohStore {
    async fn close(&self) -> Result<()> {
        IrohStore::close(self).await
    }

    async fn put(&self, blob: Bytes) -> Result<Hash> {
        let (id, len) = (Hash::of(&blob), blob.len() as u64);
        let _storing = self.gc.storing().await;
        // Not `has`: a damaged blob still counts as complete, and storing it again repairs it.
        let found = self.get(id, len).await;
        // A deletion that a collection gave up waiting for may still run, and this blob may be on
        // its list. Stored again, it stays: iroh-blobs does not delete what was stored since its
        // pass began.
        if let Ok(Some(_)) = found
            && !self.may_sweep()
        {
            return Ok(id);
        }
        // The blob stays when this temporary tag goes, until a collection that does not keep it. A
        // permanent tag for each blob would only fill the database.
        let _ = self
            .blobs
            .add_bytes(blob)
            .temp_tag()
            .await
            .map_err(backend)?;
        if found.is_err() {
            self.wait_for_repair(id, len).await?;
            *lock(&self.size_cache) = None;
        } else if matches!(found, Ok(None))
            && let Some(cached) = lock(&self.size_cache).as_mut()
        {
            *cached = cached.saturating_add(len);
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
        if let Some(cached) = *lock(&self.size_cache) {
            return Ok(cached);
        }
        let dir = self.dir.clone();
        let size = spawn_blocking(move || disk_usage(&dir))
            .await
            .map_err(io::Error::from)??;
        *lock(&self.size_cache) = Some(size);
        Ok(size)
    }

    async fn disk(&self) -> Result<Option<Disk>> {
        let dir = self.dir.clone();
        let disk = spawn_blocking(move || Disk::at(&dir)).await;
        Ok(Some(disk.map_err(io::Error::from)??))
    }

    async fn serve(&self, to: SendStream, from: RecvStream) -> Result<()> {
        let request = transfer::Request::read(from).await?;
        let id = request.id();
        match !self.gc.refuses(id) && self.has(id).await? {
            true => request.answer(to, &self.blobs).await,
            // To end the stream here means that there is no such blob. iroh-blobs would call it an
            // internal error.
            false => Ok(()),
        }
    }

    fn gc(&self) -> Option<&Gc> {
        Some(&self.gc)
    }

    async fn retain(&self, planner: Planner) -> Result<()> {
        let _one = self.collecting.lock().await;
        let deadline = Instant::now() + IMPORTS;
        loop {
            let (waiting, offered) = oneshot::channel();
            lock(&self.shared.turn).waiting = Some(waiting);
            self.shared.asked.notify_one();
            let Ok(Ok(answer)) = timeout(OFFER, offered).await else {
                return Err(StoreError::Collect(
                    "iroh-blobs has stopped its collections",
                ));
            };
            let Some(collection) = self.gc.begin().await else {
                let _ = answer.send(None);
                if Instant::now() > deadline {
                    return Err(StoreError::Collect("imports did not end"));
                }
                continue;
            };
            let live = match self.gc.plan(self, planner).await {
                Ok(live) => live,
                Err(error) => {
                    let _ = answer.send(None);
                    return Err(error);
                }
            };
            let (sweeping, swept) = oneshot::channel();
            lock(&self.shared.turn).sweeping = Some(sweeping);
            let live = live.into_iter().map(|id| iroh_blobs::Hash::from(id.0));
            if answer.send(Some(live.collect())).is_err() {
                lock(&self.shared.turn).sweeping = None;
                return Err(StoreError::Collect(
                    "iroh-blobs has stopped its collections",
                ));
            }
            // If it gives up, or is dropped, the deletion may go on, and `put` sees to that.
            let swept = timeout(SWEEP, swept).await;
            drop(collection);
            *lock(&self.size_cache) = None;
            return match swept {
                Ok(Ok(())) => Ok(()),
                _ => Err(StoreError::Collect("the deletion did not end")),
            };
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

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;

    use super::*;

    /// While a deletion may run, a blob that is here is stored again, so that it is not deleted
    /// after a `put` said that it is here.
    #[tokio::test]
    async fn a_put_while_a_deletion_may_run_stores_the_blob_again() {
        let dir = tempfile::tempdir().unwrap();
        let store = IrohStore::open(dir.path()).await.unwrap();
        let blob = Bytes::from_static(b"a blob that a deletion may take");
        let id = store.put(blob.clone()).await.unwrap();
        let file = dir.path().join("data").join(format!("{id}.data"));
        let inode = || fs::metadata(&file).unwrap().ino();
        let first = inode();
        store.put(blob.clone()).await.unwrap();
        assert_eq!(inode(), first);

        let (sweeping, _swept) = oneshot::channel();
        lock(&store.shared.turn).sweeping = Some(sweeping);
        store.put(blob.clone()).await.unwrap();
        let second = inode();
        assert_ne!(second, first);
        // Once iroh-blobs offers again, the deletion is over.
        lock(&store.shared.turn).sweeping = None;
        store.put(blob).await.unwrap();
        assert_eq!(inode(), second);
        store.close().await.unwrap();
    }
}
