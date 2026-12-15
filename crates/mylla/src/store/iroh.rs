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
        fs::{FsStore, options::Options},
    },
};
use mylla_core::{chunk::ContentError, id::Hash};
use tokio::{
    sync::oneshot,
    task::spawn_blocking,
    time::{Instant, sleep, timeout},
};

use super::{ContentStore, Disk, Gc, Planner, Result, StoreError, transfer};

/// How often iroh-blobs offers to collect garbage. It deletes only when [`IrohStore::retain`] has
/// asked it to, and says what to keep.
const TICK: Duration = Duration::from_secs(1);
/// How long a collection waits for imports to end, for iroh-blobs to offer, and for its deletion
/// to end. It offers after each [`TICK`] and each deletion, unless it stopped after an error.
const IMPORTS: Duration = Duration::from_secs(600);
const OFFER: Duration = Duration::from_secs(30);
const SWEEP: Duration = Duration::from_secs(600);

/// The ids to keep, or `None` to delete nothing this time.
type Answer = oneshot::Sender<Option<HashSet<iroh_blobs::Hash>>>;

/// Between [`IrohStore::retain`] and the collection that iroh-blobs runs on its timer.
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
/// unless a [`retain`](ContentStore::retain) waits for its turn.
pub struct IrohStore {
    blobs: FsStore,
    dir: PathBuf,
    gc: Gc,
    turn: Arc<Mutex<Turn>>,
    /// One collection at a time.
    collecting: tokio::sync::Mutex<()>,
}

impl IrohStore {
    /// Opens the store in `dir`, and creates it if needed.
    pub async fn open(dir: &Path) -> Result<Self> {
        let turn = Arc::new(Mutex::new(Turn::default()));
        let offered = turn.clone();
        let protect: ProtectCb = Arc::new(move |live| {
            let turn = offered.clone();
            Box::pin(async move { offer(&turn, live).await })
        });
        let mut options = Options::new(dir);
        options.gc = Some(GcConfig {
            interval: TICK,
            add_protected: Some(protect),
        });
        let blobs = FsStore::load_with_opts(dir.join("blobs.db"), options).await;
        Ok(Self {
            blobs: blobs.map_err(backend)?,
            dir: dir.to_owned(),
            gc: Gc::default(),
            turn,
            collecting: tokio::sync::Mutex::default(),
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

/// What iroh-blobs runs before each of its deletions. Says done to the collection whose deletion
/// came before, and lets one that waits say what to keep.
async fn offer(turn: &Mutex<Turn>, live: &mut HashSet<iroh_blobs::Hash>) -> ProtectOutcome {
    let (sweeping, waiting) = {
        let mut turn = lock(turn);
        (turn.sweeping.take(), turn.waiting.take())
    };
    if let Some(done) = sweeping {
        let _ = done.send(());
    }
    let Some(waiting) = waiting else {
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
    async fn put(&self, blob: Bytes) -> Result<Hash> {
        let _storing = self.gc.storing().await;
        let (id, len) = (Hash::of(&blob), blob.len() as u64);
        // Not `has`: a damaged blob still counts as complete, and storing it again repairs it.
        let found = self.get(id, len).await;
        if let Ok(Some(_)) = found {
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
            lock(&self.turn).waiting = Some(waiting);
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
            lock(&self.turn).sweeping = Some(sweeping);
            let live = live.into_iter().map(|id| iroh_blobs::Hash::from(id.0));
            if answer.send(Some(live.collect())).is_err() {
                lock(&self.turn).sweeping = None;
                return Err(StoreError::Collect(
                    "iroh-blobs has stopped its collections",
                ));
            }
            let swept = timeout(SWEEP, swept).await;
            drop(collection);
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
