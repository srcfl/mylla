//! Garbage collection: which blobs a store may delete, and when (spec §4.8).
//!
//! A collection keeps the blobs of the files that the caller names, and of every file that was
//! imported a short while ago, whose op may still be on its way. It deletes everything else, also
//! what a failed import stored. While it works out what to keep and deletes the rest, no blob is
//! stored: a `put` waits. It never starts while an import runs, since the blobs of an import are
//! named by no file until it returns.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::future::BoxFuture;
use mylla_core::{
    chunk::{Content, Part, Walk},
    id::Hash,
};
use tokio::{
    sync::{Notify, OwnedRwLockWriteGuard, RwLock, RwLockReadGuard},
    time::Instant,
};

use super::{ContentStore, Result, StoreError, get};

/// Content imported this recently is kept, though no op names it yet: the op that will name it is
/// on its way. Content whose op never came, as when the write was refused, goes after this.
pub const PIN: Duration = Duration::from_secs(3600);

/// What a collection keeps, and what it must never send again.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// The files whose blobs stay.
    pub keep: BTreeSet<Content>,
    /// Files that the owner purged. Their blobs go, unless a file that stays has them too, and the
    /// store refuses to send them from now on.
    pub purged: BTreeSet<Content>,
}

/// Works out the plan, at the moment that the collection starts.
pub type Planner = Box<dyn FnOnce() -> BoxFuture<'static, Result<Plan>> + Send>;

/// What a store needs for collections. Each backend has one.
#[derive(Default)]
pub struct Gc {
    /// Each `put` holds this for reading. A collection holds it for writing from when it starts to
    /// work out what to keep until the deletion is done.
    gate: Arc<RwLock<()>>,
    /// Imports that have not returned yet.
    importing: AtomicUsize,
    /// Content that was imported, and when.
    pins: Mutex<BTreeMap<Content, Instant>>,
    /// Blobs of purged files that no file that stays has.
    refused: Mutex<HashSet<Hash>>,
    /// Told when an import failed, so that a collection can free what it stored.
    wasted: Notify,
    /// Goes up when a collection starts and when it ends: it is odd while one runs.
    epoch: AtomicU64,
}

/// A collection that runs. Holds back every `put` until it goes.
pub(crate) struct Collection<'a> {
    _gate: OwnedRwLockWriteGuard<()>,
    epoch: &'a AtomicU64,
}

impl Drop for Collection<'_> {
    fn drop(&mut self) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }
}

/// Held while an import runs.
pub(crate) struct Importing<'a>(&'a Gc);

impl Drop for Importing<'_> {
    fn drop(&mut self) {
        self.0.importing.fetch_sub(1, Ordering::AcqRel);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Gc {
    /// Held by each `put`: no collection deletes anything meanwhile.
    pub(crate) async fn storing(&self) -> RwLockReadGuard<'_, ()> {
        self.gate.read().await
    }

    pub(crate) fn importing(&self) -> Importing<'_> {
        self.importing.fetch_add(1, Ordering::AcqRel);
        Importing(self)
    }

    /// Keeps imported content for a while, for the op that will name it.
    pub(crate) fn pin(&self, content: Content) {
        let content = Content {
            exec: false,
            ..content
        };
        lock(&self.pins).insert(content, Instant::now());
    }

    /// Notes that an import failed, and that what it stored can go.
    pub(crate) fn waste(&self) {
        self.wasted.notify_one();
    }

    /// Returns when an import has failed since the last call.
    pub async fn wasted(&self) {
        self.wasted.notified().await;
    }

    /// Whether the store refuses to send this blob: it belonged to a purged file.
    pub fn refuses(&self, id: Hash) -> bool {
        lock(&self.refused).contains(&id)
    }

    /// Starts a collection, unless an import runs.
    pub(crate) async fn begin(&self) -> Option<Collection<'_>> {
        let gate = self.gate.clone().write_owned().await;
        if self.importing.load(Ordering::Acquire) > 0 {
            return None;
        }
        self.epoch.fetch_add(1, Ordering::AcqRel);
        Some(Collection {
            _gate: gate,
            epoch: &self.epoch,
        })
    }

    /// Changes when a collection starts and when it ends. A blob that was here at one epoch may
    /// be gone at the next, unless a file that the collection kept has it.
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Whether no collection has run since [`epoch`](Self::epoch) said `then`.
    pub fn is_quiet_since(&self, then: u64) -> bool {
        then.is_multiple_of(2) && self.epoch() == then
    }

    /// Returns when no collection runs.
    pub async fn settled(&self) {
        drop(self.gate.read().await);
    }

    /// The blobs to keep, after [`begin`](Self::begin). From now on, the store refuses to send those
    /// of purged files that no file that stays has.
    pub(crate) async fn plan<S: ContentStore + ?Sized>(
        &self,
        store: &S,
        planner: Planner,
    ) -> Result<HashSet<Hash>> {
        let Plan { mut keep, purged } = planner().await?;
        {
            let mut pins = lock(&self.pins);
            pins.retain(|_, at| at.elapsed() < PIN);
            keep.extend(pins.keys().filter(|content| !purged.contains(content)));
        }
        let mut live = HashSet::new();
        for content in &keep {
            mark(store, content, &mut live).await?;
        }
        let mut gone = HashSet::new();
        for content in &purged {
            mark(store, content, &mut gone).await?;
        }
        gone.retain(|id| !live.contains(id));
        *lock(&self.refused) = gone;
        Ok(live)
    }
}

/// Adds the blobs of a file that are here to `live`: each node of its tree, and each chunk below a
/// node that is here. A node that is not here, or damaged, is kept, and what is below it cannot be
/// known. A node that is named again is looked at once, so the work follows the size of the store,
/// not the size that the record claims (decision D13).
pub(crate) async fn mark<S: ContentStore + ?Sized>(
    store: &S,
    content: &Content,
    live: &mut HashSet<Hash>,
) -> Result<()> {
    let Ok(mut walk) = Walk::new(content) else {
        return Ok(());
    };
    while let Some(part) = walk.next_part() {
        let id = part.id();
        if !live.insert(id) && matches!(part, Part::Node(_)) {
            walk.leave();
            continue;
        }
        if let Part::Node(_) = part {
            let node = match get(store, part).await {
                Ok(node) => node,
                Err(StoreError::Content(_)) => None,
                Err(error) => return Err(error),
            };
            // A tree that cannot be the file's has nothing more to keep.
            if node.is_none_or(|node| walk.enter(node).is_err()) {
                walk.leave();
            }
        }
    }
    Ok(())
}
