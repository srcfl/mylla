//! Garbage collection: which blobs a store may delete, and when (spec §4.8).
//!
//! A collection keeps the blobs of the files that the caller names, and of every file that was
//! imported a short while ago, whose op may still be on its way. It deletes everything else, also
//! what a failed import stored. While it works out what to keep and deletes the rest, no blob is
//! stored: a `put` waits. It never starts while an import runs, since the blobs of an import are
//! named by no file until it returns.

use std::{
    collections::{BTreeSet, HashSet, VecDeque},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::future::BoxFuture;
use mylla_core::{
    chunk::{Content, ContentError, Part, read_node},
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

/// How long collections delete nothing while a node of a kept file is damaged, as after a power
/// cut: what is below it cannot be known, and a peer may still send the node again. A purge does
/// not wait.
pub const REPAIR: Duration = Duration::from_secs(24 * 3600);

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
    /// Content that was imported, and when, the oldest first.
    pins: Mutex<VecDeque<(Instant, Content)>>,
    /// Blobs of purged files that no file that stays has.
    refused: Mutex<HashSet<Hash>>,
    /// The trees of the purged files.
    purged: Mutex<HashSet<Hash>>,
    /// Told when an import failed, so that a collection can free what it stored, and when a blob
    /// that the store refuses was stored again, so that one works out again what to refuse.
    wasted: Notify,
    /// Goes up when a collection starts and when it ends: it is odd while one runs.
    epoch: AtomicU64,
    /// Since when collections have found a node of a kept file damaged.
    damaged: Mutex<Option<Instant>>,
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

    /// Notes that a fetch found a blob of its file here, or stored one that a peer sent. One that
    /// the store refuses belongs to a file that stays as well, whose op came after the last
    /// collection, so the store sends it only after the next one. Or it comes from a fetch of a
    /// purged file that the purge stopped too late. Either way, the next collection comes soon.
    pub(crate) fn fetched(&self, id: Hash) {
        if self.refuses(id) {
            self.waste();
        }
    }

    /// Notes that an import stored a blob that the store refuses. The next collection comes soon,
    /// as for a fetch, unless the file is purged itself: a file on this disk that still shows
    /// purged content is read again at every look, and each collection would only delete its blobs
    /// for the next look to store them again. The store refuses them all the same, and a later
    /// collection deletes them, or the next fetch of a file that has them as well asks for one.
    pub(crate) fn imported_refused(&self, content: &Content) {
        if !lock(&self.purged).contains(&content.tree) {
            self.waste();
        }
    }

    pub(crate) fn importing(&self) -> Importing<'_> {
        self.importing.fetch_add(1, Ordering::AcqRel);
        Importing(self)
    }

    /// Keeps imported content for a while, for the op that will name it. What is older goes now, so
    /// that a program that writes in a loop grows this only by what it imports in [`PIN`].
    pub(crate) fn pin(&self, content: Content) {
        let content = Content {
            exec: false,
            ..content
        };
        let mut pins = lock(&self.pins);
        expire(&mut pins);
        pins.push_back((Instant::now(), content));
    }

    /// Notes that an import failed, and that what it stored can go, or that a refused blob came.
    pub(crate) fn waste(&self) {
        self.wasted.notify_one();
    }

    /// Returns when an import has failed, or a refused blob came, since the last call.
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
            expire(&mut pins);
            let pinned = pins.iter().map(|(_, content)| content);
            keep.extend(pinned.filter(|content| !purged.contains(content)));
        }
        let mut live = Marks::default();
        for content in &keep {
            mark(store, content, &mut live).await?;
        }
        let mut gone = Marks::default();
        for content in &purged {
            mark(store, content, &mut gone).await?;
        }
        gone.blobs.retain(|id| !live.blobs.contains(id));
        let waits = match live.is_damaged {
            true => {
                let since = *lock(&self.damaged).get_or_insert_with(Instant::now);
                since.elapsed() < REPAIR && !is_any_here(store, &gone.blobs).await?
            }
            false => {
                *lock(&self.damaged) = None;
                false
            }
        };
        *lock(&self.refused) = gone.blobs;
        *lock(&self.purged) = purged.iter().map(|content| content.tree).collect();
        match waits {
            true => Err(StoreError::Collect(
                "a file that is kept is damaged, so nothing is deleted until another device sends \
                 it again, for a day at most",
            )),
            false => Ok(live.blobs),
        }
    }
}

/// Forgets what was imported longer than [`PIN`] ago.
fn expire(pins: &mut VecDeque<(Instant, Content)>) {
    while pins.front().is_some_and(|(at, _)| at.elapsed() >= PIN) {
        pins.pop_front();
    }
}

/// Whether any of these blobs is here.
async fn is_any_here<S: ContentStore + ?Sized>(store: &S, ids: &HashSet<Hash>) -> Result<bool> {
    for id in ids {
        if store.has(*id).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What a collection has marked.
#[derive(Default)]
struct Marks {
    /// The blobs to keep.
    blobs: HashSet<Hash>,
    /// The nodes that are read, or were: each once.
    nodes: HashSet<Hash>,
    /// Whether a node here was damaged.
    is_damaged: bool,
}

/// Marks the blobs of a file that are here: each node of its tree, and all that a node that is here
/// names. A node that is not here, or damaged, is kept, and what is below it cannot be known. A
/// damaged one is noted: unlike a wrong record, which any writer can make, only the disk does that.
///
/// What a node names follows from its own bytes, not from the size in the record or from the tree
/// that named it, so each node is read once whichever files name it, and the work follows the size
/// of the store, not the size that a record claims (decision D13). A record whose size its tree does
/// not fit, which any op can carry, thus marks no less than the right one, and a tree that names a
/// node of another file as a chunk does not keep what is below that node from being marked.
async fn mark<S: ContentStore + ?Sized>(
    store: &S,
    content: &Content,
    marks: &mut Marks,
) -> Result<()> {
    if content.size == 0 || content.check().is_err() {
        return Ok(());
    }
    let mut todo = Vec::new();
    if marks.nodes.insert(content.tree) {
        todo.push(content.tree);
    }
    while let Some(id) = todo.pop() {
        marks.blobs.insert(id);
        let node = match get(store, Part::Node(id)).await {
            Ok(Some(node)) => node,
            Err(StoreError::Content(ContentError::BadBlob(_))) => {
                marks.is_damaged = true;
                continue;
            }
            Ok(None) | Err(StoreError::Content(_)) => continue,
            Err(error) => return Err(error),
        };
        let Some((level, ids)) = read_node(&node) else {
            continue;
        };
        for id in ids {
            match level {
                0 => {
                    marks.blobs.insert(id);
                }
                _ if marks.nodes.insert(id) => todo.push(id),
                _ => {}
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without a collection, what was imported an hour ago goes all the same.
    #[tokio::test(start_paused = true)]
    async fn pins_expire_as_new_ones_come() {
        let gc = Gc::default();
        let content = |n: u8| Content {
            size: 1,
            exec: false,
            tree: Hash([n; 32]),
            root: Hash([n; 32]),
        };
        for n in 0..100 {
            gc.pin(content(n));
        }
        tokio::time::advance(PIN).await;
        gc.pin(content(100));
        let pins = lock(&gc.pins);
        let pinned: Vec<_> = pins.iter().map(|(_, content)| *content).collect();
        assert_eq!(pinned, [content(100)]);
    }
}
