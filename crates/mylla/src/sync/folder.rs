//! One open folder: its engine, and the streams about it.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use iroh::endpoint::{RecvStream, SendStream};
use mylla_core::{
    chunk::{Content, ContentError},
    engine::{self, Effect, Engine, Event, Fetched, Link, WriteError},
    id::{DeviceId, FolderId, OpId},
    member::MemberSet,
    op::DeviceKey,
    proto::{MAX_MSG, MAX_RECORD, MAX_RECORDS, Msg, Priority},
    state::{DraftError, LocalWrite},
};
use tokio::{
    runtime::Handle,
    select,
    sync::{Mutex, OwnedMutexGuard, mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout_at},
};
use tokio_util::{
    sync::{CancellationToken, DropGuard},
    task::TaskTracker,
};
use tracing::{debug, error, warn};

use super::{
    SyncError, fetch,
    peers::Peers,
    wire::{self, WireError},
};
use crate::{
    index::{Index, IndexError},
    merge,
    store::{self, ContentStore, StoreError},
};

/// Messages that a peer has not read yet. The engine sends fewer, unless the peer asks for more than
/// it reads. Then the stream ends.
const OUTBOX: usize = 64;
const COMMANDS: usize = 64;
/// How many more requests the device that wrote a file can have than another one, and still be asked
/// first.
const LEAD: usize = 4;
/// How long a write waits for ops of this device that a peer has.
pub(crate) const CATCH_UP: Duration = Duration::from_secs(10);
/// Ops go before all blobs.
const OPS_FIRST: i32 = Priority::MOST as i32 + 1;
/// Records from peers that wait for whoever checks them: at most this many parts, and this many
/// bytes, from all peers together. More are dropped: they come again with the next stream, or
/// when the sender sends all of them again ([`RECORDS_AGAIN`]).
const FOUND: usize = 256;
const FOUND_BYTES: usize = 8 * 1024 * 1024;
/// Records go in parts of this many, so that a part stays under the longest message.
const RECORDS_AT_ONCE: usize = 32;
/// A peer gets the records once, and then only new ones, but all of them again this often, for
/// those that it could not take or check yet.
const RECORDS_AGAIN: Duration = Duration::from_secs(3600);

/// Records from peers, with the device that sent them.
pub struct Found {
    rx: mpsc::Receiver<(DeviceId, Vec<Bytes>)>,
    bytes: Arc<AtomicUsize>,
}

impl Found {
    pub async fn recv(&mut self) -> Option<(DeviceId, Vec<Bytes>)> {
        let found = self.rx.recv().await?;
        self.bytes.fetch_sub(size(&found.1), Ordering::Relaxed);
        Some(found)
    }
}

fn size(records: &[Bytes]) -> usize {
    records.iter().map(Bytes::len).sum()
}

/// Content as its blobs alone: the same blobs are here whatever the executable bit.
fn blobs(content: &Content) -> Content {
    Content {
        exec: false,
        ..*content
    }
}

/// Where records from peers go, until whoever checks them takes them.
struct Inbox {
    tx: mpsc::Sender<(DeviceId, Vec<Bytes>)>,
    bytes: Arc<AtomicUsize>,
}

impl Inbox {
    fn new() -> (Self, Found) {
        let (tx, rx) = mpsc::channel(FOUND);
        let bytes = Arc::new(AtomicUsize::new(0));
        let found = Found {
            rx,
            bytes: bytes.clone(),
        };
        (Self { tx, bytes }, found)
    }

    /// Takes a part from a peer, if it is within the limits of the protocol and there is room.
    fn offer(&self, device: DeviceId, list: Vec<Bytes>) -> bool {
        let fits = list.len() <= MAX_RECORDS && list.iter().all(|r| r.len() <= MAX_RECORD);
        if !fits || list.is_empty() {
            return false;
        }
        let size = size(&list);
        let before = self.bytes.fetch_add(size, Ordering::Relaxed);
        if before + size > FOUND_BYTES || self.tx.try_send((device, list)).is_err() {
            self.bytes.fetch_sub(size, Ordering::Relaxed);
            return false;
        }
        true
    }
}

/// A folder that is being kept the same on all its devices. Cheap to clone.
#[derive(Clone)]
pub struct Folder(Arc<Shared>);

struct Shared {
    id: FolderId,
    store: Arc<dyn ContentStore>,
    peers: Arc<Peers>,
    commands: mpsc::Sender<Command>,
    members: watch::Sender<MemberSet>,
    /// The devices to fetch content from.
    ready: watch::Sender<BTreeMap<Link, DeviceId>>,
    changes: watch::Sender<u64>,
    /// When the first write no longer waits for what other devices have.
    write_at: Instant,
    /// Whoever has this takes care of the files on disk.
    files: Arc<Mutex<()>>,
    /// The records about members that this device has, to send to peers. The list only grows.
    records: watch::Sender<Vec<Bytes>>,
    /// The removals of each device that was removed, to tell it when it connects.
    removals: std::sync::Mutex<BTreeMap<DeviceId, Vec<Bytes>>>,
    me: DeviceId,
    /// Records that peers sent, until someone checks them.
    found: Inbox,
    found_rx: std::sync::Mutex<Option<Found>>,
    /// The blobs that fetches are getting, so that each comes once (spec §7).
    coming: fetch::Coming,
    /// Versions that did not fit on the disk, and were not all here. Until they fit, until a fetch
    /// or an import brings them, or until the next start, they are not looked at again: each try
    /// would cost as much as the first.
    not_here: std::sync::Mutex<NotHere>,
    /// How many contents were purged. Changes when the owner purges one (spec §4.8).
    purges: watch::Sender<usize>,
    cancel: CancellationToken,
}

/// See [`Shared::not_here`].
#[derive(Default)]
struct NotHere {
    /// As their [`blobs`].
    contents: BTreeSet<Content>,
    /// How often content has come. A look that content came during may have missed it, so what it
    /// found is not kept.
    arrivals: u64,
}

/// What every folder of a device has in common.
#[derive(Clone)]
pub(super) struct Context {
    pub key: DeviceKey,
    pub peers: Arc<Peers>,
    /// See [`Config::first_write_wait`](crate::config::Config::first_write_wait).
    pub first_write_wait: Duration,
    /// Told when a folder has other members.
    pub changed: watch::Sender<()>,
    pub cancel: CancellationToken,
    pub tasks: TaskTracker,
}

enum Command {
    Up(Link, DeviceId, mpsc::Sender<Msg>),
    Event(Event),
    /// How a try to fetch some content went, with the number of the try.
    Fetched(u64, Content, Fetched),
    Write {
        write: Box<LocalWrite>,
        /// Whether it has waited for long enough.
        is_last_try: bool,
        reply: oneshot::Sender<Result<OpId, DraftError>>,
    },
    View(View),
    Change(Change),
}

type View = Box<dyn FnOnce(&Engine<Index>) + Send>;
type Change = Box<dyn FnOnce(&mut Engine<Index>, Now) -> Result<Vec<Effect>, IndexError> + Send>;

/// When a change of the engine happens.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Now {
    /// Milliseconds since 1970.
    pub wall_ms: i64,
    /// Whether the folder has waited for long enough to learn about its own later ops (decision D8).
    pub may_write: bool,
}

impl Folder {
    /// Opens a folder that keeps the content that was replaced at `cutoff` or later (see
    /// [`Engine::set_cutoff`]).
    pub(super) async fn open(
        index: Index,
        store: Arc<dyn ContentStore>,
        mut context: Context,
        cutoff: Option<i64>,
    ) -> Result<Self, SyncError> {
        context.cancel = context.cancel.child_token();
        let key = context.key.clone();
        let load = move || {
            let (state, files) = (index.load()?, index.files()?);
            let engine = Engine::new(state, files, index, key);
            Ok::<_, IndexError>(engine.with_cutoff(cutoff))
        };
        let engine = context.tasks.spawn_blocking(load).await;
        let engine = engine.map_err(|_| SyncError::Closed)??;
        let purged = engine.state().purged().len();
        let (commands, inbox) = mpsc::channel(COMMANDS);
        let (found, found_rx) = Inbox::new();
        let folder = Self(Arc::new(Shared {
            id: engine.state().genesis().id(),
            store,
            peers: context.peers.clone(),
            commands,
            members: watch::Sender::new(engine.state().members().clone()),
            ready: watch::Sender::new(BTreeMap::new()),
            changes: watch::Sender::new(0),
            write_at: Instant::now() + context.first_write_wait,
            files: Arc::default(),
            records: watch::Sender::new(Vec::new()),
            removals: std::sync::Mutex::default(),
            me: context.key.id(),
            found,
            found_rx: std::sync::Mutex::new(Some(found_rx)),
            coming: fetch::Coming::default(),
            not_here: std::sync::Mutex::default(),
            purges: watch::Sender::new(purged),
            cancel: context.cancel.clone(),
        }));
        let driver = Driver {
            folder: folder.clone(),
            engine,
            links: BTreeMap::new(),
            fetches: BTreeMap::new(),
            next_fetch: 0,
            start: Instant::now(),
            handle: Handle::current(),
            context: context.clone(),
        };
        context.tasks.spawn_blocking(move || driver.run(inbox));
        // Also when nobody keeps the files in a directory.
        context.tasks.spawn(merge::run(folder.clone()));
        Ok(folder)
    }

    /// Stops the engine, which releases the index.
    pub fn close(&self) {
        self.0.cancel.cancel();
    }

    pub(super) fn is_closed(&self) -> bool {
        self.0.cancel.is_cancelled()
    }

    pub fn id(&self) -> FolderId {
        self.0.id
    }

    pub fn store(&self) -> &Arc<dyn ContentStore> {
        &self.0.store
    }

    /// Reads a file into the [`store`](Self::store). Content that a record brought before, and that
    /// did not fit then, is here now.
    pub async fn import(&self, source: store::Source, exec: bool) -> Result<Content, StoreError> {
        let content = self.0.store.import(source, exec).await?;
        self.arrived(&content);
        Ok(content)
    }

    /// Changes whenever there may be something new to [`view`](Self::view).
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.0.changes.subscribe()
    }

    /// The number of purged contents, which changes when the owner purges one.
    pub fn purges(&self) -> watch::Receiver<usize> {
        self.0.purges.subscribe()
    }

    /// Reads something from the engine, between two steps of it. Keep it short: until it is done,
    /// nothing is sent, stored or fetched anew.
    pub async fn view<T: Send + 'static>(
        &self,
        view: impl FnOnce(&Engine<Index>) -> T + Send + 'static,
    ) -> Result<T, SyncError> {
        let (tx, rx) = oneshot::channel();
        let view: View = Box::new(move |engine| drop(tx.send(view(engine))));
        self.send(Command::View(view)).await?;
        rx.await.map_err(|_| SyncError::Closed)
    }

    /// Lets the engine do something that may make ops, or change what it knows of the files on disk.
    pub(crate) async fn change<T: Send + 'static>(
        &self,
        change: impl FnOnce(&mut Engine<Index>, Now) -> Result<(T, Vec<Effect>), IndexError>
        + Send
        + 'static,
    ) -> Result<T, SyncError> {
        let (tx, rx) = oneshot::channel();
        let change: Change = Box::new(move |engine, now| {
            let (result, effects) = change(engine, now)?;
            let _ = tx.send(result);
            Ok(effects)
        });
        self.send(Command::Change(change)).await?;
        rx.await.map_err(|_| SyncError::Closed)
    }

    /// Tells whoever looks at [`changes`](Self::changes) that something has changed which made no op.
    pub(crate) fn touch(&self) {
        self.0.changes.send_modify(|n| *n += 1);
    }

    /// Returns when the folder is closed.
    pub(crate) async fn closed(&self) {
        self.0.cancel.cancelled().await;
    }

    /// Only one at a time can take care of the files on disk.
    pub(crate) fn lock_files(&self) -> Option<OwnedMutexGuard<()>> {
        self.0.files.clone().try_lock_owned().ok()
    }

    async fn send(&self, command: Command) -> Result<(), SyncError> {
        let sent = self.0.commands.send(command).await;
        sent.map_err(|_| SyncError::Closed)
    }

    /// The records about members that this device passes on to every peer of the folder, now and
    /// whenever more come. Only records that the caller has checked. The list only grows: it is the
    /// one before with more at its end, and a peer gets only those.
    pub fn set_records(&self, records: Vec<Bytes>) {
        self.0.records.send_if_modified(|now| {
            debug_assert!(records.starts_with(now), "the records only grow");
            if *now == records {
                return false;
            }
            *now = records;
            true
        });
    }

    /// The removals of devices that were removed, which this device tells each of them when it
    /// connects: it may not have heard of its removal, and would try again and again. Only records
    /// that the caller has checked.
    pub fn set_removals(&self, removals: BTreeMap<DeviceId, Vec<Bytes>>) {
        *self
            .0
            .removals
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = removals;
    }

    /// What to tell a device that was removed, if it was.
    pub(super) fn removal_of(&self, device: DeviceId) -> Option<Vec<Bytes>> {
        if self.is_closed() {
            return None;
        }
        let removals = self
            .0
            .removals
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        removals.get(&device).cloned()
    }

    /// The records that peers send, with the device that sent each part. They are not checked:
    /// whoever takes them has to. Only the first call gets them.
    pub fn found_records(&self) -> Option<Found> {
        let mut found = self.0.found_rx.lock().unwrap_or_else(|e| e.into_inner());
        found.take()
    }

    /// Adds what was learned about members. The caller has checked that it is true.
    pub async fn add_members(&self, members: MemberSet) -> Result<(), SyncError> {
        self.send(Command::Event(Event::Members(members))).await?;
        self.view(|_| ()).await
    }

    /// Makes an op of a change on this device, and sends it to all peers.
    ///
    /// Import the content into the [`store`](Self::store) first. If it is not there, as can be with
    /// an older version, it is fetched, and without it there is no op. Finding out costs no more
    /// than a fetch would (Q11): the content may be a peer's, as for a restore.
    pub async fn write(&self, write: LocalWrite) -> Result<OpId, SyncError> {
        if let Some(content) = write.kind.content()
            && !self.is_here_without_room(content, false).await?
            && !store::is_all_here(&*self.0.store, content, false, u64::MAX).await?
        {
            self.repair(content).await?;
        }
        let mut changes = self.changes();
        let write_at = self.0.write_at;
        while Instant::now() < write_at && !self.view(Engine::has_heard_from_all).await? {
            let _ = timeout_at(write_at, changes.changed()).await;
        }
        let deadline = Instant::now() + CATCH_UP;
        loop {
            let is_last_try = Instant::now() >= deadline;
            let (reply, result) = oneshot::channel();
            changes.mark_unchanged();
            self.send(Command::Write {
                write: Box::new(write.clone()),
                is_last_try,
                reply,
            })
            .await?;
            match result.await.map_err(|_| SyncError::Closed)? {
                Err(DraftError::Behind) if !is_last_try => {
                    let _ = timeout_at(deadline, changes.changed()).await;
                }
                result => return Ok(result?),
            }
        }
    }

    /// Whether the device may have anything of this folder now.
    pub(super) fn is_for(&self, device: DeviceId) -> bool {
        !self.is_closed() && self.has_member(device)
    }

    /// Returns when the device may no longer have anything of this folder.
    pub(super) async fn until_not_for(&self, device: DeviceId) {
        let mut members = self.0.members.subscribe();
        select! {
            _ = members.wait_for(|m| !m.is_member(device) || m.is_removed(self.0.me)) => {}
            () = self.0.cancel.cancelled() => {}
        }
    }

    /// A device that was removed has nobody to talk to about the folder.
    fn has_member(&self, device: DeviceId) -> bool {
        let members = self.0.members.borrow();
        members.is_member(device) && !members.is_removed(self.0.me)
    }

    /// The devices to connect to for this folder.
    pub(super) fn devices(&self) -> Vec<DeviceId> {
        let members = self.0.members.borrow();
        match self.is_closed() || members.is_removed(self.0.me) {
            true => Vec::new(),
            false => members.devices().collect(),
        }
    }

    /// Returns a whole file, if it is not larger than `max`. What is missing or damaged is fetched
    /// from the connected devices.
    pub async fn read(&self, content: &Content, max: u64) -> Result<Bytes, SyncError> {
        self.read_some(content, max, true).await
    }

    /// The same, but a larger file is cut off after `max` bytes.
    pub async fn read_start(&self, content: &Content, max: u64) -> Result<Bytes, SyncError> {
        self.read_some(content, max, false).await
    }

    async fn read_some(
        &self,
        content: &Content,
        max: u64,
        whole: bool,
    ) -> Result<Bytes, SyncError> {
        let read = async || match whole {
            true => self.0.store.read(content, max).await,
            false => self.0.store.read_start(content, max).await,
        };
        match read().await {
            Err(StoreError::Missing(_) | StoreError::Content(ContentError::BadBlob(_))) => {}
            file => return Ok(file?),
        }
        self.repair(content).await?;
        Ok(read().await?)
    }

    /// Fetches what is missing or damaged of a file that someone waits for: a small one before all
    /// other files, a large one after the small files (spec §4.2). Reads all of it to find out.
    ///
    /// Goes on for as long as anything comes. A device that does not answer holds this up for 10 to
    /// 20 seconds. A file that does not fit on the disk of the store fails with
    /// [`NoRoom`](StoreError::NoRoom), unless all of it is here.
    ///
    /// The file is kept for [`PIN`](crate::store::PIN), as an import is, also if this device no
    /// longer keeps it: so a collection does not take it before whoever asked can use it, such as a
    /// restore that names it.
    pub async fn repair(&self, content: &Content) -> Result<(), SyncError> {
        self.repair_as(content, true).await
    }

    /// The same for a file that nobody waits for, as one that a scrub found damaged: it waits for
    /// its turn as if an op had brought it, so it does not hold up the small files.
    pub async fn repair_in_background(&self, content: &Content) -> Result<(), SyncError> {
        self.repair_as(content, false).await
    }

    async fn repair_as(&self, content: &Content, is_asked: bool) -> Result<(), SyncError> {
        // It must not come back (spec §4.8).
        let it = *content;
        let (is_purged, is_shown) = self
            .view(move |engine| {
                let state = engine.state();
                // Someone who waits for it has a turn of their own, whatever shows it.
                (state.is_purged(&it), !is_asked && state.is_shown(&it))
            })
            .await?;
        if is_purged {
            return Err(SyncError::Purged);
        }
        if let Some(gc) = self.0.store.gc() {
            gc.pin(*content);
        }
        let writers = BTreeSet::new();
        let priority = engine::priority(content, is_shown, is_asked);
        let fetched = self.fetch(content, true, priority, &writers);
        match fetched.await? {
            Fetched::All => Ok(()),
            _ => Err(SyncError::NotThere),
        }
    }

    async fn fetch(
        &self,
        content: &Content,
        repair: bool,
        priority: Priority,
        writers: &BTreeSet<DeviceId>,
    ) -> Result<Fetched, StoreError> {
        if self.is_here_without_room(content, repair).await? {
            return Ok(Fetched::All);
        }
        let Shared {
            id,
            store,
            peers,
            coming,
            ..
        } = &*self.0;
        let sources = |ready: &BTreeMap<Link, DeviceId>| {
            let devices: BTreeSet<_> = ready.values().copied().collect();
            let found = devices.into_iter().filter_map(|device| {
                Some(fetch::Peer {
                    peers: peers.clone(),
                    device,
                    requests: peers.requests(device)?,
                    folder: *id,
                    priority,
                })
            });
            let mut found: Vec<_> = found.collect();
            // Who wrote it has it, and the others may still be fetching it themselves. But if it
            // has much to do already, it is faster to ask one of them.
            found.sort_by_cached_key(|peer| {
                let lead = match writers.contains(&peer.device) {
                    true => 0,
                    false => LEAD,
                };
                (peer.requests.is_bad(), peer.requests.open() + lead)
            });
            let sources = found.into_iter();
            sources.map(|peer| Arc::new(peer) as _).collect()
        };
        let ready = self.0.ready.subscribe();
        let fetched =
            fetch::fetch(&**store, coming, content, repair, priority, ready, sources).await;
        if let Ok(Fetched::All) = fetched {
            self.arrived(content);
        }
        fetched
    }

    fn not_here(&self) -> std::sync::MutexGuard<'_, NotHere> {
        self.0
            .not_here
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Content is all here now, as after a fetch or an import. If it does not fit on the disk, it is
    /// looked at again: it would otherwise not count as here until the next start.
    fn arrived(&self, content: &Content) {
        let mut not_here = self.not_here();
        not_here.contents.remove(&blobs(content));
        not_here.arrivals = not_here.arrivals.wrapping_add(1);
    }

    /// What does not fit on the disk of the store is not fetched (Q11), but it may be here all the
    /// same. Then this is `true`, and if not, it fails with [`NoRoom`](StoreError::NoRoom). `false`
    /// for a file that fits: its size bounds the work.
    async fn is_here_without_room(
        &self,
        content: &Content,
        repair: bool,
    ) -> Result<bool, StoreError> {
        let store = &self.0.store;
        let Some(disk) = store.disk().await? else {
            return Ok(false);
        };
        let Err(no_room) = disk.fits(content.size) else {
            return Ok(false);
        };
        let arrivals = {
            let not_here = self.not_here();
            if not_here.contents.contains(&blobs(content)) {
                return Err(no_room.into());
            }
            not_here.arrivals
        };
        if store::is_all_here(&**store, content, repair, disk.most_lookups()).await? {
            return Ok(true);
        }
        // If it came while we looked, the look may have missed it, and the next one finds it.
        let mut not_here = self.not_here();
        if not_here.arrivals == arrivals {
            not_here.contents.insert(blobs(content));
        }
        Err(no_room.into())
    }

    /// Talks to a device about this folder until the stream ends.
    pub(super) async fn session(
        &self,
        link: Link,
        device: DeviceId,
        mut to: SendStream,
        mut from: RecvStream,
    ) -> Result<(), WireError> {
        let (tx, mut outbox) = mpsc::channel(OUTBOX);
        if self.send(Command::Up(link, device, tx)).await.is_err() {
            return Ok(());
        }
        let _ = to.set_priority(OPS_FIRST);
        let mut records = self.0.records.subscribe();
        // Those that we have now go first. Later, only what is new.
        records.mark_changed();
        let mut sent = 0;
        let mut again = tokio::time::interval_at(Instant::now() + RECORDS_AGAIN, RECORDS_AGAIN);
        let write = async {
            loop {
                select! {
                    msg = outbox.recv() => match msg {
                        Some(msg) => wire::write(&mut to, &msg, MAX_MSG).await?,
                        None => return Ok(()),
                    },
                    Ok(()) = records.changed() => {
                        let new = {
                            let list = records.borrow_and_update();
                            let from = sent.min(list.len());
                            sent = list.len();
                            list[from..].to_vec()
                        };
                        for part in new.chunks(RECORDS_AT_ONCE) {
                            wire::write(&mut to, &Msg::Records(part.to_vec()), MAX_MSG).await?;
                        }
                    }
                    _ = again.tick() => {
                        sent = 0;
                        records.mark_changed();
                    }
                }
            }
        };
        let read = async {
            loop {
                let msg = wire::read(&mut from, MAX_MSG).await?;
                if let Msg::Records(list) = msg {
                    if !self.0.found.offer(device, list) {
                        debug!(%device, "records from a peer are dropped: too many, or too long");
                    }
                    continue;
                }
                let event = Event::Msg(link, msg);
                if self.send(Command::Event(event)).await.is_err() {
                    return Ok(());
                }
            }
        };
        let result = select! {
            result = write => result,
            result = read => result,
        };
        let _ = self.send(Command::Event(Event::Down(link))).await;
        result
    }
}

fn wall_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as i64)
}

/// Runs the engine on a thread of its own, since the index waits for the disk.
struct Driver {
    folder: Folder,
    engine: Engine<Index>,
    links: BTreeMap<Link, mpsc::Sender<Msg>>,
    /// The number of the last try to fetch some content. When this is dropped, the try ends.
    fetches: BTreeMap<Content, (u64, DropGuard)>,
    next_fetch: u64,
    /// The zero of the engine's clock.
    start: Instant,
    handle: Handle,
    context: Context,
}

/// Also when the thread panics. Until this, the folder cannot be opened again.
impl Drop for Driver {
    fn drop(&mut self) {
        self.folder.close();
        // Nobody has to connect for it any more.
        self.context.changed.send_replace(());
    }
}

impl Driver {
    fn run(mut self, mut inbox: mpsc::Receiver<Command>) {
        let handle = self.handle.clone();
        while let Some(command) = handle.block_on(self.next(&mut inbox)) {
            // The engine may know things now that are not on disk. The folder has to be opened
            // again, and until then, every call on it fails.
            if let Err(error) = self.act(command).and_then(|()| self.count_purges()) {
                error!(folder = %self.folder.id(), %error, "the folder is closed");
                break;
            }
        }
    }

    async fn next(&self, inbox: &mut mpsc::Receiver<Command>) -> Option<Command> {
        let tick = async {
            match self.engine.wake_at() {
                Some(at) => sleep_until(self.start + Duration::from_millis(at)).await,
                None => std::future::pending().await,
            }
        };
        select! {
            () = self.context.cancel.cancelled() => None,
            command = inbox.recv() => command,
            () = tick => Some(Command::Event(Event::Tick)),
        }
    }

    fn act(&mut self, command: Command) -> Result<(), IndexError> {
        match command {
            Command::Up(link, device, outbox) => {
                self.links.insert(link, outbox);
                self.step(Event::Up(link, device))
            }
            Command::Event(event) => self.step(event),
            Command::Fetched(number, content, result) => {
                // The engine only knows of the last try.
                if self
                    .fetches
                    .get(&content)
                    .is_none_or(|(last, _)| *last != number)
                {
                    return Ok(());
                }
                self.fetches.remove(&content);
                self.step(Event::Fetched(content, result))
            }
            Command::View(view) => {
                view(&self.engine);
                Ok(())
            }
            Command::Write {
                write,
                is_last_try,
                reply,
            } => {
                if is_last_try {
                    self.engine.stop_waiting();
                }
                let result = match self.engine.write(wall_ms(), *write) {
                    Ok((id, effects)) => {
                        self.run_effects(effects)?;
                        self.folder.0.changes.send_modify(|n| *n += 1);
                        Ok(id)
                    }
                    Err(WriteError::Draft(error)) => Err(error),
                    Err(WriteError::Store(error)) => return Err(error),
                };
                // Whoever asked may have gone.
                let _ = reply.send(result);
                Ok(())
            }
            Command::Change(change) => {
                let has_waited = Instant::now() >= self.folder.0.write_at;
                let now = Now {
                    wall_ms: wall_ms(),
                    may_write: has_waited || self.engine.has_heard_from_all(),
                };
                let before = self.engine.state().op_count();
                let effects = change(&mut self.engine, now)?;
                self.run_effects(effects)?;
                if self.engine.state().op_count() != before {
                    self.folder.0.changes.send_modify(|n| *n += 1);
                }
                Ok(())
            }
        }
    }

    /// Tells the folder of new purges, which starts a collection. First it stops fetching what they
    /// purged, so that no more of it comes after that collection (spec §4.8).
    fn count_purges(&mut self) -> Result<(), IndexError> {
        let count = self.engine.state().purged().len();
        if *self.folder.0.purges.borrow() == count {
            return Ok(());
        }
        let state = self.engine.state();
        let fetches = self.fetches.keys().copied();
        let purged: Vec<_> = fetches.filter(|content| state.is_purged(content)).collect();
        for content in purged {
            // Without its guard, the fetch ends and says nothing, so the engine hears it here.
            self.fetches.remove(&content);
            self.step(Event::Fetched(content, Fetched::Nothing))?;
        }
        self.folder.0.purges.send_replace(count);
        Ok(())
    }

    fn step(&mut self, event: Event) -> Result<(), IndexError> {
        let is_news = !matches!(event, Event::Tick | Event::Msg(_, Msg::Ack));
        let has_members = matches!(event, Event::Members(_));
        if let Event::Down(link) = event {
            self.links.remove(&link);
        }
        let effects = self.step_engine(event)?;
        if has_members {
            let members = self.engine.state().members().clone();
            self.folder.0.members.send_replace(members);
            self.context.changed.send_replace(());
        }
        self.run_effects(effects)?;
        if is_news {
            self.folder.0.changes.send_modify(|n| *n += 1);
        }
        Ok(())
    }

    fn step_engine(&mut self, event: Event) -> Result<Vec<Effect>, IndexError> {
        let effects = self.engine.step(self.now(), event)?;
        let ready = self.engine.ready();
        self.folder.0.ready.send_if_modified(|before| {
            let has_changed = *before != ready;
            *before = ready;
            has_changed
        });
        Ok(effects)
    }

    fn now(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }

    fn run_effects(&mut self, effects: Vec<Effect>) -> Result<(), IndexError> {
        let mut effects = VecDeque::from(effects);
        while let Some(effect) = effects.pop_front() {
            match effect {
                Effect::Send(link, msg) => {
                    let outbox = self.links.get(&link);
                    if outbox.is_some_and(|outbox| outbox.try_send(msg).is_err()) {
                        debug!(?link, "a peer does not read what we send");
                        self.links.remove(&link);
                        effects.extend(self.step_engine(Event::Down(link))?);
                    }
                }
                // Without its sender, the session ends.
                Effect::Close(link) => drop(self.links.remove(&link)),
                Effect::Fetch {
                    content,
                    priority,
                    writers,
                } => self.fetch(content, priority, writers),
            }
        }
        Ok(())
    }

    fn fetch(&mut self, content: Content, priority: Priority, writers: BTreeSet<DeviceId>) {
        let (folder, number) = (self.folder.clone(), self.next_fetch);
        let fetch = async move {
            let fetched = match folder.fetch(&content, false, priority, &writers).await {
                Ok(fetched) => fetched,
                Err(error) => match error.bad_record() {
                    Some(bad) => {
                        warn!(folder = %folder.id(), %error, "a file can never be put together");
                        Fetched::Bad(bad)
                    }
                    None => {
                        warn!(folder = %folder.id(), %error, "cannot fetch a file");
                        Fetched::Nothing
                    }
                },
            };
            let _ = folder
                .send(Command::Fetched(number, content, fetched))
                .await;
        };
        let cancel = self.context.cancel.child_token();
        let fetch = cancel.clone().run_until_cancelled_owned(fetch);
        self.context.tasks.spawn_on(fetch, &self.handle);
        // This ends the last try, if there is one.
        self.fetches.insert(content, (number, cancel.drop_guard()));
        self.next_fetch += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A peer cannot make a folder hold more records than the protocol allows, nor more than
    /// `FOUND_BYTES` of them at once.
    #[tokio::test]
    async fn records_from_peers_are_bounded() {
        let (inbox, mut found) = Inbox::new();
        let peer = DeviceId([2; 32]);
        let record = |len: usize| Bytes::from(vec![1u8; len]);
        assert!(!inbox.offer(peer, Vec::new()));
        assert!(!inbox.offer(peer, vec![record(1); MAX_RECORDS + 1]));
        assert!(!inbox.offer(peer, vec![record(MAX_RECORD + 1)]));
        assert!(inbox.offer(peer, vec![record(MAX_RECORD); MAX_RECORDS]));
        let part = MAX_RECORD * MAX_RECORDS;
        let mut taken = 1;
        while inbox.offer(peer, vec![record(MAX_RECORD); MAX_RECORDS]) {
            taken += 1;
        }
        assert_eq!(taken, FOUND_BYTES / part);
        // Once one is read, there is room for one more.
        let (from, list) = found.recv().await.unwrap();
        assert_eq!((from, list.len()), (peer, MAX_RECORDS));
        assert!(inbox.offer(peer, vec![record(MAX_RECORD); MAX_RECORDS]));
        assert!(!inbox.offer(peer, vec![record(1)]));
    }
}
