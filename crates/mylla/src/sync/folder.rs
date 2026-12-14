//! One open folder: its engine, and the streams about it.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use iroh::endpoint::{RecvStream, SendStream};
use mylla_core::{
    chunk::Content,
    engine::{Effect, Engine, Event, Fetched, Link, WriteError},
    id::{DeviceId, FolderId, OpId},
    member::MemberSet,
    op::DeviceKey,
    proto::{MAX_MSG, Msg, Priority},
    state::{DraftError, LocalWrite},
};
use tokio::{
    runtime::Handle,
    select,
    sync::{Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout_at},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{debug, error, warn};

use super::{
    SyncError,
    fetch::{self, Source},
    peers::Peers,
    wire::{self, WireError},
};
use crate::{
    index::{Index, IndexError},
    store::{ContentStore, StoreError},
};

/// A file up to this size goes before larger ones.
const SMALL: u64 = 1024 * 1024;
/// How many files by one device to fetch at a time, whoever sends them. If nobody does, only the
/// files of that device have to wait.
fn at_a_time(priority: Priority) -> usize {
    match priority {
        Priority::Old => 4,
        Priority::Large => 2,
        Priority::Urgent => 16,
    }
}
/// Messages that a peer has not read yet. The engine sends fewer, unless the peer asks for more than
/// it reads. Then the stream ends.
const OUTBOX: usize = 64;
const COMMANDS: usize = 64;
/// How long a write waits for ops of this device that a peer has.
const CATCH_UP: Duration = Duration::from_secs(10);
/// Ops go before all blobs.
const OPS_FIRST: i32 = Priority::Urgent as i32 + 1;

/// A folder that is being kept the same on all its devices. Cheap to clone.
#[derive(Clone)]
pub struct Folder(Arc<Shared>);

struct Shared {
    id: FolderId,
    store: Arc<dyn ContentStore>,
    peers: Arc<Peers>,
    commands: mpsc::Sender<Command>,
    members: watch::Sender<MemberSet>,
    changes: watch::Sender<u64>,
    /// When the first write no longer waits for what other devices have.
    write_at: Instant,
    cancel: CancellationToken,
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
    Write(Box<LocalWrite>, oneshot::Sender<Result<OpId, DraftError>>),
    View(View),
}

type View = Box<dyn FnOnce(&Engine<Index>) + Send>;

impl Folder {
    pub(super) async fn open(
        index: Index,
        store: Arc<dyn ContentStore>,
        mut context: Context,
    ) -> Result<Self, SyncError> {
        context.cancel = context.cancel.child_token();
        let key = context.key.clone();
        let load = move || Ok::<_, IndexError>(Engine::new(index.load()?, index, key));
        let engine = context.tasks.spawn_blocking(load).await;
        let engine = engine.map_err(|_| SyncError::Closed)??;
        let (commands, inbox) = mpsc::channel(COMMANDS);
        let folder = Self(Arc::new(Shared {
            id: engine.state().genesis().id(),
            store,
            peers: context.peers.clone(),
            commands,
            members: watch::Sender::new(engine.state().members().clone()),
            changes: watch::Sender::new(0),
            write_at: Instant::now() + context.first_write_wait,
            cancel: context.cancel.clone(),
        }));
        let driver = Driver {
            folder: folder.clone(),
            engine,
            links: BTreeMap::new(),
            turns: BTreeMap::new(),
            start: Instant::now(),
            handle: Handle::current(),
            context: context.clone(),
        };
        context.tasks.spawn_blocking(move || driver.run(inbox));
        Ok(folder)
    }

    /// Stops the engine, which releases the index.
    pub(super) fn close(&self) {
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

    /// Changes whenever there may be something new to [`view`](Self::view).
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.0.changes.subscribe()
    }

    /// Reads something from the engine, between two steps of it. Keep it short.
    pub async fn view<T: Send + 'static>(
        &self,
        view: impl FnOnce(&Engine<Index>) -> T + Send + 'static,
    ) -> Result<T, SyncError> {
        let (tx, rx) = oneshot::channel();
        let view: View = Box::new(move |engine| drop(tx.send(view(engine))));
        self.send(Command::View(view)).await?;
        rx.await.map_err(|_| SyncError::Closed)
    }

    async fn send(&self, command: Command) -> Result<(), SyncError> {
        let sent = self.0.commands.send(command).await;
        sent.map_err(|_| SyncError::Closed)
    }

    /// Adds what was learned about members. The caller has checked that it is true.
    pub async fn add_members(&self, members: MemberSet) -> Result<(), SyncError> {
        self.send(Command::Event(Event::Members(members))).await?;
        self.view(|_| ()).await
    }

    /// Makes an op of a change on this device, and sends it to all peers.
    ///
    /// Import the content into the [`store`](Self::store) first. If it is not there, as can be with
    /// an older version, it is fetched, and without it there is no op.
    pub async fn write(&self, write: LocalWrite) -> Result<OpId, SyncError> {
        if let Some(content) = write.kind.content()
            && !self.0.store.missing(content).await?.is_empty()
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
            let (tx, rx) = oneshot::channel();
            changes.mark_unchanged();
            self.send(Command::Write(Box::new(write.clone()), tx))
                .await?;
            match rx.await.map_err(|_| SyncError::Closed)? {
                Err(DraftError::Behind) if Instant::now() < deadline => {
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
            _ = members.wait_for(|members| !members.is_member(device)) => {}
            () = self.0.cancel.cancelled() => {}
        }
    }

    fn has_member(&self, device: DeviceId) -> bool {
        self.0.members.borrow().is_member(device)
    }

    /// The devices to connect to for this folder.
    pub(super) fn devices(&self) -> Vec<DeviceId> {
        match self.is_closed() {
            true => Vec::new(),
            false => self.0.members.borrow().devices().collect(),
        }
    }

    /// Returns a whole file, if it is not larger than `max`. What is missing or damaged is fetched
    /// from the connected devices.
    pub async fn read(&self, content: &Content, max: u64) -> Result<Bytes, SyncError> {
        match self.0.store.read(content, max).await {
            Err(StoreError::Missing(_) | StoreError::Content(_)) => {}
            file => return Ok(file?),
        }
        self.repair(content).await?;
        Ok(self.0.store.read(content, max).await?)
    }

    /// Fetches what is missing or damaged of a file. Reads all of it to find out.
    ///
    /// Goes on for as long as anything comes. A device that does not answer holds this up for 10 to
    /// 20 seconds, or for up to a minute if it stops in the middle of a chunk.
    pub async fn repair(&self, content: &Content) -> Result<(), SyncError> {
        let from = self.0.peers.devices();
        let fetched = self.fetch(content, true, Priority::Urgent, &from);
        match fetched.await? {
            Fetched::All => Ok(()),
            Fetched::Some | Fetched::Nothing => Err(SyncError::NotThere),
        }
    }

    async fn fetch(
        &self,
        content: &Content,
        repair: bool,
        priority: Priority,
        from: &[DeviceId],
    ) -> Result<Fetched, StoreError> {
        let Shared {
            id, store, peers, ..
        } = &*self.0;
        let from = from.iter().filter(|device| self.has_member(**device));
        let mut from: Vec<_> = from.filter_map(|device| peers.requests(*device)).collect();
        from.sort_by_key(|(_, requests)| requests.is_slow());
        let sources = from.into_iter().map(|(connection, requests)| {
            Arc::new(fetch::Peer {
                connection,
                requests,
                folder: *id,
                priority,
            }) as Arc<dyn Source>
        });
        fetch::fetch(&**store, content, repair, &sources.collect::<Vec<_>>()).await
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
        let write = async {
            while let Some(msg) = outbox.recv().await {
                wire::write(&mut to, &msg, MAX_MSG).await?;
            }
            Ok(())
        };
        let read = async {
            loop {
                let msg = wire::read(&mut from, MAX_MSG).await?;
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

/// Runs the engine on a thread of its own, since the index waits for the disk.
struct Driver {
    folder: Folder,
    engine: Engine<Index>,
    links: BTreeMap<Link, mpsc::Sender<Msg>>,
    /// Who may fetch a file now, for each device that wrote files.
    turns: BTreeMap<(DeviceId, Priority), Arc<Semaphore>>,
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
            if let Err(error) = self.act(command) {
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
            Command::View(view) => {
                view(&self.engine);
                Ok(())
            }
            Command::Write(write, reply) => {
                let now = SystemTime::now().duration_since(UNIX_EPOCH);
                let now = now.map_or(0, |now| now.as_millis() as i64);
                let result = match self.engine.write(now, *write) {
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
        }
    }

    fn step(&mut self, event: Event) -> Result<(), IndexError> {
        let is_news = !matches!(event, Event::Tick | Event::Msg(_, Msg::Ack));
        let has_members = matches!(event, Event::Members(_));
        if let Event::Down(link) = event {
            self.links.remove(&link);
        }
        let effects = self.engine.step(self.now(), event)?;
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
                        effects.extend(self.engine.step(self.now(), Event::Down(link))?);
                    }
                }
                // Without its sender, the session ends.
                Effect::Close(link) => drop(self.links.remove(&link)),
                Effect::Fetch {
                    content,
                    by,
                    is_old,
                    from,
                } => {
                    let priority = match is_old {
                        true => Priority::Old,
                        false if content.size <= SMALL => Priority::Urgent,
                        false => Priority::Large,
                    };
                    self.fetch(content, by, priority, from);
                }
            }
        }
        Ok(())
    }

    fn fetch(&mut self, content: Content, by: DeviceId, priority: Priority, from: Vec<DeviceId>) {
        let turns = self.turns.entry((by, priority));
        let turns = turns.or_insert_with(|| Arc::new(Semaphore::new(at_a_time(priority))));
        let (turns, folder) = (turns.clone(), self.folder.clone());
        let fetch = async move {
            let _turn = turns.acquire().await;
            let fetched = folder.fetch(&content, false, priority, &from).await;
            let fetched = fetched.unwrap_or_else(|error| {
                warn!(folder = %folder.id(), %error, "cannot fetch a file");
                Fetched::Nothing
            });
            let event = Event::Fetched(content, fetched);
            let _ = folder.send(Command::Event(event)).await;
        };
        let cancel = self.context.cancel.clone();
        let fetch = cancel.run_until_cancelled_owned(fetch);
        self.context.tasks.spawn_on(fetch, &self.handle);
    }
}
