//! Keeps the folders of this device the same as on their other devices, over iroh.
//!
//! Two devices have one connection for all folders that they share. Each folder has a stream for
//! ops, and each blob comes on a stream of its own. Every stream names its folder, and the device
//! must be a member of it (decision D10).

mod endpoint;
mod fetch;
mod folder;
mod peers;
mod upkeep;
mod wire;

use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, Watcher,
    address_lookup::memory::MemoryLookup,
    endpoint::{ConnectOptions, Connection, RecvStream, SendStream},
};
use mylla_core::{
    engine::Link,
    id::{DeviceId, FolderId},
    op::DeviceKey,
    proto::{ALPN, MAX_MSG, Msg, OLD_ALPNS, Open},
    state::DraftError,
};
use tokio::{
    select,
    sync::watch,
    time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{debug, warn};

pub(crate) use self::folder::{CATCH_UP, Now};
use self::{
    folder::Context,
    peers::{DONE, OLD, OLD_REASON, Peers, REFUSED, device},
};
pub use self::{folder::Folder, upkeep::Scrubbed};
use crate::{
    config::{Config, Server},
    index::{Index, IndexError},
    store::{ContentStore, StoreError},
};

/// How long a device may take to connect, or to say what a stream is for.
const PATIENCE: Duration = Duration::from_secs(30);
/// The wait before we try to reach a device again. It doubles up to the longest, and starts again
/// after a connection that lasted longer than that.
const FIRST_RETRY: Duration = Duration::from_millis(250);
const LAST_RETRY: Duration = Duration::from_secs(30);
/// How often to ask a connected device about the folders that it did not share the last time. It
/// may have learned since that we are a member.
const ASK_AGAIN: Duration = Duration::from_secs(5);
/// How often to try to tell a device that it was removed, on one connection.
const TELL_TRIES: usize = 5;
/// How long a connection from a device that was removed from every folder that it shares with us
/// stays open: long enough to tell it, and no longer, whatever it does.
const TELLING: Duration = match cfg!(test) {
    true => Duration::from_secs(1),
    false => Duration::from_secs(60),
};

#[derive(Debug, thiserror::Error)]
pub enum SyncError {
    #[error("cannot open the network endpoint: {0}")]
    Endpoint(String),
    #[error("this folder is already open")]
    AlreadyOpen,
    #[error("the folder is closed")]
    Closed,
    #[error("no connected device has all of this file")]
    NotThere,
    #[error("the folder's owner purged this content")]
    Purged,
    #[error(transparent)]
    Draft(#[from] DraftError),
    #[error(transparent)]
    Index(#[from] IndexError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// This device on the network. When it is dropped, all its folders are closed, but
/// [`close`](Self::close) also waits for that.
pub struct Node(Arc<Shared>);

struct Shared {
    endpoint: Endpoint,
    /// Addresses that we were told.
    known: MemoryLookup,
    /// The relay of our own, if there is one.
    server: Mutex<Option<Server>>,
    folders: Mutex<BTreeMap<FolderId, Folder>>,
    /// For the number of the next stream about a folder.
    links: AtomicU64,
    context: Context,
}

impl Node {
    pub async fn start(key: DeviceKey, config: &Config) -> Result<Self, SyncError> {
        let known = MemoryLookup::new();
        let endpoint = endpoint::bind(&key, config, known.clone()).await?;
        let context = Context {
            peers: Arc::new(Peers::new(key.id())),
            first_write_wait: config.first_write_wait(),
            key,
            changed: watch::Sender::new(()),
            cancel: CancellationToken::new(),
            tasks: TaskTracker::new(),
        };
        let shared = Arc::new(Shared {
            endpoint,
            known,
            server: Mutex::new(config.server()),
            folders: Mutex::default(),
            links: AtomicU64::new(0),
            context,
        });
        shared.spawn(shared.clone().accept());
        shared.spawn(shared.clone().keep_connected());
        Ok(Self(shared))
    }

    pub fn id(&self) -> DeviceId {
        self.0.context.key.id()
    }

    /// Where other devices can reach this one.
    pub fn address(&self) -> EndpointAddr {
        self.0.endpoint.addr()
    }

    /// Tells this device where another one can be reached, if there is no server to ask.
    pub fn add_address(&self, address: EndpointAddr) {
        self.0.known.add_endpoint_info(address);
        // Whoever was looking for it can stop waiting.
        self.0.context.changed.send_replace(());
    }

    /// The relay of our own, if there is one.
    pub fn server(&self) -> Option<Server> {
        let server = self.0.server.lock();
        server.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Uses a relay of our own from now on, instead of what it used. For the same relay with
    /// another token, that takes a new start: the endpoint keeps the connection that it has.
    pub async fn use_server(&self, server: Server) {
        let endpoint = &self.0.endpoint;
        let mut before = RelayMode::Default.relay_map().urls::<Vec<_>>();
        before.extend(self.server().map(|server| server.url));
        before.retain(|url| *url != server.url);
        endpoint
            .insert_relay(server.url.clone(), Arc::new(server.config()))
            .await;
        for url in before {
            endpoint.remove_relay(&url).await;
        }
        let mut now = self.0.server.lock().unwrap_or_else(PoisonError::into_inner);
        *now = Some(server);
    }

    /// Why this device cannot use the relay of our own, if so. Other devices may then not reach it.
    pub fn relay_problem(&self) -> Option<String> {
        let url = &self.server()?.url;
        let relays = self.0.endpoint.home_relay_status().get();
        let Some(relay) = relays.iter().find(|relay| relay.url() == url) else {
            return Some(format!("the relay {url} has not answered yet"));
        };
        if relay.is_connected() {
            return None;
        }
        if relay.auth_denied_reason().is_some() {
            return Some(format!(
                "the relay {url} does not let this device in: check relay_token in config.toml"
            ));
        }
        let error = relay.last_error()?;
        Some(format!("cannot connect to the relay {url}: {error}"))
    }

    /// Devices that we have a connection to now.
    pub fn connected(&self) -> Vec<DeviceId> {
        let peers = &self.0.context.peers;
        let mut devices = peers.devices();
        devices.retain(|device| peers.get(*device).is_some());
        devices
    }

    /// Starts to sync a folder.
    pub async fn open_folder(
        &self,
        index: Index,
        store: Arc<dyn ContentStore>,
    ) -> Result<Folder, SyncError> {
        self.open_folder_keeping(index, store, None).await
    }

    /// The same, for a folder that keeps only the content that was replaced at `cutoff` or later, in
    /// milliseconds since 1970, and that of every head (spec §4.8).
    pub async fn open_folder_keeping(
        &self,
        index: Index,
        store: Arc<dyn ContentStore>,
        cutoff: Option<i64>,
    ) -> Result<Folder, SyncError> {
        let folder = Folder::open(index, store, self.0.context.clone(), cutoff).await?;
        {
            let mut folders = self.0.folders();
            let open = folders.get(&folder.id());
            // The index is locked while it is open, so this is another copy of the folder.
            if open.is_some_and(|open| !open.is_closed()) {
                folder.close();
                return Err(SyncError::AlreadyOpen);
            }
            folders.insert(folder.id(), folder.clone());
        }
        self.0.context.changed.send_replace(());
        Ok(folder)
    }

    /// Whether the connection to a device goes through a relay. `None` if there is none, or if no
    /// path has been chosen yet.
    pub fn is_relayed(&self, device: DeviceId) -> Option<bool> {
        let connection = self.0.context.peers.get(device)?;
        let paths = connection.paths();
        let selected = paths.iter().find(|path| path.is_selected());
        selected.map(|path| path.is_relay())
    }

    /// Ends all connections and closes all folders. After this, their indexes and stores can be
    /// opened again.
    pub async fn close(self) {
        self.shutdown().await;
    }

    /// The same as [`close`](Self::close), for an owner that cannot give the node away.
    pub async fn shutdown(&self) {
        let Context { cancel, tasks, .. } = &self.0.context;
        cancel.cancel();
        self.0.endpoint.close().await;
        tasks.close();
        tasks.wait().await;
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.0.context.cancel.cancel();
    }
}

impl Shared {
    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        let Context { cancel, tasks, .. } = &self.context;
        tasks.spawn(cancel.clone().run_until_cancelled_owned(task));
    }

    fn folders(&self) -> MutexGuard<'_, BTreeMap<FolderId, Folder>> {
        self.folders.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The folders that the device is a member of, as far as we know.
    fn shared_with(&self, device: DeviceId) -> Vec<Folder> {
        let folders = self.folders();
        let shared = folders.values().filter(|folder| folder.is_for(device));
        shared.cloned().collect()
    }

    /// The folders that the device was removed from, with what tells it so.
    fn removed_from(&self, device: DeviceId) -> Vec<(FolderId, Vec<Bytes>)> {
        let folders = self.folders();
        let removed = folders.values().filter(|folder| !folder.is_for(device));
        let told = removed.filter_map(|folder| Some((folder.id(), folder.removal_of(device)?)));
        told.collect()
    }

    /// Tells a device that it was removed from a folder, as it may not know: it gets the
    /// removals on a stream of their own, as if they came in a session about the folder. It may
    /// still have a session about the folder that ends, and refuse a second one until then.
    async fn tell(connection: Connection, folder: FolderId, removals: Vec<Bytes>) {
        for _ in 0..TELL_TRIES {
            let told = timeout(PATIENCE, tell(&connection, folder, removals.clone())).await;
            match told {
                Ok(Ok(())) => return,
                Ok(Err(error)) => {
                    debug!(%folder, %error, "cannot tell a device that it was removed")
                }
                Err(_) => debug!(%folder, "a device took too long to hear that it was removed"),
            }
            sleep(FIRST_RETRY * 4).await;
        }
    }

    async fn accept(self: Arc<Self>) {
        while let Some(incoming) = self.endpoint.accept().await {
            let shared = self.clone();
            self.spawn(async move {
                match timeout(PATIENCE, incoming).await {
                    Ok(Ok(connection)) => shared.serve(connection, false).await,
                    Ok(Err(error)) => debug!(%error, "a device could not connect"),
                    Err(_) => debug!("a device took too long to connect"),
                }
            });
        }
    }

    /// Looks after one connection until it ends.
    async fn serve(self: Arc<Self>, connection: Connection, is_dialed: bool) {
        let device = device(&connection);
        if connection.alpn() != ALPN {
            // Only a member is told why, and only a member is worth a warning. Anyone else could
            // fill the log with it.
            if self.shared_with(device).is_empty() {
                return connection.close(REFUSED, b"");
            }
            let alpn = String::from_utf8_lossy(connection.alpn());
            warn!(%device, %alpn, "the device runs an older Mylla, which cannot sync with this one");
            return connection.close(OLD, OLD_REASON);
        }
        let mut changed = self.context.changed.subscribe();
        // The folders that have a stream on this connection.
        let sessions = Arc::new(Mutex::new(BTreeSet::new()));
        let mut ask_again = interval(ASK_AGAIN);
        ask_again.set_missed_tick_behavior(MissedTickBehavior::Delay);
        self.context.peers.add(connection.clone(), is_dialed);
        debug!(%device, is_dialed, "connected");
        // The folders that the device has been told that it was removed from.
        let mut told = BTreeSet::new();
        // When to let it go, once it shares nothing more with us.
        let mut let_go = None;
        let reason = loop {
            let removed = self.removed_from(device);
            let shares = !self.shared_with(device).is_empty();
            if !shares && removed.is_empty() {
                break REFUSED;
            }
            let_go = match shares {
                true => None,
                false => let_go.or_else(|| Some(Instant::now() + TELLING)),
            };
            for (folder, removals) in removed {
                if told.insert(folder) {
                    self.spawn(Self::tell(connection.clone(), folder, removals));
                }
            }
            select! {
                streams = connection.accept_bi() => match streams {
                    Ok((to, from)) => {
                        let shared = self.clone();
                        self.spawn(shared.answer(device, sessions.clone(), to, from));
                    }
                    Err(error) => {
                        debug!(%device, %error, "disconnected");
                        break DONE;
                    }
                },
                _ = changed.changed() => ask_again.reset_immediately(),
                () = sleep_until(let_go.unwrap_or_else(Instant::now)), if let_go.is_some() => {
                    debug!(%device, "letting a device that was removed go");
                    break REFUSED;
                }
                // One side is enough, and this is the one that surely knows the other.
                _ = ask_again.tick(), if is_dialed => {
                    for folder in self.shared_with(device) {
                        if let Some(session) = Session::start(&sessions, folder) {
                            let link = self.next_link();
                            self.spawn(session.ask(link, connection.clone()));
                        }
                    }
                }
            }
        };
        self.context.peers.remove(&connection);
        connection.close(reason, b"");
    }

    fn next_link(&self) -> Link {
        Link(self.links.fetch_add(1, Ordering::Relaxed))
    }

    /// Does what a stream that the device has opened is for.
    async fn answer(
        self: Arc<Self>,
        device: DeviceId,
        sessions: Arc<Mutex<BTreeSet<FolderId>>>,
        mut to: SendStream,
        mut from: RecvStream,
    ) {
        let open = timeout(PATIENCE, wire::read::<Open>(&mut from, wire::MAX_OPEN)).await;
        let folder = match &open {
            Ok(Ok(open)) => self.folders().get(&open.folder()).cloned(),
            _ => None,
        };
        // A device that was removed and asks about the folder learns that, and nothing else.
        if let (Ok(Ok(Open::Folder(_))), Some(folder)) = (&open, &folder)
            && !folder.is_for(device)
            && let Some(removals) = folder.removal_of(device)
        {
            let told = timeout(PATIENCE, send_removals(to, from, removals)).await;
            if let Ok(Err(error)) = told {
                debug!(%device, %error, "cannot tell a device that it was removed");
            }
            return;
        }
        // We look at this for each blob, and stop in the middle of one, so that a device that was
        // removed gets no more of them.
        let folder = folder.filter(|folder| folder.is_for(device));
        match (open, folder) {
            (Ok(Ok(Open::Folder(_))), Some(folder)) => {
                // With many streams for one folder, a device could use up our memory.
                if let Some(session) = Session::start(&sessions, folder) {
                    return session.run(self.next_link(), device, to, from).await;
                }
            }
            (Ok(Ok(Open::Blob { priority, .. })), Some(folder)) => {
                let _ = to.set_priority(priority as i32);
                select! {
                    sent = folder.store().serve(to, from) => if let Err(error) = sent {
                        debug!(%device, %error, "a blob was not sent");
                    },
                    () = folder.until_not_for(device) => {}
                }
                return;
            }
            _ => {}
        }
        let _ = to.reset(REFUSED);
        let _ = from.stop(REFUSED);
    }

    /// Has a task for each device that we share a folder with.
    async fn keep_connected(self: Arc<Self>) {
        let mut devices = BTreeMap::new();
        let mut changed = self.context.changed.subscribe();
        loop {
            let mut wanted: BTreeSet<_> =
                self.folders().values().flat_map(Folder::devices).collect();
            wanted.remove(&self.context.key.id());
            devices.retain(|device, _| wanted.contains(device));
            for device in wanted {
                if let Entry::Vacant(entry) = devices.entry(device) {
                    let cancel = self.context.cancel.child_token();
                    entry.insert(cancel.clone().drop_guard());
                    let shared = self.clone();
                    let dial = async move {
                        cancel
                            .run_until_cancelled(shared.keep_dialing(device))
                            .await;
                    };
                    self.spawn(dial);
                }
            }
            if changed.changed().await.is_err() {
                return;
            }
        }
    }

    /// Connects to a device, and again whenever the connection is lost.
    async fn keep_dialing(self: Arc<Self>, device: DeviceId) {
        let Ok(id) = EndpointId::from_bytes(&device.0) else {
            return debug!(%device, "not a key that can connect");
        };
        let mut changed = self.context.changed.subscribe();
        let mut wait = FIRST_RETRY;
        loop {
            let start = Instant::now();
            let connection = match self.context.peers.get(device) {
                // It has connected to us.
                Some(connection) => Some(connection),
                None => match timeout(PATIENCE, dial(&self.endpoint, id)).await {
                    Ok(Ok(connection)) => {
                        self.spawn(self.clone().serve(connection.clone(), true));
                        Some(connection)
                    }
                    Ok(Err(error)) => {
                        debug!(%device, %error, "cannot connect");
                        None
                    }
                    Err(_) => None,
                },
            };
            if let Some(connection) = connection {
                // It may not know yet that we are a member, and end it at once.
                connection.closed().await;
                if start.elapsed() > LAST_RETRY {
                    wait = FIRST_RETRY;
                }
            }
            // Not all at once, when a device that many others look for comes back.
            let jitter = rand::random_range(0.5..1.5);
            select! {
                () = sleep(wait.mul_f64(jitter)) => wait = (wait * 2).min(LAST_RETRY),
                _ = changed.changed() => wait = FIRST_RETRY,
            }
        }
    }
}

/// Sends a device the removals of it from a folder, on a stream about the folder.
async fn tell(
    connection: &Connection,
    folder: FolderId,
    removals: Vec<Bytes>,
) -> Result<(), wire::WireError> {
    let (to, from) = wire::open(connection, &Open::Folder(folder)).await?;
    send_removals(to, from, removals).await
}

/// Writes the removals, and waits until the device has them, or has refused them.
async fn send_removals(
    mut to: SendStream,
    _from: RecvStream,
    removals: Vec<Bytes>,
) -> Result<(), wire::WireError> {
    wire::write(&mut to, &Msg::Records(removals), MAX_MSG).await?;
    to.finish().map_err(|_| wire::WireError::Closed)?;
    match to.stopped().await {
        Ok(None) => Ok(()),
        _ => Err(wire::WireError::Closed),
    }
}

/// Connects to a device. It may speak only an older version of the protocol, and then
/// [`Shared::serve`] tells it why it is refused.
async fn dial(endpoint: &Endpoint, id: EndpointId) -> Result<Connection, String> {
    let old = OLD_ALPNS.iter().map(|alpn| alpn.to_vec()).collect();
    let options = ConnectOptions::new().with_additional_alpns(old);
    let connecting = endpoint.connect_with_opts(id, ALPN, options).await;
    let connection = connecting.map_err(|error| error.to_string())?.await;
    connection.map_err(|error| error.to_string())
}

/// A folder that has a stream on a connection. There is one at a time.
struct Session {
    folder: Folder,
    sessions: Arc<Mutex<BTreeSet<FolderId>>>,
}

impl Session {
    fn start(sessions: &Arc<Mutex<BTreeSet<FolderId>>>, folder: Folder) -> Option<Self> {
        let mut running = sessions.lock().unwrap_or_else(PoisonError::into_inner);
        running.insert(folder.id()).then(|| Self {
            folder,
            sessions: sessions.clone(),
        })
    }

    async fn ask(self, link: Link, connection: Connection) {
        let open = Open::Folder(self.folder.id());
        if let Ok((to, from)) = wire::open(&connection, &open).await {
            self.run(link, device(&connection), to, from).await;
        }
    }

    async fn run(self, link: Link, device: DeviceId, to: SendStream, from: RecvStream) {
        if let Err(error) = self.folder.session(link, device, to, from).await {
            debug!(%device, folder = %self.folder.id(), %error, "the stream ended");
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let mut running = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        running.remove(&self.folder.id());
    }
}

#[cfg(test)]
mod tests {
    use std::{io, net::Ipv4Addr, path::Path};

    use mylla_core::{
        id::OpId,
        member::{Member, MemberSet, Role},
        op::{Author, Genesis, OpKind, Precision},
        path::RelPath,
        state::LocalWrite,
    };

    use super::*;
    use crate::{config::Relay, store::MemStore};

    fn key(n: u8) -> DeviceKey {
        DeviceKey::from_bytes(&[n; 32])
    }

    fn genesis() -> Genesis {
        Genesis {
            v: 1,
            owner: key(1).id(),
            name: "notes".into(),
            nonce: [0; 16],
        }
    }

    async fn open(node: &Node, path: &Path) -> Result<Folder, SyncError> {
        // The thread of the folder may need a moment to end.
        let index = loop {
            match Index::open(path) {
                Err(IndexError::InUse) => sleep(Duration::from_millis(5)).await,
                index => break index?,
            }
        };
        node.open_folder(index, Arc::new(MemStore::default())).await
    }

    /// A folder closes itself if its index fails, or if there is a bug.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_folder_that_closed_can_be_opened_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.db");
        drop(Index::create(&path, &genesis()).unwrap());
        let node = Node::start(key(1), &Config::local()).await.unwrap();
        let folder = open(&node, &path).await.unwrap();
        folder.close();
        let again = open(&node, &path).await.unwrap();
        assert!(matches!(folder.view(|_| ()).await, Err(SyncError::Closed)));
        again.view(|_| ()).await.unwrap();

        let panicked = again.view(|_| panic!("this is part of the test")).await;
        assert!(matches!(panicked, Err::<(), _>(SyncError::Closed)));
        let again = open(&node, &path).await.unwrap();
        again.view(|_| ()).await.unwrap();
    }

    async fn write(folder: &Folder, name: &str) -> OpId {
        let content = folder.store().import(Box::new(io::empty()), false);
        let write = LocalWrite {
            kind: OpKind::Put {
                path: RelPath::parse(name).unwrap(),
                content: content.await.unwrap(),
            },
            base: Vec::new(),
            author: Author::default(),
            precision: Precision::Exact,
            why: None,
            reference: None,
        };
        folder.write(write).await.unwrap()
    }

    /// A device that is given a relay while it runs goes over to it, and others are told.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_relay_that_comes_while_it_runs_is_used() {
        const TOKEN: &str = "a token of at least 32 characters";
        let at = (Ipv4Addr::LOCALHOST, 0).into();
        let mut relays = Vec::new();
        for _ in 0..2 {
            let relay = mylla_relay::serve_plain(TOKEN, at).await.unwrap();
            let url = format!("http://{}", relay.http_addr().unwrap());
            let server = Server {
                url: url.parse().unwrap(),
                token: Some(TOKEN.into()),
            };
            relays.push((relay, server));
        }
        let [(_one, first), (_two, second)] = &relays[..] else {
            unreachable!()
        };
        let config = Config {
            relay: Relay::Url(first.url.clone()),
            relay_token: first.token.clone(),
            ..Config::local()
        };
        let node = Node::start(key(1), &config).await.unwrap();
        let uses = async |server: &Server| {
            let at_it = async {
                while node.relay_problem().is_some()
                    || node.address().relay_urls().next() != Some(&server.url)
                {
                    sleep(Duration::from_millis(20)).await;
                }
            };
            timeout(Duration::from_secs(20), at_it).await.unwrap();
        };
        uses(first).await;
        node.use_server(second.clone()).await;
        uses(second).await;
        assert_eq!(node.server().as_ref(), Some(second));
        node.close().await;
    }

    /// A device that was removed, and does not take it, cannot keep its connection open: it is let
    /// go once it has had time to hear.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_device_is_let_go() {
        let mut members = MemberSet::new(&genesis());
        let member = Member {
            role: Role::Writer,
            person: String::new(),
            agent: String::new(),
        };
        members.bind(key(2).id(), member);
        let mut devices = Vec::new();
        for n in [1, 2] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("index.db");
            drop(Index::create(&path, &genesis()).unwrap());
            let node = Node::start(key(n), &Config::local()).await.unwrap();
            let folder = open(&node, &path).await.unwrap();
            folder.add_members(members.clone()).await.unwrap();
            devices.push((node, folder, dir));
        }
        let [(a, folder, _), (b, _, _)] = &devices[..] else {
            unreachable!()
        };
        // Only the owner knows that the other was removed, and nobody here takes records.
        let mut removed = members.clone();
        removed.remove(key(2).id(), None);
        folder.set_removals(BTreeMap::from([(
            key(2).id(),
            vec![Bytes::from_static(b"r")],
        )]));
        folder.add_members(removed).await.unwrap();
        b.add_address(a.address());
        let connected = async {
            loop {
                if let Some(connection) = b.0.context.peers.get(a.id()) {
                    return connection;
                }
                sleep(Duration::from_millis(20)).await;
            }
        };
        let connection = timeout(Duration::from_secs(20), connected).await.unwrap();
        let closed = timeout(TELLING * 10, connection.closed()).await;
        assert!(closed.is_ok(), "the removed device was never let go");
    }

    /// Spec §4.2, step 4. Both devices go on running, and only one knows where the other one is.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_lost_connection_is_replaced() {
        let mut members = MemberSet::new(&genesis());
        for n in [1, 2] {
            let member = Member {
                role: Role::Writer,
                person: String::new(),
                agent: String::new(),
            };
            members.bind(key(n).id(), member);
        }
        let mut devices = Vec::new();
        for n in [1, 2] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("index.db");
            drop(Index::create(&path, &genesis()).unwrap());
            let node = Node::start(key(n), &Config::local()).await.unwrap();
            let folder = open(&node, &path).await.unwrap();
            folder.add_members(members.clone()).await.unwrap();
            devices.push((node, folder, dir));
        }
        let [(a, folder, _), (b, other, _)] = &devices[..] else {
            unreachable!()
        };
        a.add_address(b.address());

        let mut changes = other.changes();
        // Whichever side it is that ends the connection.
        for (i, side) in [a, b, a, b].into_iter().enumerate() {
            let op = write(folder, &format!("{i}.md")).await;
            let arrives = async {
                while !other
                    .view(move |e| e.state().op(&op).is_some())
                    .await
                    .unwrap()
                {
                    changes.changed().await.unwrap();
                }
            };
            let arrives = timeout(Duration::from_secs(20), arrives).await;
            arrives.unwrap_or_else(|_| panic!("{i}: it never came"));
            let device = [a.id(), b.id()].into_iter().find(|id| *id != side.id());
            let connection = side.0.context.peers.get(device.unwrap()).unwrap();
            connection.close(DONE, b"");
            connection.closed().await;
        }
    }
}
