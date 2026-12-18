//! The daemon: the folders of this device, each with its sync, its directory and its channel.
//!
//! Every folder has a directory of its own in the home directory, `folders/<id>/`, with its index,
//! its content store and `folder.toml`, which says where its files are and which channel it is
//! bound to.

mod channel;
mod export;
mod keys;
mod leases;
mod members;
mod ops;
mod pairing;
mod records;
mod send;
mod upkeep;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::future::join_all;
use mylla_core::{
    id::{DeviceId, FolderId},
    member::{Member, MemberSet, Role},
    op::{DeviceKey, Genesis},
};
use rand::random;
use rustix::fs::{FlockOperation, flock};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, task::spawn_blocking, time::sleep};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{debug, error, info, warn};

pub use self::ops::ApiError;
use self::ops::Reads;
use crate::{
    api::types::{self, FilesStatus, FolderStatus, JoinReply, ShareReply, Status},
    config::Settings,
    fs::{Mount, MountError, Options as MountOptions, Pending, Status as Files},
    identity,
    index::{Index, IndexError},
    invite::{self, Invitation},
    myllra::{self, Identity, Local, Myllra},
    pair::rendezvous::Rendezvous,
    send::{
        ShareManager,
        relay::{DEFAULT_MAX_BYTES, RelayStore},
        server::ShareServer,
    },
    store::IrohStore,
    sync::{Folder, Node},
    ticket::{Inviter, Ticket, is_channel},
    ui::UiServer,
};

const FOLDERS: &str = "folders";
const META: &str = "folder.toml";
const LOCK: &str = "daemon.lock";
/// Where the remains of folders that were not made in full are put.
const BROKEN: &str = "broken";
/// The name of the socket of the agent API in the home directory.
pub const SOCKET: &str = "api.sock";
/// How many files a session's last reads are kept for, over all sessions (decision D2).
const MAX_READS: usize = 10_000;
/// The longest wait before Myllra is asked again, after it failed.
const MAX_BACKOFF: Duration = Duration::from_secs(300);

#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error("another daemon runs with the home directory {0}")]
    Running(PathBuf),
    #[error(transparent)]
    Key(#[from] identity::KeyError),
    #[error(transparent)]
    Config(#[from] crate::config::ConfigError),
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Sync(#[from] crate::sync::SyncError),
    #[error(transparent)]
    Myllra(#[from] myllra::MyllraError),
}

/// How to start a daemon, besides its config file.
#[derive(Clone, Default)]
pub struct Options {
    /// A seed keeps folders without directories, for devices that are not always on.
    pub seed: bool,
    /// The Myllra handle of the agent that this daemon writes as. It comes before `MYLLRA_AGENT`
    /// and the config.
    pub agent: Option<String>,
    /// Use this Myllra instead of the one in the config. For tests.
    pub myllra: Option<Arc<dyn Myllra>>,
    /// With `myllra`, the server that `mylla login` would sign in to. For tests.
    pub myllra_url: Option<String>,
    /// Pair through this instead of a Myllra channel. For tests.
    pub rendezvous: Option<Arc<dyn Rendezvous>>,
    /// Decide what old content to keep as if it were this much later. For tests.
    pub ahead: Duration,
    /// Listen address for the `mylla send` HTTP share gateway. Overrides `share_listen` in config.
    pub share_listen: Option<std::net::SocketAddr>,
    /// Public base URL printed in `mylla send` links. Overrides `share_public_url` in config.
    pub share_public_url: Option<String>,
    /// Remote zero-knowledge share relay URL. Overrides `share_relay` in config.
    pub share_relay: Option<String>,
    /// Bearer token for `/v1/upload/...` (relay server & client). Overrides config & env.
    pub share_upload_token: Option<String>,
    /// Loopback port for the local Web UI (`mylla ui`). Overrides `ui_port` in config.
    pub ui_port: Option<u16>,
}

/// What `folder.toml` says.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Meta {
    /// The directory with the files. None on a seed.
    path: Option<PathBuf>,
    channel: Option<String>,
    /// The last message of the channel that was read.
    cursor: Option<i64>,
    /// Whether the folder's owner has bound itself in the channel, which shows that it is the
    /// folder's channel.
    #[serde(default)]
    vouched: bool,
    /// Where the devices that invited us were, in case no server can tell.
    #[serde(default)]
    inviters: Vec<Inviter>,
    /// How many days the content of a replaced version is kept, if not as the config says. Read
    /// when the folder opens.
    retention_days: Option<u64>,
    /// When the last scrub of the stored content ended, in milliseconds since 1970.
    scrubbed: Option<i64>,
}

/// A running daemon. Cheap to clone.
#[derive(Clone)]
pub struct Daemon(Arc<Inner>);

struct Inner {
    home: PathBuf,
    settings: Settings,
    seed: bool,
    /// Who this daemon writes as.
    me: Mutex<Identity>,
    /// Whether Myllra has said who we are. Until it has, this device does not bind itself in a
    /// channel, since a binding under another name would not count.
    is_known: AtomicBool,
    /// Why this device binds itself nowhere, if Myllra named another agent than the key is for.
    not_known: Mutex<Option<String>>,
    key: DeviceKey,
    myllra: Option<Arc<dyn Myllra>>,
    /// The Myllra server, for signing in in the browser. Not for channels in a directory.
    myllra_url: Option<String>,
    rendezvous: Option<Arc<dyn Rendezvous>>,
    /// See [`Options::ahead`].
    ahead: Duration,
    keys: keys::Keys,
    pairing: pairing::Pairing,
    node: Node,
    folders: Mutex<BTreeMap<FolderId, Arc<Open>>>,
    /// Held while a folder is shared or joined, so that two cannot take the same place.
    adding: tokio::sync::Mutex<()>,
    /// Held while a folder's stored content is scrubbed: one at a time.
    scrubbing: tokio::sync::Mutex<()>,
    /// Held while a folder is exported to Git, one at a time, or while one deletes content that it
    /// no longer keeps: an export reads what it saw here, even if a purge came since.
    exporting: tokio::sync::Mutex<()>,
    /// The folders that this device is pairing into, one pairing each.
    pairing_into: Mutex<BTreeSet<FolderId>>,
    reads: Mutex<Reads>,
    shares: Arc<ShareManager>,
    relay_store: Arc<RelayStore>,
    share_listen: Option<std::net::SocketAddr>,
    share_public_url: Option<String>,
    share_relay: Option<String>,
    share_upload_token: Option<String>,
    share_server: tokio::sync::Mutex<Option<ShareServer>>,
    ui_port: Option<u16>,
    ui_server: tokio::sync::Mutex<Option<UiServer>>,
    cancel: CancellationToken,
    tasks: TaskTracker,
    /// Held while the daemon runs.
    _lock: File,
}

/// An open folder.
struct Open {
    folder: Folder,
    genesis: Genesis,
    dir: PathBuf,
    meta: Mutex<Meta>,
    mount: tokio::sync::Mutex<Option<Mount>>,
    files: Mutex<Option<watch::Receiver<Files>>>,
    pending: Mutex<Option<Pending>>,
    /// Why the files are not taken care of, if the mount could not start.
    mount_error: Mutex<Option<String>>,
    channel_error: Mutex<Option<String>>,
    records: Mutex<records::Records>,
    /// Held while invitations are taken, so that two takes do not miss each other's.
    taking: tokio::sync::Mutex<()>,
    /// What Myllra last said about the leases on its files. Held while it is asked, so that one
    /// asks and the others wait for its answer.
    leases: tokio::sync::Mutex<leases::Known>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn private_dir(path: &Path) -> io::Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
}

impl Open {
    fn id(&self) -> FolderId {
        self.genesis.id()
    }

    fn meta(&self) -> Meta {
        lock(&self.meta).clone()
    }

    fn save_meta(&self, change: impl FnOnce(&mut Meta)) -> io::Result<()> {
        let mut meta = lock(&self.meta);
        change(&mut meta);
        write_meta(&self.dir, &meta)
    }
}

fn write_meta(dir: &Path, meta: &Meta) -> io::Result<()> {
    let text = toml::to_string(meta).map_err(io::Error::other)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    io::Write::write_all(&mut file, text.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist(dir.join(META))?;
    Ok(())
}

fn read_meta(dir: &Path) -> io::Result<Meta> {
    let text = fs::read_to_string(dir.join(META))?;
    toml::from_str(&text).map_err(io::Error::other)
}

impl Daemon {
    /// Starts the daemon with the home directory `home`, and opens its folders.
    pub async fn start(home: &Path, options: Options) -> Result<Self, StartError> {
        crate::install_crypto();
        let key = identity::device_key(home)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(home.join(LOCK))?;
        if flock(&lock, FlockOperation::NonBlockingLockExclusive).is_err() {
            return Err(StartError::Running(home.to_owned()));
        }
        let settings = Settings::load(home)?;
        let configured = Identity {
            agent: options
                .agent
                .clone()
                .or_else(|| myllra::env_var("MYLLRA_AGENT"))
                .or(settings.agent.clone())
                .unwrap_or_default(),
            person: settings.person.clone().unwrap_or_default(),
        };
        let (myllra, myllra_url) = match options.myllra {
            Some(myllra) => (Some(myllra), options.myllra_url),
            None => (
                connect(&settings, &configured, myllra::env_var)?,
                server(&settings, myllra::env_var),
            ),
        };
        let (me, is_known) = match &myllra {
            Some(myllra) => match myllra.me().await {
                Ok(me) => {
                    if !configured.agent.is_empty() && configured.agent != me.agent {
                        warn!("Myllra says that this is another agent; we go by Myllra");
                    }
                    identity::check_names(home, &me.agent, &me.person)?;
                    (me, true)
                }
                Err(error) => {
                    warn!(%error, "cannot ask Myllra who we are; we go by the config until it says");
                    (configured, false)
                }
            },
            None => (configured, false),
        };
        let node = Node::start(key.clone(), &settings.network()?).await?;
        info!(device = %key.id(), agent = %crate::text::shown(&me.agent), "started");
        // The home as the paths of folders are compared with it.
        let home = home.canonicalize()?;
        let shares = Arc::new(
            ShareManager::open(&home)
                .map_err(|e| StartError::Io(io::Error::other(e.to_string())))?,
        );
        let max_relay_bytes = settings.share_max_gib.map_or(DEFAULT_MAX_BYTES, |gib| {
            gib.saturating_mul(1024 * 1024 * 1024)
        });
        let relay_store = Arc::new(RelayStore::open(&home, max_relay_bytes));
        let share_listen = options.share_listen.or(settings.share_listen);
        let share_public_url = options
            .share_public_url
            .or_else(|| myllra::env_var("MYLLA_SHARE_URL"))
            .or_else(|| settings.share_public_url.clone());
        let share_relay = options
            .share_relay
            .or_else(|| myllra::env_var("MYLLA_SHARE_RELAY"))
            .or_else(|| settings.share_relay.clone());
        let share_upload_token = options
            .share_upload_token
            .or_else(|| myllra::env_var("MYLLA_SHARE_UPLOAD_TOKEN"))
            .or_else(|| settings.share_upload_token.clone());
        let ui_port = options.ui_port.or(settings.ui_port);
        let keys = keys::Keys::new(
            settings.passkey_rp_id()?,
            settings.passkey_port(),
            settings.passkey_link_lasts(),
        );
        let daemon = Self(Arc::new(Inner {
            home,
            settings,
            seed: options.seed,
            me: Mutex::new(me),
            is_known: AtomicBool::new(is_known),
            not_known: Mutex::default(),
            key,
            myllra,
            myllra_url,
            rendezvous: options.rendezvous,
            ahead: options.ahead,
            keys,
            pairing: pairing::Pairing::default(),
            node,
            folders: Mutex::default(),
            adding: tokio::sync::Mutex::default(),
            scrubbing: tokio::sync::Mutex::default(),
            exporting: tokio::sync::Mutex::default(),
            pairing_into: Mutex::default(),
            reads: Mutex::new(Reads::new(MAX_READS)),
            shares,
            relay_store,
            share_listen,
            share_public_url,
            share_relay,
            share_upload_token,
            share_server: tokio::sync::Mutex::default(),
            ui_port,
            ui_server: tokio::sync::Mutex::default(),
            cancel: CancellationToken::new(),
            tasks: TaskTracker::new(),
            _lock: lock,
        }));
        if let (Some(myllra), false) = (&daemon.0.myllra, is_known) {
            let (asker, myllra) = (daemon.clone(), myllra.clone());
            let cancel = daemon.0.cancel.clone();
            daemon.0.tasks.spawn(async move {
                cancel
                    .run_until_cancelled(asker.learn_who_we_are(myllra))
                    .await;
            });
        }
        let folders = daemon.0.home.join(FOLDERS);
        private_dir(&folders)?;
        for entry in fs::read_dir(&folders)? {
            let dir = entry?.path();
            let meta = match read_meta(&dir) {
                Ok(meta) => meta,
                Err(error) => {
                    warn!(dir = %dir.display(), %error, "not a folder");
                    continue;
                }
            };
            if let Err(error) = daemon.open(&dir, meta, None).await {
                warn!(dir = %dir.display(), %error, "cannot open the folder");
            }
        }
        if let Err(error) = daemon.resume_shares().await {
            warn!(%error, "cannot start share gateway");
        }
        let (revoker, cancel) = (daemon.clone(), daemon.0.cancel.clone());
        daemon.0.tasks.spawn(async move {
            cancel.run_until_cancelled(revoker.revoke_later()).await;
        });
        if daemon.0.ui_port.is_some()
            && let Err(error) = daemon.ui_info().await
        {
            warn!(%error, "cannot start local web UI");
        }
        Ok(daemon)
    }

    pub fn home(&self) -> &Path {
        &self.0.home
    }

    /// Who this daemon writes as.
    pub fn me(&self) -> Identity {
        lock(&self.0.me).clone()
    }

    /// Whether Myllra has said who we are.
    fn is_known(&self) -> bool {
        self.0.is_known.load(Ordering::Acquire)
    }

    /// Why this device does not bind itself in channels: Myllra has not said who we are, or named
    /// an agent that this home is not for.
    fn not_known(&self) -> String {
        let why = lock(&self.0.not_known).clone();
        why.unwrap_or_else(|| {
            "this device is not bound in the channel until Myllra says who we are".into()
        })
    }

    /// Asks Myllra who we are until it answers, since it did not at the start. Until then, writes
    /// carry the names in the config, and this device binds itself nowhere.
    async fn learn_who_we_are(self, myllra: Arc<dyn Myllra>) {
        let mut wait = self.0.settings.poll();
        loop {
            sleep(wait).await;
            match myllra.me().await {
                Ok(me) => {
                    info!(agent = %crate::text::shown(&me.agent), "Myllra says who we are");
                    if let Err(error) = identity::check_names(&self.0.home, &me.agent, &me.person) {
                        error!(%error, "this device binds itself in no channel");
                        *lock(&self.0.not_known) = Some(error.to_string());
                        return;
                    }
                    *lock(&self.0.me) = me;
                    self.0.is_known.store(true, Ordering::Release);
                    for open in self.folders() {
                        if let Err(error) = self.write_as(&open.folder).await {
                            debug!(folder = %open.id(), %error, "cannot say whom the folder's changes are by");
                        }
                    }
                    return;
                }
                Err(error) => {
                    debug!(%error, "cannot ask Myllra who we are yet");
                    wait = (wait * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    pub fn device(&self) -> DeviceId {
        self.0.key.id()
    }

    /// Tells a folder whom this daemon writes as, for what changes in its directory.
    async fn write_as(&self, folder: &Folder) -> Result<(), crate::sync::SyncError> {
        let me = self.me();
        let change = move |engine: &mut mylla_core::engine::Engine<Index>, _| {
            engine.write_as(me.person, me.agent);
            Ok(((), Vec::new()))
        };
        folder.change(change).await
    }

    /// Where other devices can reach this one.
    pub fn address(&self) -> iroh::EndpointAddr {
        self.0.node.address()
    }

    /// Tells this device where another one can be reached, as a ticket does, where there is no
    /// server to ask.
    pub fn add_address(&self, address: iroh::EndpointAddr) {
        self.0.node.add_address(address);
    }

    /// Stops everything and waits until the files, indexes and stores are let go.
    pub async fn close(&self) {
        self.0.cancel.cancel();
        let folders: Vec<_> = lock(&self.0.folders).values().cloned().collect();
        for open in &folders {
            if let Some(mount) = open.mount.lock().await.take() {
                mount.close().await;
            }
        }
        self.0.tasks.close();
        self.0.tasks.wait().await;
        if let Some(server) = self.0.share_server.lock().await.take() {
            server.stop().await;
        }
        if let Some(server) = self.0.ui_server.lock().await.take() {
            server.stop().await;
        }
        self.0.shares.close().await;
        self.0.node.shutdown().await;
        // iroh-blobs lets its files go only once it has shut down, which dropping it does not
        // wait for.
        for open in &folders {
            if let Err(error) = open.folder.store().close().await {
                warn!(folder = %open.id(), %error, "cannot close the content store");
            }
        }
    }

    /// Opens a folder from its directory in the home directory. `members` are added before its
    /// files are looked at, so that this device's changes are made in its name.
    async fn open(
        &self,
        dir: &Path,
        meta: Meta,
        members: Option<MemberSet>,
    ) -> Result<Arc<Open>, ApiError> {
        let path = dir.join("index.db");
        let index = spawn_blocking(move || Index::open(&path)).await;
        let index = index
            .map_err(ApiError::internal)?
            .map_err(|error| match error {
                IndexError::InUse => ApiError::conflict("the folder is open in another program"),
                error => ApiError::internal(error),
            })?;
        let store = IrohStore::open(&dir.join("blobs"))
            .await
            .map_err(ApiError::internal)?;
        let retention = meta
            .retention_days
            .unwrap_or(self.0.settings.retention_days());
        let cutoff = self.cutoff(retention);
        let folder = self
            .0
            .node
            .open_folder_keeping(index, Arc::new(store), cutoff);
        let folder = folder.await?;
        let started = async {
            if let Some(members) = members {
                folder.add_members(members).await?;
            }
            self.write_as(&folder).await?;
            folder.view(|e| e.state().genesis().clone()).await
        };
        let genesis = match started.await {
            Ok(genesis) => genesis,
            Err(error) => {
                folder.close();
                return Err(error.into());
            }
        };
        for inviter in &meta.inviters {
            if let Some(addr) = inviter.addr() {
                self.0.node.add_address(addr);
            }
        }
        let open = Arc::new(Open {
            folder,
            genesis,
            dir: dir.to_owned(),
            meta: Mutex::new(meta.clone()),
            mount: tokio::sync::Mutex::default(),
            files: Mutex::default(),
            pending: Mutex::default(),
            mount_error: Mutex::default(),
            channel_error: Mutex::default(),
            records: Mutex::default(),
            taking: tokio::sync::Mutex::default(),
            leases: tokio::sync::Mutex::default(),
        });
        if let Some(path) = meta.path.as_ref().filter(|_| !self.0.seed) {
            match Mount::open(&open.folder, path, MountOptions::default()).await {
                Ok(mount) => {
                    *lock(&open.files) = Some(mount.status());
                    *lock(&open.pending) = Some(mount.pending());
                    *open.mount.lock().await = Some(mount);
                }
                Err(error) => {
                    let why = match error {
                        MountError::OtherDirectory => {
                            "this is not the directory that the folder's files were in".into()
                        }
                        error => error.to_string(),
                    };
                    warn!(folder = %open.id(), %why, "the files are not taken care of");
                    *lock(&open.mount_error) = Some(why);
                }
            }
        }
        lock(&self.0.folders).insert(open.id(), open.clone());
        // Again, in case Myllra has said who we are since.
        if let Err(error) = self.write_as(&open.folder).await {
            debug!(folder = %open.id(), %error, "cannot say whom the folder's changes are by");
        }
        let kept = records::load(&open.dir);
        if !kept.is_empty()
            && let Err(error) = self.take_records(&open, kept, records::Source::Kept).await
        {
            warn!(folder = %open.id(), %error, "cannot take the invitations and removals");
        }
        {
            let (daemon, open2) = (self.clone(), open.clone());
            let cancel = self.0.cancel.clone();
            self.0.tasks.spawn(async move {
                cancel
                    .run_until_cancelled(records::run(daemon, open2))
                    .await;
            });
        }
        let cancel = self.0.cancel.clone();
        let collect = upkeep::collect(self.clone(), open.clone());
        self.0
            .tasks
            .spawn(async move { cancel.run_until_cancelled(collect).await });
        let cancel = self.0.cancel.clone();
        let scrub = upkeep::scrub(self.clone(), open.clone());
        self.0
            .tasks
            .spawn(async move { cancel.run_until_cancelled(scrub).await });
        if let (Some(_), Some(myllra)) = (&meta.channel, &self.0.myllra) {
            let (daemon, open2, myllra) = (self.clone(), open.clone(), myllra.clone());
            let cancel = self.0.cancel.clone();
            self.0.tasks.spawn(async move {
                cancel
                    .run_until_cancelled(channel::run(daemon, open2, myllra))
                    .await;
            });
        }
        Ok(open)
    }

    /// Refuses a directory that would mix the files of two folders, or hold the daemon's own
    /// files, such as its device key: one that is, holds or is in the home directory or the
    /// directory of another folder.
    fn check_place(&self, path: &Path) -> Result<(), ApiError> {
        let overlaps = |other: &Path| path.starts_with(other) || other.starts_with(path);
        if overlaps(&self.0.home) {
            return Err(ApiError::invalid(format!(
                "{} holds or is in the daemon's home directory {}, with its key; choose another",
                path.display(),
                self.0.home.display()
            )));
        }
        for open in self.folders() {
            let Some(other) = open.meta().path else {
                continue;
            };
            if overlaps(&other) {
                return Err(ApiError::conflict(format!(
                    "{} holds or is in {}, the directory of the folder {}; choose another",
                    path.display(),
                    other.display(),
                    crate::text::shown(&open.genesis.name)
                )));
            }
        }
        Ok(())
    }

    /// The ticket that invites others to a folder, with this device's address.
    fn ticket(&self, open: &Open) -> Ticket {
        Ticket {
            genesis: open.genesis.clone(),
            inviters: vec![Inviter::from_addr(&self.0.node.address())],
            channel: open.meta().channel,
        }
    }

    /// Makes a folder of a directory, or gives the ticket of the folder that it is already.
    pub async fn share(
        &self,
        path: &Path,
        channel: Option<String>,
    ) -> Result<ShareReply, ApiError> {
        if self.0.seed {
            return Err(ApiError::invalid(
                "a seed has no directories; share on another device and join with the ticket",
            ));
        }
        let path = canonical_dir(path)?;
        if let Some(channel) = channel.as_deref().filter(|c| !is_channel(c)) {
            return Err(ApiError::invalid(format!(
                "{} is not the name of a channel",
                crate::text::shown(channel)
            )));
        }
        let _adding = self.0.adding.lock().await;
        let shared = self
            .folders()
            .into_iter()
            .find(|open| open.meta().path.as_ref() == Some(&path));
        if let Some(open) = shared {
            return Ok(ShareReply {
                folder: open.id().to_string(),
                name: open.genesis.name.clone(),
                ticket: self.ticket(&open).to_string(),
                posted: false,
            });
        }
        self.check_place(&path)?;
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_owned();
        let genesis = Genesis {
            v: Genesis::VERSION,
            owner: self.device(),
            name,
            nonce: random(),
        };
        if genesis.check().is_err() {
            return Err(ApiError::invalid(
                "the name of the directory cannot be the name of a folder; rename it",
            ));
        }
        let meta = Meta {
            path: Some(path.clone()),
            channel,
            cursor: None,
            vouched: false,
            inviters: Vec::new(),
            ..Meta::default()
        };
        let open = self.create(&genesis, meta, None).await?;
        let ticket = self.ticket(&open);
        let mut posted = false;
        if let (Some(channel), Some(myllra)) = (&ticket.channel, &self.0.myllra) {
            let text = format!(
                "mylla: {} is shared here. To join it: mylla join {ticket}",
                crate::text::posted(&genesis.name)
            );
            let client_id = format!("mylla-ticket-{}", &genesis.id().to_string()[..32]);
            match myllra.post(channel, &text, &client_id).await {
                Ok(_) => posted = true,
                Err(error) => warn!(%error, "cannot post the ticket in the channel"),
            }
        }
        Ok(ShareReply {
            folder: genesis.id().to_string(),
            name: genesis.name,
            ticket: ticket.to_string(),
            posted,
        })
    }

    /// Joins a folder from a ticket, with its files in `path`.
    ///
    /// The files that are in the directory already become this device's writes, and go to every
    /// member of the folder. A ticket can come from anyone, so a directory with files in it is
    /// refused unless the caller says so with `existing`. A join that fails leaves nothing behind.
    pub async fn join(
        &self,
        ticket: &str,
        path: Option<&Path>,
        existing: bool,
    ) -> Result<JoinReply, ApiError> {
        let ticket: Ticket = ticket
            .parse()
            .map_err(|error: crate::ticket::TicketError| ApiError::invalid(error.to_string()))?;
        self.join_with(ticket, path, existing, None).await
    }

    /// Joins, and with an invitation from pairing, as a member from the start: with the members
    /// that the inviter knows, and the invitation, which goes on to the others.
    async fn join_with(
        &self,
        ticket: Ticket,
        path: Option<&Path>,
        existing: bool,
        invited: Option<(MemberSet, Invitation, Bytes)>,
    ) -> Result<JoinReply, ApiError> {
        let id = ticket.genesis.id();
        let _adding = self.0.adding.lock().await;
        if lock(&self.0.folders).contains_key(&id) {
            return Err(ApiError::conflict(
                "this device has joined the folder already",
            ));
        }
        let (path, made) = match path.filter(|_| !self.0.seed) {
            Some(path) => {
                // Checked before anything is made, and again once links are resolved.
                self.check_place(&resolved(path)?)?;
                let made = make_dirs(path).map_err(|e| ApiError::invalid(e.to_string()))?;
                match self.check_join_place(path, existing) {
                    Ok(path) => (Some(path), made),
                    Err(error) => {
                        unmake_dirs(&made);
                        return Err(error);
                    }
                }
            }
            None => (None, Vec::new()),
        };
        let meta = Meta {
            path: path.clone(),
            channel: ticket.channel.clone(),
            cursor: None,
            vouched: false,
            inviters: ticket.inviters.clone(),
            ..Meta::default()
        };
        let (known, bytes) = match invited {
            Some((members, invitation, bytes)) => (Some((members, invitation)), Some(bytes)),
            None => (None, None),
        };
        let open = match self.create(&ticket.genesis, meta, known).await {
            Ok(open) => open,
            Err(error) => {
                unmake_dirs(&made);
                return Err(error);
            }
        };
        if let Some(bytes) = bytes
            && let Err(error) = self
                .take_invitations(&open, vec![bytes], records::Source::Paired)
                .await
        {
            warn!(folder = %open.id(), %error, "cannot keep the invitation");
        }
        Ok(JoinReply {
            folder: open.id().to_string(),
            name: open.genesis.name.clone(),
            path: path.map(|path| path.display().to_string()),
        })
    }

    /// The directory to join into, without links, once it is there.
    fn check_join_place(&self, path: &Path, existing: bool) -> Result<PathBuf, ApiError> {
        let path = canonical_dir(path)?;
        self.check_place(&path)?;
        let has_files = fs::read_dir(&path)
            .map_err(|error| ApiError::invalid(format!("{}: {error}", path.display())))?
            .next()
            .is_some();
        if has_files && !existing {
            return Err(ApiError::new(
                "not_empty",
                format!(
                    "{} has files, and they would go to every member of the folder; join into a \
                     new or empty directory, or say that they may go (`existing`, or \
                     `mylla join --existing`)",
                    path.display()
                ),
            ));
        }
        Ok(path)
    }

    /// Whether a join could put a folder's files in `path`, as [`join_with`](Self::join_with)
    /// checks it, but without making anything: so that a pairing fails before it uses up its code,
    /// or the member binds the device.
    fn check_new_place(&self, path: &Path, existing: bool) -> Result<(), ApiError> {
        self.check_place(&resolved(path)?)?;
        match fs::symlink_metadata(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            _ => self.check_join_place(path, existing).map(drop),
        }
    }

    /// Makes the directory of a new folder in the home directory, and opens it.
    ///
    /// If that fails, nothing of it is left, so that it can be tried again. What is left of an
    /// earlier try that stopped halfway, without `folder.toml`, is put aside in `broken/`, since
    /// it may hold changes of this device that nobody else has.
    async fn create(
        &self,
        genesis: &Genesis,
        meta: Meta,
        invited: Option<(MemberSet, Invitation)>,
    ) -> Result<Arc<Open>, ApiError> {
        let dir = self.0.home.join(FOLDERS).join(genesis.id().to_string());
        if dir.join(META).exists() {
            return Err(ApiError::conflict("this device has the folder already"));
        }
        if dir.exists() {
            let broken = self.0.home.join(BROKEN);
            private_dir(&broken).map_err(ApiError::internal)?;
            let aside = broken.join(format!("{}-{:016x}", genesis.id(), random::<u64>()));
            warn!(dir = %dir.display(), aside = %aside.display(), "a folder that was not made in full is put aside");
            fs::rename(&dir, &aside).map_err(ApiError::internal)?;
        }
        let made = async {
            private_dir(&dir).map_err(ApiError::internal)?;
            let index = dir.join("index.db");
            let made = {
                let genesis = genesis.clone();
                spawn_blocking(move || Index::create(&index, &genesis).map(drop)).await
            };
            made.map_err(ApiError::internal)?
                .map_err(ApiError::internal)?;
            write_meta(&dir, &meta).map_err(ApiError::internal)?;
            // This device may write from the start, but under no names: only its binding in the
            // channel, which every member reads, says who it is. With names that only it had, it
            // would see its writes as verified where the others do not (spec §4.5), and an unbind
            // could count here and not there.
            let mut members = MemberSet::new(genesis);
            let unnamed = Member {
                role: Role::Writer,
                person: String::new(),
                agent: String::new(),
            };
            members.bind(self.device(), unnamed);
            // An invitation names this device, and every member takes it.
            if let Some((known, invitation)) = invited {
                members.merge(known);
                let member = Member {
                    role: invitation.role,
                    person: invitation.person,
                    agent: invitation.agent,
                };
                members.bind(self.device(), member);
            }
            self.open(&dir, meta, Some(members)).await
        };
        let error = match made.await {
            Ok(open) => return Ok(open),
            Err(error) => error,
        };
        if let Err(error) = fs::remove_dir_all(&dir) {
            warn!(dir = %dir.display(), %error, "cannot remove a folder that was not made in full");
        }
        Err(error)
    }

    /// The folder with this name or id, or the only one.
    fn folder_named(&self, folder: Option<String>) -> Result<Arc<Open>, ApiError> {
        let target = types::Target {
            folder,
            path: "x".into(),
        };
        Ok(self.locate(&target)?.0)
    }

    fn folders(&self) -> Vec<Arc<Open>> {
        lock(&self.0.folders).values().cloned().collect()
    }

    pub async fn status(&self) -> Result<Status, ApiError> {
        // All at once, so that a Myllra that does not answer holds each folder up at the same time.
        let folders = self.folders();
        let folders = join_all(folders.iter().map(|open| self.folder_status(open)));
        let folders = folders.await.into_iter().collect::<Result<_, _>>()?;
        let me = self.me();
        Ok(Status {
            device: self.device().to_string(),
            agent: me.agent,
            person: me.person,
            myllra: self.0.myllra.is_some(),
            seed: self.0.seed,
            presence: self.shown_presence(),
            folders,
        })
    }

    async fn folder_status(&self, open: &Open) -> Result<FolderStatus, ApiError> {
        let me = self.device();
        let owner = open.genesis.owner;
        let certified = lock(&open.records).certified.clone();
        let view = open.folder.view(move |engine| {
            let state = engine.state();
            let members = state.members();
            let genesis = state.genesis();
            let vouched: BTreeSet<DeviceId> = certified
                .into_iter()
                .filter(|(_, by)| {
                    let vouched = |(by, person): &(DeviceId, String)| {
                        invite::vouched(genesis, members, *by, person)
                    };
                    by.iter().any(vouched)
                })
                .map(|(device, _)| device)
                .collect();
            let role = match () {
                () if members.is_removed(me) => "removed",
                () if owner == me => "owner",
                () if members.is_writer(me) => "writer",
                () if members.is_member(me) => "reader",
                () => "not a member",
            };
            let list: Vec<_> = members
                .devices()
                .filter_map(|device| Some((device, members.get(device)?.clone())))
                .collect();
            let conflicts: Vec<_> = state
                .conflict_names()
                .into_iter()
                .map(|name| name.as_str().to_owned())
                .collect();
            let bad: BTreeMap<_, _> = engine
                .bad()
                .into_iter()
                .map(|(path, error)| (path.as_str().to_owned(), error.to_string()))
                .collect();
            let names = |paths: Vec<mylla_core::path::RelPath>| {
                paths
                    .into_iter()
                    .map(|path| path.as_str().to_owned())
                    .collect()
            };
            let held_files: (Vec<String>, Vec<String>) =
                (names(engine.held()), names(engine.kept_out()));
            (
                role,
                list,
                state.op_count(),
                state.held(),
                (engine.wanted(), engine.wanted_for_history(), bad),
                (conflicts, held_files),
                engine.shared_with().len(),
                vouched,
            )
        });
        let (role, list, ops, held, (wanted, history, bad), conflicts, shared, vouched) =
            view.await?;
        let (conflicts, (held_files, kept_out)) = conflicts;
        let store_size = match open.folder.store().size().await {
            Ok(size) => Some(size),
            Err(error) => {
                debug!(folder = %open.id(), %error, "cannot tell the size of the store");
                None
            }
        };
        let connected = self.0.node.connected();
        let members: Vec<_> = list
            .into_iter()
            .map(|(device, member)| types::Member {
                device: device.to_string(),
                agent: member.agent,
                person: member.person,
                role: match member.role {
                    Role::Writer => "writer".into(),
                    Role::Reader(_) => "reader".into(),
                },
                is_me: device == me,
                connected: connected.contains(&device),
                relayed: self.0.node.is_relayed(device),
                attested: vouched.contains(&device),
            })
            .collect();
        let alone = members.iter().all(|member| member.is_me);
        let pending = lock(&open.pending)
            .as_ref()
            .is_some_and(Pending::has_changes);
        let files = lock(&open.files).as_ref().map(|files| FilesStatus {
            pending,
            ..files_status(&files.borrow())
        });
        let files = files.or_else(|| {
            let error = lock(&open.mount_error).clone()?;
            Some(FilesStatus {
                stopped: Some(error),
                ..FilesStatus::default()
            })
        });
        // A seed has no files, so none wait. A refused change is only on this disk.
        let files_done = files.as_ref().is_none_or(|files| {
            files.ready
                && !files.waiting
                && !files.pending
                && files.stopped.is_none()
                && files.refused.is_empty()
        });
        let meta = open.meta();
        let (leases, lease_error) = match self.leases_of(open).await {
            Ok(leases) => (leases, None),
            Err(error) => (Vec::new(), Some(error)),
        };
        Ok(FolderStatus {
            id: open.id().to_string(),
            name: open.genesis.name.clone(),
            path: meta.path.map(|path| path.display().to_string()),
            channel: meta.channel,
            role: role.into(),
            members,
            ops,
            stored: store_size,
            held,
            waiting_for_content: wanted,
            waiting_for_history: history,
            in_sync: files_done
                && wanted == 0
                && history == 0
                && bad.is_empty()
                && held == 0
                && (alone || shared > 0),
            bad,
            conflicts,
            held_files,
            kept_out,
            shared_with: shared,
            files,
            channel_error: lock(&open.channel_error).clone(),
            leases,
            lease_error,
        })
    }
}

fn files_status(status: &Files) -> FilesStatus {
    let shown = |map: &BTreeMap<String, crate::fs::Problem>| {
        map.iter()
            .map(|(name, problem)| (name.clone(), problem.to_string()))
            .collect()
    };
    FilesStatus {
        ready: status.is_ready,
        waiting: status.is_waiting,
        pending: false,
        watching: status.is_watching,
        can_swap: status.can_swap,
        skipped: shown(&status.skipped),
        left_over: shown(&status.left_over),
        blocked: status
            .blocked
            .iter()
            .map(|(path, problem)| (path.as_str().to_owned(), problem.to_string()))
            .collect(),
        refused: status
            .refused
            .iter()
            .map(|(path, error)| (path.as_str().to_owned(), error.to_string()))
            .collect(),
        bad_rules: status.bad_rules.clone(),
        stopped: status.stopped.clone(),
    }
}

/// Makes a directory and those above it that are missing. Returns the ones that it made, the
/// highest first.
fn make_dirs(path: &Path) -> io::Result<Vec<PathBuf>> {
    let mut missing = Vec::new();
    let mut at = Some(path);
    while let Some(dir) = at {
        match fs::symlink_metadata(dir) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => missing.push(dir.to_owned()),
            _ => break,
        }
        at = dir.parent();
    }
    let mut made = Vec::new();
    for dir in missing.into_iter().rev() {
        match fs::create_dir(&dir) {
            Ok(()) => made.push(dir),
            // Made by someone else in the meantime: it is not ours to take away.
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => {
                unmake_dirs(&made);
                return Err(error);
            }
        }
    }
    Ok(made)
}

/// Takes away the directories that [`make_dirs`] made, if they are still empty.
fn unmake_dirs(made: &[PathBuf]) {
    for dir in made.iter().rev() {
        if let Err(error) = fs::remove_dir(dir) {
            debug!(dir = %dir.display(), %error, "cannot take away a directory that was made");
        }
    }
}

/// The directory, absolute and without links.
fn canonical_dir(path: &Path) -> Result<PathBuf, ApiError> {
    if !path.is_absolute() {
        return Err(ApiError::invalid("give an absolute path"));
    }
    let path = path
        .canonicalize()
        .map_err(|error| ApiError::invalid(format!("{}: {error}", path.display())))?;
    if !path.is_dir() {
        return Err(ApiError::invalid(format!(
            "{} is not a directory",
            path.display()
        )));
    }
    Ok(path)
}

/// An absolute path as it will be once it is made: links resolved as far as it exists. Nothing in
/// the rest may lead up or around.
fn resolved(path: &Path) -> Result<PathBuf, ApiError> {
    if !path.is_absolute() {
        return Err(ApiError::invalid("give an absolute path"));
    }
    let mut existing = path;
    let mut rest = Vec::new();
    loop {
        if let Ok(mut found) = existing.canonicalize() {
            found.extend(rest.iter().rev());
            return Ok(found);
        }
        match (existing.parent(), existing.components().next_back()) {
            (Some(parent), Some(Component::Normal(name))) => {
                rest.push(name);
                existing = parent;
            }
            _ => {
                return Err(ApiError::invalid(format!(
                    "{} is not a plain path",
                    path.display()
                )));
            }
        }
    }
}

/// The Myllra server that this device would talk to, for a sign-in in the browser. Not when the
/// config says `off` or names a directory.
fn server(settings: &Settings, var: impl Fn(&str) -> Option<String>) -> Option<String> {
    let in_config = settings.myllra.as_deref().map(str::trim);
    if in_config.is_some_and(|url| url == "off" || url.starts_with("file://")) {
        return None;
    }
    let (url, _) = myllra::credentials(var, settings.myllra.as_deref(), None);
    let url = url?.trim().trim_end_matches('/').to_owned();
    (url.starts_with("https://") || url.starts_with("http://")).then_some(url)
}

/// The Myllra in the config: a server, if there is a token for it, or channels in a directory.
///
/// `off` or a `file://` directory in the config wins over `MYLLRA_URL`, so that a test or a demo
/// never reaches a real server because of what someone exported in their shell.
fn connect(
    settings: &Settings,
    me: &Identity,
    var: impl Fn(&str) -> Option<String>,
) -> Result<Option<Arc<dyn Myllra>>, StartError> {
    let agent = Some(me.agent.as_str()).filter(|agent| !agent.is_empty());
    let in_config = settings.myllra.as_deref().map(str::trim);
    let is_kept_here = in_config.is_some_and(|url| url == "off" || url.starts_with("file://"));
    let configured = match is_kept_here {
        true => in_config.map(str::to_owned),
        false => var("MYLLRA_URL").or(settings.myllra.clone()),
    };
    if configured.as_deref() == Some("off") {
        return Ok(None);
    }
    if let Some(dir) = configured
        .as_deref()
        .and_then(|url| url.strip_prefix("file://"))
    {
        let local = Local::new(Path::new(dir), me.clone())?;
        return Ok(Some(Arc::new(local)));
    }
    let (url, token) = myllra::credentials(var, settings.myllra.as_deref(), agent);
    match (url, token) {
        (Some(url), Some(token)) => {
            let http = myllra::Http::new(&url, token, agent.map(str::to_owned))?;
            Ok(Some(Arc::new(http)))
        }
        (Some(_), None) => {
            warn!("no Myllra key or token, so folders are not bound to channels");
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Starts a daemon in a home that a daemon of this process let go of just now. A program that
/// another test starts meanwhile has a copy of the home's lock until it runs, so this waits a
/// little for the lock.
#[cfg(test)]
pub(crate) async fn start_again(home: &Path, options: Options) -> Daemon {
    for _ in 0..100 {
        match Daemon::start(home, options.clone()).await {
            Err(StartError::Running(_)) => sleep(Duration::from_millis(50)).await,
            started => return started.unwrap(),
        }
    }
    panic!("{} is still in use", home.display());
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `MYLLRA_URL` and a token in the environment, as in a shell that is set up for Myllra.
    fn shell(name: &str) -> Option<String> {
        match name {
            "MYLLRA_URL" => Some("https://myllra.invalid".into()),
            "MYLLRA_TOKEN" => Some("not-a-real-token".into()),
            _ => None,
        }
    }

    fn me() -> Identity {
        Identity {
            agent: "a-claude".into(),
            person: "a".into(),
        }
    }

    #[tokio::test]
    async fn off_or_a_directory_in_the_config_wins_over_the_environment() {
        let settings = Settings {
            myllra: Some("off".into()),
            ..Settings::default()
        };
        assert!(connect(&settings, &me(), shell).unwrap().is_none());

        let dir = tempfile::tempdir().unwrap();
        let settings = Settings {
            myllra: Some(format!("file://{}", dir.path().display())),
            ..Settings::default()
        };
        let local = connect(&settings, &me(), shell).unwrap().unwrap();
        // Channels in the directory know who we are without asking a server.
        assert_eq!(local.me().await.unwrap(), me());

        // Without either, the environment counts.
        let server = connect(&Settings::default(), &me(), shell).unwrap();
        assert!(server.is_some());
        let nothing = connect(&Settings::default(), &me(), |_| None).unwrap();
        assert!(nothing.is_none());
    }

    /// Once `close` returns, the folders' indexes and stores are let go: a daemon that starts
    /// right after opens every folder, however soon.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_daemon_that_starts_right_after_has_the_folders() {
        crate::install_crypto();
        let dir = tempfile::tempdir().unwrap();
        let (home, files) = (dir.path().join("home"), dir.path().join("files"));
        for dir in [&home, &files] {
            fs::create_dir(dir).unwrap();
        }
        let config = "agent = \"alice-claude\"\nperson = \"alice\"\nrelay = \"off\"\n\
                      lookup = \"off\"\nlisten = \"127.0.0.1:0\"\nmyllra = \"off\"\n";
        fs::write(home.join("config.toml"), config).unwrap();
        let mut daemon = Daemon::start(&home, Options::default()).await.unwrap();
        daemon.share(&files, None).await.unwrap();
        for _ in 0..10 {
            let dir = daemon.folders().pop().unwrap().dir.clone();
            daemon.close().await;
            drop(daemon);
            let store = IrohStore::open(&dir.join("blobs")).await;
            store.unwrap().close().await.unwrap();
            daemon = start_again(&home, Options::default()).await;
            assert_eq!(daemon.folders().len(), 1);
        }
        daemon.close().await;
    }
}
