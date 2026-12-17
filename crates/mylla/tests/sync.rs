//! Devices that share a folder, each with its own endpoint, on this machine only.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, BufRead},
    net::Ipv4Addr,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use bytes::Bytes;
use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, SecretKey,
    endpoint::{
        Connection, ConnectionError, PortmapperConfig, QuicTransportConfig,
        QuicTransportConfigBuilder, ReadError, ReadExactError, RecvStream, SendStream, VarInt,
        presets,
    },
};
use mylla::{
    config::Config,
    index::{Index, IndexError},
    store::{self, ContentStore, Disk, Gc, IrohStore, Planner, StoreError, request},
    sync::{Folder, Node, Scrubbed, SyncError},
};
use mylla_core::{
    chunk::{Content, ContentError, MAX_CHUNK, MIN_CHUNK, Part, Walk, read_node},
    engine::Engine,
    id::{DeviceId, FolderId, Hash, OpId, VersionId},
    member::{Member, MemberSet, Role},
    op::{Author, DeviceKey, Genesis, OpError, OpKind, Precision, SignedOp, Tip},
    path::RelPath,
    proto::{ALPN, MAX_MSG, Msg, OLD_ALPNS, Open, Priority},
    state::{DraftError, FolderState, LocalWrite},
};
use serde::Serialize;
use tempfile::TempDir;
use tokio::{
    sync::{Mutex, Notify},
    time::{sleep, timeout},
};

/// What a stream or a connection ends with if the other device may not have the folder.
const REFUSED: VarInt = VarInt::from_u32(1);

fn key(n: u8) -> DeviceKey {
    DeviceKey::from_bytes(&Hash::of(&[n]).0)
}

/// A folder that device 0 owns.
fn genesis(name: &str) -> Genesis {
    Genesis {
        v: 1,
        owner: key(0).id(),
        name: name.into(),
        nonce: [0; 16],
    }
}

fn members(genesis: &Genesis, devices: &[u8]) -> MemberSet {
    let mut members = MemberSet::new(genesis);
    for n in devices {
        let member = Member {
            role: Role::Writer,
            person: format!("person{n}"),
            agent: format!("agent{n}"),
        };
        members.bind(key(*n).id(), member);
    }
    members
}

fn path(path: &str) -> RelPath {
    RelPath::parse(path).unwrap()
}

fn local_write(n: u8, kind: OpKind, base: Vec<VersionId>) -> LocalWrite {
    LocalWrite {
        kind,
        base,
        author: Author {
            person: format!("person{n}"),
            agent: format!("agent{n}"),
            ..Author::default()
        },
        precision: Precision::Exact,
        why: None,
        reference: None,
    }
}

/// Data that looks random and is the same every time.
fn noise(seed: &str, len: usize) -> Vec<u8> {
    let mut data = vec![0; len];
    blake3::Hasher::new()
        .update(seed.as_bytes())
        .finalize_xof()
        .fill(&mut data);
    data
}

/// On a real disk. In many places, `/tmp` is in memory and small.
fn tempdir() -> TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

/// A store that counts what goes over the network, and can be behind a slow line.
struct Store {
    inner: IrohStore,
    /// Blobs that other devices have asked for.
    asked: AtomicU64,
    /// Blobs that they got.
    sent: AtomicU64,
    /// Bytes that were stored here, also if they were here before. After an import, these are all
    /// from other devices.
    came: AtomicU64,
    /// How many milliseconds it takes to send a blob. Without it, as fast as possible.
    pace: AtomicU64,
    line: Mutex<()>,
    /// Whether its disk looks full, and how large it looks then.
    is_full: AtomicBool,
    full_size: AtomicU64,
    /// How often a blob was looked up here.
    looks: AtomicU64,
    /// The priority of each stream that a blob was sent on.
    priorities: std::sync::Mutex<Vec<i32>>,
    /// A lookup of this blob looks, says so with `held`, and answers once `go` says so.
    hold: std::sync::Mutex<Option<Hash>>,
    held: Notify,
    go: Notify,
}

impl Store {
    async fn open(dir: &Path) -> Self {
        Self {
            inner: IrohStore::open(dir).await.unwrap(),
            asked: AtomicU64::new(0),
            sent: AtomicU64::new(0),
            came: AtomicU64::new(0),
            pace: AtomicU64::new(0),
            line: Mutex::new(()),
            is_full: AtomicBool::new(false),
            full_size: AtomicU64::new(1 << 40),
            looks: AtomicU64::new(0),
            priorities: std::sync::Mutex::default(),
            hold: std::sync::Mutex::default(),
            held: Notify::new(),
            go: Notify::new(),
        }
    }

    fn sent(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }

    /// From now on, one blob goes after the other, and each takes this long.
    fn slow_down(&self, pace: u64) {
        self.pace.store(pace, Ordering::Relaxed);
        self.sent.store(0, Ordering::Relaxed);
    }

    /// What was counted since the last time.
    fn count(&self) -> (u64, u64) {
        let [asked, came] = [&self.asked, &self.came].map(|n| n.swap(0, Ordering::Relaxed));
        (asked, came)
    }
}

#[async_trait]
impl ContentStore for Store {
    async fn put(&self, blob: Bytes) -> store::Result<Hash> {
        self.came.fetch_add(blob.len() as u64, Ordering::Relaxed);
        self.inner.put(blob).await
    }

    async fn get(&self, id: Hash, max: u64) -> store::Result<Option<Bytes>> {
        self.looks.fetch_add(1, Ordering::Relaxed);
        let blob = self.inner.get(id, max).await;
        let is_held = self.hold.lock().unwrap().take_if(|held| *held == id);
        if is_held.is_some() {
            self.held.notify_one();
            self.go.notified().await;
        }
        blob
    }

    async fn has(&self, id: Hash) -> store::Result<bool> {
        self.looks.fetch_add(1, Ordering::Relaxed);
        self.inner.has(id).await
    }

    async fn flush(&self) -> store::Result<()> {
        self.inner.flush().await
    }

    async fn size(&self) -> store::Result<u64> {
        self.inner.size().await
    }

    async fn disk(&self) -> store::Result<Option<Disk>> {
        match self.is_full.load(Ordering::Relaxed) {
            true => Ok(Some(Disk {
                free: 0,
                size: self.full_size.load(Ordering::Relaxed),
            })),
            false => self.inner.disk().await,
        }
    }

    async fn serve(&self, to: SendStream, from: RecvStream) -> store::Result<()> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        let priority = to.priority().unwrap_or(-1);
        self.priorities.lock().unwrap().push(priority);
        let pace = self.pace.load(Ordering::Relaxed);
        let _line = if pace > 0 {
            let line = async {
                let line = self.line.lock().await;
                sleep(Duration::from_millis(pace)).await;
                line
            };
            // What nobody waits for any more takes no time.
            tokio::select! {
                line = line => Some(line),
                _ = to.stopped() => return Ok(()),
            }
        } else {
            None
        };
        self.inner.serve(to, from).await?;
        self.sent.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn gc(&self) -> Option<&Gc> {
        self.inner.gc()
    }

    async fn retain(&self, planner: Planner) -> store::Result<()> {
        self.inner.retain(planner).await
    }
}

struct Device {
    n: u8,
    dir: TempDir,
    node: Node,
    folder: Folder,
    store: Arc<Store>,
}

async fn open(node: &Node, dir: &Path) -> (Folder, Arc<Store>) {
    open_with(node, dir, false).await
}

/// The same, and the disk of the store may look full from the start.
async fn open_with(node: &Node, dir: &Path, is_full: bool) -> (Folder, Arc<Store>) {
    // After a crash, the last process may need a moment to go.
    let start = Instant::now();
    let index = loop {
        match Index::open(&dir.join("index.db")) {
            Err(IndexError::InUse) if start.elapsed() < Duration::from_secs(10) => {
                sleep(Duration::from_millis(10)).await;
            }
            index => break index.unwrap(),
        }
    };
    let store = Arc::new(Store::open(&dir.join("blobs")).await);
    store.is_full.store(is_full, Ordering::Relaxed);
    let folder = node.open_folder(index, store.clone()).await.unwrap();
    (folder, store)
}

impl Device {
    /// A device that has joined the folder "notes", and has nothing of it yet.
    async fn new(n: u8, others: &[u8]) -> Self {
        let dir = tempdir();
        let genesis = genesis("notes");
        drop(Index::create(&dir.path().join("index.db"), &genesis).unwrap());
        let device = Self::open(n, dir).await;
        let members = members(&genesis, others);
        device.folder.add_members(members).await.unwrap();
        device
    }

    async fn open(n: u8, dir: TempDir) -> Self {
        let node = Node::start(key(n), &Config::local()).await.unwrap();
        let (folder, store) = open(&node, dir.path()).await;
        Self {
            n,
            dir,
            node,
            folder,
            store,
        }
    }

    fn knows(&self, other: &Self) {
        self.node.add_address(other.node.address());
    }

    /// Ends the device properly.
    async fn close(self) -> TempDir {
        self.node.close().await;
        self.store.inner.close().await.unwrap();
        self.dir
    }

    /// Ends it without waiting for anything. Its connections still say goodbye, so the others know
    /// at once. `a_device_that_falls_silent_is_found_again` is about one that says nothing.
    fn crash(self) -> TempDir {
        self.dir
    }

    async fn import(&self, data: &[u8]) -> Content {
        let source = Box::new(io::Cursor::new(data.to_vec()));
        self.store.import(source, false).await.unwrap()
    }

    async fn write(&self, at: &str, data: &[u8]) -> Result<OpId, SyncError> {
        self.put(at, self.import(data).await).await
    }

    async fn put(&self, at: &str, content: Content) -> Result<OpId, SyncError> {
        let path = path(at);
        let at = path.clone();
        let heads = move |state: &mylla_core::state::FolderState| -> Vec<_> {
            state.heads(&at).iter().map(|head| head.id).collect()
        };
        let base = self
            .folder
            .view(move |engine| heads(engine.state()))
            .await?;
        let write = local_write(self.n, OpKind::Put { path, content }, base);
        self.folder.write(write).await
    }

    /// The contents at a path, the winner first.
    async fn heads(&self, at: &str) -> Vec<Content> {
        let path = path(at);
        let heads = self.folder.view(move |engine| {
            let heads = engine.state().heads(&path);
            heads.iter().filter_map(|head| head.content).collect()
        });
        heads.await.unwrap()
    }

    /// The file at a path, if all of it is here.
    async fn read(&self, at: &str) -> Option<Vec<u8>> {
        let content = *self.heads(at).await.first()?;
        let file = self.store.read(&content, u64::MAX).await.ok()?;
        Some(file.into())
    }

    /// The contents of `count` new files with `len` bytes each.
    async fn write_files(&self, count: usize, len: usize) -> Vec<Content> {
        let mut contents = Vec::new();
        for i in 0..count {
            let at = format!("{i}.bin");
            self.write(&at, &noise(&at, len)).await.unwrap();
            contents.push(self.heads(&at).await[0]);
        }
        contents
    }

    /// The blobs of a file, the nodes of its tree and its chunks, in the order of a walk, with
    /// their sizes.
    async fn parts(&self, content: &Content) -> Vec<(Part, usize)> {
        let (mut walk, mut parts) = (Walk::new(content).unwrap(), Vec::new());
        while let Some(part) = walk.next_part() {
            let blob = self.store.get(part.id(), u64::MAX).await.unwrap().unwrap();
            parts.push((part, blob.len()));
            if let Part::Node(_) = part {
                walk.enter(blob).unwrap();
            }
        }
        parts
    }

    /// How many blobs these files are.
    async fn blobs(&self, contents: &[Content]) -> u64 {
        let mut count = 0;
        for content in contents {
            count += self.parts(content).await.len() as u64;
        }
        count
    }

    /// Everything that it has, as another device would pass it on.
    async fn all_ops(&self) -> Vec<SignedOp> {
        let ops = self.folder.view(|engine| engine.store().all().unwrap());
        ops.await.unwrap()
    }

    /// Waits until there is a device to fetch content from.
    async fn can_ask(&self) {
        let ready = || self.folder.view(|engine| engine.ready().len());
        until("ready", async || ready().await.unwrap() > 0).await;
    }

    async fn ops(&self) -> usize {
        let count = self
            .folder
            .view(|engine| engine.store().all().unwrap().len());
        count.await.unwrap()
    }
}

/// Waits until something is true.
#[track_caller]
fn until<F: Future<Output = bool>>(
    what: &str,
    mut check: impl FnMut() -> F,
) -> impl Future<Output = ()> {
    let caller = std::panic::Location::caller();
    async move {
        let start = Instant::now();
        while !check().await {
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "{caller}: never {what}"
            );
            sleep(Duration::from_millis(5)).await;
        }
    }
}

/// Waits until all devices have `ops` ops and all files.
async fn synced(devices: &[&Device], ops: usize) {
    until("in sync", async || {
        let mut digests = Vec::new();
        for device in devices {
            // While the engine is busy with this, it does nothing else. So look at the rest only
            // when all files are here.
            let state = device.folder.view(move |engine| {
                let is_here = engine.wanted() == 0 && engine.store().all().unwrap().len() == ops;
                is_here.then(|| engine.state().digest())
            });
            let Some(digest) = state.await.unwrap() else {
                return false;
            };
            digests.push(digest);
        }
        digests.windows(2).all(|pair| pair[0] == pair[1])
    })
    .await;
}

/// A device with a program of its own.
async fn connect(n: u8, to: &Device) -> (Endpoint, Connection) {
    connect_with(n, to, QuicTransportConfig::builder()).await
}

async fn connect_with(
    n: u8,
    to: &Device,
    transport: QuicTransportConfigBuilder,
) -> (Endpoint, Connection) {
    let endpoint = endpoint(n, &[], transport).await;
    let connection = endpoint.connect(to.node.address(), ALPN).await.unwrap();
    (endpoint, connection)
}

/// An endpoint that takes connections for these protocols.
async fn endpoint(n: u8, alpns: &[&[u8]], transport: QuicTransportConfigBuilder) -> Endpoint {
    // Like `Config::local()`, it stays on this machine: it does not even look for a router.
    Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(&key(n).to_bytes()))
        .alpns(alpns.iter().map(|alpn| alpn.to_vec()).collect())
        .transport_config(transport.build())
        .relay_mode(RelayMode::Disabled)
        .portmapper_config(PortmapperConfig::Disabled)
        .clear_ip_transports()
        .bind_addr((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .bind()
        .await
        .unwrap()
}

async fn send(to: &mut SendStream, message: &impl Serialize) {
    let message = postcard::to_stdvec(message).unwrap();
    let len = (message.len() as u32).to_be_bytes();
    to.write_all(&[&len, &message[..]].concat()).await.unwrap();
}

async fn receive(from: &mut RecvStream) -> Msg {
    let mut len = [0; 4];
    from.read_exact(&mut len).await.unwrap();
    let mut message = vec![0; u32::from_be_bytes(len) as usize];
    from.read_exact(&mut message).await.unwrap();
    postcard::from_bytes(&message).unwrap()
}

/// Opens a stream about the folder, as a device that has nothing yet.
async fn join(connection: &Connection, folder: &Folder) -> (SendStream, RecvStream) {
    let (mut to, from) = connection.open_bi().await.unwrap();
    send(&mut to, &Open::Folder(folder.id())).await;
    send(&mut to, &Msg::Have(BTreeMap::new())).await;
    (to, from)
}

/// Asks for a blob.
async fn ask(connection: &Connection, open: &Open, id: Hash) -> store::Result<Option<Bytes>> {
    let (mut to, from) = connection.open_bi().await.unwrap();
    send(&mut to, open).await;
    request(to, from, id, 1000).await
}

/// A request for all of a blob, as iroh-blobs writes it: the kind, the hash and the ranges.
fn whole(id: Hash) -> Vec<u8> {
    let request = iroh_blobs::protocol::GetRequest::blob(id.0);
    [&[0], &postcard::to_stdvec(&request).unwrap()[..]].concat()
}

/// How many streams about the folder a device has.
async fn links(device: &Device) -> usize {
    device.folder.view(|engine| engine.links()).await.unwrap()
}

/// Ops by device `n`, each with a file that nobody has.
fn phantoms(n: u8, sizes: &[u64]) -> Vec<(Content, SignedOp)> {
    let (genesis, key) = (genesis("notes"), key(n));
    let mut state = FolderState::new(genesis.clone());
    state.add_members(members(&genesis, &[n]));
    let op = |(i, size): (usize, &u64)| {
        let content = Content {
            size: *size,
            exec: false,
            tree: Hash::of(format!("the chunks of {i} by {n}").as_bytes()),
            root: Hash::of(format!("file {i} by {n}").as_bytes()),
        };
        let path = path(&format!("phantom{i}"));
        let write = local_write(n, OpKind::Put { path, content }, vec![]);
        let op = key.sign(&state.draft(key.id(), 0, write).unwrap());
        state.admit(op.clone());
        (content, op)
    };
    sizes.iter().enumerate().map(op).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn three_devices_have_the_same_folder() {
    let [a, b, c] = [
        Device::new(0, &[0, 1, 2]).await,
        Device::new(1, &[0, 1, 2]).await,
        Device::new(2, &[0, 1, 2]).await,
    ];
    a.knows(&b);
    b.knows(&c);
    c.knows(&a);
    let big = noise("big", 3_000_000);
    a.write("a.md", b"from a").await.unwrap();
    b.write("b/big.bin", &big).await.unwrap();
    c.write("c.md", b"").await.unwrap();
    synced(&[&a, &b, &c], 3).await;
    for device in [&a, &b, &c] {
        assert_eq!(device.read("a.md").await.unwrap(), b"from a");
        assert_eq!(device.read("b/big.bin").await.unwrap(), big);
        assert_eq!(device.read("c.md").await.unwrap(), b"");
    }
    // One of them changes the file of another one.
    c.write("a.md", b"from c").await.unwrap();
    synced(&[&a, &b, &c], 4).await;
    assert_eq!(a.read("a.md").await.unwrap(), b"from c");
    for device in [a, b, c] {
        device.close().await;
    }
}

/// It gets the files as well, also those whose writer is not connected any more.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_joins_late_catches_up() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    for i in 0..150 {
        let (device, at) = ([&a, &b][i % 2], format!("{}/{i}.md", i % 7));
        device.write(&at, &noise(&at, 100 * i)).await.unwrap();
    }
    synced(&[&a, &b], 150).await;
    a.close().await;

    let late = Device::new(2, &[0, 1, 2]).await;
    late.knows(&b);
    // Device 1 does not know it yet, and tells it nothing.
    sleep(Duration::from_millis(300)).await;
    assert_eq!(late.ops().await, 0);
    b.folder
        .add_members(members(&genesis("notes"), &[2]))
        .await
        .unwrap();
    b.knows(&late);
    synced(&[&b, &late], 150).await;
    assert_eq!(
        late.read("2/149.md").await.unwrap(),
        noise("2/149.md", 14_900)
    );
}

/// One device loses power, and comes back somewhere else. Both sides have written meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_partition_both_sides_have_everything() {
    let [a, b, c] = [
        Device::new(0, &[0, 1, 2]).await,
        Device::new(1, &[0, 1, 2]).await,
        Device::new(2, &[0, 1, 2]).await,
    ];
    a.knows(&b);
    c.knows(&a);
    c.knows(&b);
    a.write("a.md", b"1").await.unwrap();
    synced(&[&a, &b, &c], 1).await;

    let dir = c.crash();
    a.write("a.md", b"from a").await.unwrap();
    b.write("b.md", b"from b").await.unwrap();
    synced(&[&a, &b], 3).await;
    let c = Device::open(2, dir).await;
    c.write("a.md", b"from c").await.unwrap();
    c.write("c.md", &noise("c", 400_000)).await.unwrap();
    assert_eq!((a.ops().await, c.ops().await), (3, 3));

    // It is enough if one side finds the other.
    c.knows(&a);
    synced(&[&a, &b, &c], 5).await;
    // Neither of them had seen the other's change.
    let mut heads = a.heads("a.md").await;
    assert_eq!(heads.len(), 2);
    assert_eq!(heads, c.heads("a.md").await);
    heads.dedup();
    assert_eq!(heads.len(), 2);
    assert_eq!(b.read("c.md").await.unwrap(), noise("c", 400_000));

    // And now they are live again.
    a.write("d.md", b"live").await.unwrap();
    synced(&[&a, &b, &c], 6).await;
}

/// Two versions that were made at the same time become one. Nobody has to keep the files in a
/// directory for that.
#[tokio::test(flavor = "multi_thread")]
async fn versions_made_at_the_same_time_are_merged() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    a.write("notes.md", b"one\ntwo\nthree\n").await.unwrap();
    synced(&[&a, &b], 1).await;
    let dir = b.close().await;
    a.write("notes.md", b"ONE\ntwo\nthree\n").await.unwrap();
    let b = Device::open(1, dir).await;
    b.write("notes.md", b"one\ntwo\nTHREE\n").await.unwrap();
    b.knows(&a);
    let merged = b"ONE\ntwo\nTHREE\n".to_vec();
    until("merged", async || {
        let (heads, read) = (b.heads("notes.md").await, b.read("notes.md").await);
        heads.len() == 1 && read.as_ref() == Some(&merged)
    })
    .await;
    until("merged", async || {
        a.read("notes.md").await.as_ref() == Some(&merged)
    })
    .await;
    let ops = a.all_ops().await.into_iter().map(|op| op.read().unwrap());
    assert!(
        ops.into_iter()
            .any(|op| matches!(op.kind, OpKind::Merge { .. }))
    );
}

/// Puts back an index as it was before.
fn restore(dir: &TempDir, index: Vec<u8>) {
    for file in fs::read_dir(dir.path()).unwrap().map(Result::unwrap) {
        if file.file_name().to_string_lossy().starts_with("index.db") {
            fs::remove_file(file.path()).unwrap();
        }
    }
    fs::write(dir.path().join("index.db"), index).unwrap();
}

/// Decision D8: what a device does after its disk was replaced by a backup.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_device_gets_its_own_ops_back_before_it_writes() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.write("a.md", b"1").await.unwrap();
    let dir = a.close().await;
    let index = fs::read(dir.path().join("index.db")).unwrap();

    let a = Device::open(0, dir).await;
    a.knows(&b);
    a.write("a.md", b"2").await.unwrap();
    a.write("a.md", b"3").await.unwrap();
    synced(&[&a, &b], 3).await;
    let dir = a.close().await;
    restore(&dir, index);

    let a = Device::open(0, dir).await;
    assert_eq!(a.ops().await, 1);
    a.knows(&b);
    // At once, as an agent would that does not know.
    a.write("b.md", b"4").await.unwrap();
    synced(&[&a, &b], 4).await;
    let tips = b
        .folder
        .view(|engine| engine.state().frontier()[&key(0).id()].clone());
    assert_eq!(
        tips.await
            .unwrap()
            .iter()
            .map(|tip| tip.seq)
            .collect::<Vec<_>>(),
        [4]
    );
}

/// The device that has the later ops is gone before they are here, as happens when both devices
/// connect to each other and one of the connections ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_device_waits_for_a_device_that_will_be_back() {
    let a = Device::new(0, &[0, 7]).await;
    a.write("a.md", b"1").await.unwrap();
    let dir = a.close().await;
    let index = fs::read(dir.path().join("index.db")).unwrap();
    let a = Device::open(0, dir).await;
    a.write("a.md", b"2").await.unwrap();
    a.write("a.md", b"3").await.unwrap();
    let ops = a.all_ops().await;
    let dir = a.close().await;
    restore(&dir, index);

    let a = Device::open(0, dir).await;
    let last = Tip {
        seq: 3,
        op: ops[2].id(),
    };
    let have = Msg::Have([(key(0).id(), vec![last])].into());
    let meet = async || {
        let (endpoint, connection) = connect(7, &a).await;
        let (mut to, from) = connection.open_bi().await.unwrap();
        send(&mut to, &Open::Folder(a.folder.id())).await;
        send(&mut to, &have).await;
        (endpoint, connection, to, from)
    };
    let write = a.write("b.md", b"4");
    let other = async {
        let (_endpoint, connection, _to, _from) = meet().await;
        let is_told = || a.folder.view(|engine| engine.has_heard_from_all());
        until("told", async || is_told().await.unwrap()).await;
        connection.close(VarInt::from_u32(0), b"");
        until("gone", async || links(&a).await == 0).await;
        sleep(Duration::from_secs(3)).await;
        assert_eq!(a.ops().await, 1, "it has not waited");
        let (endpoint, connection, mut to, from) = meet().await;
        send(&mut to, &Msg::Ops(ops.clone())).await;
        (endpoint, connection, to, from)
    };
    let (written, _other) = tokio::join!(write, other);
    written.unwrap();
    let tips = a.folder.view(|engine| engine.state().frontier());
    let tips = tips.await.unwrap().remove(&key(0).id()).unwrap();
    assert_eq!(tips.iter().map(|tip| tip.seq).collect::<Vec<_>>(), [4]);
}

/// A device that nobody is connected to does not wait long.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_on_its_own_can_write() {
    let alone = Device::new(0, &[0]).await;
    let start = Instant::now();
    alone.write("a.md", b"1").await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));

    let offline = Device::new(0, &[0, 1]).await;
    offline.write("a.md", b"1").await.unwrap();
    let start = Instant::now();
    offline.write("a.md", b"2").await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));
}

/// A device dials only when it has no connection to us, as after a `kill -9` and a restart. The one
/// that it dialed before is gone at its end, so it ends here too. Before, it stayed until QUIC gave
/// up on it, after 30 s, and what we had asked for on it waited 10 s (docs/SIM.md, T4).
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_dials_again_replaces_the_connection_that_it_dialed() {
    let a = Device::new(0, &[0, 7]).await;
    let (endpoint, old) = connect(7, &a).await;
    until("connected", async || a.node.connected() == [key(7).id()]).await;
    let new = endpoint.connect(a.node.address(), ALPN).await.unwrap();
    let closed = timeout(Duration::from_secs(5), old.closed()).await;
    assert!(closed.is_ok(), "the old connection is still open");
    sleep(Duration::from_millis(100)).await;
    assert_eq!(new.close_reason(), None);
    assert_eq!(a.node.connected(), [key(7).id()]);
}

/// T1 without the watcher: 4 KiB files, from the write on one device until the other has the file.
#[tokio::test(flavor = "multi_thread")]
async fn a_small_file_arrives_within_a_second() {
    const WRITES: usize = 100;
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    a.write("first.md", b"1").await.unwrap();
    synced(&[&a, &b], 1).await;

    let mut changes = b.folder.changes();
    let mut times = Vec::new();
    for i in 0..WRITES {
        let (at, data) = (format!("{i}.md"), noise(&i.to_string(), 4096));
        let start = Instant::now();
        a.write(&at, &data).await.unwrap();
        while b.read(&at).await.is_none() {
            let _ = timeout(Duration::from_secs(5), changes.changed()).await;
        }
        times.push(start.elapsed());
    }
    times.sort();
    let (p50, p95) = (times[WRITES / 2], times[WRITES * 95 / 100]);
    println!("p50 {p50:?}, p95 {p95:?}, max {:?}", times[WRITES - 1]);
    assert!(p50 < Duration::from_secs(1), "{p50:?}");
}

/// A member with a Mylla from before the protocol changed is told why they cannot sync, when it
/// connects and when we do. Any other device is only refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_speaks_an_older_protocol_is_told_why() {
    let a = Device::new(0, &[0, 7]).await;
    let old = endpoint(7, &OLD_ALPNS, QuicTransportConfig::builder()).await;
    let refused = |error| match error {
        ConnectionError::ApplicationClosed(close) => (close.error_code, close.reason),
        error => panic!("{error:?}"),
    };
    let expected = (
        VarInt::from_u32(2),
        Bytes::from_static(b"update Mylla: this device speaks mylla/1"),
    );

    let connection = old.connect(a.node.address(), OLD_ALPNS[0]).await.unwrap();
    assert_eq!(refused(connection.closed().await), expected);

    // A device that is not a member learns nothing, as with the new protocol (D10).
    let stranger = endpoint(8, &[], QuicTransportConfig::builder()).await;
    let connection = stranger.connect(a.node.address(), OLD_ALPNS[0]);
    let connection = connection.await.unwrap();
    let nothing = (VarInt::from_u32(1), Bytes::new());
    assert_eq!(refused(connection.closed().await), nothing);

    // It is a member, and we know where it is.
    a.node.add_address(old.addr());
    let incoming = timeout(Duration::from_secs(10), old.accept()).await;
    let connection = incoming.unwrap().unwrap().await.unwrap();
    assert_eq!(connection.alpn(), OLD_ALPNS[0]);
    assert_eq!(refused(connection.closed().await), expected);
    assert!(a.node.connected().is_empty());
}

/// T2. Counts what one device asks for and what the other one sends.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_small_edit_only_the_changed_chunks_and_nodes_come() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    let mut data = noise("edit", 30_000_000);
    a.write("a.bin", &data).await.unwrap();
    synced(&[&a, &b], 1).await;
    let (asked, came) = (a.store.count().0, b.store.count().1);
    assert!(asked > 100 && came > 30_000_000, "{asked}, {came}");
    let before = a.parts(&a.heads("a.bin").await[0]).await;

    data.insert(15_000_000, b'x');
    a.write("a.bin", &data).await.unwrap();
    synced(&[&a, &b], 2).await;
    let (asked, came) = (a.store.count().0, b.store.count().1);
    // What B did not have: the nodes on the way from the new chunks to the root.
    let before: BTreeSet<_> = before.into_iter().map(|(part, _)| part).collect();
    let mut new = a.parts(&a.heads("a.bin").await[0]).await;
    new.retain(|(part, _)| !before.contains(part));
    let (nodes, chunks): (Vec<_>, Vec<_>) =
        new.iter().partition(|(p, _)| matches!(p, Part::Node(_)));
    let bytes = |parts: &[&(Part, usize)]| parts.iter().map(|(_, len)| *len as u64).sum::<u64>();
    let (node_bytes, chunk_bytes) = (bytes(&nodes), bytes(&chunks));
    let op = a.all_ops().await.pop().unwrap();
    let op_bytes = (op.body.len() + op.sig.len()) as u64;
    println!(
        "{asked} blobs, {came} bytes: {} nodes of {node_bytes} bytes, {} chunks of {chunk_bytes}, \
         and an op of {op_bytes} bytes",
        nodes.len(),
        chunks.len()
    );
    assert!((1..=2).contains(&chunks.len()), "{} chunks", chunks.len());
    // Spec §7: under 2 KiB of metadata.
    assert!(
        node_bytes + op_bytes < 2048,
        "{node_bytes} + {op_bytes} bytes"
    );
    assert_eq!((asked, came), (new.len() as u64, node_bytes + chunk_bytes));
    assert_eq!(b.read("a.bin").await.unwrap(), data);
}

/// Spec §7: what versions of a file have in common comes once, also when they are fetched at the
/// same time. The file was saved a few times while the other device was away.
#[tokio::test(flavor = "multi_thread")]
async fn what_the_versions_of_a_file_have_in_common_comes_once() {
    const VERSIONS: usize = 5;
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    let mut data = noise("versions", 10_000_000);
    let mut blobs = BTreeMap::new();
    for i in 0..VERSIONS {
        data.insert(i * 2_000_000, b'x');
        a.write("a.bin", &data).await.unwrap();
        let content = a.heads("a.bin").await[0];
        blobs.extend(a.parts(&content).await);
    }
    a.store.count();
    a.knows(&b);
    synced(&[&a, &b], VERSIONS).await;
    until("all here", async || {
        let wanted = b.folder.view(|engine| engine.wanted_for_history());
        wanted.await.unwrap() == 0
    })
    .await;
    // What device A was asked to send, also if it was not needed by the time it came, and what
    // device B stored.
    let (asked, came) = (a.store.count().0, b.store.count().1);
    let unique = blobs.values().sum::<usize>() as u64;
    println!(
        "{asked} blobs were asked for and {came} bytes came, of {} blobs and {unique} bytes",
        blobs.len()
    );
    // The newest version waits for a blob that an older one is getting for 1 s at most, and then
    // asks for it as well. On a busy machine, a few of them can come twice.
    assert!(
        asked < blobs.len() as u64 + 16,
        "{asked} of {}",
        blobs.len()
    );
    assert!(came < unique + 16 * MAX_CHUNK as u64, "{came} of {unique}");
    assert_eq!(b.read("a.bin").await.unwrap(), data);
}

/// Spec §4.2: ops first, then small files, then the rest.
#[tokio::test(flavor = "multi_thread")]
async fn large_files_do_not_hold_up_a_small_one() {
    const LARGE: usize = 20;
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    for i in 0..LARGE {
        let at = format!("{i}.bin");
        a.write(&at, &noise(&at, 8_000_000)).await.unwrap();
    }
    let start = Instant::now();
    a.knows(&b);
    until("started", async || b.ops().await == LARGE).await;
    let written = Instant::now();
    a.write("small.md", b"small").await.unwrap();
    until("there", async || b.read("small.md").await.is_some()).await;
    let small = written.elapsed();
    synced(&[&a, &b], LARGE + 1).await;
    let large = start.elapsed();
    println!("a small file came in {small:?}, {LARGE} large ones in {large:?}");
    assert!(small < large / 4, "{small:?} of {large:?}");
    assert_eq!(b.read("7.bin").await.unwrap(), noise("7.bin", 8_000_000));
}

/// Nothing else notices the damage, so reading the file has to.
#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_that_was_damaged_on_disk_is_fetched_again() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    let data = noise("disk", 2_000_000);
    a.write("a.bin", &data).await.unwrap();
    synced(&[&a, &b], 1).await;
    let dir = b.close().await;
    let blobs = fs::read_dir(dir.path().join("blobs/data")).unwrap();
    let mut damaged = 0;
    for blob in blobs.map(|file| file.unwrap().path()) {
        // Chunks, not the nodes of the tree, which are files as well.
        let is_chunk = fs::metadata(&blob).unwrap().len() >= MIN_CHUNK as u64;
        if blob.extension().unwrap() == "data" && is_chunk && damaged < 3 {
            let mut chunk = fs::read(&blob).unwrap();
            chunk[10_000] ^= 1;
            fs::write(&blob, chunk).unwrap();
            damaged += 1;
        }
    }
    assert_eq!(damaged, 3);

    let b = Device::open(1, dir).await;
    let content = b.heads("a.bin").await[0];
    let error = b.folder.read(&content, u64::MAX).await.unwrap_err();
    assert!(matches!(error, SyncError::NotThere), "nobody is connected");
    b.knows(&a);
    b.can_ask().await;
    assert_eq!(b.folder.read(&content, u64::MAX).await.unwrap(), data);
    // It was not only fetched but also repaired.
    a.close().await;
    assert_eq!(b.read("a.bin").await.unwrap(), data);
}

/// A file has no size limit, so one that does not fit on the disk is not fetched (Q11). Otherwise it
/// would fill the disk. Once there is room, it comes.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_does_not_fit_on_the_disk_is_not_fetched() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    b.store.is_full.store(true, Ordering::Relaxed);
    a.knows(&b);
    let data = noise("large", 300_000);
    a.write("large.bin", &data).await.unwrap();
    until("there", async || b.ops().await == 1).await;
    let content = b.heads("large.bin").await[0];
    let error = b.folder.read(&content, u64::MAX).await.unwrap_err();
    assert!(
        matches!(error, SyncError::Store(StoreError::NoRoom(_))),
        "{error}"
    );
    // The folder has tried to fetch it in the meantime, more than once. Only the first try looked
    // whether it was here.
    let looks = b.store.looks.load(Ordering::Relaxed);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(b.store.count().1, 0, "nothing came");
    assert_eq!(b.store.looks.load(Ordering::Relaxed), looks);
    assert_eq!(b.read("large.bin").await, None);

    b.store.is_full.store(false, Ordering::Relaxed);
    until("there", async || b.read("large.bin").await.is_some()).await;
    assert_eq!(b.read("large.bin").await.unwrap(), data);
    for device in [a, b] {
        device.close().await;
    }
}

/// A version that did not fit is not looked at again until the next start. Once a fetch or an import
/// has brought it, it is here, also when the disk is full again: so it can be restored, or kept by the
/// deletion of a conflict copy. Before, it failed with `NoRoom` until the next start.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_that_came_after_all_is_here_on_a_full_disk() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    let no_room = async |at: &str| {
        b.store.is_full.store(true, Ordering::Relaxed);
        let data = noise(at, 300_000);
        a.write(at, &data).await.unwrap();
        until("there", async || !b.heads(at).await.is_empty()).await;
        let content = b.heads(at).await[0];
        let error = b.folder.read(&content, u64::MAX).await.unwrap_err();
        assert!(matches!(error, SyncError::Store(StoreError::NoRoom(_))));
        (data, content)
    };

    // It comes from `a` once there is room.
    let (_, fetched) = no_room("fetched.bin").await;
    b.store.is_full.store(false, Ordering::Relaxed);
    until("fetched", async || b.read("fetched.bin").await.is_some()).await;
    b.store.is_full.store(true, Ordering::Relaxed);
    b.put("again.bin", fetched).await.unwrap();

    // `a` is gone, and the same file is saved on `b`.
    let (data, imported) = no_room("imported.bin").await;
    a.close().await;
    b.store.is_full.store(false, Ordering::Relaxed);
    let source = Box::new(io::Cursor::new(data));
    assert_eq!(b.folder.import(source, false).await.unwrap(), imported);
    b.store.is_full.store(true, Ordering::Relaxed);
    b.put("mine.bin", imported).await.unwrap();

    assert_eq!(b.heads("again.bin").await, [fetched]);
    assert_eq!(b.heads("mine.bin").await, [imported]);
    b.close().await;
}

/// A look whether a version that does not fit is here can miss content that comes while it looks.
/// Before, it noted the version as not here all the same, so a restore of it, or the deletion of a
/// conflict copy that keeps it, failed with `NoRoom` until the next start.
#[tokio::test(flavor = "multi_thread")]
async fn content_that_came_during_a_look_is_here_on_a_full_disk() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    let data = noise("raced", 300_000);
    let content = a.import(&data).await;
    a.close().await;
    b.store.is_full.store(true, Ordering::Relaxed);
    // The look finds the root of the tree missing, and the file comes before it says so.
    *b.store.hold.lock().unwrap() = Some(content.tree);
    let import = async {
        b.store.held.notified().await;
        b.store.is_full.store(false, Ordering::Relaxed);
        let source = Box::new(io::Cursor::new(data.clone()));
        assert_eq!(b.folder.import(source, false).await.unwrap(), content);
        b.store.is_full.store(true, Ordering::Relaxed);
        b.store.go.notify_one();
    };
    let (looked, ()) = tokio::join!(b.put("first.bin", content), import);
    let error = looked.unwrap_err();
    assert!(
        matches!(error, SyncError::Store(StoreError::NoRoom(_))),
        "{error}"
    );
    b.put("second.bin", content).await.unwrap();
    assert_eq!(b.heads("second.bin").await, [content]);
    b.close().await;
}

/// Spec §4.2: a repair that nobody waits for, as after a scrub, has the turn of its file. A large
/// file that a scrub found damaged must not go before the small files, as if someone waited for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_scrub_repairs_a_file_in_its_own_turn() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    let mut contents = Vec::new();
    for (at, len) in [("small.bin", 300_000), ("large.bin", 2_000_000)] {
        a.write(at, &noise(at, len)).await.unwrap();
        contents.push(a.heads(at).await[0]);
    }
    synced(&[&a, &b], 2).await;
    let dir = a.close().await;
    for blob in fs::read_dir(dir.path().join("blobs/data")).unwrap() {
        let blob = blob.unwrap().path();
        // Chunks, not the nodes of the trees, which a start would find.
        let is_chunk = fs::metadata(&blob).unwrap().len() >= MIN_CHUNK as u64;
        if blob.extension().unwrap() == "data" && is_chunk {
            let mut chunk = fs::read(&blob).unwrap();
            chunk[100] ^= 1;
            fs::write(&blob, chunk).unwrap();
        }
    }
    let a = Device::open(0, dir).await;
    a.knows(&b);
    a.can_ask().await;
    // A scrub reads what counts as here, which a start looks at first: on a slow machine, that takes
    // a moment.
    let has = |contents: Vec<Content>| {
        move |engine: &Engine<Index>| contents.iter().all(|c| engine.has(c))
    };
    until("all is here", async || {
        a.folder.view(has(contents.clone())).await.unwrap()
    })
    .await;
    b.store.priorities.lock().unwrap().clear();
    let scrubbed = a.folder.scrub(u64::MAX).await.unwrap();
    assert_eq!((scrubbed.repaired, scrubbed.damaged), (2, Vec::new()));
    let priorities: BTreeSet<_> = b
        .store
        .priorities
        .lock()
        .unwrap()
        .clone()
        .into_iter()
        .collect();
    let turns = [Priority::Large, Priority::Small].map(|priority| priority as i32);
    assert_eq!(priorities, turns.into());
    for device in [a, b] {
        device.close().await;
    }
}

/// A start looks at all content again, since a crash may have cost some blobs. What is all here
/// counts as here, also on a disk that has no room for it any more.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_here_stays_here_on_a_full_disk() {
    let a = Device::new(0, &[0]).await;
    a.write("large.bin", &noise("large", 300_000))
        .await
        .unwrap();
    let content = a.heads("large.bin").await[0];
    let dir = a.close().await;
    let node = Node::start(key(0), &Config::local()).await.unwrap();
    let (folder, store) = open_with(&node, dir.path(), true).await;
    let has = || folder.view(move |engine| (engine.has(&content), engine.wanted()));
    until("here", async || has().await.unwrap() == (true, 0)).await;
    assert_eq!(store.count().1, 0, "nothing came");
    node.close().await;
    store.inner.close().await.unwrap();
}

/// A writer can put a few nodes in every member's store that name each other over and over, and a
/// record that claims any size over them (Q11). A write of that content, as a restore of the
/// writer's version or the deletion of a conflict copy that keeps it, looked up every place of the
/// tree before it made an op: 2^50 of them. Now it costs what a fetch does, at most two lookups for
/// each 16 KiB of the disk, and once until the next start. A file that is here is still written.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_of_a_record_that_claims_any_size_looks_up_what_the_disk_holds() {
    let b = Device::new(0, &[0]).await;
    let here = b.import(&noise("here", 300_000)).await;
    b.store.full_size.store(64 << 20, Ordering::Relaxed);
    b.store.is_full.store(true, Ordering::Relaxed);
    b.put("here.bin", here).await.unwrap();

    let mut below = b.store.put(noise("chunk", MIN_CHUNK).into()).await.unwrap();
    for level in 0..=9u8 {
        let node: Vec<u8> = [level].into_iter().chain([below.0; 32].concat()).collect();
        below = b.store.put(node.into()).await.unwrap();
    }
    let content = Content {
        size: u64::MAX,
        exec: false,
        tree: below,
        root: Hash::of(b"file"),
    };
    let write = local_write(
        0,
        OpKind::Put {
            path: path("copy"),
            content,
        },
        vec![],
    );
    for most in [2 * 4096, 0] {
        let before = b.store.looks.load(Ordering::Relaxed);
        let written = timeout(Duration::from_secs(20), b.folder.write(write.clone())).await;
        let error = written.expect("it stops").unwrap_err();
        assert!(
            matches!(error, SyncError::Store(StoreError::NoRoom(_))),
            "{error}"
        );
        let looks = b.store.looks.load(Ordering::Relaxed) - before;
        assert!(looks <= most, "{looks}");
    }
    assert_eq!(b.heads("copy").await, []);
    b.close().await;
}

/// A tree that cannot be the file's is the fault of its record, so no peer can help. The folder
/// stops asking for it until the next start, and says why. Here, all of its blobs are here.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_whose_tree_is_wrong_is_not_asked_for_again() {
    let b = Device::new(1, &[1, 7]).await;
    let chunk = b.store.put(noise("chunk", 20_000).into()).await.unwrap();
    // A node for more chunks than a file of 16 KiB can have, and a chunk where a node should be.
    let node: Vec<u8> = [0]
        .into_iter()
        .chain((0..32).flat_map(|_| chunk.0))
        .collect();
    let node = b.store.put(node.into()).await.unwrap();
    let records = [("many.bin", node, 16 * 1024), ("chunk.bin", chunk, 20_000)];
    let (genesis, key) = (genesis("notes"), key(7));
    let mut state = FolderState::new(genesis.clone());
    state.add_members(members(&genesis, &[7]));
    let mut ops = Vec::new();
    for (at, tree, size) in records {
        let content = Content {
            size,
            exec: false,
            tree,
            root: Hash::of(at.as_bytes()),
        };
        let write = local_write(
            7,
            OpKind::Put {
                path: path(at),
                content,
            },
            vec![],
        );
        let op = key.sign(&state.draft(key.id(), 0, write).unwrap());
        state.admit(op.clone());
        ops.push(op);
    }
    let (_endpoint, connection) = connect_with(7, &b, QuicTransportConfig::builder()).await;
    let (mut to, _from) = join(&connection, &b.folder).await;
    send(&mut to, &Msg::Ops(ops)).await;
    let bad = BTreeMap::from([
        (path("chunk.bin"), ContentError::BadTree),
        (path("many.bin"), ContentError::BadTree),
    ]);
    let view = || b.folder.view(|engine| (engine.bad(), engine.wanted()));
    until("given up", async || {
        view().await.unwrap() == (bad.clone(), 0)
    })
    .await;
    b.close().await;
}

/// The connection stays, and the device says that it has written files. But it never sends one.
mod a_member_that_does_not_answer {
    use super::*;

    /// `streams` is how many we may open.
    async fn holds_up_nobody_else(streams: u32) {
        let [a, b] = [
            Device::new(0, &[0, 1, 7]).await,
            Device::new(1, &[0, 1, 7]).await,
        ];
        a.knows(&b);
        a.write("first.md", b"1").await.unwrap();
        let transport = QuicTransportConfig::builder();
        let transport = transport.max_concurrent_bidi_streams(VarInt::from_u32(streams));
        let (_endpoint, broken) = connect_with(7, &b, transport).await;
        let (mut to, _from) = join(&broken, &b.folder).await;
        let (contents, ops): (Vec<_>, _) =
            phantoms(7, &[10, 5_000_000].repeat(40)).into_iter().unzip();
        send(&mut to, &Msg::Ops(ops)).await;
        until("there", async || b.ops().await == contents.len() + 1).await;

        let start = Instant::now();
        let large = noise("large", 3_000_000);
        a.write("small.md", b"small").await.unwrap();
        a.write("large.bin", &large).await.unwrap();
        until("there", async || b.read("small.md").await.is_some()).await;
        until("there", async || b.read("large.bin").await.is_some()).await;
        println!("{streams} streams: {:?}", start.elapsed());
        assert!(start.elapsed() < Duration::from_secs(5));

        // Someone who waits for such a file hears that it is not there.
        let read = b.folder.read(&contents[0], u64::MAX);
        let read = timeout(Duration::from_secs(25), read).await;
        let error = read.expect("an answer").unwrap_err();
        assert!(matches!(error, SyncError::NotThere), "{error}");
    }

    /// It has passed on the ops of device 0, but not its files. Then that device connects itself.
    async fn passes_on_ops(streams: u32) {
        const FILES: usize = 64;
        let [a, b] = [
            Device::new(0, &[0, 1, 7]).await,
            Device::new(1, &[0, 1, 7]).await,
        ];
        a.write_files(FILES, 1000).await;
        let transport = QuicTransportConfig::builder();
        let transport = transport.max_concurrent_bidi_streams(VarInt::from_u32(streams));
        let (_endpoint, broken) = connect_with(7, &b, transport).await;
        let (mut to, _from) = join(&broken, &b.folder).await;
        send(&mut to, &Msg::Ops(a.all_ops().await)).await;
        until("there", async || b.ops().await == FILES).await;
        // Now all that can be asked for is asked for, and more waits for its turn.
        sleep(Duration::from_millis(500)).await;

        let start = Instant::now();
        a.knows(&b);
        a.write("note.md", b"new").await.unwrap();
        until("there", async || b.read("note.md").await.is_some()).await;
        println!("{streams} streams: a new file after {:?}", start.elapsed());
        synced(&[&a, &b], FILES + 1).await;
        println!("{streams} streams: all after {:?}", start.elapsed());
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn and_lets_us_open_no_stream_does_not_stand_in_for_the_writer() {
        passes_on_ops(0).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn and_lets_us_ask_does_not_stand_in_for_the_writer() {
        passes_on_ops(1000).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn and_lets_us_open_no_stream_holds_up_nobody_else() {
        holds_up_nobody_else(0).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn and_lets_us_ask_holds_up_nobody_else() {
        holds_up_nobody_else(1000).await;
    }
}

/// Spec §4.3. Two devices have all files, and a third one gets them.
mod two_sources {
    use super::*;

    const FILES: usize = 16;

    /// The two that have everything, with slow lines, and how many blobs there are.
    async fn two_slow_devices(pace: u64) -> (Device, Device, u64) {
        let [a, b] = [
            Device::new(0, &[0, 1, 2]).await,
            Device::new(1, &[0, 1, 2]).await,
        ];
        let contents = a.write_files(FILES, 1_000_000).await;
        a.knows(&b);
        synced(&[&a, &b], FILES).await;
        a.store.slow_down(pace);
        b.store.slow_down(pace);
        let blobs = a.blobs(&contents).await;
        (a, b, blobs)
    }

    /// It comes when all files are wanted already, and most of them wait for their turn.
    #[tokio::test(flavor = "multi_thread")]
    async fn one_that_connects_later_helps_as_well() {
        let (a, b, blobs) = two_slow_devices(10).await;
        let c = Device::new(2, &[0, 1, 2]).await;
        c.knows(&a);
        until("started", async || a.store.sent() > 20).await;
        c.knows(&b);
        synced(&[&a, &b, &c], FILES).await;
        let sent = [&a, &b].map(|device| device.store.sent());
        println!("{sent:?} of {blobs} blobs");
        assert!(sent[0] > blobs / 4 && sent[1] > blobs / 4, "{sent:?}");
    }

    /// Both lines are slow, but both devices send all the time. To ask the one for what the other
    /// is sending would only make it worse.
    #[tokio::test(flavor = "multi_thread")]
    async fn on_slow_lines_nothing_comes_twice() {
        let (a, b, blobs) = two_slow_devices(50).await;
        let c = Device::new(2, &[0, 1, 2]).await;
        let start = Instant::now();
        c.knows(&a);
        c.knows(&b);
        synced(&[&a, &b, &c], FILES).await;
        let sent = [&a, &b].map(|device| device.store.sent());
        println!("{sent:?} of {blobs} blobs in {:?}", start.elapsed());
        assert!(sent[0] + sent[1] <= blobs + blobs / 20, "{sent:?}");
        assert!(sent[0] > blobs / 4 && sent[1] > blobs / 4, "{sent:?}");
    }
}

/// Someone saves a file faster than the line can send it.
#[tokio::test(flavor = "multi_thread")]
async fn the_newest_version_comes_before_those_that_it_replaced() {
    const VERSIONS: usize = 12;
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    a.write("first.md", b"1").await.unwrap();
    synced(&[&a, &b], 1).await;
    a.store.slow_down(20);
    // Faster than the line, also on a slow machine, where a save can take longer than sending a
    // version: nothing is sent until all are saved and their ops are there.
    let line = a.store.line.lock().await;
    for i in 0..VERSIONS {
        let data = noise(&i.to_string(), 1_500_000);
        a.write("a.bin", &data).await.unwrap();
    }
    let counts = async || {
        let counts = |engine: &Engine<Index>| (engine.wanted(), engine.wanted_for_history());
        b.folder.view(counts).await.unwrap()
    };
    until("told", async || b.ops().await == VERSIONS + 1).await;
    drop(line);
    until("there", async || counts().await.0 == 0).await;
    let (_, older) = counts().await;
    println!("{older} older versions to come");
    assert!(older >= VERSIONS / 2, "{older}");
    until("all here", async || counts().await == (0, 0)).await;
}

/// Many files are on their way, and someone opens one of the last.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_someone_waits_for_does_not_wait_for_the_others() {
    const FILES: usize = 40;
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    let contents = a.write_files(FILES, 1_000_000).await;
    a.store.slow_down(100);
    a.knows(&b);
    until("started", async || a.store.sent() > 5).await;
    let before = a.store.sent();
    let file = b.folder.read(&contents[FILES - 1], u64::MAX).await;
    let sent = a.store.sent() - before;
    let data = noise(&format!("{}.bin", FILES - 1), 1_000_000);
    assert_eq!(file.unwrap(), data);
    // The file has about 15 blobs. If they had to wait for their turn with those of the 16 others
    // that are on their way, it would be 250.
    println!("{sent} blobs were sent in the meantime");
    assert!(sent < 150, "{sent}");
}

/// v0 promise: every past version is one command away. Also if the only device that was there when
/// it was written is gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_was_away_gets_the_older_versions_as_well() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    let mut older = Vec::new();
    for i in 0..20 {
        let data = noise(&i.to_string(), 100_000 * (i % 3) + 10);
        a.write("a.md", &data).await.unwrap();
        older.push((a.heads("a.md").await[0], data));
    }
    a.knows(&b);
    synced(&[&a, &b], 20).await;
    until("all here", async || {
        let wanted = b.folder.view(|engine| engine.wanted_for_history());
        wanted.await.unwrap() == 0
    })
    .await;
    a.close().await;
    for (content, data) in older {
        assert_eq!(b.folder.read(&content, u64::MAX).await.unwrap(), data);
    }
}

/// Others would get an op for a file that nobody has.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_needs_its_content() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    let content = a.import(b"only on a").await;
    let error = b.put("b.md", content).await.unwrap_err();
    assert!(matches!(error, SyncError::NotThere), "{error}");
    assert_eq!(b.ops().await, 0);

    // It is enough if a connected device has it.
    a.knows(&b);
    b.can_ask().await;
    b.put("b.md", content).await.unwrap();
    assert_eq!(b.read("b.md").await.unwrap(), b"only on a");
}

/// Decision D8. The first device that it meets was away itself, and does not know better.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_write_waits_for_all_other_members() {
    let [a, b, c] = [
        Device::new(0, &[0, 1, 2]).await,
        Device::new(1, &[0, 1, 2]).await,
        Device::new(2, &[0, 1, 2]).await,
    ];
    a.write("a.md", b"1").await.unwrap();
    let dir = a.close().await;
    let index = fs::read(dir.path().join("index.db")).unwrap();
    let a = Device::open(0, dir).await;
    a.knows(&b);
    a.write("a.md", b"2").await.unwrap();
    synced(&[&a, &b], 2).await;
    let dir = a.close().await;
    restore(&dir, index);

    let a = Device::open(0, dir).await;
    a.knows(&c);
    until("connected", async || c.ops().await == 1).await;
    let meet = async {
        sleep(Duration::from_millis(300)).await;
        a.knows(&b);
    };
    let (written, ()) = tokio::join!(a.write("b.md", b"3"), meet);
    written.unwrap();
    synced(&[&a, &b, &c], 3).await;
    let tips = c
        .folder
        .view(|engine| engine.state().frontier()[&key(0).id()].len());
    assert_eq!(tips.await.unwrap(), 1, "the log has forked");
}

/// A laptop that is closed says nothing, and its connection just goes quiet. The other device is a
/// process of its own here, so that it can be stopped.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_falls_silent_is_found_again() {
    /// Ends the process also when the test fails.
    struct Process(Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    impl Process {
        fn signal(&self, signal: &str) {
            let pid = self.0.id().to_string();
            let done = Command::new("kill").args([signal, &pid]).status();
            assert!(done.unwrap().success());
        }
    }

    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "a_process_of_its_own",
            "--ignored",
            "--nocapture",
        ])
        .env(IS_CHILD, "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let output = io::BufReader::new(child.stdout.take().unwrap());
    let b = Process(child);
    let (lines, mut said) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        let lines_out = output.lines().map_while(Result::ok);
        lines_out.for_each(|line| drop(lines.send(line)));
    });
    let mut hear = async |what: &str| {
        let found = async {
            loop {
                let line = said.recv().await.expect("it has ended");
                // The test harness may have left something in front of it.
                if let Some((_, rest)) = line.split_once(what) {
                    return rest.to_owned();
                }
            }
        };
        let found = timeout(Duration::from_secs(60), found).await;
        found.unwrap_or_else(|_| panic!("never heard {what:?}"))
    };

    let a = Device::new(0, &[0, 1]).await;
    let address = hear("listens on ").await.parse().unwrap();
    let id = EndpointId::from_bytes(&key(1).id().0).unwrap();
    a.node
        .add_address(EndpointAddr::new(id).with_ip_addr(address));
    a.write("a.md", b"1").await.unwrap();
    hear("has 1 files").await;

    b.signal("-STOP");
    let start = Instant::now();
    until("noticed", async || a.node.connected().is_empty()).await;
    println!("noticed after {:?}", start.elapsed());
    a.write("b.md", b"2").await.unwrap();
    b.signal("-CONT");
    let start = Instant::now();
    hear("has 2 files").await;
    println!("in sync {:?} after it came back", start.elapsed());
}

const IS_CHILD: &str = "MYLLA_TEST_IS_CHILD";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "the other process of a_device_that_falls_silent_is_found_again"]
async fn a_process_of_its_own() {
    if std::env::var_os(IS_CHILD).is_none() {
        return;
    }
    let b = Device::new(1, &[0, 1]).await;
    let address = b.node.address();
    println!("listens on {}", address.ip_addrs().next().unwrap());
    let mut changes = b.folder.changes();
    let report = async {
        loop {
            let count = b.ops().await;
            let files = async |n: usize| b.read(["a.md", "b.md"][n]).await.is_some();
            if count > 0 && files(count - 1).await {
                println!("has {count} files");
            }
            let _ = timeout(Duration::from_millis(100), changes.changed()).await;
        }
    };
    // Until the test that has started it is gone.
    let end = tokio::task::spawn_blocking(|| io::stdin().read_line(&mut String::new()));
    tokio::select! {
        () = report => {}
        _ = end => {}
    }
}

/// Decision D10.
mod membership {
    use super::*;

    /// What comes back on a new stream, if anything does.
    async fn say(connection: &Connection, first: &Open, then: &[u8]) -> Result<Vec<u8>, Refused> {
        let (mut to, mut from) = connection.open_bi().await.map_err(|_| Refused(None))?;
        let open = postcard::to_stdvec(first).unwrap();
        let len = (open.len() as u32).to_be_bytes();
        let message = [&len, &open[..], then].concat();
        // It may be refused before all of it is sent.
        let _ = to.write_all(&message).await;
        let mut answer = vec![0; 5];
        match timeout(Duration::from_secs(5), from.read_exact(&mut answer))
            .await
            .unwrap()
        {
            Ok(()) => Ok(answer),
            Err(ReadExactError::ReadError(ReadError::Reset(code))) => Err(Refused(Some(code))),
            Err(_) => Err(Refused(None)),
        }
    }

    /// With the code of the stream, or with the whole connection.
    #[derive(Debug, PartialEq)]
    struct Refused(Option<VarInt>);

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stranger_gets_nothing() {
        let a = Device::new(0, &[0, 1]).await;
        a.write("a.md", b"secret").await.unwrap();
        let (_endpoint, stranger) = connect(7, &a).await;
        let blob = Open::Blob {
            folder: a.folder.id(),
            priority: Priority::Small,
        };
        for open in [Open::Folder(a.folder.id()), blob] {
            assert_eq!(say(&stranger, &open, b"").await, Err(Refused(None)));
        }
        let reason = stranger.closed().await;
        let iroh::endpoint::ConnectionError::ApplicationClosed(reason) = reason else {
            panic!("{reason:?}");
        };
        assert_eq!((reason.error_code, &reason.reason[..]), (REFUSED, &b""[..]));
        assert!(a.node.connected().is_empty());
    }

    /// It is a member of one folder. It cannot even find out if there is another one, or what is in
    /// it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_member_of_another_folder_gets_nothing_of_this_one() {
        let a = Device::new(0, &[0, 1]).await;
        a.write("a.md", b"secret").await.unwrap();
        let secret = a.heads("a.md").await[0];

        let dir = tempdir();
        let other = genesis("other");
        drop(Index::create(&dir.path().join("index.db"), &other).unwrap());
        let (folder, store) = open(&a.node, dir.path()).await;
        folder.add_members(members(&other, &[0, 7])).await.unwrap();
        let shared = store.put(b"for both".as_slice().into()).await.unwrap();

        let (_endpoint, member) = connect(7, &a).await;
        assert!(say(&member, &Open::Folder(folder.id()), b"").await.is_ok());
        let refused = Err(Refused(Some(REFUSED)));
        for id in [a.folder.id(), FolderId(Hash::of(b"no such folder"))] {
            assert_eq!(say(&member, &Open::Folder(id), b"").await, refused);
            let blob = Open::Blob {
                folder: id,
                priority: Priority::Old,
            };
            assert_eq!(say(&member, &blob, b"").await, refused);
        }

        let get = async |folder: FolderId, id: Hash| {
            let priority = Priority::Old;
            ask(&member, &Open::Blob { folder, priority }, id).await
        };
        let blob = get(folder.id(), shared).await.unwrap();
        assert_eq!(blob.unwrap(), b"for both".as_slice());
        // A hash from one folder opens nothing in another.
        for id in [secret.tree, Hash::of(b"secret")] {
            assert_eq!(get(folder.id(), id).await.unwrap(), None);
            assert!(get(a.folder.id(), id).await.is_err());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_device_that_is_removed_is_cut_off() {
        let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
        a.knows(&b);
        a.write("a.md", b"1").await.unwrap();
        synced(&[&a, &b], 1).await;
        let (_endpoint, removed) = connect(1, &a).await;
        assert!(
            say(&removed, &Open::Folder(a.folder.id()), b"")
                .await
                .is_ok()
        );

        let mut members = members(&genesis("notes"), &[0, 1]);
        members.remove(key(1).id(), None);
        a.folder.add_members(members).await.unwrap();
        a.write("a.md", b"2").await.unwrap();
        removed.closed().await;
        until("alone", async || a.node.connected().is_empty()).await;
        // It does not know yet that it was removed, and tries again.
        sleep(Duration::from_secs(1)).await;
        assert_eq!(b.ops().await, 1);
        let (_endpoint, removed) = connect(1, &a).await;
        let again = say(&removed, &Open::Folder(a.folder.id()), b"").await;
        assert_eq!(again, Err(Refused(None)));
    }

    /// It is still a member of another folder, so the connection stays.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_device_that_is_removed_gets_no_more_of_a_blob() {
        const LEN: usize = 20_000_000;
        let a = Device::new(0, &[0, 7]).await;
        let dir = tempdir();
        let other = genesis("other");
        drop(Index::create(&dir.path().join("index.db"), &other).unwrap());
        let (folder, store) = open(&a.node, dir.path()).await;
        folder.add_members(members(&other, &[0, 7])).await.unwrap();

        let (_endpoint, member) = connect(7, &a).await;
        let mut streams = Vec::new();
        for (folder, store) in [(&a.folder, &a.store), (&folder, &store)] {
            let blob = store.put(noise("blob", LEN).into()).await.unwrap();
            let (mut to, mut from) = member.open_bi().await.unwrap();
            let open = Open::Blob {
                folder: folder.id(),
                priority: Priority::Small,
            };
            send(&mut to, &open).await;
            to.write_all(&whole(blob)).await.unwrap();
            to.finish().unwrap();
            from.read_exact(&mut [0; 1000]).await.unwrap();
            streams.push(from);
        }
        let mut members = members(&genesis("notes"), &[0, 7]);
        members.remove(key(7).id(), None);
        a.folder.add_members(members).await.unwrap();
        // What is on its way already still comes.
        sleep(Duration::from_millis(300)).await;
        let mut sizes = Vec::new();
        for mut from in streams {
            let mut size = 0;
            while let Ok(Some(chunk)) = from.read_chunk(usize::MAX).await {
                size += chunk.len();
            }
            sizes.push(size);
        }
        assert!(sizes[0] < LEN / 4, "{sizes:?}");
        assert!(sizes[1] >= LEN - 1000, "{sizes:?}");
    }

    /// Decision D13. It is a member, but its program is broken or hostile.
    #[tokio::test(flavor = "multi_thread")]
    async fn nonsense_ends_the_stream_and_nothing_else() {
        let [a, b] = [
            Device::new(0, &[0, 1, 7]).await,
            Device::new(1, &[0, 1, 7]).await,
        ];
        a.knows(&b);
        let (_endpoint, broken) = connect(7, &a).await;
        let too_long = (MAX_MSG as u32 + 1).to_be_bytes().to_vec();
        let endless = u32::MAX.to_be_bytes().to_vec();
        let garbage = [&5u32.to_be_bytes()[..], &[0xff; 5]].concat();
        let trailing = [&2u32.to_be_bytes()[..], &[2, 2]].concat();
        for nonsense in [too_long, endless, garbage, trailing] {
            let (mut to, mut from) = broken.open_bi().await.unwrap();
            let open = postcard::to_stdvec(&Open::Folder(a.folder.id())).unwrap();
            let len = (open.len() as u32).to_be_bytes();
            let message = [&len, &open[..], &nonsense].concat();
            to.write_all(&message).await.unwrap();
            // First comes what the folder has, and then the end.
            let end = timeout(Duration::from_secs(5), from.read_to_end(MAX_MSG)).await;
            assert!(end.is_ok(), "the stream is still open");
        }
        for nonsense in [&[][..], &[0, 0, 0, 1, 9], &[0xff; 8]] {
            let (mut to, mut from) = broken.open_bi().await.unwrap();
            to.write_all(nonsense).await.unwrap();
            to.finish().unwrap();
            let end = timeout(Duration::from_secs(5), from.read_to_end(MAX_MSG)).await;
            assert!(end.unwrap().is_err());
        }
        a.write("a.md", b"1").await.unwrap();
        b.write("b.md", b"2").await.unwrap();
        synced(&[&a, &b], 2).await;
    }

    /// A peer claims that we have written more than we know of. We cannot tell if that is true, so
    /// we wait for a while, and then say why we do not write.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_false_claim_about_our_own_log_holds_us_up_once_more_when_the_peer_is_gone() {
        let a = Device::new(0, &[0, 7]).await;
        a.write("a.md", b"1").await.unwrap();
        let (endpoint, liar) = connect(7, &a).await;
        let (mut to, _from) = liar.open_bi().await.unwrap();
        let tip = Tip {
            seq: 100,
            op: OpId(Hash::of(b"no such op")),
        };
        send(&mut to, &Open::Folder(a.folder.id())).await;
        send(&mut to, &Msg::Have([(key(0).id(), vec![tip])].into())).await;
        sleep(Duration::from_millis(300)).await;
        let refused = a.write("a.md", b"2").await;
        assert!(matches!(refused, Err(SyncError::Draft(DraftError::Behind))));
        liar.close(VarInt::from_u32(0), b"");
        endpoint.close().await;
        until("gone", async || a.node.connected().is_empty()).await;
        // It may have told the truth, so one write waits for it to come back. Then that is enough.
        for (data, waits) in [(b"2", true), (b"3", false)] {
            let start = Instant::now();
            a.write("a.md", data).await.unwrap();
            let took = start.elapsed();
            assert_eq!(took > Duration::from_secs(9), waits, "{took:?}");
        }
    }
}

/// Decision D13. What a member can make us do.
mod limits {
    use super::*;

    fn blobs(folder: &Folder) -> Open {
        Open::Blob {
            folder: folder.id(),
            priority: Priority::Small,
        }
    }

    /// The other device says how long the blob is, and we did not ask for that much.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_blob_that_is_too_long_is_refused() {
        let a = Device::new(0, &[0, 7]).await;
        let (_endpoint, member) = connect(7, &a).await;
        for (len, fits) in [(1000, true), (1001, false), (3_000_000, false)] {
            let data = noise("blob", len);
            let id = a.store.put(data.clone().into()).await.unwrap();
            match ask(&member, &blobs(&a.folder), id).await {
                Ok(blob) => assert!(fits && blob.unwrap() == data, "{len}"),
                Err(StoreError::TooLarge(1000)) => assert!(!fits),
                Err(error) => panic!("{error}"),
            }
        }
    }

    /// A device can have many requests open, so each has to be short.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_request_that_is_too_long_is_refused_at_once() {
        let a = Device::new(0, &[0, 7]).await;
        let (_endpoint, member) = connect(7, &a).await;
        let (mut to, mut from) = member.open_bi().await.unwrap();
        send(&mut to, &blobs(&a.folder)).await;
        // It does not say that this is the end.
        to.write_all(&[0; 100]).await.unwrap();
        let end = timeout(Duration::from_secs(5), from.read_to_end(1000)).await;
        assert!(!matches!(end.expect("an end"), Ok(answer) if !answer.is_empty()));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_connection_has_one_stream_for_a_folder() {
        let a = Device::new(0, &[0, 7]).await;
        let (_endpoint, member) = connect(7, &a).await;
        let (to, mut from) = join(&member, &a.folder).await;
        assert!(matches!(receive(&mut from).await, Msg::Have(_)));
        let (mut second, mut answer) = member.open_bi().await.unwrap();
        send(&mut second, &Open::Folder(a.folder.id())).await;
        let refused = answer.read_exact(&mut [0]).await;
        let refused = refused.expect_err("only one at a time");
        let reset = ReadExactError::ReadError(ReadError::Reset(REFUSED));
        assert_eq!(refused, reset);
        // When the first one has ended, there can be another.
        drop((to, from));
        until("another one", async || {
            let (mut to, mut from) = member.open_bi().await.unwrap();
            send(&mut to, &Open::Folder(a.folder.id())).await;
            from.read_exact(&mut [0]).await.is_ok()
        })
        .await;
    }

    /// With many more, a slow line would bring none of them in time. There can be more once we know
    /// that it is fast.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_device_is_asked_for_a_few_blobs_at_a_time() {
        let others = [2, 3, 4, 7];
        let a = Device::new(0, &[&[0], &others[..]].concat()).await;
        let (_endpoint, member) = connect(7, &a).await;
        let (mut to, _from) = join(&member, &a.folder).await;
        for n in others {
            let ops = phantoms(n, &[10; 30]).into_iter().map(|(_, op)| op);
            send(&mut to, &Msg::Ops(ops.collect())).await;
        }
        let mut streams = Vec::new();
        while let Ok(stream) = timeout(Duration::from_secs(2), member.accept_bi()).await {
            streams.push(stream.unwrap());
        }
        assert_eq!(streams.len(), 8);
    }

    /// It says that it is done with the ops, so we send more. But they only pile up here.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_device_that_does_not_read_is_cut_off() {
        let [a, b] = [
            Device::new(0, &[0, 1, 7]).await,
            Device::new(1, &[0, 1, 7]).await,
        ];
        a.knows(&b);
        a.write("first.md", b"1").await.unwrap();
        synced(&[&a, &b], 1).await;
        let transport = QuicTransportConfig::builder();
        let transport = transport.stream_receive_window(VarInt::from_u32(1000));
        let (_endpoint, member) = connect_with(7, &a, transport).await;
        let (mut to, _from) = join(&member, &a.folder).await;
        until("connected", async || links(&a).await == 2).await;
        for i in 0..100 {
            let _ = to.write_all(&[0, 0, 0, 1, 2]).await; // an `Ack`
            a.write(&format!("{i}.md"), b"1").await.unwrap();
        }
        until("cut off", async || links(&a).await == 1).await;
        synced(&[&a, &b], 101).await;
    }
}

/// Spec §4.2. The other device answers nothing for a moment, so all that we have for it waits here.
#[tokio::test(flavor = "multi_thread")]
async fn what_matters_most_is_sent_first() {
    // The sender holds at most 10 MB that we have not acknowledged (noq's default send window).
    // All five blobs and the ops have to fit in it: if they do not, which stream waits for room
    // depends on when its task wrote, not on its priority. With five blobs of 2 MB, this failed
    // now and then.
    const LEN: usize = 1_500_000;
    const OPS: usize = 1000;
    const _: () = assert!(5 * LEN <= 7_500_000);
    let a = Device::new(0, &[0, 7]).await;
    for i in 0..OPS {
        let at = format!("{}/{i}", "long".repeat(50));
        a.write(&at, b"1").await.unwrap();
    }
    let blob = a.store.put(noise("blob", LEN).into()).await.unwrap();

    // What has come of the five blobs, the least important first, whenever something is complete.
    let receive_all = async {
        let transport = QuicTransportConfig::builder()
            .stream_receive_window(VarInt::from_u32(10_000_000))
            .receive_window(VarInt::from_u32(10_000));
        let (_endpoint, member) = connect_with(7, &a, transport).await;
        let mut blobs = Vec::new();
        for priority in [
            Priority::Old,
            Priority::Large,
            Priority::Asked,
            Priority::Small,
            Priority::AskedSmall,
        ] {
            let (mut to, from) = member.open_bi().await.unwrap();
            let folder = a.folder.id();
            send(&mut to, &Open::Blob { folder, priority }).await;
            to.write_all(&whole(blob)).await.unwrap();
            to.finish().unwrap();
            blobs.push(from);
        }
        let (mut to, mut ops) = join(&member, &a.folder).await;
        sleep(Duration::from_millis(300)).await;
        // Now it may send everything. But this thread is the only one that could answer.
        member.set_receive_window(VarInt::from_u32(100_000_000));
        sleep(Duration::from_millis(1)).await;
        std::thread::sleep(Duration::from_millis(500));

        let came = [const { AtomicU64::new(0) }; 5];
        let now = || came.each_ref().map(|n| n.load(Ordering::Relaxed));
        let all_ops = async {
            let mut count = 0;
            while count < OPS {
                if let Msg::Ops(ops) = receive(&mut ops).await {
                    count += ops.len();
                    send(&mut to, &Msg::Ack).await;
                }
            }
            now()
        };
        let [old, large, asked, small, asked_small] = &mut blobs[..] else {
            unreachable!()
        };
        // When all bytes of the blob have come. The end of the stream can come later.
        let all = async |n: usize, from: &mut RecvStream| {
            let mut then = None;
            while let Some(chunk) = from.read_chunk(16 * 1024).await.unwrap() {
                let len = chunk.len() as u64;
                if came[n].fetch_add(len, Ordering::Relaxed) + len >= LEN as u64 {
                    then = then.or_else(|| Some(now()));
                }
            }
            then.unwrap_or_else(now)
        };
        tokio::join!(
            all_ops,
            all(4, asked_small),
            all(3, small),
            all(2, asked),
            all(1, large),
            all(0, old)
        )
    };
    let (ops, asked_small, small, asked, large, _) = tokio::task::block_in_place(|| {
        let runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = { runtime }.enable_all().build().unwrap();
        runtime.block_on(receive_all)
    });
    println!(
        "ops {ops:?}, asked small {asked_small:?}, small {small:?}, asked {asked:?}, large {large:?}"
    );
    let half = LEN as u64 / 2;
    assert!(ops.iter().all(|came| *came < half), "{ops:?}");
    assert!(
        asked_small[..4].iter().all(|came| *came < half),
        "{asked_small:?}"
    );
    assert!(small[..3].iter().all(|came| *came < half), "{small:?}");
    assert!(asked[..2].iter().all(|came| *came < half), "{asked:?}");
    assert!(large[0] < half, "{large:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_can_be_opened_again_after_it_was_closed() {
    let a = Device::new(0, &[0]).await;
    a.write("a.md", b"1").await.unwrap();
    let folder = a.folder.clone();
    let dir = a.close().await;
    assert!(matches!(folder.view(|_| ()).await, Err(SyncError::Closed)));
    let a = Device::open(0, dir).await;
    assert_eq!(a.read("a.md").await.unwrap(), b"1");
    assert_eq!(a.node.id(), key(0).id());
}

/// Someone has copied the directory.
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_is_open_only_once() {
    let a = Device::new(0, &[0]).await;
    let dir = tempdir();
    let path = dir.path().join("index.db");
    let copy = Index::create(&path, &genesis("notes")).unwrap();
    let again = a.node.open_folder(copy, a.store.clone()).await;
    assert!(matches!(again, Err(SyncError::AlreadyOpen)));
    a.write("a.md", b"1").await.unwrap();
    // Nobody holds on to the copy.
    until("closed", async || Index::open(&path).is_ok()).await;
}

/// Both look for each other, and both find each other at once. One connection is enough.
#[tokio::test(flavor = "multi_thread")]
async fn two_devices_end_up_with_one_connection() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    b.knows(&a);
    a.write("a.md", b"1").await.unwrap();
    synced(&[&a, &b], 1).await;
    until("one link", async || {
        (links(&a).await, links(&b).await) == (1, 1)
    })
    .await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!((links(&a).await, links(&b).await), (1, 1));
    assert_eq!(a.node.connected(), [b.node.id()]);
    let _: (EndpointAddr, DeviceId) = (a.node.address(), a.node.id());
}

/// With the default config, and nothing but each other's key. Uses the public servers of n0, with
/// keys that are thrown away.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the internet"]
async fn two_devices_find_each_other_by_key() {
    let keys = [(); 2].map(|()| DeviceKey::from_bytes(&rand::random()));
    let genesis = Genesis {
        owner: keys[0].id(),
        ..genesis("notes")
    };
    let mut members = MemberSet::new(&genesis);
    for key in &keys {
        let member = Member {
            role: Role::Writer,
            person: "person".into(),
            agent: "agent".into(),
        };
        members.bind(key.id(), member);
    }
    let mut devices = Vec::new();
    for (n, key) in keys.into_iter().enumerate() {
        let dir = tempdir();
        drop(Index::create(&dir.path().join("index.db"), &genesis).unwrap());
        let node = Node::start(key, &Config::default()).await.unwrap();
        let (folder, store) = open(&node, dir.path()).await;
        folder.add_members(members.clone()).await.unwrap();
        devices.push(Device {
            n: n as u8,
            dir,
            node,
            folder,
            store,
        });
    }
    let start = Instant::now();
    devices[0].write("a.md", b"hello").await.unwrap();
    synced(&[&devices[0], &devices[1]], 1).await;
    println!("found and in sync after {:?}", start.elapsed());
}

/// `cargo test --release -p mylla --test sync how_long -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn how_long_a_new_device_takes() {
    const FILES: usize = 10_000;
    const LARGE: usize = 500_000_000;
    let a = Device::new(0, &[0, 1, 2]).await;
    for i in 0..FILES {
        let at = format!("{}/{i}.md", i % 100);
        a.write(&at, &noise(&at, 2000)).await.unwrap();
    }
    let b = Device::new(1, &[0, 1, 2]).await;
    let start = Instant::now();
    b.knows(&a);
    until("has the ops", async || b.ops().await == FILES).await;
    println!("{FILES} ops: {:?}", start.elapsed());
    synced(&[&a, &b], FILES).await;
    println!("{FILES} files: {:?}", start.elapsed());

    let start = Instant::now();
    a.write("large.bin", &noise("large", LARGE)).await.unwrap();
    println!("import of {LARGE} bytes: {:?}", start.elapsed());
    let start = Instant::now();
    synced(&[&a, &b], FILES + 1).await;
    println!("sync of {LARGE} bytes: {:?}", start.elapsed());
    let c = Device::new(2, &[0, 1, 2]).await;
    let start = Instant::now();
    c.knows(&a);
    c.knows(&b);
    synced(&[&a, &b, &c], FILES + 1).await;
    println!("all of it, from two devices: {:?}", start.elapsed());
}

/// Records go to a peer when it connects, and later only the new ones: the list only grows, and
/// sending all of it for each new one would cost the square of its length.
#[tokio::test(flavor = "multi_thread")]
async fn records_go_once_and_then_only_new_ones() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    let mut found = b.folder.found_records().unwrap();
    let records = |n: u8| (0..n).map(|i| Bytes::from(vec![i; 8])).collect::<Vec<_>>();
    a.folder.set_records(records(40));
    a.knows(&b);
    let mut got = Vec::new();
    while got.len() < 40 {
        let (from, part) = tokio::time::timeout(Duration::from_secs(30), found.recv())
            .await
            .expect("the records come")
            .unwrap();
        assert_eq!(from, key(0).id());
        got.extend(part);
    }
    assert_eq!(got, records(40));
    a.folder.set_records(records(41));
    let (_, part) = found.recv().await.unwrap();
    assert_eq!(part, records(41)[40..]);
    for device in [a, b] {
        device.close().await;
    }
}

/// The blobs of a file, as a fetch would get them.
async fn blob_ids(data: &[u8]) -> BTreeSet<Hash> {
    let store = store::MemStore::default();
    let source = Box::new(io::Cursor::new(data.to_vec()));
    let content = store.import(source, false).await.unwrap();
    let (mut walk, mut ids) = (Walk::new(&content).unwrap(), BTreeSet::new());
    while let Some(part) = walk.next_part() {
        let blob = store.get(part.id(), u64::MAX).await.unwrap().unwrap();
        if let Part::Node(_) = part {
            walk.enter(blob).unwrap();
        }
        ids.insert(part.id());
    }
    ids
}

/// How many of these blobs a device has.
async fn has_any(device: &Device, ids: &BTreeSet<Hash>) -> usize {
    let mut count = 0;
    for id in ids {
        count += usize::from(device.store.has(*id).await.unwrap());
    }
    count
}

/// Spec §4.8: the owner purges a secret from the history. Every device deletes it and refuses to
/// send it, and one that was away, and even wrote it again meanwhile, cannot bring it back.
#[tokio::test(flavor = "multi_thread")]
async fn a_purged_secret_is_gone_from_every_device() {
    let [a, b, c] = [
        Device::new(0, &[0, 1, 2]).await,
        Device::new(1, &[0, 1, 2]).await,
        Device::new(2, &[0, 1, 2]).await,
    ];
    a.knows(&b);
    c.knows(&a);
    let secret = noise("secret", 400_000);
    let written = a.write("a.md", &secret).await.unwrap();
    a.write("a.md", b"clean").await.unwrap();
    synced(&[&a, &b, &c], 2).await;
    let content = a.import(&secret).await;
    let ids = blob_ids(&secret).await;
    for device in [&a, &b, &c] {
        assert_eq!(has_any(device, &ids).await, ids.len());
    }

    // Away, it writes the secret again elsewhere.
    let dir = c.close().await;
    let purge = OpKind::Purge {
        path: path("a.md"),
        of: written,
        content,
    };
    let refused = b
        .folder
        .write(local_write(1, purge.clone(), Vec::new()))
        .await;
    let refused = refused.unwrap_err();
    assert!(
        matches!(refused, SyncError::Draft(DraftError::Op(OpError::NotOwner))),
        "{refused:?}"
    );
    a.folder
        .write(local_write(0, purge, Vec::new()))
        .await
        .unwrap();
    synced(&[&a, &b], 3).await;
    for device in [&a, &b] {
        device.folder.collect(None).await.unwrap();
        assert_eq!(has_any(device, &ids).await, 0);
        assert!(
            ids.iter()
                .all(|id| device.store.inner.gc().unwrap().refuses(*id))
        );
        let read = device.folder.read(&content, u64::MAX).await;
        assert!(matches!(read, Err(SyncError::Purged)), "{read:?}");
        let again = device.write("b.md", &secret).await;
        assert!(
            matches!(again, Err(SyncError::Draft(DraftError::Purged))),
            "{again:?}"
        );
    }

    let c = Device::open(2, dir).await;
    c.write("c.md", &secret).await.unwrap();
    b.store.count();
    assert_eq!(has_any(&c, &ids).await, ids.len());
    c.knows(&a);
    c.knows(&b);
    until("c has the purge", async || c.ops().await == 4).await;
    c.folder.collect(None).await.unwrap();
    assert_eq!(has_any(&c, &ids).await, 0);
    // Its op came, but no device has the content, and none asks for it.
    synced(&[&a, &b, &c], 4).await;
    for device in [&a, &b, &c] {
        device.folder.collect(None).await.unwrap();
        assert_eq!(has_any(device, &ids).await, 0);
        assert_eq!(device.heads("c.md").await, [content]);
        assert_eq!(device.read("c.md").await, None);
        assert_eq!(device.read("a.md").await.as_deref(), Some(&b"clean"[..]));
    }
    // It was never fetched, rather than deleted after it came.
    assert_eq!(b.store.count().1, 0);
}

/// A fetch of content that the owner purges meanwhile stops when the purge comes, so that no more
/// of it lands after the collection that the purge starts (spec §4.8).
#[tokio::test(flavor = "multi_thread")]
async fn a_fetch_stops_when_its_content_is_purged() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    let secret = noise("secret", 2_000_000);
    let written = a.write("a.md", &secret).await.unwrap();
    a.write("a.md", b"clean").await.unwrap();
    let content = a.import(&secret).await;
    let ids = blob_ids(&secret).await;
    a.store.slow_down(200);
    let mut purges = b.folder.purges();
    a.knows(&b);
    until("some of it came", async || has_any(&b, &ids).await > 1).await;
    let purge = OpKind::Purge {
        path: path("a.md"),
        of: written,
        content,
    };
    a.folder
        .write(local_write(0, purge, Vec::new()))
        .await
        .unwrap();
    purges.changed().await.unwrap();
    let had = has_any(&b, &ids).await;
    assert!(had < ids.len(), "{had} of {}", ids.len());
    // At most what was on its way.
    sleep(Duration::from_secs(2)).await;
    assert!(has_any(&b, &ids).await <= had + 1);
    b.folder.collect(None).await.unwrap();
    assert_eq!(has_any(&b, &ids).await, 0);
}

/// An old version that this device no longer keeps comes again when someone asks for it, as a
/// restore does, and a collection before the restore names it does not take it again.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_version_that_came_again_stays_until_it_is_used() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    let old = noise("old", 300_000);
    a.write("a.md", &old).await.unwrap();
    a.write("a.md", b"new").await.unwrap();
    synced(&[&a, &b], 2).await;
    let content = a.import(&old).await;
    // Only the heads are kept.
    b.folder.collect(Some(i64::MAX)).await.unwrap();
    assert!(b.store.read(&content, u64::MAX).await.is_err());
    b.folder.repair(&content).await.unwrap();
    b.folder.collect(Some(i64::MAX)).await.unwrap();
    a.close().await;
    assert_eq!(b.store.read(&content, u64::MAX).await.unwrap(), old);
}

/// A power cut right after the store closed: the files of the newest blobs never reached the disk,
/// and iroh-blobs cannot tell (docs/PLAN.md, 5.5). The index syncs each write, so no acknowledged
/// write is lost (D8), and a scrub fetches what was lost from a peer.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_power_cut_a_scrub_fetches_what_was_lost() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    let old = a.write_files(3, 200_000).await;
    synced(&[&a, &b], 3).await;
    let data = a.dir.path().join("blobs").join("data");
    let files = || -> BTreeSet<_> {
        let files = fs::read_dir(&data)
            .unwrap()
            .map(|file| file.unwrap().path());
        files
            .filter(|path| path.extension().unwrap() == "data")
            .collect()
    };
    let before = files();
    let mut new = Vec::new();
    for i in 0..4 {
        let at = format!("new-{i}.bin");
        a.write(&at, &noise(&at, 300_000)).await.unwrap();
        new.push(a.heads(&at).await[0]);
    }
    synced(&[&a, &b], 7).await;
    let digest = a
        .folder
        .view(|engine| engine.state().digest())
        .await
        .unwrap();
    let dir = a.close().await;

    // What the page cache had not written: zeros, or the file ends early.
    let lost: Vec<_> = files().difference(&before).cloned().collect();
    assert!(lost.len() >= new.len(), "{} files", lost.len());
    for (i, file) in lost.iter().enumerate() {
        let len = fs::metadata(file).unwrap().len() as usize;
        match i % 2 {
            0 => fs::write(file, vec![0; len]).unwrap(),
            _ => fs::write(file, &fs::read(file).unwrap()[..len / 2]).unwrap(),
        }
    }

    let a = Device::open(0, dir).await;
    assert_eq!(a.ops().await, 7);
    let after = a
        .folder
        .view(|engine| engine.state().digest())
        .await
        .unwrap();
    assert_eq!(after, digest);
    for content in &new {
        assert!(a.store.read(content, u64::MAX).await.is_err());
    }
    a.knows(&b);
    // A damaged node is found at the start, and fetched as any missing blob is. A damaged chunk is
    // not: only the scrub reads it.
    synced(&[&a, &b], 7).await;
    let scrubbed = a.folder.scrub(u64::MAX).await.unwrap();
    assert_eq!(
        (scrubbed.sound, scrubbed.repaired, scrubbed.damaged),
        (old.len(), new.len(), Vec::new())
    );
    for (i, content) in new.iter().enumerate() {
        let at = format!("new-{i}.bin");
        assert_eq!(
            a.store.read(content, u64::MAX).await.unwrap(),
            noise(&at, 300_000)
        );
    }
    // Now all is sound, and a scrub of it reads each blob once and fetches nothing.
    let (asked, _) = b.store.count();
    let scrubbed = a.folder.scrub(u64::MAX).await.unwrap();
    assert_eq!(scrubbed.sound, old.len() + new.len());
    assert_eq!(b.store.count().0, 0, "{asked} asked before");
    assert!(scrubbed.bytes >= 3 * 200_000 + 4 * 300_000);
    let _: Scrubbed = scrubbed;
}

/// A writer's tree can name a node of another file as a chunk. A scrub that read it as a chunk has
/// not looked at what is below it, so damage there in the other file must still be found.
#[tokio::test(flavor = "multi_thread")]
async fn a_scrub_looks_below_a_node_that_another_tree_names_as_a_chunk() {
    let b = Device::new(1, &[1, 7]).await;
    let data = noise("scrubbed", 3_000_000);
    let real = b.import(&data).await;
    let filler = b.import(b"filler").await;
    let node_below = async |id: Hash| {
        let node = b.store.get(id, u64::MAX).await.unwrap().unwrap();
        let (level, mut ids) = read_node(&node).unwrap();
        (level, ids.next().unwrap())
    };
    let (1, node) = node_below(real.tree).await else {
        panic!("a file of 3 MB has two levels");
    };
    let (0, chunk) = node_below(node).await else {
        panic!("the level below lists chunks");
    };
    let tree: Vec<u8> = [0].into_iter().chain(node.0).collect();
    let other = Content {
        size: MIN_CHUNK as u64,
        exec: false,
        tree: b.store.put(tree.into()).await.unwrap(),
        root: Hash::of(b"a tree of one chunk, which is a node"),
    };
    // By device 7: the other file is an older version at a path that comes first.
    let (genesis, key) = (genesis("notes"), key(7));
    let mut state = FolderState::new(genesis.clone());
    state.add_members(members(&genesis, &[7]));
    let mut ops = Vec::new();
    for (at, content) in [("a.md", other), ("a.md", filler), ("b.md", real)] {
        let base = state.heads(&path(at)).iter().map(|head| head.id).collect();
        let kind = OpKind::Put {
            path: path(at),
            content,
        };
        let op = key.sign(
            &state
                .draft(key.id(), 0, local_write(7, kind, base))
                .unwrap(),
        );
        state.admit(op.clone());
        ops.push(op);
    }
    let (endpoint, connection) = connect_with(7, &b, QuicTransportConfig::builder()).await;
    let (mut to, _from) = join(&connection, &b.folder).await;
    send(&mut to, &Msg::Ops(ops)).await;
    let all_here = async |b: &Device| {
        let all = move |engine: &Engine<Index>| [other, filler, real].iter().all(|c| engine.has(c));
        b.folder.view(all).await.unwrap()
    };
    until("all is here", async || all_here(&b).await).await;
    drop((connection, endpoint));

    let dir = b.close().await;
    let file = dir.path().join("blobs/data").join(format!("{chunk}.data"));
    let mut bytes = fs::read(&file).unwrap();
    bytes[10_000] ^= 1;
    fs::write(&file, bytes).unwrap();
    let b = Device::open(1, dir).await;
    until("all is here again", async || all_here(&b).await).await;
    let scrubbed = b.folder.scrub(u64::MAX).await.unwrap();
    assert_eq!(scrubbed.damaged, [real]);
}
