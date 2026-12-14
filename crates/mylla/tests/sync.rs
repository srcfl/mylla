//! Devices that share a folder, each with its own endpoint, on this machine only.

use std::{
    fs, io,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use iroh::{
    Endpoint, EndpointAddr, SecretKey,
    endpoint::{Connection, ReadError, ReadExactError, VarInt, presets},
};
use mylla::{
    config::Config,
    index::{Index, IndexError},
    store::{ContentStore, IrohStore, request},
    sync::{Folder, Node, SyncError},
};
use mylla_core::{
    chunk::Content,
    id::{DeviceId, FolderId, Hash, OpId},
    member::{Member, MemberSet, Role},
    op::{Author, DeviceKey, Genesis, OpKind, Precision, Tip},
    path::RelPath,
    proto::{ALPN, MAX_MSG, Msg, Open},
    state::{DraftError, LocalWrite},
};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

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

struct Device {
    n: u8,
    dir: TempDir,
    node: Node,
    folder: Folder,
    store: Arc<IrohStore>,
}

async fn open(node: &Node, dir: &Path) -> (Folder, Arc<IrohStore>) {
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
    let store = Arc::new(IrohStore::open(&dir.join("blobs")).await.unwrap());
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
        self.store.close().await.unwrap();
        self.dir
    }

    /// Ends it without a word to the others, as if the power was gone.
    fn crash(self) -> TempDir {
        self.dir
    }

    async fn write(&self, at: &str, data: &[u8]) -> Result<OpId, SyncError> {
        let source = Box::new(io::Cursor::new(data.to_vec()));
        let content = self.store.import(source, false).await?;
        let path = path(at);
        let at = path.clone();
        let heads = move |state: &mylla_core::state::FolderState| -> Vec<_> {
            state.heads(&at).iter().map(|head| head.id).collect()
        };
        let base = self
            .folder
            .view(move |engine| heads(engine.state()))
            .await?;
        let write = LocalWrite {
            kind: OpKind::Put { path, content },
            base,
            author: Author {
                person: format!("person{}", self.n),
                agent: format!("agent{}", self.n),
                ..Author::default()
            },
            precision: Precision::Exact,
            why: None,
            reference: None,
        };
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
            let state = device.folder.view(|engine| {
                let ops = engine.store().all().unwrap().len();
                (ops, engine.wanted(), engine.state().digest())
            });
            let (has, wanted, digest) = state.await.unwrap();
            if (has, wanted) != (ops, 0) {
                return false;
            }
            digests.push(digest);
        }
        digests.windows(2).all(|pair| pair[0] == pair[1])
    })
    .await;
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
    for file in fs::read_dir(dir.path()).unwrap().map(Result::unwrap) {
        if file.file_name().to_string_lossy().starts_with("index.db") {
            fs::remove_file(file.path()).unwrap();
        }
    }
    fs::write(dir.path().join("index.db"), index).unwrap();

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

/// T2. All that comes is stored, so the store shows how much came.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_small_edit_only_the_changed_chunks_come() {
    let [a, b] = [Device::new(0, &[0, 1]).await, Device::new(1, &[0, 1]).await];
    a.knows(&b);
    let mut data = noise("edit", 30_000_000);
    a.write("a.bin", &data).await.unwrap();
    synced(&[&a, &b], 1).await;
    let before = b.store.size().await.unwrap();
    data.insert(15_000_000, b'x');
    a.write("a.bin", &data).await.unwrap();
    synced(&[&a, &b], 2).await;
    let more = b.store.size().await.unwrap() - before;
    println!("{more} bytes more");
    // Two chunks, the chunk list, and some room for the database.
    assert!(more < 2 * 256 * 1024 + 256 * 1024, "{more}");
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
        if blob.extension().unwrap() == "data" && damaged < 3 {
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
    until("connected", async || !b.node.connected().is_empty()).await;
    assert_eq!(b.folder.read(&content, u64::MAX).await.unwrap(), data);
    // It was not only fetched but also repaired.
    a.close().await;
    assert_eq!(b.read("a.bin").await.unwrap(), data);
}

/// Decision D10.
mod membership {
    use super::*;

    /// A device with a program of its own.
    async fn connect(n: u8, to: &Device) -> (Endpoint, Connection) {
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(SecretKey::from_bytes(&key(n).to_bytes()))
            .bind()
            .await
            .unwrap();
        let connection = endpoint.connect(to.node.address(), ALPN).await.unwrap();
        (endpoint, connection)
    }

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
            is_urgent: true,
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
                is_urgent: false,
            };
            assert_eq!(say(&member, &blob, b"").await, refused);
        }

        let get = async |folder: FolderId, id: Hash| {
            let (mut to, from) = member.open_bi().await.unwrap();
            let is_urgent = false;
            let open = postcard::to_stdvec(&Open::Blob { folder, is_urgent }).unwrap();
            to.write_all(&(open.len() as u32).to_be_bytes())
                .await
                .unwrap();
            to.write_all(&open).await.unwrap();
            request(to, from, id, 1000).await
        };
        let blob = get(folder.id(), shared).await.unwrap();
        assert_eq!(blob.unwrap(), b"for both".as_slice());
        // A hash from one folder opens nothing in another.
        for id in [secret.chunks, Hash::of(b"secret")] {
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
    async fn a_claim_about_our_own_log_stops_us_while_the_peer_is_there() {
        let a = Device::new(0, &[0, 7]).await;
        a.write("a.md", b"1").await.unwrap();
        let (endpoint, liar) = connect(7, &a).await;
        let (mut to, _from) = liar.open_bi().await.unwrap();
        let tip = Tip {
            seq: 100,
            op: OpId(Hash::of(b"no such op")),
        };
        let have = Msg::Have([(key(0).id(), vec![tip])].into());
        for message in [
            postcard::to_stdvec(&Open::Folder(a.folder.id())).unwrap(),
            postcard::to_stdvec(&have).unwrap(),
        ] {
            to.write_all(&(message.len() as u32).to_be_bytes())
                .await
                .unwrap();
            to.write_all(&message).await.unwrap();
        }
        sleep(Duration::from_millis(300)).await;
        let refused = a.write("a.md", b"2").await;
        assert!(matches!(refused, Err(SyncError::Draft(DraftError::Behind))));
        liar.close(VarInt::from_u32(0), b"");
        endpoint.close().await;
        a.write("a.md", b"2").await.unwrap();
    }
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
    let links = async |device: &Device| device.folder.view(|engine| engine.links()).await.unwrap();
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
