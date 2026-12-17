//! Every content store must pass these.

use std::{
    collections::BTreeSet,
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use iroh::endpoint::{RecvStream, SendStream};
use mylla::store::{
    ContentStore, IrohStore, MemStore, Result, StoreError, is_all_here, next_missing,
};
use mylla_core::{
    chunk::{Content, ContentError, MAX_CHUNK, MAX_NODE, MIN_CHUNK, Part, Walk},
    id::Hash,
};
use redb::{Database, TableDefinition};
use tempfile::TempDir;
use tokio::io::AsyncWrite;

/// Data that looks random and is the same every time.
fn noise(seed: &str, len: usize) -> Vec<u8> {
    let mut data = vec![0; len];
    blake3::Hasher::new()
        .update(seed.as_bytes())
        .finalize_xof()
        .fill(&mut data);
    data
}

async fn import(store: &dyn ContentStore, data: &[u8]) -> Result<Content> {
    store
        .import(Box::new(io::Cursor::new(data.to_vec())), false)
        .await
}

/// The nodes of a file's tree, from the root down.
async fn nodes(store: &dyn ContentStore, content: &Content) -> Vec<Bytes> {
    let (mut walk, mut nodes) = (Walk::new(content).unwrap(), Vec::new());
    while let Some(part) = walk.next_part() {
        if let Part::Node(id) = part {
            let node = store.get(id, u64::MAX).await.unwrap().unwrap();
            walk.enter(node.clone()).unwrap();
            nodes.push(node);
        }
    }
    nodes
}

/// A node of this level, with these ids of the level below. Those of level 0 are chunks.
fn node(level: u8, ids: &[Hash]) -> Bytes {
    [
        &[level][..],
        &ids.iter().flat_map(|id| id.0).collect::<Vec<_>>(),
    ]
    .concat()
    .into()
}

/// The files in which iroh-blobs keeps the blobs over 16 KiB.
/// The files of the chunks of 16 KiB or more. Every blob is a file of its own, but the nodes of
/// the trees are smaller, and so may be the last chunk of a file.
fn chunk_files(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir.join("data"))
        .unwrap()
        .map(|file| file.unwrap().path())
        .filter(|path| path.extension().unwrap() == "data")
        .filter(|path| fs::metadata(path).unwrap().len() >= MIN_CHUNK as u64)
        .collect()
}

async fn stores() -> (TempDir, [Box<dyn ContentStore>; 2]) {
    let dir = tempfile::tempdir().unwrap();
    let iroh = IrohStore::open(dir.path()).await.unwrap();
    (dir, [Box::<MemStore>::default(), Box::new(iroh)])
}

#[tokio::test(flavor = "multi_thread")]
async fn roundtrip() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        for len in [0, 1, MIN_CHUNK - 1, MIN_CHUNK + 1, 5_000_000] {
            let data = noise("roundtrip", len);
            let content = import(&**store, &data).await.unwrap();
            assert_eq!(content.size, len as u64);
            assert_eq!(store.missing(&content, usize::MAX).await.unwrap(), []);
            assert_eq!(store.read(&content, len as u64).await.unwrap(), data);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn exports_to_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let data = noise("file", 1_000_000);
    let source = dir.path().join("source");
    fs::write(&source, &data).unwrap();

    let store = MemStore::default();
    let content = store
        .import(Box::new(fs::File::open(&source).unwrap()), true)
        .await
        .unwrap();
    assert!(content.exec);

    let target = dir.path().join("target");
    let mut file = tokio::fs::File::create(&target).await.unwrap();
    store.export(&content, &mut file).await.unwrap();
    assert_eq!(fs::read(&target).unwrap(), data);
}

/// The caller syncs and swaps the file next, so nothing may be left in a buffer.
#[tokio::test(flavor = "multi_thread")]
async fn export_flushes_what_it_wrote() {
    /// Passes nothing on until it is flushed.
    #[derive(Default)]
    struct Buffered {
        held: Vec<u8>,
        out: Vec<u8>,
    }
    impl AsyncWrite for Buffered {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.held.extend_from_slice(data);
            Poll::Ready(Ok(data.len()))
        }
        fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            let held = std::mem::take(&mut self.held);
            self.out.extend(held);
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.poll_flush(cx)
        }
    }

    let store = MemStore::default();
    let data = noise("flush", 1_000_000);
    let content = import(&store, &data).await.unwrap();
    let mut file = Buffered::default();
    store.export(&content, &mut file).await.unwrap();
    assert_eq!(file.out, data);
}

#[tokio::test(flavor = "multi_thread")]
async fn same_content_is_stored_once() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let data = noise("dedupe", 5_000_000);
        let (a, b) = tokio::join!(import(&**store, &data), import(&**store, &data));
        let content = a.unwrap();
        assert_eq!(content, b.unwrap());

        let before = store.size().await.unwrap();
        assert!(before >= data.len() as u64);
        assert_eq!(import(&**store, &data).await.unwrap(), content);
        assert_eq!(store.size().await.unwrap(), before);

        // Also when it is only a part of another file.
        let longer = [data, noise("more", 100_000)].concat();
        import(&**store, &longer).await.unwrap();
        let added = store.size().await.unwrap() - before;
        assert!(added < 100_000 + 2 * MAX_CHUNK as u64, "{added} bytes more");
    }
}

/// What sync will do: get the nodes of the tree that are new, a level at a time, and then only the
/// chunks that are new.
#[tokio::test(flavor = "multi_thread")]
async fn an_edit_needs_a_few_nodes_and_at_most_two_chunks() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let mut data = noise("edit", 10_000_000);
        import(&**store, &data).await.unwrap();

        let writer = MemStore::default();
        data.insert(5_000_000, b'x');
        let edited = import(&writer, &data).await.unwrap();
        let error = store.read(&edited, u64::MAX).await.unwrap_err();
        assert!(
            matches!(error, StoreError::Missing(id) if id == edited.tree),
            "{error:?}"
        );

        let (mut walk, mut nodes, mut chunks) = (Walk::new(&edited).unwrap(), 0, 0);
        // Each round goes a level further down.
        let mut rounds = 0;
        loop {
            let missing = next_missing(&**store, &mut walk, usize::MAX, false, None).await;
            let missing = missing.unwrap();
            if missing.is_empty() {
                break;
            }
            for part in missing {
                let blob = writer.get(part.id(), u64::MAX).await.unwrap().unwrap();
                match part {
                    Part::Node(_) => nodes += blob.len(),
                    Part::Chunk(_) => chunks += 1,
                }
                assert_eq!(store.put(blob).await.unwrap(), part.id());
            }
            walk.resume();
            rounds += 1;
        }
        assert_eq!(rounds, 4);
        assert!(nodes < 2048, "{nodes} bytes of new nodes");
        assert!((1..=2).contains(&chunks), "{chunks} new chunks");
        assert_eq!(store.missing(&edited, usize::MAX).await.unwrap(), []);
        assert_eq!(store.read(&edited, u64::MAX).await.unwrap(), data);
    }
}

/// A fetch looks for a few blobs at a time, so a file of any size takes a bounded part of memory.
/// The walk gets back to the nodes that it went past, once they are here, and nothing is asked for
/// twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_comes_a_few_blobs_at_a_time() {
    let (writer, store) = (MemStore::default(), MemStore::default());
    let data = noise("windows", 3_000_000);
    let content = import(&writer, &data).await.unwrap();
    let (mut walk, mut asked) = (Walk::new(&content).unwrap(), Vec::new());
    loop {
        let window = next_missing(&store, &mut walk, 3, false, None)
            .await
            .unwrap();
        if window.is_empty() {
            break;
        }
        assert!(window.len() <= 3, "{window:?}");
        for part in &window {
            let blob = writer
                .get(part.id(), part.max_len())
                .await
                .unwrap()
                .unwrap();
            store.put(blob).await.unwrap();
        }
        asked.extend(window);
        walk.resume();
    }
    let tree = nodes(&writer, &content).await;
    let asked_nodes = asked.iter().filter(|part| matches!(part, Part::Node(_)));
    assert_eq!(asked_nodes.count(), tree.len());
    assert!(tree.len() > 3, "{} nodes", tree.len());
    assert_eq!(asked.iter().collect::<BTreeSet<_>>().len(), asked.len());
    assert_eq!(store.read(&content, u64::MAX).await.unwrap(), data);
}

/// A tree can name one node many times, and a writer can make one that names a single missing node
/// 32 times on every level. A fetch holds each place where it went past such a node until the next
/// window, so every place counts toward the window. Otherwise each level would hold 32 times as
/// many places as the one above (decision D13).
#[tokio::test(flavor = "multi_thread")]
async fn a_node_named_many_times_counts_as_often_as_it_is_named() {
    const LIMIT: usize = 64;
    const LEVELS: u8 = 6;
    let (writer, store) = (MemStore::default(), Damaged::default());
    let mut below = writer.put(noise("one", MIN_CHUNK).into()).await.unwrap();
    for level in 0..=LEVELS {
        below = writer.put(node(level, &[below; 32])).await.unwrap();
    }
    let content = Content {
        size: u64::MAX,
        exec: false,
        tree: below,
        root: Hash::of(b"file"),
    };
    let mut walk = Walk::new(&content).unwrap();
    // A level at a time, and then the chunk.
    for round in 0..LEVELS + 2 {
        let before = store.looks();
        let window = next_missing(&store, &mut walk, LIMIT, false, None)
            .await
            .unwrap();
        let looks = store.looks() - before;
        assert_eq!(window.len(), 1, "round {round}: {window:?}");
        // The places where the blob is missing, and the nodes that it went through to them.
        assert!(looks <= LIMIT + LIMIT / 16, "round {round}: {looks} looks");
        for part in window {
            let blob = writer.get(part.id(), part.max_len()).await.unwrap();
            store.put(blob.unwrap()).await.unwrap();
        }
        walk.resume();
    }
    // All 8 blobs are here now. The walk would go on through 32^7 chunks: its work follows the size
    // that the record claims (docs/PLAN.md section 9).
    assert_eq!(
        store.store.size().await.unwrap(),
        MIN_CHUNK as u64 + 7 * MAX_NODE as u64
    );
}

/// A version that does not fit on the disk may be here all the same. Finding that out takes as many
/// lookups as the tree has places, so it is bounded.
#[tokio::test(flavor = "multi_thread")]
async fn whether_all_is_here_takes_at_most_so_many_lookups() {
    let store = Damaged::default();
    let content = import(&store, &noise("here", 1_000_000)).await.unwrap();
    let before = store.looks();
    assert!(
        is_all_here(&store, &content, false, u64::MAX)
            .await
            .unwrap()
    );
    // One for each node and each chunk.
    let looks = (store.looks() - before) as u64;
    assert!(looks > 10, "{looks}");
    assert!(is_all_here(&store, &content, true, looks).await.unwrap());
    assert!(
        !is_all_here(&store, &content, false, looks - 1)
            .await
            .unwrap()
    );

    // A node named many times: few blobs, and more places than anyone can look at.
    let mut below = store.put(noise("one", MIN_CHUNK).into()).await.unwrap();
    for level in 0..=6 {
        below = store.put(node(level, &[below; 32])).await.unwrap();
    }
    let content = Content {
        size: u64::MAX,
        exec: false,
        tree: below,
        root: Hash::of(b"file"),
    };
    let before = store.looks();
    assert!(!is_all_here(&store, &content, false, 1_000).await.unwrap());
    assert_eq!(store.looks() - before, 1_000);

    // One that is not here.
    let content = Content {
        tree: Hash::of(b"a node"),
        ..content
    };
    assert!(!is_all_here(&store, &content, false, 1_000).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_chunks_are_missing_once() {
    let writer = MemStore::default();
    let content = import(&writer, &vec![0; 10 * MAX_CHUNK]).await.unwrap();
    let store = MemStore::default();
    for node in nodes(&writer, &content).await {
        store.put(node).await.unwrap();
    }
    assert_eq!(
        store.missing(&content, usize::MAX).await.unwrap(),
        [Hash::of(&[0; MAX_CHUNK])]
    );
}

/// Only the start is read, as of the rules about what to ignore.
#[tokio::test(flavor = "multi_thread")]
async fn the_start_of_a_file() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let data = noise("start", 1_000_000);
        let content = import(&**store, &data).await.unwrap();
        for max in [0, 1, 65_536, 999_999, 1_000_000, u64::MAX] {
            let start = store.read_start(&content, max).await.unwrap();
            let len = data.len().min(usize::try_from(max).unwrap());
            assert_eq!(start, data[..len], "{max}");
        }

        // Nothing after it has to be here.
        let [first, second] = ["first", "second"].map(|seed| noise(seed, MIN_CHUNK * 2));
        let id = store.put(first.clone().into()).await.unwrap();
        let missing = Hash::of(&second);
        let content = Content {
            size: (first.len() + second.len()) as u64,
            exec: false,
            tree: store.put(node(0, &[id, missing])).await.unwrap(),
            root: Hash::of(&[first.clone(), second].concat()),
        };
        let start = store.read_start(&content, 1000).await.unwrap();
        assert_eq!(start, first[..1000]);
        let error = store.read_start(&content, first.len() as u64 + 1).await;
        assert!(matches!(error, Err(StoreError::Missing(id)) if id == missing));
    }
}

/// A writer can put a few nodes in every member's store, each naming the one below 32 times, over
/// the empty blob, which iroh-blobs has without any put. Reading the start of that file, as of the
/// rules about what to ignore, went on for 2^50 chunks of no bytes. Now it takes what the bytes need
/// (D13).
#[tokio::test(flavor = "multi_thread")]
async fn the_start_of_a_tree_of_empty_chunks_is_refused_at_once() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let mut below = store.put(Bytes::new()).await.unwrap();
        assert_eq!(below, Hash::of(b""));
        for level in 0..=9 {
            below = store.put(node(level, &[below; 32])).await.unwrap();
        }
        let content = Content {
            size: u64::MAX,
            exec: false,
            tree: below,
            root: Hash::of(b"file"),
        };
        let read = tokio::time::timeout(Duration::from_secs(10), async {
            (
                store.read_start(&content, 64 * 1024).await,
                store.read(&content, u64::MAX).await,
            )
        });
        let (start, whole) = read.await.expect("it stops");
        for refused in [start, whole] {
            assert!(
                matches!(refused, Err(StoreError::Content(ContentError::BadFile))),
                "{refused:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn limits_are_kept() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let content = import(&**store, &noise("limit", 100_000)).await.unwrap();
        let refused = store.read(&content, 99_999).await;
        assert!(
            matches!(refused, Err(StoreError::TooLarge(99_999))),
            "{refused:?}"
        );

        // A peer can name any blob as a chunk or a node, also one that is too large to hold in
        // memory. Such a tree is the record's fault, not a damaged copy (D13).
        let large = store
            .put(noise("large", MAX_CHUNK + 1).into())
            .await
            .unwrap();
        let named = Content {
            size: MAX_CHUNK as u64 + 1,
            tree: store.put(node(0, &[large])).await.unwrap(),
            ..content
        };
        let as_root = Content {
            tree: store.put(noise("node", MAX_NODE + 1).into()).await.unwrap(),
            ..named
        };
        for content in [named, as_root] {
            let refused = store.read(&content, u64::MAX).await;
            assert!(
                matches!(refused, Err(StoreError::Content(ContentError::BadTree))),
                "{refused:?}"
            );
        }
        let refused = store.missing(&as_root, usize::MAX).await;
        assert!(
            matches!(refused, Err(StoreError::Content(ContentError::BadTree))),
            "{refused:?}"
        );

        // More chunks than a file of this size can have.
        let content = Content {
            size: 1,
            tree: store.put(node(0, &[large, large])).await.unwrap(),
            ..content
        };
        let refused = store.missing(&content, usize::MAX).await;
        assert!(
            matches!(refused, Err(StoreError::Content(ContentError::BadTree))),
            "{refused:?}"
        );

        // An empty file has no tree. Asking for this one would never end.
        let content = Content { size: 0, ..content };
        let refused = store.missing(&content, usize::MAX).await;
        assert!(
            matches!(refused, Err(StoreError::Content(ContentError::BadTree))),
            "{refused:?}"
        );
    }
}

/// Returns every blob with one bit flipped.
struct Bitrot(MemStore);

#[async_trait]
impl ContentStore for Bitrot {
    async fn put(&self, blob: Bytes) -> Result<Hash> {
        self.0.put(blob).await
    }
    async fn get(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
        let mut blob = self.0.get(id, max).await?.unwrap().to_vec();
        // Chunks only.
        if blob.len() > MAX_NODE {
            blob[0] ^= 1;
        }
        Ok(Some(blob.into()))
    }
    async fn has(&self, id: Hash) -> Result<bool> {
        self.0.has(id).await
    }
    async fn flush(&self) -> Result<()> {
        self.0.flush().await
    }
    async fn size(&self) -> Result<u64> {
        self.0.size().await
    }
    async fn serve(&self, to: SendStream, from: RecvStream) -> Result<()> {
        self.0.serve(to, from).await
    }
}

/// The check is ours and does not depend on the backend.
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_chunk_is_never_written() {
    let store = Bitrot(MemStore::default());
    let data = noise("bitrot", 10_001);
    let content = import(&store, &data).await.unwrap();
    let mut out = Vec::new();
    let error = store.export(&content, &mut out).await.unwrap_err();
    let expected = ContentError::BadBlob(Hash::of(&data));
    assert!(
        matches!(error, StoreError::Content(e) if e == expected),
        "{error:?}"
    );
    assert_eq!(out, b"");
}

/// What sync must do about a damaged chunk: `missing` does not see it, but `read` names it, and
/// storing it again repairs it.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_chunk_is_named_and_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let data = noise("disk", 1_000_000);
    let store = IrohStore::open(dir.path()).await.unwrap();
    let content = import(&store, &data).await.unwrap();
    store.close().await.unwrap();

    let path = &chunk_files(dir.path())[0];
    let chunk = fs::read(path).unwrap();
    let mut damaged = chunk.clone();
    damaged[10_000] ^= 1;
    fs::write(path, damaged).unwrap();

    let store = IrohStore::open(dir.path()).await.unwrap();
    assert_eq!(store.missing(&content, usize::MAX).await.unwrap(), []);
    let error = store.read(&content, u64::MAX).await.unwrap_err();
    let expected = ContentError::BadBlob(Hash::of(&chunk));
    assert!(
        matches!(error, StoreError::Content(e) if e == expected),
        "{error:?}"
    );

    store.put(chunk.into()).await.unwrap();
    assert_eq!(store.read(&content, u64::MAX).await.unwrap(), data);
}

/// iroh-blobs goes on reading the damaged file for as long as it is open.
#[tokio::test(flavor = "multi_thread")]
async fn a_repaired_blob_can_be_read_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = IrohStore::open(dir.path()).await.unwrap();
    let blobs: Vec<Bytes> = (0..200)
        .map(|i| noise(&format!("repair {i}"), 20_000).into())
        .collect();
    for blob in &blobs {
        store.put(blob.clone()).await.unwrap();
    }
    store.close().await.unwrap();
    for path in chunk_files(dir.path()) {
        fs::write(path, [0; 20_000]).unwrap();
    }

    let store = IrohStore::open(dir.path()).await.unwrap();
    for blob in blobs {
        let repair = async || {
            let id = store.put(blob.clone()).await.unwrap();
            store.get(id, u64::MAX).await
        };
        let found = tokio::join!(repair(), repair(), repair());
        for found in [found.0, found.1, found.2] {
            assert!(matches!(&found, Ok(Some(b)) if *b == blob), "{found:?}");
        }
    }
}

/// Reads the blobs that it is told as damaged, as `IrohStore` does, until they are stored again.
/// Counts how often it is asked for a blob, or whether it has one.
#[derive(Default)]
struct Damaged {
    store: MemStore,
    damaged: Mutex<BTreeSet<Hash>>,
    looks: AtomicUsize,
}

impl Damaged {
    fn looks(&self) -> usize {
        self.looks.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl ContentStore for Damaged {
    async fn put(&self, blob: Bytes) -> Result<Hash> {
        let id = self.store.put(blob).await?;
        self.damaged.lock().unwrap().remove(&id);
        Ok(id)
    }
    async fn get(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
        self.looks.fetch_add(1, Ordering::Relaxed);
        let is_damaged = self.damaged.lock().unwrap().contains(&id);
        match is_damaged {
            true => Err(ContentError::BadBlob(id).into()),
            false => self.store.get(id, max).await,
        }
    }
    async fn has(&self, id: Hash) -> Result<bool> {
        self.looks.fetch_add(1, Ordering::Relaxed);
        self.store.has(id).await
    }
    async fn flush(&self) -> Result<()> {
        self.store.flush().await
    }
    async fn size(&self) -> Result<u64> {
        self.store.size().await
    }
    async fn serve(&self, to: SendStream, from: RecvStream) -> Result<()> {
        self.store.serve(to, from).await
    }
}

/// Unlike a chunk, a damaged node is missing: nothing below it can be known without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_node_is_missing() {
    let store = Damaged::default();
    let data = noise("nodes", 3_000_000);
    let content = import(&store, &data).await.unwrap();
    let nodes = nodes(&store, &content).await;
    assert!(nodes.len() > 2, "{} nodes", nodes.len());
    for node in nodes {
        let id = Hash::of(&node);
        store.damaged.lock().unwrap().insert(id);
        assert_eq!(store.missing(&content, usize::MAX).await.unwrap(), [id]);
        store.put(node).await.unwrap();
        assert_eq!(store.missing(&content, usize::MAX).await.unwrap(), []);
        assert_eq!(store.read(&content, u64::MAX).await.unwrap(), data);
    }
}

/// The same in a real store, where a node is a file of its own, as every blob is.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_was_damaged_on_disk_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let store = IrohStore::open(dir.path()).await.unwrap();
    let data = noise("nodes", 3_000_000);
    let content = import(&store, &data).await.unwrap();
    let root = nodes(&store, &content).await.remove(0);
    store.close().await.unwrap();

    let path = dir
        .path()
        .join("data")
        .join(format!("{}.data", content.tree));
    let mut node = fs::read(&path).unwrap();
    assert_eq!(node, root);
    node[10] ^= 1;
    fs::write(&path, node).unwrap();

    let store = IrohStore::open(dir.path()).await.unwrap();
    let error = store.get(content.tree, u64::MAX).await.unwrap_err();
    let is_damaged =
        matches!(error, StoreError::Content(ContentError::BadBlob(id)) if id == content.tree);
    assert!(is_damaged, "{error}");
    assert_eq!(
        store.missing(&content, usize::MAX).await.unwrap(),
        [content.tree]
    );
    store.put(root).await.unwrap();
    assert_eq!(store.missing(&content, usize::MAX).await.unwrap(), []);
    assert_eq!(store.read(&content, u64::MAX).await.unwrap(), data);
    store.close().await.unwrap();
}

/// What a `kill -9` would leave behind: a copy of the directory of an open store.
fn crash(dir: &Path) -> TempDir {
    let crashed = tempfile::tempdir().unwrap();
    for sub in ["", "data"] {
        fs::create_dir_all(crashed.path().join(sub)).unwrap();
        for file in fs::read_dir(dir.join(sub))
            .unwrap()
            .map(|file| file.unwrap())
        {
            if file.file_type().unwrap().is_file() {
                fs::copy(file.path(), crashed.path().join(sub).join(file.file_name())).unwrap();
            }
        }
    }
    crashed
}

/// Makes it look as if the machine went down in that crash.
fn reboot(crashed: &Path) {
    // While a store is open, iroh-blobs keeps the id of the current boot in its database. One that
    // it cannot read counts as another boot.
    let db = Database::open(crashed.join("blobs.db")).unwrap();
    let tx = db.begin_write().unwrap();
    let mut meta = tx
        .open_table(TableDefinition::<&str, &[u8]>::new("meta-0"))
        .unwrap();
    let recorded = meta.insert("run", &b""[..]).unwrap().is_some();
    assert!(recorded, "iroh-blobs now keeps the boot id somewhere else");
    drop(meta);
    tx.commit().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_import_survives_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let store = IrohStore::open(dir.path()).await.unwrap();
    let data = [noise("small", 1_000), noise("large", 1_000_000)];
    let small = import(&store, &data[0]).await.unwrap();
    let large = import(&store, &data[1]).await.unwrap();

    let crashed = crash(dir.path());
    let store = IrohStore::open(crashed.path()).await.unwrap();
    assert_eq!(store.read(&small, u64::MAX).await.unwrap(), data[0]);
    assert_eq!(store.read(&large, u64::MAX).await.unwrap(), data[1]);
}

/// After a reboot, iroh-blobs trusts no blob until it has checked its files.
#[tokio::test(flavor = "multi_thread")]
async fn an_import_survives_a_crash_and_a_reboot() {
    let dir = tempfile::tempdir().unwrap();
    let store = IrohStore::open(dir.path()).await.unwrap();
    let data = [noise("large", 1_000_000), noise("other", 1_000_000)];
    let large = import(&store, &data[0]).await.unwrap();
    let other = import(&store, &data[1]).await.unwrap();

    let crashed = crash(dir.path());
    reboot(crashed.path());
    let store = IrohStore::open(crashed.path()).await.unwrap();
    // `read` first for one file and `missing` first for the other: each must check by itself.
    assert_eq!(store.read(&large, u64::MAX).await.unwrap(), data[0]);
    assert_eq!(store.missing(&other, usize::MAX).await.unwrap(), []);
    assert_eq!(store.missing(&large, usize::MAX).await.unwrap(), []);
    assert_eq!(store.read(&other, u64::MAX).await.unwrap(), data[1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_lost_in_a_power_cut_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let store = IrohStore::open(dir.path()).await.unwrap();
    let data = noise("power", 1_000_000);
    let content = import(&store, &data).await.unwrap();

    let crashed = crash(dir.path());
    reboot(crashed.path());
    let path = &chunk_files(crashed.path())[0];
    let chunk = fs::read(path).unwrap();
    fs::write(path, &chunk[..10_000]).unwrap();

    let store = IrohStore::open(crashed.path()).await.unwrap();
    let lost = Hash::of(&chunk);
    assert_eq!(store.missing(&content, usize::MAX).await.unwrap(), [lost]);
    let error = store.read(&content, u64::MAX).await.unwrap_err();
    assert!(
        matches!(error, StoreError::Missing(id) if id == lost),
        "{error:?}"
    );

    assert_eq!(import(&store, &data).await.unwrap(), content);
    assert_eq!(store.read(&content, u64::MAX).await.unwrap(), data);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_stores_no_file() {
    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("disk on fire"))
        }
    }
    let source = Box::new(io::Cursor::new(noise("broken", 1_000_000)).chain(Broken));
    let error = MemStore::default().import(source, false).await.unwrap_err();
    assert_eq!(error.to_string(), "disk on fire");
}
