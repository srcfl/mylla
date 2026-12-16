//! Garbage collection in every content store (spec §4.8).

use std::{
    collections::BTreeSet,
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::FutureExt;
use iroh::endpoint::{RecvStream, SendStream};
use mylla::store::{self, ContentStore, Disk, Gc, IrohStore, MemStore, Plan, Planner, StoreError};
use mylla_core::{
    chunk::{Content, MIN_CHUNK, Part, Walk},
    id::Hash,
};
use tempfile::TempDir;

fn noise(seed: &str, len: usize) -> Vec<u8> {
    let mut data = vec![0; len];
    blake3::Hasher::new()
        .update(seed.as_bytes())
        .finalize_xof()
        .fill(&mut data);
    data
}

async fn stores() -> (TempDir, [Arc<dyn ContentStore>; 2]) {
    let dir = tempfile::tempdir().unwrap();
    let iroh = IrohStore::open(dir.path()).await.unwrap();
    (dir, [Arc::new(MemStore::default()), Arc::new(iroh)])
}

/// All blobs of a file.
async fn blobs(store: &dyn ContentStore, content: &Content) -> Vec<Bytes> {
    let (mut walk, mut blobs) = (Walk::new(content).unwrap(), Vec::new());
    while let Some(part) = walk.next_part() {
        let blob = store.get(part.id(), u64::MAX).await.unwrap().unwrap();
        if let Part::Node(_) = part {
            walk.enter(blob.clone()).unwrap();
        }
        blobs.push(blob);
    }
    blobs
}

/// Stores a file the way a fetch does, one blob at a time, so that no import keeps it.
async fn fetched(store: &dyn ContentStore, data: &[u8]) -> Content {
    let other = MemStore::default();
    let content = other
        .import(Box::new(io::Cursor::new(data.to_vec())), false)
        .await
        .unwrap();
    for blob in blobs(&other, &content).await {
        store.receive(blob).await.unwrap();
    }
    content
}

fn plan(keep: &[Content], purged: &[Content]) -> Planner {
    let plan = Plan {
        keep: keep.iter().copied().collect(),
        purged: purged.iter().copied().collect(),
    };
    Box::new(move || async move { Ok(plan) }.boxed())
}

/// How many of a file's blobs are here.
async fn here(store: &dyn ContentStore, of: &[Bytes]) -> usize {
    let mut count = 0;
    for blob in of {
        count += usize::from(store.has(Hash::of(blob)).await.unwrap());
    }
    count
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collection_keeps_what_the_plan_names_and_deletes_the_rest() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let data = noise("kept", 3_000_000);
        let mut edited = data.clone();
        edited.insert(1_500_000, b'x');
        let kept = fetched(&**store, &data).await;
        let old = fetched(&**store, &edited).await;
        let other = fetched(&**store, &noise("other", 1_000_000)).await;
        let (old_blobs, other_blobs) = (blobs(&**store, &old).await, blobs(&**store, &other).await);
        let kept_blobs: BTreeSet<_> = blobs(&**store, &kept).await.into_iter().collect();

        store.retain(plan(&[kept], &[])).await.unwrap();
        assert_eq!(store.read(&kept, u64::MAX).await.unwrap(), data);
        assert_eq!(here(&**store, &other_blobs).await, 0);
        // The old version shares most of its chunks with the one that stays.
        let shared = old_blobs.iter().filter(|b| kept_blobs.contains(*b)).count();
        assert!(shared > 10, "{shared} shared");
        assert_eq!(here(&**store, &old_blobs).await, shared);
        assert!(store.read(&old, u64::MAX).await.is_err());

        // Nothing is kept for good: the next collection can take the rest.
        store.retain(plan(&[], &[])).await.unwrap();
        assert!(store.read(&kept, u64::MAX).await.is_err());
        // And it comes again from a peer.
        fetched(&**store, &data).await;
        assert_eq!(store.read(&kept, u64::MAX).await.unwrap(), data);
    }
}

/// An op names imported content only after the import, so it is kept for a while.
#[tokio::test(flavor = "multi_thread")]
async fn what_was_just_imported_is_kept() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let data = noise("imported", 2_000_000);
        let content = store
            .import(Box::new(io::Cursor::new(data.clone())), true)
            .await
            .unwrap();
        store.retain(plan(&[], &[])).await.unwrap();
        assert_eq!(store.read(&content, u64::MAX).await.unwrap(), data);
    }
}

/// What a failed import stored is named by no file, and the next collection frees it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_import_leaves_nothing_after_a_collection() {
    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("disk on fire"))
        }
    }
    let (dir, stores) = stores().await;
    for store in &stores {
        let before = store.size().await.unwrap();
        let source = Box::new(io::Cursor::new(noise("broken", 3_000_000)).chain(Broken));
        let wasted = store.gc().unwrap().wasted();
        let error = store.import(source, false).await.unwrap_err();
        assert_eq!(error.to_string(), "disk on fire");
        // Whoever collects hears of it.
        tokio::time::timeout(Duration::from_secs(1), wasted)
            .await
            .unwrap();
        assert!(store.size().await.unwrap() > before + 2_000_000);
        store.retain(plan(&[], &[])).await.unwrap();
        assert!(store.size().await.unwrap() < before + 100_000);
    }
    assert_eq!(fs::read_dir(dir.path().join("data")).unwrap().count(), 0);
}

/// A store whose disk holds `limit` bytes.
struct Small {
    inner: IrohStore,
    limit: u64,
}

#[async_trait]
impl ContentStore for Small {
    async fn put(&self, blob: Bytes) -> store::Result<Hash> {
        self.inner.put(blob).await
    }

    async fn get(&self, id: Hash, max: u64) -> store::Result<Option<Bytes>> {
        self.inner.get(id, max).await
    }

    async fn has(&self, id: Hash) -> store::Result<bool> {
        self.inner.has(id).await
    }

    async fn flush(&self) -> store::Result<()> {
        self.inner.flush().await
    }

    async fn size(&self) -> store::Result<u64> {
        self.inner.size().await
    }

    async fn disk(&self) -> store::Result<Option<Disk>> {
        let free = self.limit.saturating_sub(self.inner.size().await?);
        Ok(Some(Disk {
            free,
            size: self.limit,
        }))
    }

    async fn serve(&self, to: SendStream, from: RecvStream) -> store::Result<()> {
        self.inner.serve(to, from).await
    }

    fn gc(&self) -> Option<&Gc> {
        self.inner.gc()
    }

    async fn retain(&self, planner: Planner) -> store::Result<()> {
        self.inner.retain(planner).await
    }
}

/// A file that does not fit stops its import when the disk is full, and what it stored goes.
#[tokio::test(flavor = "multi_thread")]
async fn an_import_that_fills_the_disk_leaves_nothing_after_a_collection() {
    let dir = tempfile::tempdir().unwrap();
    let store = Small {
        inner: IrohStore::open(dir.path()).await.unwrap(),
        limit: 25_000_000,
    };
    let before = store.size().await.unwrap();
    let source = Box::new(io::Cursor::new(noise("large", 40_000_000)));
    let error = store.import(source, false).await.unwrap_err();
    assert!(matches!(error, StoreError::NoRoom(_)), "{error:?}");
    assert!(store.size().await.unwrap() > before + 16_000_000);
    store.retain(plan(&[], &[])).await.unwrap();
    assert_eq!(fs::read_dir(dir.path().join("data")).unwrap().count(), 0);
    // The database does not shrink, but it holds only nodes and small blobs.
    assert!(store.size().await.unwrap() < before + 1_000_000);
}

/// Blobs of an import that runs are named by no file yet, so a collection waits for it to end.
#[tokio::test(flavor = "multi_thread")]
async fn a_collection_waits_for_an_import_that_runs() {
    /// Sends what it gets, and ends when the sender goes.
    struct Slow(mpsc::Receiver<Vec<u8>>, Vec<u8>);
    impl Read for Slow {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.1.is_empty() {
                match self.0.recv() {
                    Ok(more) => self.1 = more,
                    Err(_) => return Ok(0),
                }
            }
            let len = buf.len().min(self.1.len());
            buf[..len].copy_from_slice(&self.1[..len]);
            self.1.drain(..len);
            Ok(len)
        }
    }
    let (_dir, stores) = stores().await;
    for store in &stores {
        let data = noise("slow", 4_000_000);
        let (tx, rx) = mpsc::channel();
        tx.send(data[..2_000_000].to_vec()).unwrap();
        let importing = {
            let store = store.clone();
            tokio::spawn(async move { store.import(Box::new(Slow(rx, Vec::new())), false).await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        let collecting = {
            let store = store.clone();
            tokio::spawn(async move { store.retain(plan(&[], &[])).await })
        };
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(!collecting.is_finished());
        tx.send(data[2_000_000..].to_vec()).unwrap();
        drop(tx);
        let content = importing.await.unwrap().unwrap();
        collecting.await.unwrap().unwrap();
        assert_eq!(store.read(&content, u64::MAX).await.unwrap(), data);
    }
}

/// A purged file goes, but not what a file that stays has as well, and the store sends none of it
/// until then.
#[tokio::test(flavor = "multi_thread")]
async fn purged_blobs_go_and_are_refused() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let secret = noise("secret", 2_000_000);
        let mut clean = secret.clone();
        clean.truncate(1_000_000);
        let secret = fetched(&**store, &secret).await;
        let clean = fetched(&**store, &clean).await;
        let (secret_blobs, clean_blobs) = (
            blobs(&**store, &secret).await,
            blobs(&**store, &clean).await,
        );
        store.retain(plan(&[clean], &[secret])).await.unwrap();
        let gc = store.gc().unwrap();
        let (mut refused, mut shared) = (0, 0);
        for blob in &secret_blobs {
            let id = Hash::of(blob);
            match clean_blobs.contains(blob) {
                true => {
                    shared += 1;
                    assert!(!gc.refuses(id) && store.has(id).await.unwrap());
                }
                false => {
                    refused += 1;
                    assert!(gc.refuses(id) && !store.has(id).await.unwrap());
                }
            }
        }
        assert!(
            refused > 10 && shared > 10,
            "{refused} refused, {shared} shared"
        );
        assert!(gc.refuses(secret.tree));
        // An import of it again is not kept either.
        let data = noise("secret", 2_000_000);
        let again = store
            .import(Box::new(io::Cursor::new(data)), false)
            .await
            .unwrap();
        assert_eq!(again, secret);
        store.retain(plan(&[clean], &[secret])).await.unwrap();
        assert_eq!(here(&**store, &secret_blobs).await, shared);
    }
}

/// A file whose op came after the collection of a purge can share blobs with the purged one. The
/// store refuses to send them until the next collection, so that one comes soon, and another device
/// that has only this one to fetch from does not wait hours for the file.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_blob_that_comes_again_asks_for_a_collection() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let data = noise("secret", 2_000_000);
        let secret = fetched(&**store, &data).await;
        store.retain(plan(&[], &[secret])).await.unwrap();
        let gc = store.gc().unwrap();
        assert!(gc.wasted().now_or_never().is_none());

        let later = fetched(&**store, &data[..1_000_000]).await;
        let blobs = blobs(&**store, &later).await;
        let ids: Vec<_> = blobs.iter().map(|blob| Hash::of(blob)).collect();
        let refused = ids.iter().filter(|id| gc.refuses(**id)).count();
        assert!(refused > 10, "{refused} refused");
        tokio::time::timeout(Duration::from_secs(1), gc.wasted())
            .await
            .unwrap();
        store.retain(plan(&[later], &[secret])).await.unwrap();
        assert!(ids.iter().all(|id| !gc.refuses(*id)));
        assert_eq!(
            store.read(&later, u64::MAX).await.unwrap(),
            data[..1_000_000]
        );
    }
}

/// A file on this disk that still shows purged content is read again at every look, and each read
/// stores the purged blobs again. That asks for no collection: it would only delete them for the next
/// look to store them again, a minute after the one before, for as long as the file stays. An import
/// of a file that shares them, and is not purged, still asks for one.
#[tokio::test(flavor = "multi_thread")]
async fn purged_content_that_is_read_again_asks_for_no_collection() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let data = noise("secret", 2_000_000);
        let secret = fetched(&**store, &data).await;
        let gc = store.gc().unwrap();
        for _ in 0..2 {
            store.retain(plan(&[], &[secret])).await.unwrap();
            assert!(gc.refuses(secret.tree));
            let again = store
                .import(Box::new(io::Cursor::new(data.clone())), false)
                .await
                .unwrap();
            assert_eq!(again, secret);
            assert!(gc.wasted().now_or_never().is_none());
        }

        let part = data[..1_000_000].to_vec();
        let later = store
            .import(Box::new(io::Cursor::new(part)), false)
            .await
            .unwrap();
        let blobs = blobs(&**store, &later).await;
        let refused = blobs
            .iter()
            .filter(|blob| gc.refuses(Hash::of(blob)))
            .count();
        assert!(refused > 10, "{refused} refused");
        tokio::time::timeout(Duration::from_secs(1), gc.wasted())
            .await
            .unwrap();
    }
}

/// A file whose op comes after the collection of a purge can share blobs with the purged one, and
/// they can all be here already, as when a file on this disk still shows the purged content. Then
/// nothing that it shares is stored again, but its fetch goes through its tree, and that asks for a
/// collection. Until then, the store would not send them.
#[tokio::test(flavor = "multi_thread")]
async fn a_fetch_that_finds_a_refused_blob_here_asks_for_a_collection() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let data = noise("secret", 2_000_000);
        let secret = fetched(&**store, &data).await;
        store.retain(plan(&[], &[secret])).await.unwrap();
        let gc = store.gc().unwrap();
        let shown = io::Cursor::new(data.clone());
        assert_eq!(store.import(Box::new(shown), false).await.unwrap(), secret);
        // The rest of a file that has most of it comes from a peer.
        let other = MemStore::default();
        let part = io::Cursor::new(data[..1_000_000].to_vec());
        let later = other.import(Box::new(part), false).await.unwrap();
        for blob in blobs(&other, &later).await {
            if !store.has(Hash::of(&blob)).await.unwrap() {
                store.receive(blob).await.unwrap();
            }
        }
        assert!(gc.wasted().now_or_never().is_none());

        let mut walk = Walk::new(&later).unwrap();
        let fetch = store::next_missing(&**store, &mut walk, usize::MAX, false, store.gc());
        assert_eq!(fetch.await.unwrap(), []);
        tokio::time::timeout(Duration::from_secs(1), gc.wasted())
            .await
            .unwrap();
        store.retain(plan(&[later], &[secret])).await.unwrap();
        let blobs = blobs(&**store, &later).await;
        assert!(blobs.iter().all(|blob| !gc.refuses(Hash::of(blob))));
    }
}

/// A purged secret is gone from the files of the store, not only from its index. Most secrets are
/// small files, and a blob in a page of the database would stay readable there (spec §4.8).
#[tokio::test(flavor = "multi_thread")]
async fn a_purged_small_secret_leaves_no_bytes_in_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let store = IrohStore::open(dir.path()).await.unwrap();
    let marker = b"purge me 4b1d7c";
    let mut secret = noise("small secret", 1_500);
    secret.extend_from_slice(marker);
    let content = store
        .import(Box::new(io::Cursor::new(secret)), false)
        .await
        .unwrap();
    // Small files that stay, before and after it.
    let mut kept = Vec::new();
    for n in 0..100 {
        kept.push(fetched(&store, &noise(&format!("small {n}"), 2_000)).await);
    }
    assert!(!holding(dir.path(), marker).is_empty());
    store.retain(plan(&kept, &[content])).await.unwrap();
    assert_eq!(holding(dir.path(), marker), Vec::<PathBuf>::new());
    store.close().await.unwrap();
    assert_eq!(holding(dir.path(), marker), Vec::<PathBuf>::new());
}

/// The files under `dir` that have these bytes in them.
fn holding(dir: &Path, bytes: &[u8]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        match entry.file_type().unwrap().is_dir() {
            true => found.extend(holding(&path, bytes)),
            false => {
                let data = fs::read(&path).unwrap_or_default();
                if data.windows(bytes.len()).any(|window| window == bytes) {
                    found.push(path);
                }
            }
        }
    }
    found
}

/// A tree that names one node over and over costs a collection one look at it.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_named_many_times_is_marked_once() {
    let store = MemStore::default();
    let chunk = store.put(Bytes::from(vec![7; 20_000])).await.unwrap();
    let mut below = chunk;
    // Each level names the one below 32 times: 32^5 places, 6 blobs.
    for level in 0..5u8 {
        let node: Vec<u8> = [level]
            .into_iter()
            .chain((0..32).flat_map(|_| below.0))
            .collect();
        below = store.put(node.into()).await.unwrap();
    }
    let content = Content {
        size: 20_000 * 32u64.pow(5),
        exec: false,
        tree: below,
        root: Hash::of(b"whatever"),
    };
    let started = std::time::Instant::now();
    store.retain(plan(&[content], &[])).await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(store.has(chunk).await.unwrap() && store.has(below).await.unwrap());
    assert_eq!(store.size().await.unwrap(), 20_000 + 5 * (1 + 32 * 32));
}

/// Any op can carry a record that names the tree of a kept file with a size that the tree does not
/// fit, or a tree of its own that names a node of that file as a chunk. One that is marked first
/// must not keep the blobs of the right one from being kept (spec §4.8: a collection never deletes
/// what a head needs).
#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_record_does_not_hide_the_right_one() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let data = noise("head", 3_000_000);
        let head = fetched(&**store, &data).await;
        // Too small for the root, or for what is below the root. Each sorts before the right one.
        for size in [1, 10 * MIN_CHUNK as u64, head.size / 2] {
            let wrong = Content { size, ..head };
            assert!(wrong.check().is_ok() && wrong < head);
            store.retain(plan(&[wrong, head], &[])).await.unwrap();
            assert_eq!(store.read(&head, u64::MAX).await.unwrap(), data, "{size}");
        }
        let root = store.get(head.tree, u64::MAX).await.unwrap().unwrap();
        let node = Hash(root[1..33].try_into().unwrap());
        let tree: Vec<u8> = [0].into_iter().chain(node.0).collect();
        let wrong = Content {
            size: MIN_CHUNK as u64,
            exec: false,
            tree: store.put(tree.into()).await.unwrap(),
            root: Hash::of(b"a tree of one chunk, which is a node"),
        };
        assert!(wrong < head);
        store.retain(plan(&[wrong, head], &[])).await.unwrap();
        assert_eq!(store.read(&head, u64::MAX).await.unwrap(), data);
        // Nor can a purged one take them.
        let wrong = Content { size: 1, ..head };
        store.retain(plan(&[head], &[wrong])).await.unwrap();
        assert_eq!(store.read(&head, u64::MAX).await.unwrap(), data);
    }
}

/// Damages the root node of a file in a store that is closed.
fn damage_root(dir: &Path, content: &Content) {
    let path = dir.join("data").join(format!("{}.data", content.tree));
    let mut root = fs::read(&path).unwrap();
    root[10] ^= 1;
    fs::write(&path, root).unwrap();
}

/// After a power cut, a node of a kept file can be damaged while the chunks below it are fine.
/// Collections delete nothing until a peer sends the node again, so that only the node has to
/// come, and not the whole file. A purge does not wait.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_node_of_a_kept_file_holds_back_the_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let store = IrohStore::open(dir.path()).await.unwrap();
    let data = noise("kept", 3_000_000);
    let kept = fetched(&store, &data).await;
    let kept_blobs = blobs(&store, &kept).await;
    let old = fetched(&store, &noise("old", 300_000)).await;
    let old_blobs = blobs(&store, &old).await;
    let secret = fetched(&store, &noise("secret", 300_000)).await;
    let secret_blobs = blobs(&store, &secret).await;
    store.close().await.unwrap();
    damage_root(dir.path(), &kept);

    let store = IrohStore::open(dir.path()).await.unwrap();
    let error = store.retain(plan(&[kept, secret], &[])).await.unwrap_err();
    assert!(matches!(error, StoreError::Collect(_)), "{error}");
    for of in [&kept_blobs, &old_blobs] {
        assert_eq!(here(&store, of).await, of.len());
    }
    // The node came again.
    store.put(kept_blobs[0].clone()).await.unwrap();
    store.retain(plan(&[kept, secret], &[])).await.unwrap();
    assert_eq!(store.read(&kept, u64::MAX).await.unwrap(), data);
    assert_eq!(here(&store, &old_blobs).await, 0);
    store.close().await.unwrap();

    damage_root(dir.path(), &kept);
    let store = IrohStore::open(dir.path()).await.unwrap();
    store.retain(plan(&[kept], &[secret])).await.unwrap();
    assert_eq!(here(&store, &secret_blobs).await, 0);
    store.close().await.unwrap();
}

/// A crash at any moment of a collection leaves every kept blob there: it deletes less, never more.
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_during_a_collection_keeps_what_it_keeps() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(IrohStore::open(dir.path()).await.unwrap());
    let data = noise("kept", 2_000_000);
    let kept = fetched(&*store, &data).await;
    for n in 0..40 {
        fetched(&*store, &noise(&format!("garbage {n}"), 300_000)).await;
    }
    // A fetch flushes after each window of blobs, and only then are they there after a crash.
    store.flush().await.unwrap();
    let collecting = {
        let store = store.clone();
        tokio::spawn(async move { store.retain(plan(&[kept], &[])).await })
    };
    let mut crashes = Vec::new();
    while !collecting.is_finished() {
        crashes.push(crash(dir.path()));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    collecting.await.unwrap().unwrap();
    crashes.push(crash(dir.path()));
    assert!(crashes.len() > 2, "{} copies", crashes.len());
    for crashed in &crashes {
        let store = IrohStore::open(crashed.path()).await.unwrap();
        assert_eq!(store.read(&kept, u64::MAX).await.unwrap(), data);
        store.close().await.unwrap();
    }
}

/// What a `kill -9` would leave behind: a copy of the directory of an open store.
fn crash(dir: &Path) -> TempDir {
    let crashed = tempfile::tempdir().unwrap();
    for sub in ["", "data"] {
        fs::create_dir_all(crashed.path().join(sub)).unwrap();
        let Ok(files) = fs::read_dir(dir.join(sub)) else {
            continue;
        };
        for file in files.flatten() {
            if file.file_type().is_ok_and(|kind| kind.is_file()) {
                // A file that goes meanwhile is gone in the copy as well.
                let _ = fs::copy(file.path(), crashed.path().join(sub).join(file.file_name()));
            }
        }
    }
    crashed
}
