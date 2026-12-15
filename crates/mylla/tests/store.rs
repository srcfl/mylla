//! Every content store must pass these.

use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    pin::Pin,
    task::{Context, Poll},
};

use async_trait::async_trait;
use bytes::Bytes;
use iroh::endpoint::{RecvStream, SendStream};
use mylla::store::{ContentStore, IrohStore, MemStore, Result, StoreError};
use mylla_core::{
    chunk::{Content, ContentError, MAX_CHUNK, MIN_CHUNK},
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

/// A file with so many chunks that its list is over 16 KiB. iroh-blobs keeps such a list, like a
/// chunk of that size, in a file of its own.
async fn long_list(store: &dyn ContentStore) -> (Content, Vec<u8>) {
    let chunk = noise("chunk", 20_000);
    let data = chunk.repeat(600);
    let id = store.put(chunk.into()).await.unwrap();
    let content = Content {
        size: data.len() as u64,
        exec: false,
        chunks: store.put(id.0.repeat(600).into()).await.unwrap(),
        root: Hash::of(&data),
    };
    (content, data)
}

/// The files in which iroh-blobs keeps the blobs over 16 KiB.
fn blob_files(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir.join("data"))
        .unwrap()
        .map(|file| file.unwrap().path())
        .filter(|path| path.extension().unwrap() == "data")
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
            assert_eq!(store.missing(&content).await.unwrap(), []);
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

/// What sync will do: get the chunk list, then only the chunks that are new.
#[tokio::test(flavor = "multi_thread")]
async fn an_edit_needs_the_chunk_list_and_at_most_two_chunks() {
    let (_dir, stores) = stores().await;
    for store in &stores {
        let mut data = noise("edit", 10_000_000);
        import(&**store, &data).await.unwrap();

        let writer = MemStore::default();
        data.insert(5_000_000, b'x');
        let edited = import(&writer, &data).await.unwrap();

        let copy = async |id| {
            let blob = writer.get(id, u64::MAX).await.unwrap().unwrap();
            assert_eq!(store.put(blob).await.unwrap(), id);
        };
        assert_eq!(store.missing(&edited).await.unwrap(), [edited.chunks]);
        copy(edited.chunks).await;

        let missing = store.missing(&edited).await.unwrap();
        assert!(
            (1..=2).contains(&missing.len()),
            "{} new chunks",
            missing.len()
        );
        let error = store.read(&edited, u64::MAX).await.unwrap_err();
        assert!(
            matches!(error, StoreError::Missing(id) if id == missing[0]),
            "{error:?}"
        );

        for id in missing {
            copy(id).await;
        }
        assert_eq!(store.missing(&edited).await.unwrap(), []);
        assert_eq!(store.read(&edited, u64::MAX).await.unwrap(), data);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_chunks_are_missing_once() {
    let writer = MemStore::default();
    let content = import(&writer, &vec![0; 10 * MAX_CHUNK]).await.unwrap();
    let store = MemStore::default();
    store
        .put(writer.get(content.chunks, u64::MAX).await.unwrap().unwrap())
        .await
        .unwrap();
    assert_eq!(
        store.missing(&content).await.unwrap(),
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
        let list = [id.0, missing.0].concat();
        let content = Content {
            size: (first.len() + second.len()) as u64,
            exec: false,
            chunks: store.put(list.into()).await.unwrap(),
            root: Hash::of(&[first.clone(), second].concat()),
        };
        let start = store.read_start(&content, 1000).await.unwrap();
        assert_eq!(start, first[..1000]);
        let error = store.read_start(&content, first.len() as u64 + 1).await;
        assert!(matches!(error, Err(StoreError::Missing(id)) if id == missing));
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

        // A peer can name any blob as a chunk, also one that is too large to hold in memory.
        let large = store
            .put(noise("large", MAX_CHUNK + 1).into())
            .await
            .unwrap();
        let list = store.put(large.0.to_vec().into()).await.unwrap();
        let content = Content {
            size: MAX_CHUNK as u64 + 1,
            chunks: list,
            ..content
        };
        let refused = store.read(&content, u64::MAX).await;
        assert!(
            matches!(refused, Err(StoreError::TooLarge(_))),
            "{refused:?}"
        );

        let content = Content {
            size: u64::MAX,
            ..content
        };
        let refused = store.missing(&content).await;
        assert!(matches!(
            refused,
            Err(StoreError::Content(ContentError::FileTooLarge))
        ));

        // An empty file has an empty list. Asking for this one would never end.
        let content = Content { size: 0, ..content };
        let refused = store.missing(&content).await;
        assert!(
            matches!(
                refused,
                Err(StoreError::Content(ContentError::BadChunkList))
            ),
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
        if blob.len() % 32 != 0 {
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

    let path = &blob_files(dir.path())[0];
    let chunk = fs::read(path).unwrap();
    let mut damaged = chunk.clone();
    damaged[10_000] ^= 1;
    fs::write(path, damaged).unwrap();

    let store = IrohStore::open(dir.path()).await.unwrap();
    assert_eq!(store.missing(&content).await.unwrap(), []);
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
    for path in blob_files(dir.path()) {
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

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_chunk_list_is_missing() {
    let flip = |path: &Path| {
        let mut list = fs::read(path).unwrap();
        list[10_000] ^= 1;
        fs::write(path, list).unwrap();
    };
    let truncate = |path: &Path| {
        let list = fs::read(path).unwrap();
        fs::write(path, &list[..10_000]).unwrap();
    };
    let remove = |path: &Path| fs::remove_file(path).unwrap();

    for damage in [&flip as &dyn Fn(&Path), &truncate, &remove] {
        let dir = tempfile::tempdir().unwrap();
        let store = IrohStore::open(dir.path()).await.unwrap();
        let (content, data) = long_list(&store).await;
        let list = store.get(content.chunks, u64::MAX).await.unwrap().unwrap();
        store.close().await.unwrap();

        damage(&dir.path().join(format!("data/{}.data", content.chunks)));

        let store = IrohStore::open(dir.path()).await.unwrap();
        assert_eq!(store.missing(&content).await.unwrap(), [content.chunks]);
        store.put(list).await.unwrap();
        assert_eq!(store.missing(&content).await.unwrap(), []);
        assert_eq!(store.read(&content, u64::MAX).await.unwrap(), data);
    }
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
    let data = noise("large", 1_000_000);
    let large = import(&store, &data).await.unwrap();
    let (long, long_data) = long_list(&store).await;
    store.flush().await.unwrap();

    let crashed = crash(dir.path());
    reboot(crashed.path());
    let store = IrohStore::open(crashed.path()).await.unwrap();
    // `read` first for one file and `missing` first for the other: each must check by itself.
    assert_eq!(store.read(&large, u64::MAX).await.unwrap(), data);
    assert_eq!(store.missing(&long).await.unwrap(), []);
    assert_eq!(store.missing(&large).await.unwrap(), []);
    assert_eq!(store.read(&long, u64::MAX).await.unwrap(), long_data);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_lost_in_a_power_cut_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let store = IrohStore::open(dir.path()).await.unwrap();
    let data = noise("power", 1_000_000);
    let content = import(&store, &data).await.unwrap();

    let crashed = crash(dir.path());
    reboot(crashed.path());
    let path = &blob_files(crashed.path())[0];
    let chunk = fs::read(path).unwrap();
    fs::write(path, &chunk[..10_000]).unwrap();

    let store = IrohStore::open(crashed.path()).await.unwrap();
    let lost = Hash::of(&chunk);
    assert_eq!(store.missing(&content).await.unwrap(), [lost]);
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
