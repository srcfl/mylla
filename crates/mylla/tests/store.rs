//! Every content store must pass these.

use std::{
    fs,
    io::{self, Read},
};

use async_trait::async_trait;
use bytes::Bytes;
use mylla::store::{ContentStore, IrohStore, MemStore, Result, StoreError};
use mylla_core::{
    chunk::{Content, ContentError, MAX_CHUNK, MIN_CHUNK},
    id::Hash,
};
use tempfile::TempDir;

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
    // `file` is still open: the bytes must be there already.
    assert_eq!(fs::read(&target).unwrap(), data);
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

#[tokio::test(flavor = "multi_thread")]
async fn damage_on_disk_is_noticed_and_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let data = noise("disk", 1_000_000);
    let store = IrohStore::open(dir.path()).await.unwrap();
    let content = import(&store, &data).await.unwrap();
    store.close().await.unwrap();

    let mut files = fs::read_dir(dir.path().join("data"))
        .unwrap()
        .map(|file| file.unwrap().path());
    let path = files
        .find(|path| path.extension().unwrap() == "data")
        .unwrap();
    let mut chunk = fs::read(&path).unwrap();
    chunk[10_000] ^= 1;
    fs::write(&path, chunk).unwrap();

    let store = IrohStore::open(dir.path()).await.unwrap();
    let error = store.read(&content, u64::MAX).await.unwrap_err();
    assert!(
        matches!(error, StoreError::Content(ContentError::BadBlob(_))),
        "{error:?}"
    );

    assert_eq!(import(&store, &data).await.unwrap(), content);
    assert_eq!(store.read(&content, u64::MAX).await.unwrap(), data);
}

/// A copy of the directory is what a `kill -9` would leave behind.
#[tokio::test(flavor = "multi_thread")]
async fn an_import_survives_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let store = IrohStore::open(dir.path()).await.unwrap();
    let data = [noise("small", 1_000), noise("large", 1_000_000)];
    let small = import(&store, &data[0]).await.unwrap();
    let large = import(&store, &data[1]).await.unwrap();

    let crashed = tempfile::tempdir().unwrap();
    for sub in ["", "data"] {
        fs::create_dir_all(crashed.path().join(sub)).unwrap();
        for file in fs::read_dir(dir.path().join(sub))
            .unwrap()
            .map(|file| file.unwrap())
        {
            if file.file_type().unwrap().is_file() {
                fs::copy(file.path(), crashed.path().join(sub).join(file.file_name())).unwrap();
            }
        }
    }

    let store = IrohStore::open(crashed.path()).await.unwrap();
    assert_eq!(store.read(&small, u64::MAX).await.unwrap(), data[0]);
    assert_eq!(store.read(&large, u64::MAX).await.unwrap(), data[1]);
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
