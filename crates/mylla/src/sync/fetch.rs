//! Gets the blobs of a file from every device that can help, all at once.

use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use iroh::endpoint::Connection;
use mylla_core::{
    chunk::{ChunkList, Content, MAX_CHUNK},
    engine::Fetched,
    id::{FolderId, Hash},
    proto::Open,
};
use tokio::{task::JoinSet, time::timeout};
use tracing::debug;

use super::wire;
use crate::store::{ContentStore, Result, StoreError, request};

/// How many blobs to ask one device for at a time, for one file. Most are 64 KiB, so this is enough
/// for a fast line with a long way to go.
const PARALLEL: usize = 16;
/// How many streams a device can have open to us. More than its files need at a time.
pub(super) const MAX_STREAMS: u32 = 1024;
/// Give up on a device that does not have this many blobs in a row. It may be getting them itself.
const MAX_MISSES: u32 = 16;
/// The wait for an answer before the same blob is asked for elsewhere.
const PATIENCE: Duration = Duration::from_secs(1);

/// Another device that may have a blob.
#[async_trait]
pub(super) trait Source: Send + Sync + 'static {
    /// Returns a blob that has been checked, or `None` if the device does not have it.
    async fn blob(&self, id: Hash, max: u64) -> Result<Option<Bytes>>;
}

/// A connected device.
pub(super) struct Peer {
    pub connection: Connection,
    pub folder: FolderId,
    pub is_urgent: bool,
}

#[async_trait]
impl Source for Peer {
    async fn blob(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
        let open = Open::Blob {
            folder: self.folder,
            is_urgent: self.is_urgent,
        };
        let streams = wire::open(&self.connection, &open).await;
        let (to, from) = streams.map_err(|error| StoreError::Transfer(error.to_string()))?;
        request(to, from, id, max).await
    }
}

/// Gets what is missing of a file. With `repair`, also looks for damaged chunks, which means reading
/// the whole file.
pub(super) async fn fetch(
    store: &dyn ContentStore,
    content: &Content,
    repair: bool,
    sources: &[Arc<dyn Source>],
) -> Result<Fetched> {
    let mut result = Fetched::Nothing;
    loop {
        let ids = match repair {
            true => store.damaged(content).await?,
            false => store.missing(content).await?,
        };
        if ids.is_empty() {
            return Ok(Fetched::All);
        }
        let is_list = ids == [content.chunks];
        let max = match is_list {
            true => ChunkList::max_len(content)? as u64,
            false => MAX_CHUNK as u64,
        };
        let count = get_blobs(store, &ids, max, sources).await?;
        if count > 0 {
            store.flush().await?;
            result = Fetched::Some;
        }
        match (count == ids.len(), is_list) {
            (false, _) => return Ok(result),
            (true, false) => return Ok(Fetched::All),
            // Now we know which chunks there are.
            (true, true) => {}
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Job {
    is_here: bool,
    /// How many requests for it are on their way.
    running: u32,
    /// A bit for each source that was asked for it.
    asked: u64,
}

struct Worker {
    source: Arc<dyn Source>,
    running: usize,
    misses: u32,
    /// The first job that it has not looked at.
    next: usize,
    /// Jobs that came back from another source.
    again: VecDeque<usize>,
}

impl Worker {
    /// A job that nobody is doing.
    fn pick(&mut self, bit: u64, jobs: &[Job]) -> Option<usize> {
        loop {
            let job = match self.again.pop_front() {
                Some(job) => job,
                None if self.next < jobs.len() => {
                    self.next += 1;
                    self.next - 1
                }
                None => return None,
            };
            let state = jobs[job];
            if !state.is_here && state.running == 0 && state.asked & bit == 0 {
                return Some(job);
            }
        }
    }
}

/// Asks all sources for different blobs, and for what one does not have, the next. Returns how many
/// blobs came and were stored.
async fn get_blobs(
    store: &dyn ContentStore,
    ids: &[Hash],
    max: u64,
    sources: &[Arc<dyn Source>],
) -> Result<usize> {
    let mut jobs = vec![Job::default(); ids.len()];
    let mut workers: Vec<_> = sources
        .iter()
        .take(u64::BITS as usize)
        .map(|source| Worker {
            source: source.clone(),
            running: 0,
            misses: 0,
            next: 0,
            again: VecDeque::new(),
        })
        .collect();
    let (mut running, mut requests) = (BTreeSet::<usize>::new(), JoinSet::new());
    let (mut count, mut is_slow) = (0, false);
    loop {
        for (n, worker) in workers.iter_mut().enumerate() {
            let bit = 1 << n;
            while worker.running < PARALLEL && worker.misses < MAX_MISSES {
                // Whoever is slow may never answer, so others do its work as well.
                let slow = || {
                    let mut slow = running.iter().copied();
                    slow.find(|job| is_slow && jobs[*job].asked & bit == 0)
                };
                let Some(job) = worker.pick(bit, &jobs).or_else(slow) else {
                    break;
                };
                worker.running += 1;
                jobs[job].running += 1;
                jobs[job].asked |= bit;
                running.insert(job);
                let (source, id) = (worker.source.clone(), ids[job]);
                requests.spawn(async move { (n, job, source.blob(id, max).await) });
            }
        }
        let Ok(next) = timeout(PATIENCE, requests.join_next()).await else {
            is_slow = true;
            continue;
        };
        let Some(next) = next else {
            return Ok(count);
        };
        is_slow = false;
        let (n, job, blob) = next.map_err(|error| StoreError::Transfer(error.to_string()))?;
        workers[n].running -= 1;
        jobs[job].running -= 1;
        if jobs[job].running == 0 {
            running.remove(&job);
        }
        if jobs[job].is_here {
            continue;
        }
        match blob {
            Ok(Some(blob)) => {
                store.put(blob).await?;
                workers[n].misses = 0;
                jobs[job].is_here = true;
                running.remove(&job);
                count += 1;
                if count == ids.len() {
                    // Nobody needs the other answers.
                    return Ok(count);
                }
            }
            miss => {
                if let Err(error) = miss {
                    debug!(%error, "a request for a blob failed");
                }
                workers[n].misses += 1;
                let asked = jobs[job].asked;
                let others = workers.iter_mut().enumerate();
                for (_, worker) in others.filter(|(n, _)| asked & (1 << n) == 0) {
                    worker.again.push_back(job);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::time::{Instant, sleep};

    use super::*;
    use crate::store::MemStore;

    /// A device that has the blobs of `store`, and takes `delay` to answer.
    #[derive(Default)]
    struct Other {
        store: MemStore,
        delay: Duration,
        asked: AtomicUsize,
        sent: AtomicUsize,
    }

    #[async_trait]
    impl Source for Other {
        async fn blob(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
            self.asked.fetch_add(1, Ordering::Relaxed);
            sleep(self.delay).await;
            let blob = self.store.get(id, max).await?;
            self.sent
                .fetch_add(usize::from(blob.is_some()), Ordering::Relaxed);
            Ok(blob)
        }
    }

    impl Other {
        fn new(delay: u64) -> Self {
            Self {
                delay: Duration::from_millis(delay),
                ..Self::default()
            }
        }

        fn sent(&self) -> usize {
            self.sent.load(Ordering::Relaxed)
        }
    }

    fn blobs(count: u32) -> Vec<Bytes> {
        (0..count)
            .map(|n| n.to_le_bytes().to_vec().into())
            .collect()
    }

    async fn get(ids: &[Hash], others: &[Arc<Other>]) -> (MemStore, usize) {
        let store = MemStore::default();
        let sources = others.iter().map(|other| other.clone() as Arc<dyn Source>);
        let sources: Vec<_> = sources.collect();
        let count = get_blobs(&store, ids, 100, &sources).await.unwrap();
        (store, count)
    }

    #[tokio::test(start_paused = true)]
    async fn everyone_helps_and_no_blob_comes_twice() {
        let others = [10, 10, 30].map(Other::new).map(Arc::new);
        let blobs = blobs(1000);
        for other in &others {
            for blob in &blobs {
                other.store.put(blob.clone()).await.unwrap();
            }
        }
        let ids: Vec<_> = blobs.iter().map(|blob| Hash::of(blob)).collect();
        let (store, count) = get(&ids, &others).await;
        assert_eq!(count, 1000);
        assert!(store.has(ids[999]).await.unwrap());
        let sent = others.each_ref().map(|other| other.sent());
        assert_eq!(sent.iter().sum::<usize>(), 1000);
        assert!(sent[0] > 300 && sent[1] > 300 && sent[2] > 100, "{sent:?}");
    }

    /// Devices that are still getting a file have different parts of it.
    #[tokio::test(start_paused = true)]
    async fn the_parts_can_be_in_different_places() {
        let others = [10, 10].map(Other::new).map(Arc::new);
        let blobs = blobs(500);
        for (n, blob) in blobs.iter().enumerate() {
            let other = &others[n / 8 % 2];
            other.store.put(blob.clone()).await.unwrap();
        }
        let ids: Vec<_> = blobs.iter().map(|blob| Hash::of(blob)).collect();
        assert_eq!(get(&ids, &others).await.1, 500);
        // What nobody has does not keep us here.
        let nothing = [Arc::new(Other::new(10))];
        assert_eq!(get(&ids, &nothing).await.1, 0);
        assert!(nothing[0].asked.load(Ordering::Relaxed) < 2 * PARALLEL);
    }

    /// A laptop that was closed does not say so.
    #[tokio::test(start_paused = true)]
    async fn a_device_that_does_not_answer_holds_up_nothing() {
        let others = [1_000_000, 10].map(Other::new).map(Arc::new);
        let blobs = blobs(100);
        for other in &others {
            for blob in &blobs {
                other.store.put(blob.clone()).await.unwrap();
            }
        }
        let ids: Vec<_> = blobs.iter().map(|blob| Hash::of(blob)).collect();
        let start = Instant::now();
        assert_eq!(get(&ids, &others).await.1, 100);
        assert!(start.elapsed() < 2 * PATIENCE, "{:?}", start.elapsed());
    }

    /// The first one is the device that wrote the file. It is the one that surely has it.
    #[tokio::test(start_paused = true)]
    async fn one_blob_is_asked_for_in_one_place() {
        let others = [10, 10].map(Other::new).map(Arc::new);
        let blob = blobs(1).remove(0);
        others[0].store.put(blob.clone()).await.unwrap();
        assert_eq!(get(&[Hash::of(&blob)], &others).await.1, 1);
        assert_eq!(others[1].asked.load(Ordering::Relaxed), 0);
    }
}
