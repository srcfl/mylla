//! Gets the blobs of a file from every device that can help, all at once.

use std::{
    collections::{BTreeSet, VecDeque},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use iroh::endpoint::Connection;
use mylla_core::{
    chunk::{ChunkList, Content, MAX_CHUNK},
    engine::Fetched,
    id::{FolderId, Hash},
    proto::{Open, Priority},
};
use tokio::{sync::Semaphore, task::JoinSet, time::timeout};
use tracing::debug;

use super::wire;
use crate::store::{ANSWER, ContentStore, Result, StoreError, request};

/// How many blobs to ask one device for at a time, for one file. Most are 64 KiB, so this is enough
/// for a fast line with a long way to go.
const PARALLEL: usize = 16;
/// How many streams a device can have open to us. More than its files need at a time.
pub(super) const MAX_STREAMS: u32 = 1024;
/// Give up on a device that does not have this many blobs in a row. It may be getting them itself.
const MAX_MISSES: u32 = 16;
/// The wait for an answer before the same blob is asked for elsewhere.
const PATIENCE: Duration = Duration::from_secs(1);

/// What we are asking one device for, over all files and folders.
///
/// There are limits for two reasons. With too many requests on a slow line, each blob takes so long
/// that we give up on all of them. And a device can only send the most important blobs first while
/// all that we asked for fits in the send window of its connection, which is 10 MB. Together, these
/// are 80 blobs, or about 6 MB.
pub(super) struct Requests {
    old: Semaphore,
    large: Semaphore,
    urgent: Semaphore,
    /// Whether the last one had no answer in time. Then others are asked first.
    is_slow: AtomicBool,
}

impl Default for Requests {
    fn default() -> Self {
        Self {
            old: Semaphore::new(PARALLEL),
            large: Semaphore::new(2 * PARALLEL),
            urgent: Semaphore::new(2 * PARALLEL),
            is_slow: AtomicBool::new(false),
        }
    }
}

impl Requests {
    fn turns(&self, priority: Priority) -> &Semaphore {
        match priority {
            Priority::Old => &self.old,
            Priority::Large => &self.large,
            Priority::Urgent => &self.urgent,
        }
    }

    pub(super) fn is_slow(&self) -> bool {
        self.is_slow.load(Ordering::Relaxed)
    }

    fn set_slow(&self, is_slow: bool) {
        self.is_slow.store(is_slow, Ordering::Relaxed);
    }
}

/// Another device that may have a blob.
#[async_trait]
pub(super) trait Source: Send + Sync + 'static {
    /// Returns a blob that has been checked, or `None` if the device does not have it.
    async fn blob(&self, id: Hash, max: u64) -> Result<Option<Bytes>>;

    /// Whether the device may not answer at all.
    fn is_slow(&self) -> bool;
}

/// A connected device.
pub(super) struct Peer {
    pub connection: Connection,
    pub requests: Arc<Requests>,
    pub folder: FolderId,
    pub priority: Priority,
}

#[async_trait]
impl Source for Peer {
    async fn blob(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
        let mut answer = pin!(self.ask(id, max));
        let answer = match timeout(PATIENCE, &mut answer).await {
            Ok(answer) => answer,
            Err(_) => {
                self.requests.set_slow(true);
                answer.await
            }
        };
        self.requests.set_slow(answer.is_err());
        answer
    }

    fn is_slow(&self) -> bool {
        self.requests.is_slow()
    }
}

impl Peer {
    async fn ask(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
        let open = Open::Blob {
            folder: self.folder,
            priority: self.priority,
        };
        let streams = async {
            let turn = self.requests.turns(self.priority).acquire().await;
            (turn, wire::open(&self.connection, &open).await)
        };
        // The device may never let us open a stream.
        let failed = |error: &dyn ToString| StoreError::Transfer(error.to_string());
        let streams = timeout(ANSWER, streams).await;
        let (_turn, streams) = streams.map_err(|error| failed(&error))?;
        let (to, from) = streams.map_err(|error| failed(&error))?;
        request(to, from, id, max).await
    }
}

/// Gets what is missing of a file. With `repair`, also looks for damaged chunks, which means reading
/// the whole file.
///
/// Goes on for as long as anything comes, and ends soon after that.
pub(super) async fn fetch(
    store: &dyn ContentStore,
    content: &Content,
    repair: bool,
    sources: &[Arc<dyn Source>],
) -> Result<Fetched> {
    let mut result = Fetched::Nothing;
    let mut ids = look(store, content, repair).await?;
    while !ids.is_empty() {
        let is_list = ids == [content.chunks];
        let max = match is_list {
            true => ChunkList::max_len(content)? as u64,
            false => MAX_CHUNK as u64,
        };
        let rest = get_blobs(store, &ids, max, sources).await?;
        if rest.len() == ids.len() {
            return Ok(result);
        }
        store.flush().await?;
        result = Fetched::Some;
        ids = match is_list {
            // Now we know which chunks there are.
            true => look(store, content, repair).await?,
            // A device that was left out for what it does not have may have these.
            false => rest,
        };
    }
    Ok(Fetched::All)
}

async fn look(store: &dyn ContentStore, content: &Content, repair: bool) -> Result<Vec<Hash>> {
    match repair {
        true => store.damaged(content).await,
        false => store.missing(content).await,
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

/// Asks all sources for different blobs, and for what one does not have, the next. Stores what
/// comes, and returns the blobs that did not.
async fn get_blobs(
    store: &dyn ContentStore,
    ids: &[Hash],
    max: u64,
    sources: &[Arc<dyn Source>],
) -> Result<Vec<Hash>> {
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
        let slow = workers.iter().enumerate();
        let slow = slow.filter(|(_, worker)| is_slow || worker.source.is_slow());
        let slow = slow.fold(0, |slow, (n, _)| slow | 1 << n);
        for (n, worker) in workers.iter_mut().enumerate() {
            let bit = 1 << n;
            while worker.running < PARALLEL && worker.misses < MAX_MISSES {
                // Whoever is slow may never answer, so others do its work as well.
                let slow = || {
                    let mut running = running.iter().copied();
                    running.find(|job| jobs[*job].asked & (bit | !slow) == 0)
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
            let rest = ids.iter().zip(&jobs).filter(|(_, job)| !job.is_here);
            return Ok(rest.map(|(id, _)| *id).collect());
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
                    return Ok(Vec::new());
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
        is_slow: bool,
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

        fn is_slow(&self) -> bool {
            self.is_slow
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

    fn sources(others: &[Arc<Other>]) -> Vec<Arc<dyn Source>> {
        let sources = others.iter().map(|other| other.clone() as Arc<dyn Source>);
        sources.collect()
    }

    /// Returns how many of the blobs came.
    async fn get(ids: &[Hash], others: &[Arc<Other>]) -> (MemStore, usize) {
        let store = MemStore::default();
        let rest = get_blobs(&store, ids, 100, &sources(others)).await.unwrap();
        for id in ids {
            assert_eq!(store.has(*id).await.unwrap(), !rest.contains(id));
        }
        (store, ids.len() - rest.len())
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

    /// Each is asked for so much of what it does not have that it is left out for a while.
    #[tokio::test(start_paused = true)]
    async fn each_device_can_have_one_half() {
        let others = [10, 10].map(Other::new).map(Arc::new);
        let mut file = vec![0; 10_000_000];
        blake3::Hasher::new().finalize_xof().fill(&mut file);
        let whole = MemStore::default();
        let content = whole.import(Box::new(std::io::Cursor::new(file.clone())), false);
        let content = content.await.unwrap();
        let ids = MemStore::default().missing(&content).await.unwrap();
        assert_eq!(ids, [content.chunks]);
        let list = whole.get(content.chunks, u64::MAX).await.unwrap().unwrap();
        for other in &others {
            other.store.put(list.clone()).await.unwrap();
        }
        let ids = others[0].store.missing(&content).await.unwrap();
        assert!(ids.len() > 4 * MAX_MISSES as usize);
        for (n, id) in ids.iter().enumerate() {
            let chunk = whole.get(*id, u64::MAX).await.unwrap().unwrap();
            let other = &others[n * 2 / ids.len()];
            other.store.put(chunk).await.unwrap();
        }
        for repair in [false, true] {
            let store = MemStore::default();
            let fetched = fetch(&store, &content, repair, &sources(&others)).await;
            assert_eq!(fetched.unwrap(), Fetched::All);
            assert_eq!(store.read(&content, u64::MAX).await.unwrap(), file);

            let store = MemStore::default();
            let fetched = fetch(&store, &content, repair, &sources(&others[..1])).await;
            assert_eq!(fetched.unwrap(), Fetched::Some);
        }
    }

    /// A laptop that was closed does not say so. Once we know, we do not wait for it again.
    #[tokio::test(start_paused = true)]
    async fn a_device_that_does_not_answer_holds_up_nothing() {
        for (is_slow, longest) in [(false, 2 * PATIENCE), (true, PATIENCE / 2)] {
            let mut others = [1_000_000, 10].map(Other::new);
            others[0].is_slow = is_slow;
            let others = others.map(Arc::new);
            let blobs = blobs(100);
            for other in &others {
                for blob in &blobs {
                    other.store.put(blob.clone()).await.unwrap();
                }
            }
            let ids: Vec<_> = blobs.iter().map(|blob| Hash::of(blob)).collect();
            let start = Instant::now();
            assert_eq!(get(&ids, &others).await.1, 100);
            assert!(start.elapsed() < longest, "{:?}", start.elapsed());
        }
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
