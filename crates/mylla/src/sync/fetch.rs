//! Gets the blobs of a file from every device that can help, all at once.

use std::{
    collections::{BTreeMap, VecDeque, btree_map::Entry},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use mylla_core::{
    chunk::{Content, Part, Walk},
    engine::Fetched,
    id::{DeviceId, FolderId, Hash},
    proto::{Open, Priority},
};
use tokio::{
    select,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::{AbortHandle, JoinSet},
    time::{Instant, sleep, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use super::{peers::Peers, wire};
use crate::store::{ContentStore, Gc, Result, StoreError, next_missing, request_and_listen};

/// How many blobs to ask one device for at a time, for one file. Most are 64 KiB, so this is enough
/// for a fast line with a long way to go.
const PARALLEL: usize = 16;
/// How many blobs of a file to look for and fetch at a time, at most: 64 MiB of chunks, give or take.
/// A window ends after this many places in the tree where a blob is missing, the same blob counted
/// each time (`next_missing`). So a file of any size, and a tree that names one node many times,
/// takes a bounded part of memory.
const WINDOW: usize = 1024;
/// The same over all files and folders, for each priority: at first, at least and at most.
///
/// A device can only send the most important blobs first while all that we asked for fits in the send
/// window of its connection, which is 10 MB. Together, these are at most 112 blobs, or about 7 MB.
const FIRST_TURNS: usize = 8;
const LEAST_TURNS: usize = 2;
const fn most_turns(priority: Priority) -> usize {
    match priority {
        Priority::Large | Priority::Small => 2 * PARALLEL,
        Priority::Old | Priority::Asked | Priority::AskedSmall => PARALLEL,
    }
}
/// How many priorities there are, each with turns of its own.
const PRIORITIES: usize = Priority::MOST as usize + 1;
/// If a blob takes less than this, we ask the device for more at a time.
const SHORT: Duration = Duration::from_secs(1);
/// If it takes more than this, then for fewer. All that we asked for shares the line, so each would
/// come sooner. Otherwise, a slow device would keep the last blobs of a file for long.
const LONG: Duration = Duration::from_secs(2);
/// How many streams a device can have open to us. More than its files need at a time.
pub(super) const MAX_STREAMS: u32 = 1024;
/// Give up on a device that does not have this many blobs in a row. It may be getting them itself.
const MAX_MISSES: u32 = 16;
/// A device that owes us something and has sent nothing at all for this long may never do so. Then
/// others are asked for the same.
const PATIENCE: Duration = Duration::from_secs(1);
/// A fetch waits this long for a blob that a less urgent one is asking for, and then takes it over.
/// A device sends what is less urgent after all else, maybe minutes later.
const TAKE_OVER: Duration = Duration::from_secs(1);
/// After this, we give up the requests to it.
const ANSWER: Duration = Duration::from_secs(10);
/// A device can send other things and still not what was asked of it. If a blob takes longer than
/// this, a device that has nothing better to do is asked as well.
const OVERDUE: Duration = Duration::from_secs(10);
/// How often to look for that.
const LOOK_AGAIN: Duration = Duration::from_millis(250);

/// What we are asking one device for, over all files and folders.
pub(super) struct Requests {
    /// One for each priority. Whoever waits for a file has turns of their own, and does not have to
    /// wait for all the other files.
    turns: [Arc<Semaphore>; PRIORITIES],
    state: Mutex<State>,
}

struct State {
    /// The number of requests that are on their way.
    open: usize,
    /// When the device has last sent something for one of them, or else when we sent the first.
    /// After it has said nothing for too long, this stays until it does.
    since: Option<Instant>,
    /// Whether the last request came to nothing, other than that the device does not have the blob.
    has_failed: bool,
    limits: [Limit; PRIORITIES],
}

/// How many requests there can be at a time with the same priority.
#[derive(Clone, Copy)]
struct Limit {
    turns: usize,
    /// How many too many there are now. So many turns are not given back when they end.
    excess: usize,
    /// When there were last too many.
    since: Instant,
}

impl State {
    fn is_silent(&self) -> bool {
        self.since.is_some_and(|since| since.elapsed() >= PATIENCE)
    }
}

impl Default for Requests {
    fn default() -> Self {
        let limit = Limit {
            turns: FIRST_TURNS,
            excess: 0,
            since: Instant::now(),
        };
        Self {
            turns: [(); PRIORITIES].map(|()| Arc::new(Semaphore::new(FIRST_TURNS))),
            state: Mutex::new(State {
                open: 0,
                since: None,
                has_failed: false,
                limits: [limit; PRIORITIES],
            }),
        }
    }
}

impl Requests {
    fn turns(&self, priority: Priority) -> &Arc<Semaphore> {
        &self.turns[priority as usize]
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the device may not answer at all. One with a slow line still sends something.
    fn is_silent(&self) -> bool {
        self.state().is_silent()
    }

    /// Whether to ask others first. It may not answer, or what it sends may be damaged.
    pub(super) fn is_bad(&self) -> bool {
        let state = self.state();
        state.has_failed || state.is_silent()
    }

    /// How many requests are on their way.
    pub(super) fn open(&self) -> usize {
        self.state().open
    }

    /// Notes that something has come.
    fn heard(&self) {
        self.state().since = Some(Instant::now());
    }

    /// Returns when the device has sent nothing for `limit`, counted from now at the earliest.
    async fn silence(&self, limit: Duration) {
        let mut since = Instant::now();
        loop {
            sleep_until(since + limit).await;
            match self.state().since {
                Some(last) if last > since => since = last,
                _ => return,
            }
        }
    }

    /// Learns from a blob that was asked for at `start` and is here now.
    fn adjust(&self, priority: Priority, start: Instant) {
        let (turns, took) = (self.turns(priority), start.elapsed());
        let limit = &mut self.state().limits[priority as usize];
        if took < SHORT && limit.turns < most_turns(priority) {
            limit.turns += 1;
            match limit.excess {
                0 => turns.add_permits(1),
                _ => limit.excess -= 1,
            }
        // What was asked for before the last change says nothing about how it is now.
        } else if took > LONG && start >= limit.since {
            let fits = limit.turns as f64 * SHORT.div_duration_f64(took);
            let fewer = limit.turns.saturating_sub(LEAST_TURNS.max(fits as usize));
            limit.turns -= fewer;
            limit.excess += fewer - turns.forget_permits(fewer);
            limit.since = Instant::now();
        }
    }
}

/// A request that is on its way.
struct Request {
    requests: Arc<Requests>,
    priority: Priority,
    turn: Option<OwnedSemaphorePermit>,
    start: Instant,
}

impl Request {
    fn new(source: &dyn Source, turn: OwnedSemaphorePermit) -> Self {
        let (requests, start) = (source.requests().clone(), Instant::now());
        {
            let mut state = requests.state();
            state.open += 1;
            state.since.get_or_insert(start);
        }
        Self {
            requests,
            priority: source.priority(),
            turn: Some(turn),
            start,
        }
    }

    async fn run(self, source: &dyn Source, id: Hash, max: u64) -> Result<Option<Bytes>> {
        let blob = select! {
            blob = source.blob(id, max) => blob,
            () = self.requests.silence(ANSWER) => Err(failed("the device sends nothing")),
        };
        self.requests.state().has_failed = blob.is_err();
        if let Ok(Some(_)) = blob {
            self.requests.adjust(self.priority, self.start);
        }
        blob
    }
}

/// Also when nobody needs the answer any more.
impl Drop for Request {
    fn drop(&mut self) {
        let mut state = self.requests.state();
        state.open -= 1;
        if state.open == 0 && !state.is_silent() {
            state.since = None;
        }
        let limit = &mut state.limits[self.priority as usize];
        if limit.excess > 0
            && let Some(turn) = self.turn.take()
        {
            limit.excess -= 1;
            turn.forget();
        }
    }
}

/// Another device that may have a blob.
#[async_trait]
pub(super) trait Source: Send + Sync + 'static {
    /// Others when the device has gone and come back.
    fn requests(&self) -> &Arc<Requests>;

    fn priority(&self) -> Priority;

    /// Returns a blob that has been checked, or `None` if the device does not have it. Notes in
    /// [`requests`](Self::requests) whenever something comes.
    async fn blob(&self, id: Hash, max: u64) -> Result<Option<Bytes>>;
}

/// A connected device.
pub(super) struct Peer {
    pub peers: Arc<Peers>,
    pub device: DeviceId,
    pub requests: Arc<Requests>,
    pub folder: FolderId,
    pub priority: Priority,
}

#[async_trait]
impl Source for Peer {
    fn requests(&self) -> &Arc<Requests> {
        &self.requests
    }

    fn priority(&self) -> Priority {
        self.priority
    }

    async fn blob(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
        let open = Open::Blob {
            folder: self.folder,
            priority: self.priority,
        };
        loop {
            let connection = self.peers.get(self.device);
            let connection = connection.ok_or_else(|| failed("the device is gone"))?;
            // The device may not let us open a stream for now.
            let blob = match wire::open(&connection, &open).await {
                Ok((to, from)) => {
                    request_and_listen(to, from, id, max, || self.requests.heard()).await
                }
                Err(error) => Err(failed(error)),
            };
            // If there are two connections, one of them ends. The other one is as good.
            if blob.is_ok() || connection.close_reason().is_none() {
                return blob;
            }
        }
    }
}

fn failed(error: impl ToString) -> StoreError {
    StoreError::Transfer(error.to_string())
}

/// The blobs that the fetches of one folder are getting. One fetch asks for a blob at a time, and
/// the others that need it wait for that. So versions of a file, files with the same chunks, and
/// readers of a file that is on its way get each blob once (spec §7).
///
/// A device sends what is less urgent after all else, maybe much later. So a fetch waits for one
/// that is less urgent only until the blob has been on its way for [`TAKE_OVER`]. Then it takes the
/// blob over, and the other one stops asking and waits for it instead.
#[derive(Default)]
pub(super) struct Coming(Mutex<BTreeMap<Hash, Claimed>>);

struct Claimed {
    priority: Priority,
    since: Instant,
    until: Until,
    taken: CancellationToken,
}

/// Changes when a fetch no longer asks for a blob.
type Until = watch::Receiver<()>;

/// What to wait for, and when to take the blob over if it has not come by then.
type Wait = (Until, Option<Instant>);

/// A fetch is asking for a blob. Others wait until this is dropped.
struct Claim<'a> {
    coming: &'a Coming,
    id: Hash,
    done: watch::Sender<()>,
    /// Cancelled when a more urgent fetch takes it over.
    taken: CancellationToken,
}

impl Coming {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Hash, Claimed>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Claims a blob, or returns what to wait for if another fetch has it.
    fn claim(&self, id: Hash, priority: Priority) -> std::result::Result<Claim<'_>, Wait> {
        let mut coming = self.lock();
        if let Some(claimed) = coming.get(&id) {
            let late = (claimed.priority < priority).then_some(claimed.since + TAKE_OVER);
            if late.is_none_or(|late| late > Instant::now()) {
                return Err((claimed.until.clone(), late));
            }
            claimed.taken.cancel();
        }
        let (done, until) = watch::channel(());
        let taken = CancellationToken::new();
        let claimed = Claimed {
            priority,
            since: Instant::now(),
            until,
            taken: taken.clone(),
        };
        coming.insert(id, claimed);
        Ok(Claim {
            coming: self,
            id,
            done,
            taken,
        })
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        let mut coming = self.coming.lock();
        let is_ours = |claimed: &Claimed| claimed.until.same_channel(&self.done.subscribe());
        if coming.get(&self.id).is_some_and(is_ours) {
            coming.remove(&self.id);
        }
    }
}

/// Whether a blob is here and good. Another fetch may have brought it since we looked.
async fn is_here(store: &dyn ContentStore, id: Hash, max: u64) -> Result<bool> {
    match store.get(id, max).await {
        Ok(blob) => Ok(blob.is_some()),
        // It was damaged, and has to be fetched again.
        Err(StoreError::Content(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Gets what is missing of a file. With `repair`, also looks for damaged chunks, which means reading
/// the whole file.
///
/// Goes through the file's tree, and fetches [`WINDOW`] blobs at a time, nodes and chunks alike: a
/// node that has come shows what is below it. Asks the devices that `sources` finds, the first ones
/// first. Looks again whenever `ready` changes, so a device that connects later helps as well.
///
/// Goes on for as long as anything comes, and ends soon after that.
pub(super) async fn fetch<T>(
    store: &dyn ContentStore,
    coming: &Coming,
    content: &Content,
    repair: bool,
    priority: Priority,
    ready: watch::Receiver<T>,
    sources: impl Fn(&T) -> Vec<Arc<dyn Source>>,
) -> Result<Fetched> {
    fetch_in_windows(
        store, coming, content, repair, priority, ready, sources, WINDOW,
    )
    .await
}

/// The same, with windows of another size. Tests use small ones.
#[expect(clippy::too_many_arguments, reason = "those of `fetch`, and one more")]
async fn fetch_in_windows<T>(
    store: &dyn ContentStore,
    coming: &Coming,
    content: &Content,
    repair: bool,
    priority: Priority,
    mut ready: watch::Receiver<T>,
    sources: impl Fn(&T) -> Vec<Arc<dyn Source>>,
    window: usize,
) -> Result<Fetched> {
    // Fast path for single-chunk files (up to MAX_CHUNK = 256 KiB): the chunk id is `content.root`
    // and its 33-byte tree node is cryptographically fixed by `content.tree`, saving one full
    // network round trip per small file over WAN while remaining 100% compatible with `mylla/1`.
    if let Some(node) = content.single_chunk_node() {
        return fetch_single_chunk(
            store, coming, content, node, repair, priority, &mut ready, &sources,
        )
        .await;
    }
    let (mut walk, mut result) = (Walk::new(content)?, Fetched::Nothing);
    let mut since = store.gc().map(Gc::epoch);
    loop {
        let mut parts = next_missing(store, &mut walk, window, repair, store.gc()).await?;
        if parts.is_empty() {
            // A collection may have deleted a blob that was here when the walk went past it, if
            // it did not know yet that this file was kept. Then the walk goes again.
            match (store.gc(), since) {
                (Some(gc), Some(then)) if !gc.is_quiet_since(then) => {
                    gc.settled().await;
                    since = Some(gc.epoch());
                    walk = Walk::new(content)?;
                    continue;
                }
                _ => return Ok(Fetched::All),
            }
        }
        while !parts.is_empty() {
            let rest = get_blobs(store, coming, &parts, priority, &mut ready, &sources);
            let rest = rest.await?;
            if rest.len() == parts.len() {
                return Ok(result);
            }
            store.flush().await?;
            result = Fetched::Some;
            // A device that was left out for what it does not have may have these.
            parts = rest;
        }
        // All nodes of the window have come.
        walk.resume();
    }
}

#[expect(clippy::too_many_arguments, reason = "matches fetch_in_windows")]
async fn fetch_single_chunk<T>(
    store: &dyn ContentStore,
    coming: &Coming,
    content: &Content,
    node: Bytes,
    repair: bool,
    priority: Priority,
    ready: &mut watch::Receiver<T>,
    sources: &impl Fn(&T) -> Vec<Arc<dyn Source>>,
) -> Result<Fetched> {
    let mut since = store.gc().map(Gc::epoch);
    let part = Part::Chunk(content.root);
    loop {
        let root_here = match repair {
            true => is_here(store, content.root, part.max_len()).await?,
            false => store.has(content.root).await?,
        };
        if !root_here {
            let rest = get_blobs(store, coming, &[part], priority, ready, sources).await?;
            if !rest.is_empty() {
                return Ok(Fetched::Nothing);
            }
        } else if let Some(gc) = store.gc() {
            gc.fetched(content.root);
        }
        let tree_here = match repair {
            true => is_here(store, content.tree, node.len() as u64).await?,
            false => store.has(content.tree).await?,
        };
        if !tree_here {
            store.receive(node.clone()).await?;
        } else if let Some(gc) = store.gc() {
            gc.fetched(content.tree);
        }
        if !root_here || !tree_here {
            store.flush().await?;
        }
        match (store.gc(), since) {
            (Some(gc), Some(then)) if !gc.is_quiet_since(then) => {
                gc.settled().await;
                since = Some(gc.epoch());
                continue;
            }
            _ => return Ok(Fetched::All),
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Job {
    is_here: bool,
    /// Whether another fetch is asking for it.
    is_waiting: bool,
    /// A bit for each worker that was asked for it.
    asked: u64,
}

/// The requests for one blob that are on their way.
struct Running<'a> {
    since: Instant,
    /// The number of the worker for each.
    by: Vec<(usize, AbortHandle)>,
    /// Until none are left, other fetches wait for them.
    claim: Claim<'a>,
}

/// Asks one device.
struct Worker {
    source: Arc<dyn Source>,
    running: usize,
    misses: u32,
    /// The first job that it has not looked at.
    next: usize,
    /// Jobs that came back from another one.
    again: VecDeque<usize>,
    turn: Option<OwnedSemaphorePermit>,
    is_waiting: bool,
}

enum Done {
    /// It is the turn of this worker.
    Turn(usize, OwnedSemaphorePermit),
    /// How the request by a worker for a job went.
    Blob(usize, usize, Result<Option<Bytes>>),
    /// Another fetch no longer asks for the blob of a job, or takes too long. It may have it.
    Claimed(usize),
    /// A more urgent fetch has taken over a job.
    Taken(usize),
}

impl Worker {
    fn new(source: Arc<dyn Source>) -> Self {
        Self {
            source,
            running: 0,
            misses: 0,
            next: 0,
            again: VecDeque::new(),
            turn: None,
            is_waiting: false,
        }
    }

    /// The first job that nobody does and that it was not asked for. The same one again until it
    /// is started.
    fn pick(&mut self, is_free: impl Fn(usize) -> bool, jobs: usize) -> Option<usize> {
        while let Some(job) = self.again.front().copied() {
            if is_free(job) {
                return Some(job);
            }
            self.again.pop_front();
        }
        while self.next < jobs {
            if is_free(self.next) {
                return Some(self.next);
            }
            self.next += 1;
        }
        None
    }
}

/// Asks all sources for different blobs, and for what one does not have, the next. Stores what
/// comes, and returns the blobs that did not.
///
/// A blob is only asked for when it is the turn of a source. So it never waits for a device that is
/// busy while another one is free. Nor is it asked for while another fetch of the folder does that,
/// or if it is here by then.
async fn get_blobs<T>(
    store: &dyn ContentStore,
    coming: &Coming,
    parts: &[Part],
    priority: Priority,
    ready: &mut watch::Receiver<T>,
    sources: &impl Fn(&T) -> Vec<Arc<dyn Source>>,
) -> Result<Vec<Part>> {
    let mut jobs = vec![Job::default(); parts.len()];
    let (mut workers, mut running) = (Vec::<Worker>::new(), BTreeMap::<usize, Running>::new());
    let (mut tasks, mut count, mut waiting) = (JoinSet::new(), 0, 0);
    let mut has_changed = true;
    loop {
        if std::mem::take(&mut has_changed) {
            let mut sources = sources(&ready.borrow_and_update());
            sources.retain(|new| {
                let is_new = |old: &Worker| !Arc::ptr_eq(old.source.requests(), new.requests());
                workers.iter().all(is_new)
            });
            workers.extend(sources.into_iter().map(Worker::new));
            workers.truncate(u64::BITS as usize);
        }

        let is_silent = workers.iter().map(|w| w.source.requests().is_silent());
        let is_silent: Vec<_> = is_silent.collect();
        let mut has_to_wait = false;
        for (n, worker) in workers.iter_mut().enumerate() {
            let bit = 1 << n;
            while worker.running < PARALLEL && worker.misses < MAX_MISSES {
                let is_new = |job: usize| {
                    let Job {
                        is_here,
                        is_waiting,
                        asked,
                    } = jobs[job];
                    !is_here && !is_waiting && asked & bit == 0
                };
                let free = worker.pick(
                    |job| is_new(job) && !running.contains_key(&job),
                    parts.len(),
                );
                // Whoever is silent may never answer, so others do its work as well.
                let stuck = || {
                    let is_stuck = |(job, running): &(&usize, &Running)| {
                        is_new(**job) && running.by.iter().all(|(n, _)| is_silent[*n])
                    };
                    running.iter().find(is_stuck).map(|(job, _)| *job)
                };
                let overdue = || {
                    let is_overdue = |(job, running): &(&usize, &Running)| {
                        is_new(**job) && running.since.elapsed() >= OVERDUE
                    };
                    running.iter().find(is_overdue).map(|(job, _)| *job)
                };
                let needed = free.or_else(stuck);
                let Some(job) = needed.or_else(overdue) else {
                    break;
                };
                let turns = worker.source.requests().turns(worker.source.priority());
                let free = || turns.clone().try_acquire_owned().ok();
                let Some(turn) = worker.turn.take().or_else(free) else {
                    // It is not worth waiting for what is only overdue.
                    has_to_wait |= needed.is_some();
                    if needed.is_some() && !worker.is_waiting {
                        worker.is_waiting = true;
                        let turn = turns.clone().acquire_owned();
                        tasks.spawn(
                            async move { Done::Turn(n, turn.await.expect("nobody closes it")) },
                        );
                    }
                    break;
                };
                let (id, max) = (parts[job].id(), parts[job].max_len());
                let requests = match running.entry(job) {
                    Entry::Occupied(requests) => requests.into_mut(),
                    Entry::Vacant(requests) => {
                        let claim = match coming.claim(id, priority) {
                            Ok(claim) => claim,
                            Err((mut until, late)) => {
                                jobs[job].is_waiting = true;
                                waiting += 1;
                                let at = late.unwrap_or_else(Instant::now);
                                tasks.spawn(async move {
                                    select! {
                                        // It ends when the sender is dropped.
                                        _ = until.changed() => {}
                                        () = sleep_until(at), if late.is_some() => {}
                                    }
                                    Done::Claimed(job)
                                });
                                worker.turn = Some(turn);
                                continue;
                            }
                        };
                        if is_here(store, id, max).await? {
                            jobs[job].is_here = true;
                            count += 1;
                            if count == parts.len() {
                                return Ok(Vec::new());
                            }
                            worker.turn = Some(turn);
                            continue;
                        }
                        let (since, by) = (Instant::now(), Vec::new());
                        requests.insert(Running { since, by, claim })
                    }
                };
                worker.running += 1;
                jobs[job].asked |= bit;
                let source = worker.source.clone();
                let request = Request::new(&*source, turn);
                let taken = requests.claim.taken.clone();
                let request = tasks.spawn(async move {
                    select! {
                        blob = request.run(&*source, id, max) => Done::Blob(n, job, blob),
                        () = taken.cancelled() => Done::Taken(job),
                    }
                });
                requests.by.push((n, request));
            }
            // Others may have something to do.
            worker.turn = None;
        }
        if running.is_empty() && waiting == 0 && !has_to_wait {
            let rest = parts.iter().zip(&jobs).filter(|(_, job)| !job.is_here);
            return Ok(rest.map(|(part, _)| *part).collect());
        }

        let done = select! {
            Some(done) = tasks.join_next() => done,
            Ok(()) = ready.changed() => {
                has_changed = true;
                continue;
            }
            () = sleep(LOOK_AGAIN) => continue,
        };
        let (n, job, blob) = match done {
            Ok(Done::Turn(n, turn)) => {
                workers[n].is_waiting = false;
                workers[n].turn = Some(turn);
                continue;
            }
            Ok(Done::Blob(n, job, blob)) => (n, job, blob),
            // Whoever had it may not have found it. Then we ask our devices, if we have not yet.
            Ok(Done::Claimed(job)) => {
                jobs[job].is_waiting = false;
                waiting -= 1;
                again(&mut workers, job, jobs[job].asked);
                continue;
            }
            // So it waits for that fetch, as any other job would. The workers may ask again later.
            Ok(Done::Taken(job)) => {
                // Unless it was claimed again since.
                if let Some(taken) = running.get(&job)
                    && taken.claim.taken.is_cancelled()
                {
                    for (n, request) in running.remove(&job).expect("it is running").by {
                        request.abort();
                        workers[n].running -= 1;
                        jobs[job].asked &= !(1 << n);
                    }
                    again(&mut workers, job, jobs[job].asked);
                }
                continue;
            }
            // Another device was faster.
            Err(error) if error.is_cancelled() => continue,
            Err(error) => return Err(failed(error)),
        };
        // The same, but this one was done as well before we could end it.
        let Some(asked) = running.get_mut(&job) else {
            continue;
        };
        asked.by.retain(|(by, _)| *by != n);
        workers[n].running -= 1;
        match blob {
            Ok(Some(blob)) => {
                store.receive(blob).await?;
                workers[n].misses = 0;
                jobs[job].is_here = true;
                for (n, request) in running.remove(&job).into_iter().flat_map(|r| r.by) {
                    request.abort();
                    workers[n].running -= 1;
                }
                count += 1;
                if count == parts.len() {
                    return Ok(Vec::new());
                }
            }
            miss => {
                if let Err(error) = miss {
                    debug!(%error, "a request for a blob failed");
                }
                if asked.by.is_empty() {
                    running.remove(&job);
                }
                workers[n].misses += 1;
                again(&mut workers, job, jobs[job].asked);
            }
        }
    }
}

/// Gives a job to the workers that have not asked for it yet.
fn again(workers: &mut [Worker], job: usize, asked: u64) {
    for (n, worker) in workers.iter_mut().enumerate() {
        if asked & (1 << n) == 0 {
            worker.again.push_back(job);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use futures_util::FutureExt;

    use tokio::time::{Instant, sleep};

    use super::*;
    use crate::store::MemStore;

    /// A device that has the blobs of `store`, and takes `delay` to answer.
    struct Other {
        store: MemStore,
        priority: Priority,
        delay: Duration,
        /// If it has a slow line, one blob goes after the other.
        line: Option<tokio::sync::Mutex<()>>,
        requests: Arc<Requests>,
        asked: AtomicUsize,
        sent: AtomicUsize,
        bytes: AtomicUsize,
    }

    #[async_trait]
    impl Source for Other {
        fn requests(&self) -> &Arc<Requests> {
            &self.requests
        }

        fn priority(&self) -> Priority {
            self.priority
        }

        async fn blob(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
            self.asked.fetch_add(1, Ordering::Relaxed);
            let _line = match &self.line {
                Some(line) => Some(line.lock().await),
                None => None,
            };
            sleep(self.delay).await;
            self.requests.heard();
            let blob = self.store.get(id, max).await?;
            self.sent
                .fetch_add(usize::from(blob.is_some()), Ordering::Relaxed);
            let len = blob.as_ref().map_or(0, Bytes::len);
            self.bytes.fetch_add(len, Ordering::Relaxed);
            Ok(blob)
        }
    }

    impl Other {
        fn new(delay: u64) -> Self {
            Self {
                store: MemStore::default(),
                priority: Priority::Small,
                delay: Duration::from_millis(delay),
                line: None,
                requests: Arc::default(),
                asked: AtomicUsize::new(0),
                sent: AtomicUsize::new(0),
                bytes: AtomicUsize::new(0),
            }
        }

        /// One that has a slow line, and these blobs.
        async fn slow(delay: u64, blobs: &[Bytes]) -> Self {
            let mut other = Self::new(delay);
            other.line = Some(tokio::sync::Mutex::new(()));
            other.has(blobs).await;
            other
        }

        async fn has(&self, blobs: &[Bytes]) {
            for blob in blobs {
                self.store.put(blob.clone()).await.unwrap();
            }
        }

        fn sent(&self) -> usize {
            self.sent.load(Ordering::Relaxed)
        }
    }

    /// A list of devices that does not change.
    fn fixed(others: &[Arc<Other>]) -> watch::Receiver<Vec<Arc<Other>>> {
        watch::channel(others.to_vec()).1
    }

    #[expect(clippy::ptr_arg, reason = "it gets what the channel holds")]
    fn sources(others: &Vec<Arc<Other>>) -> Vec<Arc<dyn Source>> {
        let sources = others.iter().map(|other| other.clone() as Arc<dyn Source>);
        sources.collect()
    }

    fn blobs(count: u32) -> Vec<Bytes> {
        (0..count)
            .map(|n| n.to_le_bytes().to_vec().into())
            .collect()
    }

    fn ids(blobs: &[Bytes]) -> Vec<Part> {
        blobs
            .iter()
            .map(|blob| Part::Chunk(Hash::of(blob)))
            .collect()
    }

    /// Returns how many of the blobs came.
    async fn get(ids: &[Part], others: &[Arc<Other>]) -> (MemStore, usize) {
        let (store, coming) = (MemStore::default(), Coming::default());
        let mut ready = fixed(others);
        let rest = get_blobs(&store, &coming, ids, Priority::Small, &mut ready, &sources);
        let rest = rest.await.unwrap();
        for part in ids {
            assert_eq!(store.has(part.id()).await.unwrap(), !rest.contains(part));
        }
        (store, ids.len() - rest.len())
    }

    #[tokio::test(start_paused = true)]
    async fn everyone_helps_and_no_blob_comes_twice() {
        let others = [10, 10, 30].map(Other::new).map(Arc::new);
        let blobs = blobs(1000);
        for other in &others {
            other.has(&blobs).await;
        }
        let ids = ids(&blobs);
        let (store, count) = get(&ids, &others).await;
        assert_eq!(count, 1000);
        assert!(store.has(ids[999].id()).await.unwrap());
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
        let ids = ids(&blobs);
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
        let ids = MemStore::default().missing(&content, usize::MAX).await;
        assert_eq!(ids.unwrap(), [content.tree]);
        // Both have the tree, and each has one half of the chunks.
        let (mut walk, mut chunks) = (Walk::new(&content).unwrap(), Vec::new());
        while let Some(part) = walk.next_part() {
            let blob = whole.get(part.id(), u64::MAX).await.unwrap().unwrap();
            match part {
                Part::Node(_) => {
                    for other in &others {
                        other.has(std::slice::from_ref(&blob)).await;
                    }
                    walk.enter(blob).unwrap();
                }
                Part::Chunk(_) => chunks.push(blob),
            }
        }
        assert!(chunks.len() > 4 * MAX_MISSES as usize);
        for (n, chunk) in chunks.iter().enumerate() {
            let other = &others[n * 2 / chunks.len()];
            other.has(std::slice::from_ref(chunk)).await;
        }
        // With windows of 8, the tree and the chunks take many: the fetch goes on after each, and
        // within one asks the other device for what the first did not have.
        for (window, repair) in [(WINDOW, false), (WINDOW, true), (8, false), (8, true)] {
            let (store, coming) = (MemStore::default(), Coming::default());
            let ready = fixed(&others);
            let fetched = fetch_in_windows(
                &store,
                &coming,
                &content,
                repair,
                Priority::Small,
                ready,
                sources,
                window,
            );
            let fetched = fetched.await;
            assert_eq!(fetched.unwrap(), Fetched::All, "{window}");
            assert_eq!(store.read(&content, u64::MAX).await.unwrap(), file);

            let (store, coming) = (MemStore::default(), Coming::default());
            let ready = fixed(&others[..1]);
            let fetched = fetch_in_windows(
                &store,
                &coming,
                &content,
                repair,
                Priority::Small,
                ready,
                sources,
                window,
            );
            let fetched = fetched.await;
            assert_eq!(fetched.unwrap(), Fetched::Some, "{window}");
            // It ends at the first window that brings nothing, after all of the first half.
            for chunk in &chunks[..chunks.len().div_ceil(2)] {
                assert!(store.has(Hash::of(chunk)).await.unwrap(), "{window}");
            }
        }
    }

    /// A collection that does not know of a file yet deletes the blobs of it that were here as
    /// those of an older version, though the fetch went past them. The fetch looks again, and
    /// gets them too.
    #[tokio::test(start_paused = true)]
    async fn a_collection_during_a_fetch_takes_nothing_from_it() {
        struct Collecting {
            other: Other,
            store: Arc<MemStore>,
            chunks: BTreeSet<Hash>,
            collected: std::sync::atomic::AtomicBool,
        }

        #[async_trait]
        impl Source for Collecting {
            fn requests(&self) -> &Arc<Requests> {
                self.other.requests()
            }

            fn priority(&self) -> Priority {
                self.other.priority()
            }

            async fn blob(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
                if self.chunks.contains(&id) && !self.collected.swap(true, Ordering::Relaxed) {
                    let plan = Box::new(|| async { Ok(crate::store::Plan::default()) }.boxed());
                    self.store.retain(plan).await?;
                }
                self.other.blob(id, max).await
            }
        }

        let mut file = vec![0; 3_000_000];
        blake3::Hasher::new().finalize_xof().fill(&mut file);
        let whole = MemStore::default();
        let content = whole.import(Box::new(std::io::Cursor::new(file.clone())), false);
        let content = content.await.unwrap();
        let (other, store) = (Other::new(10), Arc::new(MemStore::default()));
        let (mut walk, mut chunks) = (Walk::new(&content).unwrap(), BTreeSet::new());
        while let Some(part) = walk.next_part() {
            let blob = whole.get(part.id(), u64::MAX).await.unwrap().unwrap();
            other.has(std::slice::from_ref(&blob)).await;
            match part {
                Part::Node(_) => walk.enter(blob).unwrap(),
                // Half of the chunks are here, but no file that the store keeps has them.
                Part::Chunk(id) if chunks.len() % 2 == 0 => {
                    store.put(blob).await.unwrap();
                    chunks.insert(id);
                }
                Part::Chunk(id) => drop(chunks.insert(id)),
            }
        }
        let collecting = Arc::new(Collecting {
            other,
            store: store.clone(),
            chunks,
            collected: false.into(),
        });
        let ready = watch::channel(vec![collecting.clone()]).1;
        let sources = |all: &Vec<Arc<Collecting>>| -> Vec<Arc<dyn Source>> {
            all.iter().map(|c| c.clone() as Arc<dyn Source>).collect()
        };
        let coming = Coming::default();
        let fetched = fetch_in_windows(
            &*store,
            &coming,
            &content,
            false,
            Priority::Small,
            ready,
            sources,
            8,
        );
        assert_eq!(fetched.await.unwrap(), Fetched::All);
        assert!(collecting.collected.load(Ordering::Relaxed));
        assert_eq!(store.read(&content, u64::MAX).await.unwrap(), file);
    }

    /// Spec §7: what files have in common comes once, also when they are fetched at the same time.
    /// Here, versions of a file that was edited a few times, and one file that five readers wait for.
    #[tokio::test(start_paused = true)]
    async fn what_fetches_have_in_common_comes_once() {
        let other = Arc::new(Other::new(10));
        let mut file = vec![0; 4_000_000];
        blake3::Hasher::new().finalize_xof().fill(&mut file);
        let mut versions = Vec::new();
        for i in 0..5 {
            file.insert(i * 700_000, b'x');
            let source = Box::new(std::io::Cursor::new(file.clone()));
            versions.push(other.store.import(source, false).await.unwrap());
        }
        for (name, contents) in [
            ("versions", versions.clone()),
            ("readers", vec![versions[4]; 5]),
        ] {
            other.bytes.store(0, Ordering::Relaxed);
            let (store, coming) = (MemStore::default(), Coming::default());
            let fetches = contents.iter().map(|content| {
                let ready = fixed(std::slice::from_ref(&other));
                fetch(
                    &store,
                    &coming,
                    content,
                    false,
                    Priority::Small,
                    ready,
                    sources,
                )
            });
            for fetched in futures_util::future::join_all(fetches).await {
                assert_eq!(fetched.unwrap(), Fetched::All, "{name}");
            }
            let sent = other.bytes.load(Ordering::Relaxed) as u64;
            assert_eq!(sent, store.size().await.unwrap(), "{name}");
        }
    }

    /// The device would send what is less urgent after all else, so what someone waits for does not
    /// wait for that. Here, it never sends it at all. The less urgent fetch stops asking, and gets
    /// the blobs that the other one brought.
    #[tokio::test(start_paused = true)]
    async fn a_fetch_does_not_wait_for_one_that_is_less_urgent() {
        let blobs = blobs(40);
        let mut old = Other::slow(1_000_000, &blobs).await;
        old.priority = Priority::Old;
        let mut asked = Other::new(10);
        asked.priority = Priority::Asked;
        asked.has(&blobs).await;
        let [old, asked] = [old, asked].map(Arc::new);
        let (store, coming, ids) = (MemStore::default(), Coming::default(), ids(&blobs));
        let mut ready = [&old, &asked].map(|other| fixed(std::slice::from_ref(other)));
        let [old_ready, asked_ready] = ready.each_mut();
        let start = Instant::now();
        let old_fetch = async {
            let rest = get_blobs(&store, &coming, &ids, Priority::Old, old_ready, &sources);
            let rest = tokio::time::timeout(ANSWER * 6, rest).await;
            assert_eq!(rest.expect("it ends").unwrap(), []);
            start.elapsed()
        };
        let asked_fetch = async {
            sleep(TAKE_OVER / 10).await;
            let start = Instant::now();
            let rest = get_blobs(
                &store,
                &coming,
                &ids,
                Priority::Asked,
                asked_ready,
                &sources,
            );
            assert_eq!(rest.await.unwrap(), []);
            assert_eq!(old.requests.open(), 0, "it no longer asks");
            start.elapsed()
        };
        let (old_took, took) = tokio::join!(old_fetch, asked_fetch);
        assert!(took < TAKE_OVER + TAKE_OVER / 2, "{took:?}");
        // It does not wait for its own requests until they fail, which takes `ANSWER`.
        assert!(old_took < 2 * TAKE_OVER, "{old_took:?}");
        assert_eq!(old.sent() + asked.sent(), blobs.len());
    }

    /// A laptop that was closed does not say so. Once we know, we do not wait for it again.
    #[tokio::test(start_paused = true)]
    async fn a_device_that_does_not_answer_holds_up_nothing() {
        let others = [1_000_000, 10].map(Other::new).map(Arc::new);
        for longest in [2 * PATIENCE, PATIENCE / 2] {
            let blobs = blobs(100);
            for other in &others {
                other.has(&blobs).await;
            }
            let start = Instant::now();
            assert_eq!(get(&ids(&blobs), &others).await.1, 100);
            assert!(start.elapsed() < longest, "{:?}", start.elapsed());
        }
        let is_silent = others.each_ref().map(|other| other.requests.is_silent());
        assert_eq!(is_silent, [true, false]);
    }

    /// What it is asked for takes many seconds, but it sends something all the time.
    #[tokio::test(start_paused = true)]
    async fn a_slow_device_is_not_taken_for_one_that_does_not_answer() {
        let blobs = blobs(300);
        let [a, b] = [
            Other::slow(200, &blobs).await,
            Other::slow(200, &blobs).await,
        ];
        let others = [a, b].map(Arc::new);
        let (mut files, start) = (JoinSet::new(), Instant::now());
        // As with many small files: each is asked for on its own.
        for ids in blobs.chunks(15).map(ids) {
            let others = others.clone();
            files.spawn(async move { get(&ids, &others).await.1 });
        }
        assert_eq!(files.join_all().await, [15; 20]);
        let sent = others.each_ref().map(|other| other.sent());
        assert_eq!(sent.iter().sum::<usize>(), 300, "{sent:?}");
        assert!(sent[0] > 100 && sent[1] > 100, "{sent:?}");
        // As fast as the two lines are.
        assert!(
            start.elapsed() < Duration::from_secs(35),
            "{:?}",
            start.elapsed()
        );
    }

    /// It sends other things, but never this blob. Nobody would notice if we only looked at that.
    #[tokio::test(start_paused = true)]
    async fn a_blob_that_one_device_does_not_send_comes_from_another() {
        let (blobs, start) = (blobs(1), Instant::now());
        let others = [1_000_000, 10].map(Other::new).map(Arc::new);
        for other in &others {
            other.has(&blobs).await;
        }
        let alive = async {
            loop {
                sleep(Duration::from_millis(100)).await;
                others[0].requests.heard();
            }
        };
        let ids = ids(&blobs);
        select! {
            got = get(&ids, &others) => assert_eq!(got.1, 1),
            () = alive => unreachable!(),
        }
        let took = start.elapsed();
        assert!(took >= OVERDUE && took < OVERDUE + PATIENCE, "{took:?}");
    }

    /// The first one is asked for all that it may be asked for. Then the second one connects.
    #[tokio::test(start_paused = true)]
    async fn a_device_that_connects_later_helps_at_once() {
        let blobs = blobs(200);
        for delay in [500, 1_000_000] {
            let first = Arc::new(Other::slow(delay, &blobs).await);
            let second = Arc::new(Other::slow(5, &blobs).await);
            let (connect, mut ready) = watch::channel(vec![first.clone()]);
            let (store, coming) = (MemStore::default(), Coming::default());
            let ids = ids(&blobs);
            let get = get_blobs(&store, &coming, &ids, Priority::Small, &mut ready, &sources);
            let start = Instant::now();
            let meet = async {
                sleep(Duration::from_secs(2)).await;
                connect.send_replace(vec![first.clone(), second.clone()]);
                connect.closed().await;
            };
            let rest = select! {
                rest = get => rest.unwrap(),
                () = meet => unreachable!(),
            };
            assert_eq!(rest, []);
            assert!(second.sent() > 150, "{}", second.sent());
            // Not much longer than the first one takes for what it was asked for.
            assert!(
                start.elapsed() < Duration::from_secs(12),
                "{:?}",
                start.elapsed()
            );
        }
    }

    /// It is busy with other files, and the other device has nothing to do.
    #[tokio::test(start_paused = true)]
    async fn a_blob_does_not_wait_for_a_busy_device() {
        let blobs = blobs(40);
        let others = [1000, 10].map(Other::new).map(Arc::new);
        for other in &others {
            other.has(&blobs).await;
        }
        let turns = others[0].requests.turns(Priority::Small).clone();
        let _busy = turns.acquire_many_owned(FIRST_TURNS as u32).await;
        let start = Instant::now();
        assert_eq!(get(&ids(&blobs), &others).await.1, 40);
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(others[0].sent(), 0);
    }

    /// Asks the device for a blob, or returns `None` if it is not our turn.
    fn ask(other: &Other) -> Option<Request> {
        let turn = other.requests.turns(Priority::Small).clone();
        Some(Request::new(other, turn.try_acquire_owned().ok()?))
    }

    /// It has answered everything, and then nobody has asked it for a while.
    #[tokio::test(start_paused = true)]
    async fn a_device_that_owes_us_nothing_is_not_silent() {
        let other = Other::new(0);
        let requests = &other.requests;
        let [first, second] = [(); 2].map(|()| ask(&other).unwrap());
        assert_eq!(requests.open(), 2);
        drop(first);
        sleep(PATIENCE / 2).await;
        assert!(!requests.is_silent());
        requests.heard();
        sleep(PATIENCE / 2).await;
        drop(second);
        sleep(10 * PATIENCE).await;
        assert!(!requests.is_silent());

        // It does not answer, and stays silent until something comes.
        let request = ask(&other).unwrap();
        requests.silence(ANSWER).await;
        drop(request);
        assert!(requests.is_silent());
        let request = ask(&other).unwrap();
        assert!(requests.is_silent());
        requests.heard();
        assert!(!requests.is_silent());
        drop(request);
        assert_eq!(requests.open(), 0);
    }

    /// Once it sends something good, all is well again.
    #[tokio::test(start_paused = true)]
    async fn a_device_that_sends_nonsense_is_asked_after_the_others() {
        let other = Other::new(10);
        let blobs = blobs(2);
        other.has(&blobs).await;
        // It is longer than what we asked for.
        for (id, max, is_bad) in [(0, 1, true), (1, 4, false)] {
            let request = ask(&other).unwrap();
            let blob = request.run(&other, Hash::of(&blobs[id]), max).await;
            assert_eq!(blob.is_err(), is_bad);
            assert_eq!(other.requests.is_bad(), is_bad);
        }
    }

    /// Each blob should take a second or two, whatever the line is like.
    #[tokio::test(start_paused = true)]
    async fn a_device_is_asked_for_as_much_as_its_line_can_carry() {
        let blobs = blobs(400);
        for (delay, expected) in [(10, 32..=32), (100, 10..=20), (500, 2..=4), (3000, 2..=2)] {
            let other = Arc::new(Other::slow(delay, &blobs).await);
            let count = (100_000 / delay).min(400) as usize;
            let others = std::slice::from_ref(&other);
            assert_eq!(get(&ids(&blobs[..count]), others).await.1, count);
            let limit = other.requests.state().limits[Priority::Small as usize];
            assert!(
                expected.contains(&limit.turns),
                "{delay} ms: {}",
                limit.turns
            );
            // All turns were given back, and no more than that.
            let turns = std::iter::from_fn(|| ask(&other)).collect::<Vec<_>>();
            assert_eq!(turns.len(), limit.turns, "{delay} ms");
            assert_eq!(limit.excess, 0);
        }
    }

    /// Other requests are still on their way when we learn that there are too many of them.
    #[tokio::test(start_paused = true)]
    async fn what_is_on_its_way_counts_when_the_limit_changes() {
        let other = Other::new(0);
        let adjust = |start| other.requests.adjust(Priority::Small, start);
        let mut open: Vec<_> = std::iter::from_fn(|| ask(&other)).collect();
        assert_eq!(open.len(), FIRST_TURNS);
        let start = Instant::now();
        sleep(4 * SHORT).await;
        adjust(start);
        // Two can go on, so the others have to end first. These were all asked for together, and
        // what the second one says is not news.
        adjust(start);
        open.truncate(2);
        assert!(ask(&other).is_none());
        open.truncate(1);
        open.extend(ask(&other));
        assert_eq!(open.len(), 2);
        adjust(Instant::now());
        open.extend(ask(&other));
        assert_eq!(open.len(), 3);
        assert!(ask(&other).is_none());
        // And now there is one too many again.
        sleep(4 * SHORT).await;
        adjust(Instant::now() - 3 * SHORT);
        open.pop();
        assert!(ask(&other).is_none());
        adjust(Instant::now());
        assert!(ask(&other).is_some());
    }

    /// The first one is the device that wrote the file. It is the one that surely has it.
    #[tokio::test(start_paused = true)]
    async fn one_blob_is_asked_for_in_one_place() {
        let others = [10, 10].map(Other::new).map(Arc::new);
        let blob = blobs(1).remove(0);
        others[0].store.put(blob.clone()).await.unwrap();
        assert_eq!(get(&[Part::Chunk(Hash::of(&blob))], &others).await.1, 1);
        assert_eq!(others[1].asked.load(Ordering::Relaxed), 0);
    }
}
