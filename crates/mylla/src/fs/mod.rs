//! Keeps the files of a folder in a directory: what someone changes there becomes a version, and
//! what others wrote is shown.
//!
//! What a change means, and what has to be done, is decided in [`mylla_core::files`]. This does the
//! reading and writing.

mod dir;
mod ignore;
mod watch;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::{self, ErrorKind, Read},
    path::Path,
    sync::Arc,
    time::Duration,
};

use mylla_core::{
    chunk::{Content, MAX_FILE},
    engine::{Engine, SMALL},
    files::{Found, Outcome, Room, Skip, Stamp, Step, Swap},
    path::RelPath,
    state::DraftError,
};
use tokio::{
    fs::File,
    io::AsyncWriteExt,
    select,
    sync::{OwnedMutexGuard, watch as channel},
    task::{JoinError, JoinHandle, JoinSet, spawn_blocking},
    time::{Instant, sleep_until, timeout_at},
};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{error, warn};

pub use self::{
    dir::Problem,
    ignore::{MAX_RULES, RULES},
};
use self::{
    dir::{Dir, is_unfinished, now_ns},
    ignore::Ignore,
    watch::{Places, watch},
};
use crate::{
    index::{Index, IndexError},
    store::StoreError,
    sync::{CATCH_UP, Folder, Now, SyncError},
};

/// How often to look at all files, in case the system did not tell us of a change.
const RESCAN: Duration = Duration::from_secs(600);
/// The same if it tells us of none.
const RESCAN_BLIND: Duration = Duration::from_secs(10);
/// A program that had a file open may still write to it for a moment after we have replaced it. So
/// we wait this long before we look at the old file and remove it.
const LINGER: Duration = Duration::from_secs(1);
/// A large file has to be left alone for this long before we read it.
const LARGE_SETTLE: Duration = Duration::from_secs(1);
/// The wait before a file is read again that changed while we did.
const BUSY: Duration = Duration::from_millis(200);
/// How long conflict copies wait for a merge. Nobody may be there to make it.
const MERGE_WAIT: Duration = Duration::from_secs(10);
/// The wait before we try again to write a file. It doubles up to the longest.
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(60);
/// How often to try again if the device cannot write to the folder yet.
const REFUSED_RETRY: Duration = Duration::from_millis(500);
/// How long a device that joins with files waits for the ops that others have. Without them, it
/// would take old files for new ones.
const JOIN_WAIT: Duration = Duration::from_secs(60);
/// How many small files are read at a time.
const READERS: usize = 8;
/// How many files are being written at a time.
const ROOM: Room = Room {
    small: 64,
    large: 2,
};
/// How many large files are read at a time.
const LARGE_READERS: usize = 2;

#[derive(Debug, thiserror::Error)]
pub enum MountError {
    #[error("cannot use the directory: {0}")]
    Io(#[from] io::Error),
    /// All of its files would look as if someone had deleted them.
    #[error("this is not the directory that the folder's files were in")]
    OtherDirectory,
    #[error("the files of this folder are in use already")]
    InUse,
    #[error(transparent)]
    Sync(#[from] SyncError),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Options {
    /// Take the directory even if the files were in another one before, as after a move to a new
    /// disk. Files that are not in it come back, and do not count as deleted.
    pub has_moved: bool,
}

/// How the files are doing. All names come from people or from other devices, so escape them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Status {
    /// Whether all files have been looked at since the start.
    pub is_ready: bool,
    /// Whether it waits for the folder's ops before it looks at its files for the first time. Some
    /// of them may be in the folder's history, or what its rules keep out. Another device has to be
    /// there to give them.
    pub is_waiting: bool,
    /// What is in the directory and not in the folder, and why. Nothing here is touched.
    pub skipped: BTreeMap<String, Problem>,
    /// Temporary files that stay because nobody else may have what is in them, and why.
    pub left_over: BTreeMap<String, Problem>,
    /// What cannot be shown for now.
    pub blocked: BTreeMap<RelPath, Problem>,
    /// Files with changes that this device may not write to the folder. Nobody else has them.
    pub refused: BTreeMap<RelPath, DraftError>,
    /// Lines in the rules about what to ignore that mean nothing.
    pub bad_rules: Vec<String>,
    /// Whether the system tells us about changes. Otherwise, we have to look all the time.
    pub is_watching: bool,
    /// See [`Dir::can_swap`].
    pub can_swap: bool,
    /// Why the files are no longer taken care of.
    pub stopped: Option<String>,
}

/// The directory with the files of a folder. They are taken care of until this is dropped or the
/// folder is closed.
pub struct Mount {
    status: channel::Receiver<Status>,
    task: JoinHandle<()>,
    cancel: DropGuard,
}

impl Mount {
    /// Starts to keep the folder in this directory, which has to exist.
    pub async fn open(folder: &Folder, path: &Path, options: Options) -> Result<Self, MountError> {
        let lock = folder.lock_files().ok_or(MountError::InUse)?;
        let path = path.to_owned();
        let dir = spawn_blocking(move || Dir::open(&path)).await;
        let dir = Arc::new(dir.map_err(io::Error::from)??);
        let (id, file_system) = (dir.id(), dir.file_system());
        let is_same = folder.change(move |engine, _| {
            engine.mount(file_system);
            let files = engine.files();
            let is_other = files.root.is_some_and(|root| root != id);
            // Nobody knows which directory it was if the first look at it did not come to its end.
            let is_unsure = files.root.is_none() && !files.is_empty();
            if is_unsure || is_other && options.has_moved {
                engine.forget_all()?;
            }
            Ok((!is_other || options.has_moved, Vec::new()))
        });
        if !is_same.await? {
            return Err(MountError::OtherDirectory);
        }

        // Before the first look, so that nothing is missed between that and later ones.
        let places = Arc::new(Places::default());
        let (root, to) = (dir.path().to_owned(), places.clone());
        let watcher = spawn_blocking(move || watch(&root, to)).await;
        let watcher = watcher.map_err(io::Error::from)?;
        if let Err(error) = &watcher {
            warn!(folder = %folder.id(), %error, "cannot watch the files, so we look at them all the time");
        }
        let status = Status {
            is_watching: watcher.is_ok(),
            can_swap: dir.can_swap(),
            ..Status::default()
        };
        let (status, seen) = channel::channel(status);
        let cancel = CancellationToken::new();
        let worker = Worker {
            folder: folder.clone(),
            dir,
            ignore: Arc::default(),
            rules: String::new(),
            places,
            status,
            jobs: JoinSet::new(),
            has_looked: false,
            is_complete: false,
            looking: None,
            large: VecDeque::new(),
            large_reads: 0,
            reading: BTreeSet::new(),
            stale: BTreeSet::new(),
            refused: BTreeMap::new(),
            refused_since: None,
            retry_at: None,
            needs_plan: false,
            writing: BTreeMap::new(),
            prepared: Vec::new(),
            blocked: BTreeMap::new(),
            forks: BTreeMap::new(),
            old: Vec::new(),
        };
        let token = cancel.clone();
        let task = tokio::spawn(async move {
            let _watcher = watcher;
            worker.run(lock, token).await;
        });
        Ok(Self {
            status: seen,
            task,
            cancel: cancel.drop_guard(),
        })
    }

    pub fn status(&self) -> channel::Receiver<Status> {
        self.status.clone()
    }

    /// Stops, and returns when nothing in the directory is touched any more.
    pub async fn close(self) {
        drop(self.cancel);
        let _ = self.task.await;
    }
}

#[derive(Debug, thiserror::Error)]
enum Stop {
    #[error("the directory is gone")]
    Gone,
    #[error(transparent)]
    Sync(#[from] SyncError),
    #[error("a task failed: {0}")]
    Task(#[from] JoinError),
}

struct Worker {
    folder: Folder,
    dir: Arc<Dir>,
    ignore: Arc<Ignore>,
    /// What `ignore` was made from.
    rules: String,
    places: Arc<Places>,
    status: channel::Sender<Status>,
    jobs: JoinSet<Done>,
    /// Whether we have looked at all files since the start. Before that, we write none.
    has_looked: bool,
    /// The same, for the large ones as well.
    is_complete: bool,
    /// While a look is on its way: the files that we have changed since it began. It can have seen
    /// them before or after that, so what it says about them does not count.
    looking: Option<BTreeSet<RelPath>>,
    /// Large files to read.
    large: VecDeque<Suspect>,
    /// How many are being read.
    large_reads: usize,
    /// All large files that wait or are being read, and the files that may have been them before.
    /// Nothing is written to them in the meantime.
    reading: BTreeSet<RelPath>,
    /// Those of them that were written all the same, by a step that had begun before. What was read
    /// may be from before that.
    stale: BTreeSet<RelPath>,
    /// Files with changes that the engine did not take, with their names on disk.
    refused: BTreeMap<RelPath, String>,
    /// Since when it has refused some because our own ops may be on their way to us.
    refused_since: Option<Instant>,
    /// When to try those again.
    retry_at: Option<Instant>,
    /// Whether some file may have to change.
    needs_plan: bool,
    /// Files that have a step on its way, and their sizes.
    writing: BTreeMap<RelPath, u64>,
    /// Steps that only wait for the files to swap names.
    prepared: Vec<Prepared>,
    blocked: BTreeMap<RelPath, Blocked>,
    /// Versions that someone should merge.
    forks: BTreeMap<RelPath, Merging>,
    /// Files that have been replaced.
    old: Vec<Old>,
}

struct Blocked {
    until: Instant,
    wait: Duration,
}

#[derive(Clone, Copy)]
struct Merging {
    until: Instant,
    /// Nobody has, so both are shown.
    is_over: bool,
}

struct Old {
    swap: Swap,
    at: Instant,
    wait: Duration,
}

impl Old {
    fn new(swap: Swap) -> Self {
        let wait = LINGER;
        let at = Instant::now() + wait;
        Self { swap, at, wait }
    }

    /// Looks at it again later.
    fn again(self, swap: Swap) -> Self {
        let wait = (self.wait * 2).min(LAST_RETRY);
        let at = Instant::now() + wait;
        Self { swap, at, wait }
    }
}

/// A file to read, and the files that are gone and may be what it was before.
struct Suspect {
    path: RelPath,
    spelling: String,
    gone: Vec<RelPath>,
}

struct Prepared {
    swap: Swap,
    /// The stamp of the new file, and when it had been written.
    stamp: Option<(Stamp, i64)>,
}

/// What has become of a file that was to be read.
enum Seen {
    File(Found),
    /// It has changed while we read it, or is gone.
    Busy,
    Problem(Problem),
}

/// What a look at some places has brought.
struct Looked {
    places: BTreeSet<String>,
    found: BTreeMap<RelPath, Option<Found>>,
    large: Vec<Suspect>,
    again: Vec<(String, Duration)>,
    temps: Vec<String>,
    skipped: BTreeMap<String, Problem>,
}

enum Done {
    Looked(Result<Looked, SyncError>),
    Read(Suspect, Seen),
    Prepared(RelPath, Result<Prepared, Problem>),
}

impl Worker {
    async fn run(mut self, lock: OwnedMutexGuard<()>, cancel: CancellationToken) {
        let folder = self.folder.clone();
        let start = async {
            self.recover().await?;
            self.wait_for_ops().await
        };
        let result = select! {
            result = start => result,
            () = cancel.cancelled() => Err(SyncError::Closed.into()),
            () = folder.closed() => Err(SyncError::Closed.into()),
        };
        let result = match result {
            Ok(()) => self.work(&cancel).await,
            error => error,
        };
        self.jobs.shutdown().await;
        let stopped = match result {
            Ok(()) | Err(Stop::Sync(SyncError::Closed)) => "closed".to_owned(),
            Err(error) => {
                error!(folder = %folder.id(), %error, "the files are no longer taken care of");
                error.to_string()
            }
        };
        self.status
            .send_modify(|status| status.stopped = Some(stopped));
        drop(lock);
    }

    /// Goes on until it is cancelled, though not in the middle of a step.
    async fn work(&mut self, cancel: &CancellationToken) -> Result<(), Stop> {
        let folder = self.folder.clone();
        let mut changes = folder.changes();
        self.places.add([String::new()]);
        let rescan = match self.status.borrow().is_watching {
            true => RESCAN,
            false => RESCAN_BLIND,
        };
        let mut rescan_at = Instant::now() + rescan;
        loop {
            let wake_at = self.wake_at().unwrap_or(rescan_at).min(rescan_at);
            select! {
                () = cancel.cancelled() => return Ok(()),
                () = folder.closed() => return Ok(()),
                Some(done) = self.jobs.join_next() => {
                    self.done(done?).await?;
                    // Those that are done at the same time share their trips to the disk.
                    while let Some(done) = self.jobs.try_join_next() {
                        self.done(done?).await?;
                    }
                }
                () = self.places.settled(), if self.looking.is_none() => self.look().await?,
                change = changes.changed() => {
                    change.map_err(|_| SyncError::Closed)?;
                    self.needs_plan = true;
                    if self.refused_since.is_none() {
                        self.retry_refused().await?;
                    }
                }
                () = sleep_until(wake_at) => {
                    if self.retry_at.is_some_and(|at| at <= Instant::now()) {
                        self.retry_at = None;
                        self.retry_refused().await?;
                    }
                    if Instant::now() >= rescan_at {
                        rescan_at = Instant::now() + rescan;
                        self.places.add([String::new()]);
                    }
                }
            }
            self.swap().await?;
            self.remove_old().await?;
            self.plan().await?;
            self.complete().await?;
        }
    }

    /// When to go on without any news.
    fn wake_at(&self) -> Option<Instant> {
        let old = self.old.iter().map(|old| old.at);
        let blocked = self.blocked.iter();
        let blocked = blocked.filter(|(path, _)| !self.writing.contains_key(*path));
        let blocked = blocked.map(|(_, blocked)| blocked.until);
        let forks = self.forks.values().filter(|fork| !fork.is_over);
        let forks = forks.map(|fork| fork.until);
        let all = old.chain(blocked).chain(forks).chain(self.retry_at);
        all.min()
    }

    /// Sorts out the files that were about to swap names when the program ended.
    async fn recover(&mut self) -> Result<(), Stop> {
        let swaps = self.folder.view(|engine| engine.files().swaps.clone());
        for (temp, swap) in swaps.await? {
            let (dir, cut_off) = (self.dir.clone(), swap.clone());
            match spawn_blocking(move || dir.finish_exchange(&cut_off)).await? {
                Err(error) if !dir::is_absent(&error) => {
                    self.leave(&temp, error.into());
                    continue;
                }
                _ => {}
            }
            let file = match self.dir.stamp(&temp) {
                Ok(None) => None,
                Ok(Some(_)) => match read(&self.folder, &self.dir, &temp).await {
                    Seen::File(file) => Some(file),
                    Seen::Busy | Seen::Problem(_) => {
                        self.leave(&temp, Problem::LeftOver);
                        continue;
                    }
                },
                Err(error) => {
                    self.leave(&temp, error.into());
                    continue;
                }
            };
            let is_there = !matches!(self.dir.stamp(&swap.spelling), Ok(None));
            let name = temp.clone();
            let recover = move |engine: &mut Engine<_>, now: Now| {
                engine.recover(now.wall_ms, now.may_write, &name, file.as_ref(), is_there)
            };
            let is_kept = self.tell(recover).await?.is_empty();
            let swap = self.folder.view(move |engine| {
                let swap = engine.files().swaps.get(&temp);
                swap.cloned()
            });
            let swap = swap.await?;
            match swap {
                Some(swap) if !is_kept => self.old.push(Old::new(swap)),
                Some(swap) => self.forget(vec![swap]).await?,
                None => {}
            }
        }
        Ok(())
    }

    /// If there are files in the directory of a new device, they may be in the folder's history, and
    /// the folder's rules may keep some of them out. So it waits for the folder's ops: for as long
    /// as no other device is there, and then for up to [`JOIN_WAIT`].
    async fn wait_for_ops(&self) -> Result<(), Stop> {
        let dir = self.dir.clone();
        let is_empty = spawn_blocking(move || dir.is_empty()).await?;
        // If we cannot tell, there may be files.
        if is_empty.unwrap_or(false) {
            return Ok(());
        }
        let mut changes = self.folder.changes();
        let mut deadline = None;
        loop {
            changes.mark_unchanged();
            let state = |engine: &Engine<_>| {
                let is_new = engine.files().root.is_none();
                (!is_new || engine.is_caught_up(), !engine.ready().is_empty())
            };
            let (is_caught_up, has_others) = self.folder.view(state).await?;
            if has_others {
                deadline.get_or_insert(Instant::now() + JOIN_WAIT);
            }
            let is_over = deadline.is_some_and(|deadline| Instant::now() >= deadline);
            let is_waiting = !is_caught_up && !is_over;
            self.status
                .send_if_modified(|status| show(&mut status.is_waiting, is_waiting));
            if is_caught_up || is_over {
                return Ok(());
            }
            match deadline {
                Some(deadline) => drop(timeout_at(deadline, changes.changed()).await),
                None => changes.changed().await.map_err(|_| SyncError::Closed)?,
            }
        }
    }

    /// Starts to look at the places that may have changed.
    async fn look(&mut self) -> Result<(), Stop> {
        self.check_dir().await?;
        let mut places = self.places.take();
        if places.contains("") || places.contains(RULES) {
            let (rules, problem) = self.read_rules().await?;
            let Some(rules) = rules else {
                let problem = problem.into_iter().collect();
                self.status
                    .send_if_modified(|status| show(&mut status.bad_rules, problem));
                places.insert(RULES.to_owned());
                let retry = places.into_iter();
                retry.for_each(|place| self.places.add_later(place, FIRST_RETRY));
                return Ok(());
            };
            if rules != self.rules || !self.has_looked {
                self.ignore = Arc::new(Ignore::new(&rules));
                self.places.set_ignore(self.ignore.clone());
                self.rules = rules;
                self.needs_plan = true;
                places.insert(String::new());
            }
            let errors = problem.into_iter().chain(self.ignore.errors.clone());
            let errors = errors.collect();
            self.status
                .send_if_modified(|status| show(&mut status.bad_rules, errors));
        }
        if places.contains("") {
            places = [String::new()].into();
        }
        self.looking = Some(BTreeSet::new());
        let (folder, dir) = (self.folder.clone(), self.dir.clone());
        let (ignore, reading) = (self.ignore.clone(), self.reading.clone());
        self.jobs
            .spawn(async move { Done::Looked(look(folder, dir, ignore, reading, places).await) });
        Ok(())
    }

    async fn check_dir(&self) -> Result<(), Stop> {
        let dir = self.dir.clone();
        match spawn_blocking(move || dir.is_there()).await? {
            true => Ok(()),
            false => Err(Stop::Gone),
        }
    }

    /// Returns the rules, or `None` if they cannot be had now: to go on without them could make
    /// files public that someone wants to keep to themselves. And what is wrong with them.
    async fn read_rules(&self) -> Result<(Option<String>, Option<String>), Stop> {
        let dir = self.dir.clone();
        let read = move || {
            let mut rules = Vec::new();
            let (file, _) = dir.read(RULES)?;
            file.take(MAX_RULES).read_to_end(&mut rules)?;
            Ok::<_, io::Error>(rules)
        };
        let (rules, problem) = match spawn_blocking(read).await? {
            Ok(rules) => (Ok(rules), None),
            // The folder may have rules that are not on disk yet.
            Err(error) if dir::is_absent(&error) => (self.shared_rules(false).await?, None),
            // Something else has the name, such as a directory. The folder may still have rules.
            Err(error) if error.kind() == ErrorKind::InvalidInput => {
                let problem = format!("{RULES} is not a file");
                (self.shared_rules(false).await?, Some(problem))
            }
            // Then the folder's rules are the best that we have.
            Err(error) => {
                let problem = format!("cannot read {RULES}: {error}");
                (self.shared_rules(true).await?, Some(problem))
            }
        };
        Ok(match rules {
            Ok(rules) => (Some(String::from_utf8_lossy(&rules).into_owned()), problem),
            Err(error) => (None, Some(format!("cannot get {RULES}: {error}"))),
        })
    }

    /// The rules that the folder has. Unless `always`, there are none if this device has had the
    /// file: then someone has just removed it.
    async fn shared_rules(&self, always: bool) -> Result<Result<Vec<u8>, String>, Stop> {
        let find = move |engine: &Engine<_>| {
            let path = RelPath::parse(RULES).expect("it is a good name");
            let is_new = always || !engine.files().entries.contains_key(&path);
            let tree = is_new.then(|| engine.state().tree())?;
            engine.state().version(&tree.get(&path)?[0])?.content
        };
        let Some(content) = self.folder.view(find).await? else {
            return Ok(Ok(Vec::new()));
        };
        Ok(match self.folder.read_start(&content, MAX_RULES).await {
            Ok(rules) => Ok(rules.into()),
            Err(SyncError::Closed) => return Err(SyncError::Closed.into()),
            Err(error) => Err(error.to_string()),
        })
    }

    async fn done(&mut self, done: Done) -> Result<(), Stop> {
        match done {
            Done::Looked(looked) => self.looked(looked?).await,
            Done::Read(suspect, seen) => {
                self.large_reads -= 1;
                let mut is_stale = false;
                for path in suspect.gone.iter().chain([&suspect.path]) {
                    self.reading.remove(path);
                    is_stale |= self.stale.remove(path);
                }
                self.read_large();
                let mut found = BTreeMap::new();
                match seen {
                    _ if is_stale => {
                        let gone = suspect.gone.iter().map(|path| path.as_str().to_owned());
                        self.places.add(gone.chain([suspect.spelling]));
                    }
                    Seen::File(file) => {
                        let gone = suspect.gone.into_iter().map(|path| (path, None));
                        found.extend(gone);
                        found.insert(suspect.path, Some(file));
                    }
                    Seen::Busy => {
                        let gone = suspect.gone.iter().map(|path| path.as_str().to_owned());
                        for place in gone.chain([suspect.spelling]) {
                            self.places.add_later(place, LARGE_SETTLE);
                        }
                    }
                    Seen::Problem(problem) => {
                        self.skip(&suspect.spelling, problem);
                        let gone = suspect.gone.iter().map(|path| path.as_str().to_owned());
                        for place in gone.chain([suspect.spelling]) {
                            self.places.add_later(place, LAST_RETRY);
                        }
                    }
                }
                self.found(found).await
            }
            Done::Prepared(path, Ok(prepared)) => {
                debug_assert!(self.writing.contains_key(&path));
                self.prepared.push(prepared);
                Ok(())
            }
            Done::Prepared(path, Err(problem)) => {
                self.writing.remove(&path);
                self.block(path, problem);
                Ok(())
            }
        }
    }

    async fn looked(&mut self, looked: Looked) -> Result<(), Stop> {
        let Looked {
            places,
            mut found,
            mut large,
            again,
            temps,
            skipped,
        } = looked;
        let is_all = places.contains("");
        let changed = self.looking.take().unwrap_or_default();
        large.retain(|suspect| {
            let is_old = changed.contains(&suspect.path);
            if is_old || suspect.gone.iter().any(|path| changed.contains(path)) {
                let gone = suspect.gone.iter().map(|path| path.as_str().to_owned());
                self.places.add(gone.chain([suspect.spelling.clone()]));
                return false;
            }
            true
        });
        for path in changed {
            let Some(file) = found.remove(&path) else {
                continue;
            };
            let spelling = file.map(|file| file.spelling);
            let place = spelling.unwrap_or_else(|| path.as_str().to_owned());
            self.places.add([place]);
        }
        self.status.send_if_modified(|status| {
            let before = status.skipped.clone();
            let is_old = |name: &str| places.iter().any(|place| is_under(name, place));
            status.skipped.retain(|name, _| !is_old(name));
            status.skipped.extend(skipped);
            status.skipped != before
        });
        let is_first = is_all && !self.has_looked;
        if is_first {
            self.remove_leftovers(temps).await?;
        }
        for (place, wait) in again {
            self.places.add_later(place, wait);
        }
        for suspect in &large {
            let paths = suspect.gone.iter().chain([&suspect.path]).cloned();
            self.reading.extend(paths);
        }
        self.large.extend(large);
        self.read_large();
        self.found(found).await?;
        if is_all {
            self.has_looked = true;
            self.needs_plan = true;
        }
        if is_first {
            self.status.send_modify(|status| status.is_ready = true);
        }
        Ok(())
    }

    /// Remembers which directory it is once all files in it have been looked at. A file that changes
    /// all the time is looked at again and again, so it does not count.
    async fn complete(&mut self) -> Result<(), Stop> {
        let is_busy = self.looking.is_some() || !self.reading.is_empty();
        if self.is_complete || !self.has_looked || is_busy {
            return Ok(());
        }
        self.is_complete = true;
        let id = self.dir.id();
        let mark = move |engine: &mut Engine<_>, _| Ok((engine.looked_at_all(id)?, Vec::new()));
        Ok(self.folder.change(mark).await?)
    }

    fn read_large(&mut self) {
        while self.large_reads < LARGE_READERS
            && let Some(suspect) = self.large.pop_front()
        {
            self.large_reads += 1;
            let (folder, dir) = (self.folder.clone(), self.dir.clone());
            self.jobs.spawn(async move {
                let seen = read(&folder, &dir, &suspect.spelling).await;
                Done::Read(suspect, seen)
            });
        }
    }

    /// Removes the temporary files that a crash has left. One that has something in it that nobody
    /// else has must stay (decision D3).
    async fn remove_leftovers(&mut self, temps: Vec<String>) -> Result<(), Stop> {
        let swaps = self.folder.view(|engine| engine.files().swaps.clone());
        let swaps = swaps.await?;
        for temp in temps.into_iter().filter(|temp| !swaps.contains_key(temp)) {
            let is_known = is_unfinished(&temp)
                || match read(&self.folder, &self.dir, &temp).await {
                    Seen::File(file) => {
                        let knows = move |engine: &Engine<_>| engine.knows(&file.content);
                        self.folder.view(knows).await?
                    }
                    Seen::Busy | Seen::Problem(_) => false,
                };
            match is_known {
                true => self.remove(vec![temp]).await?,
                false => self.leave(&temp, Problem::LeftOver),
            }
        }
        Ok(())
    }

    /// Tells the engine what is in some files.
    async fn found(&mut self, found: BTreeMap<RelPath, Option<Found>>) -> Result<(), Stop> {
        if found.is_empty() {
            return Ok(());
        }
        let names = found.iter().map(|(path, file)| {
            let spelling = file.as_ref().map(|file| file.spelling.clone());
            let spelling = spelling.unwrap_or_else(|| path.as_str().to_owned());
            (path.clone(), spelling)
        });
        let mut names: BTreeMap<_, _> = names.collect();
        let tell =
            move |engine: &mut Engine<_>, now: Now| engine.found(now.wall_ms, now.may_write, found);
        let refused = self.tell(tell).await?;
        self.refused.retain(|path, _| !names.contains_key(path));
        names.retain(|path, _| refused.contains_key(path));
        self.refused.extend(names);
        Ok(())
    }

    /// Tells the engine about files, and returns those with changes that it did not take.
    async fn tell(
        &mut self,
        tell: impl FnOnce(&mut Engine<Index>, Now) -> Result<Outcome, IndexError> + Send + 'static,
    ) -> Result<BTreeMap<RelPath, DraftError>, Stop> {
        // By now, our ops would have come from whoever has them.
        let is_last_try = self
            .refused_since
            .is_some_and(|since| since.elapsed() >= CATCH_UP);
        let tell = self.folder.change(move |engine, now| {
            if is_last_try {
                engine.stop_waiting();
            }
            let outcome = tell(engine, now)?;
            Ok(((outcome.refused, engine.refused().clone()), outcome.effects))
        });
        let (refused, all) = tell.await?;
        let mut errors = refused.values().chain(all.values());
        match errors.any(|error| *error == DraftError::Behind) {
            true => {
                self.refused_since.get_or_insert_with(Instant::now);
                self.retry_at = Some(Instant::now() + REFUSED_RETRY);
            }
            false => (self.refused_since, self.retry_at) = (None, None),
        }
        self.status.send_if_modified(|status| {
            let has_changed = status.refused != all;
            status.refused = all;
            has_changed
        });
        Ok(refused)
    }

    /// Looks again at files that the engine did not take, if it may take them now.
    async fn retry_refused(&mut self) -> Result<(), Stop> {
        if self.refused.is_empty() {
            return Ok(());
        }
        let can_write = self.refused_since.is_some()
            || self
                .folder
                .view(|engine| engine.can_write().is_ok())
                .await?;
        if can_write {
            self.places.add(self.refused.values().cloned());
        }
        Ok(())
    }

    /// Starts to write the files that have to change.
    async fn plan(&mut self) -> Result<(), Stop> {
        let now = Instant::now();
        let is_due = |path: &RelPath, blocked: &Blocked| {
            blocked.until <= now && !self.writing.contains_key(path)
        };
        let has_waited = move |fork: &Merging| fork.until <= now;
        self.needs_plan |= self.blocked.iter().any(|(path, it)| is_due(path, it));
        let mut forks = self.forks.values();
        self.needs_plan |= forks.any(|fork| !fork.is_over && has_waited(fork));
        // It goes through the whole folder, so it has to be worth it. There will be news when these
        // are done.
        let small = self.writing.values().filter(|size| **size <= SMALL);
        let is_busy = small.count() > ROOM.small / 2;
        if !self.needs_plan || !self.has_looked || is_busy {
            return Ok(());
        }
        self.needs_plan = false;
        let mut room = ROOM;
        let mut later: BTreeSet<_> = self.reading.clone();
        for (path, size) in &self.writing {
            let room = match *size <= SMALL {
                true => &mut room.small,
                false => &mut room.large,
            };
            *room = room.saturating_sub(1);
            later.insert(path.clone());
        }
        let (due, blocked): (Vec<_>, Vec<_>) =
            self.blocked.iter().partition(|(path, it)| is_due(path, it));
        let due: Vec<_> = due.into_iter().map(|(path, _)| path.clone()).collect();
        later.extend(blocked.into_iter().map(|(path, _)| path.clone()));
        // On a Mac, the name on disk can have another form.
        let skipped = self.status.borrow().skipped.clone().into_keys();
        later.extend(skipped.filter_map(|name| RelPath::parse(&name).ok()));
        let ignore = self.ignore.clone();
        let mut forks = std::mem::take(&mut self.forks);
        let plan = self.folder.change(move |engine, _| {
            let merging = engine.merging();
            forks.retain(|path, _| merging.contains_key(path));
            for path in merging.into_keys() {
                let (until, is_over) = (now + MERGE_WAIT, false);
                forks.entry(path).or_insert(Merging { until, is_over });
            }
            let skip = |path: &RelPath| {
                let name = path.as_str();
                if ignore.is_ignored(name, false) {
                    Some(Skip::Ignored)
                } else if forks.get(path).is_some_and(|fork| !has_waited(fork)) {
                    Some(Skip::Merging)
                } else if later.contains(path) {
                    Some(Skip::Later)
                } else {
                    None
                }
            };
            let steps = engine.plan(skip, room)?;
            for fork in forks.values_mut() {
                fork.is_over = has_waited(fork);
            }
            Ok(((steps, forks), Vec::new()))
        });
        let (steps, forks) = plan.await?;
        self.forks = forks;
        for step in steps {
            let path = step.path.clone();
            let size = step.after.as_ref().map_or(0, |(_, content)| content.size);
            self.writing.insert(path.clone(), size);
            let (folder, dir) = (self.folder.clone(), self.dir.clone());
            self.jobs
                .spawn(async move { Done::Prepared(path, prepare(&folder, &dir, step).await) });
        }
        // Those that nothing has to be done for are not blocked any more.
        let writing = &self.writing;
        for path in due.iter().filter(|path| !writing.contains_key(*path)) {
            self.blocked.remove(path);
        }
        self.show_blocked();
        Ok(())
    }

    /// Lets the files that are ready take their places.
    async fn swap(&mut self) -> Result<(), Stop> {
        if self.prepared.is_empty() {
            return Ok(());
        }
        self.check_dir().await?;
        let prepared = std::mem::take(&mut self.prepared).into_iter();
        let mut prepared: BTreeMap<_, _> = prepared
            .map(|ready| (ready.swap.temp.clone(), ready))
            .collect();
        for ready in prepared.values() {
            self.writing.remove(&ready.swap.path);
        }
        self.needs_plan = true;
        let swaps: Vec<_> = prepared.values().map(|ready| ready.swap.clone()).collect();
        let accept = |engine: &mut Engine<_>, _| Ok((engine.will_swap(swaps)?, Vec::new()));
        let swaps = self.folder.change(accept).await?;
        let accepted: BTreeSet<_> = swaps.iter().map(|swap| swap.temp.clone()).collect();
        // What was looked at in the meantime may have to change in another way now.
        let outdated = prepared.keys().filter(|temp| !accepted.contains(*temp));
        self.remove(outdated.cloned().collect()).await?;

        let dir = self.dir.clone();
        let swap = move || {
            let results = swaps.into_iter().map(|swap| (dir.swap(&swap), swap));
            results.collect::<Vec<_>>()
        };
        let (mut done, mut failed) = (Vec::new(), Vec::new());
        for (result, swap) in spawn_blocking(swap).await? {
            let ready = prepared.remove(&swap.temp);
            let Err(error) = result else {
                self.blocked.remove(&swap.path);
                if self.reading.contains(&swap.path) {
                    self.stale.insert(swap.path.clone());
                }
                if let Some(changed) = &mut self.looking {
                    changed.insert(swap.path.clone());
                }
                if swap.spelling == RULES {
                    self.places.add([RULES.to_owned()]);
                }
                done.push((swap.temp.clone(), ready.and_then(|ready| ready.stamp)));
                if swap.before.is_some() {
                    self.old.push(Old::new(swap));
                }
                continue;
            };
            // Someone has changed or removed it just now, or has put something else there.
            let problem = match error.kind() {
                ErrorKind::AlreadyExists | ErrorKind::NotFound => Problem::InTheWay,
                _ => error.into(),
            };
            self.places.add([swap.spelling.clone()]);
            self.block(swap.path.clone(), problem);
            failed.push(swap.temp);
        }
        let temps = failed.clone();
        let note = move |engine: &mut Engine<_>, _| {
            engine.swapped(done)?;
            engine.removed(&temps)?;
            Ok(((), Vec::new()))
        };
        self.folder.change(note).await?;
        self.remove(failed).await?;
        self.show_blocked();
        Ok(())
    }

    /// Takes those that are no longer blocked out of the status.
    fn show_blocked(&self) {
        let blocked = &self.blocked;
        self.status.send_if_modified(|status| {
            let before = status.blocked.len();
            status.blocked.retain(|path, _| blocked.contains_key(path));
            status.blocked.len() != before
        });
    }

    /// Tries again later to write a file.
    fn block(&mut self, path: RelPath, problem: Problem) {
        let wait = self.blocked.get(&path).map(|blocked| blocked.wait * 2);
        let wait = wait.unwrap_or(FIRST_RETRY).min(LAST_RETRY);
        let until = Instant::now() + wait;
        self.blocked.insert(path.clone(), Blocked { until, wait });
        self.status.send_modify(|status| {
            status.blocked.insert(path, problem);
        });
    }

    fn skip(&self, name: &str, problem: Problem) {
        self.status.send_modify(|status| {
            status.skipped.insert(name.to_owned(), problem);
        });
    }

    /// Keeps a temporary file.
    fn leave(&self, temp: &str, problem: Problem) {
        self.status.send_if_modified(|status| {
            let before = status.left_over.insert(temp.to_owned(), problem.clone());
            before != Some(problem)
        });
    }

    /// Looks at the files that have been replaced, and removes them.
    async fn remove_old(&mut self) -> Result<(), Stop> {
        let now = Instant::now();
        let (due, later) = std::mem::take(&mut self.old)
            .into_iter()
            .partition::<Vec<_>, _>(|old| old.at <= now);
        self.old = later;
        let mut finished = Vec::new();
        for old in due {
            let (dir, temp) = (self.dir.clone(), old.swap.temp.clone());
            let stamp = spawn_blocking(move || dir.stamp(&temp)).await?;
            let is_done = match (stamp, &old.swap.before) {
                (Ok(None), _) => true,
                // Nobody has touched it since we read it or wrote it.
                (Ok(Some(stamp)), Some(before)) => before.is_current(stamp),
                _ => false,
            };
            if is_done {
                finished.push(old.swap);
            } else {
                // Someone saved it at the last moment (decision D3).
                let swap = self.keep(old.swap.clone()).await?;
                self.old.push(old.again(swap));
            }
        }
        if finished.is_empty() {
            return Ok(());
        }
        self.forget(finished).await
    }

    /// Makes a version of a file that was replaced, if it has to be one. Returns what we know of it
    /// now.
    async fn keep(&mut self, swap: Swap) -> Result<Swap, Stop> {
        let file = match read(&self.folder, &self.dir, &swap.temp).await {
            Seen::File(file) => file,
            Seen::Busy => return Ok(swap),
            Seen::Problem(problem) => {
                self.leave(&swap.temp, problem);
                return Ok(swap);
            }
        };
        let temp = swap.temp.clone();
        let keep = move |engine: &mut Engine<_>, now: Now| {
            engine.came_out(now.wall_ms, now.may_write, &temp, &file)
        };
        if let Some(error) = self.tell(keep).await?.into_values().next() {
            self.leave(&swap.temp, Problem::Refused(error));
        }
        let temp = swap.temp.clone();
        let find = move |engine: &Engine<_>| engine.files().swaps.get(&temp).cloned();
        Ok(self.folder.view(find).await?.unwrap_or(swap))
    }

    /// Removes files that have been replaced, and directories that are empty now.
    async fn forget(&mut self, swaps: Vec<Swap>) -> Result<(), Stop> {
        let temps: Vec<_> = swaps.iter().map(|swap| swap.temp.clone()).collect();
        self.remove(temps.clone()).await?;
        let dir = self.dir.clone();
        let remove = move || {
            let gone = swaps.iter().filter(|swap| swap.after.is_empty());
            gone.for_each(|swap| dir.remove_empty_dirs(&swap.spelling));
        };
        spawn_blocking(remove).await?;
        let note = move |engine: &mut Engine<_>, _| Ok((engine.removed(&temps)?, Vec::new()));
        self.folder.change(note).await?;
        // One of them may have been in the way.
        for blocked in self.blocked.values_mut() {
            blocked.until = blocked.until.min(Instant::now());
        }
        Ok(())
    }

    async fn remove(&self, temps: Vec<String>) -> Result<(), Stop> {
        let dir = self.dir.clone();
        let remove = move || {
            let results = temps.into_iter().map(|temp| (dir.remove(&temp), temp));
            results.collect::<Vec<_>>()
        };
        for (result, temp) in spawn_blocking(remove).await? {
            match result {
                Ok(()) => drop(
                    self.status
                        .send_if_modified(|status| status.left_over.remove(&temp).is_some()),
                ),
                Err(error) => self.leave(&temp, error.into()),
            }
        }
        Ok(())
    }
}

/// Replaces what is shown, and returns whether that has changed.
fn show<T: PartialEq>(shown: &mut T, now: T) -> bool {
    let has_changed = *shown != now;
    *shown = now;
    has_changed
}

fn is_under(name: &str, place: &str) -> bool {
    let rest = name.strip_prefix(place);
    rest.is_some_and(|rest| place.is_empty() || rest.is_empty() || rest.starts_with('/'))
}

/// Finds out what has changed at these places, and reads the small files among that.
async fn look(
    folder: Folder,
    dir: Arc<Dir>,
    ignore: Arc<Ignore>,
    reading: BTreeSet<RelPath>,
    places: BTreeSet<String>,
) -> Result<Looked, SyncError> {
    let (list_dir, list_ignore, list_places) = (dir.clone(), ignore.clone(), places.clone());
    let list = move || list_dir.list(list_places.iter().map(String::as_str), &list_ignore);
    let dir::Found {
        listing,
        temps,
        skipped,
    } = spawn_blocking(list).await.map_err(|_| SyncError::Closed)?;
    let sizes: BTreeMap<_, _> = listing
        .iter()
        .filter_map(|(name, stamp)| Some((name.clone(), (*stamp)?)))
        .collect();
    let compare_places = places.clone();
    let compare = move |engine: &Engine<_>| engine.compare(&compare_places, &listing);
    let mut suspects = folder.view(compare).await?;
    // What is ignored now stays as it is, also in the folder.
    suspects
        .gone
        .retain(|path| !ignore.is_ignored(path.as_str(), false) && !reading.contains(path));
    let mut looked = Looked {
        places,
        found: BTreeMap::new(),
        large: Vec::new(),
        again: Vec::new(),
        temps,
        skipped: skipped.into_iter().collect(),
    };
    let mut small = Vec::new();
    let mut large = BTreeMap::new();
    for (path, spelling) in suspects.read {
        let Some(stamp) = sizes.get(&spelling) else {
            continue;
        };
        if reading.contains(&path) {
            continue;
        }
        if stamp.size > MAX_FILE {
            looked.skipped.insert(spelling, Problem::TooLarge(MAX_FILE));
        } else if stamp.size <= SMALL {
            small.push((path, spelling));
        } else if now_ns().abs_diff(stamp.mtime_ns) < LARGE_SETTLE.as_nanos() as u64 {
            looked.again.push((spelling, LARGE_SETTLE));
        } else {
            let gone = Vec::new();
            let suspect = Suspect {
                path,
                spelling,
                gone,
            };
            large.insert(stamp.inode, suspect);
        }
    }
    // A large file that was moved has to come together with what it was before.
    let gone = suspects.gone;
    let entries = folder.view(move |engine| {
        let entry = |path: &RelPath| {
            let entry = engine.files().entries.get(path);
            entry.map(|entry| (entry.spelling.clone(), entry.stamp.inode))
        };
        let entries = gone.into_iter().map(|path| (entry(&path), path));
        entries.collect::<Vec<_>>()
    });
    let entries = entries.await?;
    let check_dir = dir.clone();
    let check = move || {
        let entries = entries.into_iter().map(|(entry, path)| {
            let name = entry.as_ref().map_or(path.as_str(), |(name, _)| name);
            (check_dir.is_gone(name), entry, path)
        });
        entries.collect::<Vec<_>>()
    };
    let entries = spawn_blocking(check).await.map_err(|_| SyncError::Closed)?;
    for (is_gone, entry, path) in entries {
        if !is_gone {
            let name = entry.map_or_else(|| path.as_str().to_owned(), |(name, _)| name);
            looked.again.push((name, BUSY));
            continue;
        }
        match entry.and_then(|(_, inode)| large.get_mut(&inode)) {
            Some(suspect) => suspect.gone.push(path),
            None => drop(looked.found.insert(path, None)),
        }
    }
    looked.large = large.into_values().collect();

    let mut small = small.into_iter();
    let mut readers = JoinSet::new();
    loop {
        while readers.len() < READERS
            && let Some((path, spelling)) = small.next()
        {
            let (folder, dir) = (folder.clone(), dir.clone());
            readers.spawn(async move {
                let seen = read(&folder, &dir, &spelling).await;
                (path, spelling, seen)
            });
        }
        let Some(read) = readers.join_next().await else {
            return Ok(looked);
        };
        let (path, spelling, seen) = read.map_err(|_| SyncError::Closed)?;
        match seen {
            Seen::File(file) => drop(looked.found.insert(path, Some(file))),
            Seen::Busy => looked.again.push((spelling, BUSY)),
            Seen::Problem(problem) => drop(looked.skipped.insert(spelling, problem)),
        }
    }
}

/// Reads a file into the content store.
async fn read(folder: &Folder, dir: &Arc<Dir>, name: &str) -> Seen {
    let open = {
        let (dir, name) = (dir.clone(), name.to_owned());
        move || dir.read(&name)
    };
    let read_ns = now_ns();
    let (file, stamp) = match spawn_blocking(open).await {
        Ok(Ok(file)) => file,
        Ok(Err(error)) if error.kind() == ErrorKind::NotFound => return Seen::Busy,
        Ok(Err(error)) => return Seen::Problem(error.into()),
        Err(_) => return Seen::Busy,
    };
    let imported = folder.store().import(Box::new(file), stamp.exec).await;
    let check = {
        let (dir, name) = (dir.clone(), name.to_owned());
        move || dir.stamp(&name)
    };
    let after = spawn_blocking(check).await;
    if !matches!(after, Ok(Ok(Some(after))) if after == stamp) {
        return Seen::Busy;
    }
    match imported {
        Ok(content) => Seen::File(Found {
            spelling: name.to_owned(),
            content,
            stamp,
            read_ns,
        }),
        Err(error) => Seen::Problem(Problem::Io(error.to_string())),
    }
}

/// Writes the new content of a file next to it.
async fn prepare(folder: &Folder, dir: &Arc<Dir>, step: Step) -> Result<Prepared, Problem> {
    let Some((_, content)) = step.after.clone() else {
        // The file that goes only gets the name of a temporary one.
        let temp = dir::temp_name(&step.spelling);
        return Ok(Prepared {
            swap: step.swap(temp),
            stamp: None,
        });
    };
    let (temp, stamp) = match export(folder, dir, &step.spelling, &content).await {
        Err(StoreError::Missing(_) | StoreError::Content(_)) => {
            // A chunk was damaged on disk. Maybe someone else has it.
            let repaired = folder.repair(&content).await;
            repaired.map_err(|error| Problem::Io(error.to_string()))?;
            export(folder, dir, &step.spelling, &content).await
        }
        result => result,
    }
    .map_err(|error| match error {
        // A file has the name of a directory that we need, or a link has.
        StoreError::Io(error) if dir::is_absent(&error) => Problem::InTheWay,
        StoreError::Io(error) => error.into(),
        error => Problem::Io(error.to_string()),
    })?;
    Ok(Prepared {
        swap: step.swap(temp),
        stamp: Some((stamp, now_ns())),
    })
}

async fn export(
    folder: &Folder,
    dir: &Arc<Dir>,
    name: &str,
    content: &Content,
) -> Result<(String, Stamp), StoreError> {
    let create = {
        let (dir, name, exec) = (dir.clone(), name.to_owned(), content.exec);
        move || dir.create(&name, exec)
    };
    let temp = spawn_blocking(create).await.map_err(io::Error::from)??;
    let mut file = File::from_std(temp.file.try_clone()?);
    folder.store().export(content, &mut file).await?;
    file.flush().await?;
    let finished = spawn_blocking(move || temp.finish()).await;
    Ok(finished.map_err(io::Error::from)??)
}

#[cfg(test)]
mod tests {
    use std::{fs, path::PathBuf};

    use mylla_core::{
        member::{Member, MemberSet, Role},
        op::{DeviceKey, Genesis},
    };
    use tokio::time::sleep;

    use super::*;
    use crate::{config::Config, store::MemStore, sync::Node};

    async fn folder(dir: &Path) -> (Node, Folder) {
        let key = DeviceKey::from_bytes(&[1; 32]);
        let genesis = Genesis {
            v: 1,
            owner: key.id(),
            name: "notes".into(),
            nonce: [0; 16],
        };
        let mut members = MemberSet::new(&genesis);
        let member = Member {
            role: Role::Writer,
            person: "alice".into(),
            agent: "alice-agent".into(),
        };
        members.bind(key.id(), member);
        let index = Index::create(&dir.join("index.db"), &genesis).unwrap();
        let node = Node::start(key, &Config::local()).await.unwrap();
        let folder = node.open_folder(index, Arc::new(MemStore::default()));
        let folder = folder.await.unwrap();
        folder.add_members(members).await.unwrap();
        (node, folder)
    }

    async fn until(what: &str, mut check: impl FnMut() -> bool) {
        let start = Instant::now();
        while !check() {
            assert!(start.elapsed() < Duration::from_secs(30), "never {what}");
            sleep(Duration::from_millis(5)).await;
        }
    }

    async fn ops(folder: &Folder) -> usize {
        folder
            .view(|engine| engine.state().op_count())
            .await
            .unwrap()
    }

    /// Swaps two files in one step.
    fn exchange(a: &Path, b: &Path) {
        let (cwd, flags) = (rustix::fs::CWD, rustix::fs::RenameFlags::EXCHANGE);
        rustix::fs::renameat_with(cwd, a, cwd, b, flags).unwrap();
    }

    /// Writes a new version of `a.md` and swaps it in by hand, as far as `will_swap` and the swap
    /// itself, and then the program ends. Returns the name of the temporary file.
    async fn crash_after_a_swap(
        folder: &Folder,
        root: &Path,
        text: &'static str,
        swap: impl FnOnce(&Path, &Path),
    ) -> String {
        let text = text.as_bytes();
        let content = folder.store().import(Box::new(text), false).await.unwrap();
        let path = RelPath::parse("a.md").unwrap();
        let base = folder.view({
            let path = path.clone();
            move |engine| engine.state().heads(&path).iter().map(|it| it.id).collect()
        });
        let write = mylla_core::state::LocalWrite {
            kind: mylla_core::op::OpKind::Put { path, content },
            base: base.await.unwrap(),
            author: Default::default(),
            precision: mylla_core::op::Precision::Exact,
            why: None,
            reference: None,
        };
        folder.write(write).await.unwrap();
        while !folder
            .view(move |engine| engine.has(&content))
            .await
            .unwrap()
        {
            sleep(Duration::from_millis(5)).await;
        }
        let temp = ".mylla~crash".to_owned();
        fs::write(root.join(&temp), text).unwrap();
        let will_swap = {
            let temp = temp.clone();
            folder.change(move |engine, _| {
                let room = Room { small: 1, large: 1 };
                let step = engine.plan(|_| None, room)?.pop().expect("a step");
                Ok((engine.will_swap(vec![step.swap(temp)])?, Vec::new()))
            })
        };
        assert_eq!(will_swap.await.unwrap().len(), 1);
        swap(&root.join("a.md"), &root.join(&temp));
        temp
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_swap_that_a_crash_cut_off_is_finished() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("files");
        fs::create_dir(&root).unwrap();
        let (node, folder) = folder(dir.path()).await;
        let mount = Mount::open(&folder, &root, Options::default())
            .await
            .unwrap();
        fs::write(root.join("a.md"), "one\n").unwrap();
        let mut status = mount.status();
        let ready = status.wait_for(|status| status.is_ready);
        ready.await.unwrap();
        while ops(&folder).await == 0 {
            sleep(Duration::from_millis(5)).await;
        }
        mount.close().await;

        let temp = crash_after_a_swap(&folder, &root, "two\n", exchange).await;
        assert_eq!(ops(&folder).await, 2);
        let mount = Mount::open(&folder, &root, Options::default())
            .await
            .unwrap();
        until("removed", || !root.join(&temp).exists()).await;
        assert_eq!(fs::read_to_string(root.join("a.md")).unwrap(), "two\n");
        let files = folder.view(|engine| engine.files().clone()).await.unwrap();
        assert!(files.swaps.is_empty());
        // Nothing was new.
        assert_eq!(ops(&folder).await, 2);

        // Someone saved the old file at the last moment.
        mount.close().await;
        let temp = crash_after_a_swap(&folder, &root, "one\ntwo\n", exchange).await;
        fs::write(root.join(&temp), "two\nthree\n").unwrap();
        let mount = Mount::open(&folder, &root, Options::default())
            .await
            .unwrap();
        until("removed", || !root.join(&temp).exists()).await;
        // Both changes are in it.
        until("kept", || {
            fs::read_to_string(root.join("a.md")).unwrap() == "one\ntwo\nthree\n"
        })
        .await;
        assert_eq!(ops(&folder).await, 5);

        // Where files cannot swap names in one step, it takes three. The first one or two were
        // taken.
        mount.close().await;
        let texts = ["three\n", "four\n"];
        for (steps, text) in [1, 2].into_iter().zip(texts) {
            let swap = |a: &Path, temp: &Path| {
                let out = PathBuf::from(format!("{}-out", temp.display()));
                fs::rename(a, &out).unwrap();
                if steps == 2 {
                    fs::rename(temp, a).unwrap();
                }
            };
            crash_after_a_swap(&folder, &root, text, swap).await;
            let mount = Mount::open(&folder, &root, Options::default())
                .await
                .unwrap();
            let read = || fs::read_to_string(root.join("a.md")).ok();
            until("written", || read().as_deref() == Some(text)).await;
            until("removed", || fs::read_dir(&root).unwrap().count() == 1).await;
            // Nobody has deleted the file, or written it again.
            assert_eq!(ops(&folder).await, 5 + steps);
            assert_eq!(read().as_deref(), Some(text));
            mount.close().await;
        }
        node.close().await;
    }
}
