//! Where files may have changed.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use super::ignore::Ignore;
use mylla_core::path::RelPath;
use notify::{Config, Event, EventKindMask, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::{
    sync::Notify,
    time::{Instant, sleep_until},
};

/// When nothing has changed for this long, a program is done with what it was writing.
const SETTLE: Duration = Duration::from_millis(100);
/// But if it never stops, we look anyway.
const MAX_SETTLE: Duration = Duration::from_millis(400);
/// With more places than this, it is faster to look everywhere.
const MAX_PLACES: usize = 4096;

/// Places to look at. An empty one is the whole folder.
#[derive(Default)]
pub struct Places {
    ignore: Mutex<Arc<Ignore>>,
    inner: Mutex<Inner>,
    wake: Notify,
}

#[derive(Default)]
struct Inner {
    now: BTreeSet<String>,
    /// When the first and the last of them were added.
    since: Option<(Instant, Instant)>,
    /// Whether something told of a change in `now`, not only a routine look.
    is_change: bool,
    later: BTreeMap<String, Instant>,
    /// Those in `later` that only try again what could not be read: no change that waits.
    retries: BTreeSet<String>,
}

impl Places {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        // Nothing in here can be left half done.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Changes of files that are ignored now are no longer told. A build can make thousands.
    pub fn set_ignore(&self, ignore: Arc<Ignore>) {
        *self.ignore.lock().unwrap_or_else(PoisonError::into_inner) = ignore;
    }

    fn is_ignored(&self, place: &str) -> bool {
        let ignore = self.ignore.lock().unwrap_or_else(PoisonError::into_inner);
        ignore.is_ignored(place, false)
    }

    /// Places where something may have changed.
    pub fn add(&self, places: impl IntoIterator<Item = String>) {
        self.add_now(places, true);
    }

    /// The whole folder, as a routine look: nothing is known to have changed.
    pub fn rescan(&self) {
        self.add_now([String::new()], false);
    }

    fn add_now(&self, places: impl IntoIterator<Item = String>, is_change: bool) {
        let mut inner = self.lock();
        let before = inner.now.len();
        let mut is_empty = true;
        for place in places {
            is_empty = false;
            inner.now.insert(place);
        }
        if is_empty {
            return;
        }
        inner.is_change |= is_change;
        if inner.now.contains("") || inner.now.len() > MAX_PLACES {
            inner.now = [String::new()].into();
        }
        let now = Instant::now();
        let first = inner.since.map_or(now, |(first, _)| first);
        inner.since = Some((first, now));
        drop(inner);
        if before == 0 {
            self.wake.notify_one();
        }
    }

    /// Adds a place after a while, where a change waits until it can be read. One that comes
    /// earlier replaces it.
    pub fn add_later(&self, place: String, wait: Duration) {
        self.lock().retries.remove(&place);
        self.later(place, wait, false);
    }

    /// Adds a place after a while, to try again what could not be read. Nothing waits for it.
    pub fn retry_later(&self, place: String, wait: Duration) {
        self.later(place, wait, true);
    }

    fn later(&self, place: String, wait: Duration, is_retry: bool) {
        let at = Instant::now() + wait;
        let mut inner = self.lock();
        if is_retry && !inner.later.contains_key(&place) {
            inner.retries.insert(place.clone());
        }
        let before = inner.later.entry(place).or_insert(at);
        *before = at.min(*before);
        drop(inner);
        self.wake.notify_one();
    }

    /// Whether a change was told of that nobody has looked at yet, or one waits to be read.
    pub fn has_changes(&self) -> bool {
        let inner = self.lock();
        let waits = inner
            .later
            .keys()
            .any(|place| !inner.retries.contains(place));
        (inner.is_change && !inner.now.is_empty()) || waits
    }

    /// Returns when there are places where nothing has changed for a moment.
    pub async fn settled(&self) {
        loop {
            let at = {
                let inner = self.lock();
                let since = inner.since;
                let now = since.map(|(first, last)| (last + SETTLE).min(first + MAX_SETTLE));
                inner.later.values().copied().chain(now).min()
            };
            match at {
                Some(at) if at <= Instant::now() => return,
                Some(at) => tokio::select! {
                    () = sleep_until(at) => {}
                    () = self.wake.notified() => {}
                },
                None => self.wake.notified().await,
            }
        }
    }

    /// The places to look at now, and whether something told of a change in them.
    pub fn take(&self) -> (BTreeSet<String>, bool) {
        let mut inner = self.lock();
        let now = Instant::now();
        inner.since = None;
        let mut is_change = std::mem::take(&mut inner.is_change);
        let mut places = std::mem::take(&mut inner.now);
        let Inner { later, retries, .. } = &mut *inner;
        later.retain(|place, at| {
            let is_due = *at <= now;
            if is_due {
                is_change |= !retries.remove(place);
                places.insert(place.clone());
            }
            !is_due
        });
        (places, is_change)
    }
}

/// Adds all that changes in a directory, for as long as the watcher lives.
pub fn watch(root: &Path, places: Arc<Places>) -> notify::Result<RecommendedWatcher> {
    let config = Config::default()
        .with_follow_symlinks(false)
        .with_event_kinds(EventKindMask::CORE);
    let prefix = root.to_owned();
    let on_event = move |event: notify::Result<Event>| {
        let Ok(event) = event else {
            return places.add([String::new()]);
        };
        // Some were lost.
        if event.need_rescan() {
            return places.add([String::new()]);
        }
        let changed = event.paths.iter().filter_map(|path| place(&prefix, path));
        places.add(changed.filter(|place| !places.is_ignored(place)));
    };
    let mut watcher = RecommendedWatcher::new(on_event, config)?;
    watcher.watch(root, RecursiveMode::Recursive)?;
    Ok(watcher)
}

/// The place that an event is about. `None` if we made it ourselves.
fn place(root: &Path, path: &Path) -> Option<String> {
    let Ok(path) = path.strip_prefix(root) else {
        return Some(String::new());
    };
    // A name that is no text cannot be in a folder. But the directory can have been moved.
    let path = path.to_str()?;
    let name = path.rsplit_once('/').map_or(path, |(_, name)| name);
    (!name.starts_with(RelPath::TEMP_PREFIX)).then(|| path.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(places: &Places) -> Vec<String> {
        places.take().0.into_iter().collect()
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_settles() {
        let places = Places::default();
        let start = Instant::now();
        for name in ["a", "b", "a"] {
            places.add([name.to_owned()]);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        places.settled().await;
        assert_eq!(start.elapsed().as_millis(), 200);
        assert_eq!(names(&places), ["a", "b"]);
        assert!(places.take().0.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn one_that_never_stops_does_not_wait_forever() {
        let places = Arc::new(Places::default());
        let start = Instant::now();
        let writer = tokio::spawn({
            let places = places.clone();
            async move {
                loop {
                    places.add(["log".to_owned()]);
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
            }
        });
        tokio::task::yield_now().await;
        places.settled().await;
        assert_eq!(start.elapsed(), MAX_SETTLE);
        writer.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn later() {
        let places = Places::default();
        places.add_later("a".into(), Duration::from_secs(5));
        places.add_later("a".into(), Duration::from_secs(9));
        places.add_later("b".into(), Duration::from_secs(7));
        let start = Instant::now();
        places.settled().await;
        assert_eq!(start.elapsed().as_secs(), 5);
        assert_eq!(names(&places), ["a"]);
        places.settled().await;
        assert_eq!(names(&places), ["b"]);
    }

    /// A routine look and a file that could not be read are no change that waits.
    #[tokio::test(start_paused = true)]
    async fn changes_that_wait() {
        let places = Places::default();
        assert!(!places.has_changes());
        places.rescan();
        assert!(!places.has_changes());
        assert_eq!(places.take(), ([String::new()].into(), false));
        places.retry_later("bad".into(), Duration::from_secs(60));
        assert!(!places.has_changes());
        places.add_later("large".into(), Duration::from_secs(1));
        assert!(places.has_changes());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(places.take(), (["large".to_owned()].into(), true));
        assert!(!places.has_changes());
        places.add(["a".to_owned()]);
        assert!(places.has_changes());
        assert!(places.take().1);
        // A retry that turns out to be a change waits after all.
        places.add_later("bad".into(), Duration::from_secs(1));
        assert!(places.has_changes());
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(places.take(), (["bad".to_owned()].into(), true));
    }

    #[tokio::test]
    async fn too_many_are_the_whole_folder() {
        let places = Places::default();
        places.add((0..=MAX_PLACES).map(|n| n.to_string()));
        assert_eq!(names(&places), [""]);
    }

    #[test]
    fn places_of_events() {
        let root = Path::new("/srv/notes");
        let place = |path: &str| place(root, Path::new(path));
        assert_eq!(place("/srv/notes/b/c.md").as_deref(), Some("b/c.md"));
        assert_eq!(place("/srv/notes").as_deref(), Some(""));
        assert_eq!(place("/srv").as_deref(), Some(""));
        assert_eq!(place("/srv/notes/b/.mylla~12"), None);
    }
}
