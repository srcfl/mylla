//! What each open folder does with its store besides sync: collections and scrubs (spec §4.8).

use std::{sync::Arc, time::Duration};

use tokio::{
    select,
    sync::Mutex,
    time::{Instant, sleep, sleep_until},
};
use tracing::{debug, info, warn};

use super::{Daemon, Open, keys::now_ms};
use crate::sync::SyncError;

const DAY: Duration = Duration::from_secs(24 * 3600);
/// The first collection comes a while after a folder opens, so that a start is quick, then one
/// every few hours, and one at once when the owner purges content. One for a failed import, or for
/// a blob that the store refuses and that came again, waits for a while after the last: each reads
/// the tree of every file that the folder keeps.
const FIRST_COLLECTION: Duration = Duration::from_secs(60);
const COLLECTION_EVERY: Duration = Duration::from_secs(6 * 3600);
const AFTER_WASTE: Duration = Duration::from_secs(60);
/// A scrub reads all content once a day, at most this many bytes a second in the whole daemon, one
/// folder at a time: a laptop on battery should not notice it (T7). It starts a while after the
/// folder opens.
const SCRUB_RATE: u64 = 2 << 20;
const FIRST_SCRUB: Duration = Duration::from_secs(600);

impl Daemon {
    /// How many days the content of a replaced version is kept in this folder. 0 is for ever.
    pub(super) fn retention_days(&self, open: &Open) -> u64 {
        open.meta()
            .retention_days
            .unwrap_or_else(|| self.0.settings.retention_days())
    }

    /// Content that was replaced before this, in milliseconds since 1970, is not kept.
    pub(super) fn cutoff(&self, retention_days: u64) -> Option<i64> {
        let days = i64::try_from(retention_days)
            .ok()
            .filter(|days| *days > 0)?;
        let now = now_ms().saturating_add(self.0.ahead.as_millis() as i64);
        Some(now.saturating_sub(days.saturating_mul(DAY.as_millis() as i64)))
    }
}

/// Deletes what the folder no longer keeps, until it closes.
pub(super) async fn collect(daemon: Daemon, open: Arc<Open>) {
    let (folder, store) = (&open.folder, open.folder.store().clone());
    let Some(gc) = store.gc() else {
        return;
    };
    let mut purges = folder.purges();
    let (mut next, mut last) = (Instant::now() + FIRST_COLLECTION, Instant::now());
    loop {
        select! {
            () = folder.closed() => return,
            () = sleep_until(next) => {}
            changed = purges.changed() => if changed.is_err() {
                return;
            },
            () = gc.wasted() => select! {
                () = folder.closed() => return,
                () = sleep_until(last + AFTER_WASTE) => {}
            },
        }
        let cutoff = daemon.cutoff(daemon.retention_days(&open));
        // A collection can stop at any point. It waits for an export, which reads content that it
        // saw here before a purge, say, and writes its commits again without it (export.rs).
        let collect = in_turn(&daemon.0.exporting, folder.collect(cutoff));
        let collected = select! {
            () = folder.closed() => return,
            collected = collect => collected,
        };
        match collected {
            Ok(()) => debug!(folder = %open.id(), "old content is deleted"),
            Err(SyncError::Closed) => return,
            Err(error) => warn!(folder = %open.id(), %error, "cannot delete old content"),
        }
        last = Instant::now();
        next = last + COLLECTION_EVERY;
    }
}

/// Reads all content that the folder keeps once a day, and fetches again what is damaged, until
/// the folder closes. When the last scrub ended is in `folder.toml`, so that a restart does not
/// start one before it is due.
pub(super) async fn scrub(daemon: Daemon, open: Arc<Open>) {
    let folder = &open.folder;
    loop {
        select! {
            () = folder.closed() => return,
            () = sleep(until_scrub(open.meta().scrubbed, now_ms())) => {}
        }
        let scrub = in_turn(&daemon.0.scrubbing, folder.scrub(SCRUB_RATE));
        let scrubbed = select! {
            () = folder.closed() => return,
            scrubbed = scrub => scrubbed,
        };
        let scrubbed = match scrubbed {
            Ok(scrubbed) => scrubbed,
            Err(SyncError::Closed) => return,
            Err(error) => {
                warn!(folder = %open.id(), %error, "cannot check the stored content");
                continue;
            }
        };
        if scrubbed.repaired > 0 {
            info!(
                folder = %open.id(),
                files = scrubbed.repaired,
                "damaged content came again from other devices"
            );
        }
        if !scrubbed.damaged.is_empty() {
            warn!(
                folder = %open.id(),
                files = scrubbed.damaged.len(),
                "content is damaged, and no connected device has it"
            );
        }
        if let Err(error) = open.save_meta(|meta| meta.scrubbed = Some(now_ms())) {
            warn!(folder = %open.id(), %error, "cannot note the scrub");
        }
    }
}

/// How long until the next scrub of a folder, if the last ended at `scrubbed`: a day after it, and
/// not before [`FIRST_SCRUB`] from now. A clock that went back waits a day.
fn until_scrub(scrubbed: Option<i64>, now_ms: i64) -> Duration {
    let since = scrubbed.map(|at| Duration::from_millis(now_ms.saturating_sub(at).max(0) as u64));
    DAY.saturating_sub(since.unwrap_or(DAY)).max(FIRST_SCRUB)
}

/// Runs a scrub once no other folder's scrub runs, or a collection once no export runs.
async fn in_turn<T>(turn: &Mutex<()>, work: impl Future<Output = T>) -> T {
    let _turn = turn.lock().await;
    work.await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scrub_comes_a_day_after_the_last() {
        let hour = 3_600_000;
        assert_eq!(until_scrub(None, 0), FIRST_SCRUB);
        assert_eq!(until_scrub(Some(0), hour), DAY - Duration::from_secs(3600));
        assert_eq!(until_scrub(Some(0), 30 * hour), FIRST_SCRUB);
        assert_eq!(until_scrub(Some(0), 24 * hour - 1000), FIRST_SCRUB);
        assert_eq!(until_scrub(Some(hour), 0), DAY);
    }

    /// Folders take turns, so that the daemon reads no faster than one scrub does.
    #[tokio::test(start_paused = true)]
    async fn one_scrub_runs_at_a_time() {
        let turn = Mutex::new(());
        let scrub = |secs| in_turn(&turn, async move { sleep(Duration::from_secs(secs)).await });
        let start = Instant::now();
        futures_util::future::join_all([scrub(10), scrub(10), scrub(10)]).await;
        assert_eq!(start.elapsed(), Duration::from_secs(30));
    }
}
