//! What each open folder does with its store besides sync: collections and scrubs (spec §4.8).

use std::{sync::Arc, time::Duration};

use tokio::{
    select,
    time::{Instant, sleep, sleep_until},
};
use tracing::{debug, info, warn};

use super::{Daemon, Open, keys::now_ms};
use crate::sync::SyncError;

const DAY: Duration = Duration::from_secs(24 * 3600);
/// The first collection comes a while after a folder opens, so that a start is quick, then one
/// every few hours, and one at once when the owner purges content. One for a failed import waits
/// for a while after the last: each reads the tree of every file that the folder keeps.
const FIRST_COLLECTION: Duration = Duration::from_secs(60);
const COLLECTION_EVERY: Duration = Duration::from_secs(6 * 3600);
const AFTER_WASTE: Duration = Duration::from_secs(60);
/// A scrub reads all content once a day, at most this many bytes a second: a laptop on battery
/// should not notice it (T7). It starts a while after the folder opens.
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
        Some(now_ms().saturating_sub(days.saturating_mul(DAY.as_millis() as i64)))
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
        // A collection can stop at any point.
        let collected = select! {
            () = folder.closed() => return,
            collected = folder.collect(cutoff) => collected,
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
pub(super) async fn scrub(open: Arc<Open>) {
    let folder = &open.folder;
    loop {
        let since = open.meta().scrubbed.map(|at| now_ms().saturating_sub(at));
        let since = since.map(|ms| Duration::from_millis(ms.max(0) as u64));
        let wait = DAY.saturating_sub(since.unwrap_or(DAY)).max(FIRST_SCRUB);
        select! {
            () = folder.closed() => return,
            () = sleep(wait) => {}
        }
        let scrubbed = select! {
            () = folder.closed() => return,
            scrubbed = folder.scrub(SCRUB_RATE) => scrubbed,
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
