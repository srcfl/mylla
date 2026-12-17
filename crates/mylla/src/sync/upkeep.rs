//! What a folder does with its store besides sync: it deletes what it no longer keeps, and it reads
//! what it keeps, slowly, to find damage before anyone needs it (spec §4.8).

use std::collections::HashSet;

use futures_util::FutureExt;
use mylla_core::{
    chunk::{Content, Part, Walk},
    engine::Engine,
    id::Hash,
};
use tokio::time::{Duration, sleep};

use super::{Folder, SyncError};
use crate::store::{Plan, Planner, StoreError};

/// A scrub sleeps whenever it has read this much, for as long as the rate says.
const SLEEP_AFTER: u64 = 256 * 1024;
/// It remembers this many blobs that it has read, so that a chunk that many versions of a file
/// share is read once. More would take more memory than the daemon has at rest (T7).
const MAX_SEEN: usize = 100_000;

/// How a look at all content that a device keeps went.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Scrubbed {
    /// Files whose blobs were all here and as they were stored.
    pub sound: usize,
    /// Blobs that were read, and their bytes.
    pub blobs: usize,
    pub bytes: u64,
    /// Files with a blob that was damaged or missing, which came again from a peer.
    pub repaired: usize,
    /// Files with a blob that was damaged or missing, which no connected device could send. They
    /// are tried again on the next scrub.
    pub damaged: Vec<Content>,
}

impl Folder {
    /// Keeps only the content that was replaced at `cutoff` or later, in milliseconds since 1970,
    /// and that of every head (see [`Engine::set_cutoff`]). Then deletes all else from the store.
    pub async fn collect(&self, cutoff: Option<i64>) -> Result<(), SyncError> {
        self.change(move |engine, _| Ok(((), engine.set_cutoff(cutoff))))
            .await?;
        let folder = self.clone();
        let planner: Planner = Box::new(move || {
            async move {
                let plan = folder.view(|engine| Plan {
                    keep: engine.kept(),
                    purged: engine.state().purged().keys().copied().collect(),
                });
                plan.await
                    .map_err(|_| StoreError::Collect("the folder is closed"))
            }
            .boxed()
        });
        Ok(self.store().retain(planner).await?)
    }

    /// Reads each blob that this device keeps and has, at most `rate` bytes a second, and checks
    /// it against its id. A file with a blob that is damaged or missing is fetched again from the
    /// connected devices. Each blob is read once, also if many files have it, unless one file's tree
    /// names it as a chunk and another's as a node.
    ///
    /// iroh-blobs notices a blob that a power cut damaged only if the cut came while the store was
    /// open. This finds the others, and those that a disk damaged on its own.
    pub async fn scrub(&self, rate: u64) -> Result<Scrubbed, SyncError> {
        let contents = self.view(Engine::kept_here).await?;
        // Blobs that were read and found sound: chunks, and nodes with all that is below them. A
        // tree can name a node as a chunk, so which of the two is part of it.
        let (mut scrubbed, mut seen, mut owed) = (Scrubbed::default(), HashSet::new(), 0);
        let remember = |seen: &mut HashSet<(Hash, bool)>, part| {
            if seen.len() >= MAX_SEEN {
                seen.clear();
            }
            seen.insert(part);
        };
        for content in contents {
            let Ok(mut walk) = Walk::new(&content) else {
                continue;
            };
            // The nodes that this walk went into. Each stands for all below it once the walk has
            // gone through all of that, and found it sound.
            let (mut is_sound, mut fits, mut entered) = (true, true, HashSet::new());
            while let Some(part) = walk.next_part() {
                if self.is_closed() {
                    return Err(SyncError::Closed);
                }
                let (id, is_node) = (part.id(), matches!(part, Part::Node(_)));
                if seen.contains(&(id, is_node)) || is_node && entered.contains(&id) {
                    if is_node {
                        walk.leave();
                    }
                    continue;
                }
                let blob = match self.store().get(id, part.max_len()).await {
                    Ok(Some(blob)) if Hash::of(&blob) == id => blob,
                    Ok(_) | Err(StoreError::Content(_) | StoreError::TooLarge(_)) => {
                        // Longer than the tree allows is the record's fault, which no copy mends.
                        // That costs a fetch that finds as much.
                        is_sound = false;
                        if is_node {
                            walk.leave();
                        }
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
                scrubbed.blobs += 1;
                scrubbed.bytes += blob.len() as u64;
                owed += blob.len() as u64;
                if !is_node {
                    remember(&mut seen, (id, false));
                } else if walk.enter(blob).is_err() {
                    // The record's fault, which no copy mends. What is below is not looked at.
                    fits = false;
                    walk.leave();
                } else if entered.len() < MAX_SEEN {
                    entered.insert(id);
                }
                if owed >= SLEEP_AFTER {
                    sleep(Duration::from_secs_f64(owed as f64 / rate.max(1) as f64)).await;
                    owed = 0;
                }
            }
            if is_sound && fits {
                for id in entered {
                    remember(&mut seen, (id, true));
                }
            }
            // A collection meanwhile may have taken what is no longer kept.
            let is_kept = || self.view(move |engine| engine.has(&content));
            match is_sound {
                true => scrubbed.sound += 1,
                false if !is_kept().await? => {}
                false => match self.repair_in_background(&content).await {
                    Ok(()) => scrubbed.repaired += 1,
                    Err(SyncError::Closed) => return Err(SyncError::Closed),
                    Err(_) => scrubbed.damaged.push(content),
                },
            }
        }
        Ok(scrubbed)
    }
}
