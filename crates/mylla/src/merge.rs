//! Puts versions together that were made at the same time, if their changes do not touch the same
//! lines.

use std::{convert::Infallible, io::Cursor, time::Duration};

use bytes::Bytes;
use mylla_core::{
    chunk::Content,
    engine::{Engine, WriteError},
    fork::{Fork, How},
    merge::{MAX_TEXT, MergeOutcome, merge3},
};
use rand::random_range;
use tokio::{
    select,
    task::spawn_blocking,
    time::{sleep, timeout},
};
use tracing::warn;

use crate::sync::{Folder, SyncError};

/// All devices would merge the same two versions. Each waits for a random time up to this, and then
/// most find that it is done.
const MAX_WAIT: u64 = 500;
/// The wait before we look again if we could not write.
const RETRY: Duration = Duration::from_millis(500);

/// The wait after the content store has failed, as when the disk is full.
const RETRY_STORE: Duration = Duration::from_secs(30);

/// Goes on until the folder is closed. Every open folder has one.
pub(crate) async fn run(folder: Folder) {
    let merge = async {
        loop {
            let Err(error) = merge_all(&folder).await;
            if !matches!(error, SyncError::Closed) {
                warn!(folder = %folder.id(), %error, "cannot merge");
            }
            sleep(RETRY_STORE).await;
        }
    };
    select! {
        () = merge => {}
        () = folder.closed() => {}
    }
}

async fn merge_all(folder: &Folder) -> Result<Infallible, SyncError> {
    let mut changes = folder.changes();
    loop {
        changes.mark_unchanged();
        if folder.view(Engine::next_merge).await?.is_none() {
            changes.changed().await.map_err(|_| SyncError::Closed)?;
            continue;
        }
        sleep(Duration::from_millis(random_range(0..=MAX_WAIT))).await;
        while let Some(fork) = folder.view(Engine::next_merge).await? {
            let result = merge(folder, &fork).await?;
            let is_conflict = result.is_none();
            if !write(folder, fork, result).await? {
                // Maybe our own later ops are still on their way to us.
                let _ = timeout(RETRY, changes.changed()).await;
            } else if is_conflict {
                // Both files can be shown now.
                folder.touch();
            }
        }
    }
}

/// Returns `None` if it cannot be done. Then both files are shown.
async fn merge(folder: &Folder, fork: &Fork) -> Result<Option<Content>, SyncError> {
    let (base, ours, theirs) = match &fork.how {
        How::Known(content) => return Ok(Some(*content)),
        How::Texts { base, ours, theirs } => (base, ours, theirs),
    };
    let mut texts = Vec::new();
    for content in [base, ours, theirs] {
        match folder.read(content, MAX_TEXT).await {
            Ok(text) => texts.push(text),
            Err(SyncError::Closed) => return Err(SyncError::Closed),
            Err(error) => {
                warn!(path = fork.path.as_str(), %error, "cannot read what to merge");
                return Ok(None);
            }
        }
    }
    let path = fork.path.clone();
    let texts: [Bytes; 3] = texts.try_into().expect("there are three");
    let merged = spawn_blocking(move || {
        let [base, ours, theirs] = &texts;
        merge3(&path, base, ours, theirs)
    });
    let text = select! {
        merged = merged => match merged.map_err(|_| SyncError::Closed)? {
            MergeOutcome::Clean(text) => text,
            MergeOutcome::Conflict => return Ok(None),
        },
        () = folder.closed() => return Err(SyncError::Closed),
    };
    let content = folder.store().import(Box::new(Cursor::new(text)), false);
    Ok(Some(content.await?))
}

/// Returns whether that is settled now.
async fn write(folder: &Folder, fork: Fork, result: Option<Content>) -> Result<bool, SyncError> {
    folder
        .change(move |engine, now| {
            if !now.may_write {
                return Ok((false, Vec::new()));
            }
            match engine.merged(now.wall_ms, fork, result) {
                Ok(effects) => Ok((true, effects)),
                Err(WriteError::Draft(_)) => Ok((false, Vec::new())),
                Err(WriteError::Store(error)) => Err(error),
            }
        })
        .await
}
