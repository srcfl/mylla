//! `mylla git export`, as the daemon does it: the folder's ops and rules, laid out by `git.rs`.

use std::{collections::BTreeSet, path::Path};

use mylla_core::{
    id::OpId,
    op::{Op, OpKind},
    path::RelPath,
    state::FolderState,
};

use super::{Daemon, ops::ApiError, resolved};
use crate::{
    api::types::{GitExportReply, GitExportRequest},
    fs::Rules,
    git::{self, Change, ExportError, Git},
    text::shown,
    time,
};

/// How many times an export runs at most, if purges keep coming while it runs.
const AGAIN: usize = 3;

impl From<ExportError> for ApiError {
    fn from(error: ExportError) -> Self {
        match error {
            ExportError::Refused(_) | ExportError::Io(_) => Self::invalid(error.to_string()),
            ExportError::NoGit(_) => Self::new("unavailable", error.to_string()),
            ExportError::Git { .. } | ExportError::Store(_) => Self::internal(error),
        }
    }
}

impl Daemon {
    pub async fn git_export(&self, request: GitExportRequest) -> Result<GitExportReply, ApiError> {
        let open = self.folder_named(request.folder)?;
        let repo = resolved(Path::new(&request.repo))?;
        self.check_place(&repo)?;
        let since_ms = match request.since.as_deref() {
            Some(since) => Some(time::parse(since).ok_or_else(|| {
                ApiError::invalid(format!(
                    "{} is not a time; give one as 2026-12-01 or 2026-12-01T09:30:00Z",
                    shown(since)
                ))
            })?),
            None => None,
        };
        let batch_ms = match request.batch.as_deref() {
            Some(batch) => {
                let window = time::parse_duration(batch).filter(|window| !window.is_zero());
                let window = window.ok_or_else(|| {
                    ApiError::invalid(format!(
                        "{} is not a window of time; give one as 30s, 5m, 1h or 1d",
                        shown(batch)
                    ))
                })?;
                Some(i64::try_from(window.as_millis()).unwrap_or(i64::MAX))
            }
            None => None,
        };
        let branch = match request.branch {
            Some(branch) => branch,
            None => git::branch_for(&open.genesis.name),
        };
        if !git::is_branch_name(&branch).await? {
            return Err(ApiError::invalid(format!(
                "Git takes no branch named {}",
                shown(&branch)
            )));
        }

        // One at a time, so that two do not write the same branch.
        let _one = self.0.exporting.lock().await;
        let git = Git::open(&repo, &branch).await?;
        let rules = Rules::of(&open.folder).await?;
        let folder = git::Folder {
            id: open.id(),
            name: &open.genesis.name,
            rules: rules.key(),
        };
        let options = git::Options { since_ms, batch_ms };
        let store = open.folder.store().as_ref();
        let mut tries = 0;
        let exported = loop {
            // Only what needs the engine is done there: it waits meanwhile.
            let view = open.folder.view(|engine| {
                let state = engine.state();
                (in_order(state), purged(state))
            });
            let (ops, before) = view.await?;
            let changes = changes(ops, &rules);
            let exported = git::export(&git, &branch, &folder, &changes, &options, store).await?;
            // A purge that came while the export read content may have come too late for it: then
            // once more, which writes the commits again without it.
            let now = open.folder.view(|engine| purged(engine.state()));
            tries += 1;
            if now.await? == before || tries == AGAIN {
                break exported;
            }
        };
        Ok(GitExportReply {
            repo: repo.display().to_string(),
            branch,
            head: exported.head,
            commits: exported.commits,
            written: exported.written,
            replaced: exported.replaced,
            missing: exported.missing,
            pruned: exported.pruned,
            kept: exported.kept,
        })
    }
}

/// An op that counts, as `in_order` gives it.
struct Counted {
    id: OpId,
    op: Op,
    /// Whether the owner purged the content that it wrote.
    purged: bool,
    /// Whether its device was bound to the agent and person that it names.
    verified: bool,
}

/// The ops that count, in order.
fn in_order(state: &FolderState) -> Vec<Counted> {
    let entries = state.in_order().into_iter().filter(|entry| entry.counts);
    let ops = entries.map(|entry| Counted {
        id: entry.id,
        op: entry.op.clone(),
        purged: is_purged(state, entry.op),
        verified: entry.verified,
    });
    ops.collect()
}

fn is_purged(state: &FolderState, op: &Op) -> bool {
    op.kind
        .content()
        .is_some_and(|content| state.is_purged(content))
}

/// The ops whose content the owner purged.
fn purged(state: &FolderState) -> BTreeSet<OpId> {
    let entries = state.in_order().into_iter();
    let purged = entries.filter(|entry| is_purged(state, entry.op));
    purged.map(|entry| entry.id).collect()
}

/// The ops without what the folder ignores and names that Git refuses. An op that is left with
/// nothing to export is left out.
fn changes(ops: Vec<Counted>, rules: &Rules) -> Vec<Change> {
    let kept = |path: &RelPath| git::takes(path) && !rules.is_ignored(path);
    let changes = ops.into_iter().filter_map(|counted| {
        let Counted {
            id,
            op,
            purged,
            verified,
        } = counted;
        let results = op.kind.results().filter(|(path, _)| kept(path));
        let results: Vec<_> = results
            .map(|(path, content)| (path.clone(), content.copied()))
            .collect();
        let (path, from) = match &op.kind {
            OpKind::Move { from, to, .. } => (to, Some(from).filter(|from| kept(from))),
            OpKind::Put { path, .. }
            | OpKind::Delete { path }
            | OpKind::Restore { path, .. }
            | OpKind::Merge { path, .. }
            | OpKind::Purge { path, .. } => (path, None),
        };
        // A purge changes no file, and is a commit of its own only for the record.
        let is_purge = matches!(op.kind, OpKind::Purge { .. });
        if results.is_empty() && !(is_purge && kept(path)) {
            return None;
        }
        // A move into a name that is not exported is a deletion where the file was.
        let (path, from) = match kept(path) {
            true => (path.clone(), from.cloned()),
            false => (results[0].0.clone(), None),
        };
        Some(Change {
            id,
            writer: op.writer,
            wall_ms: op.wall_ms,
            kind: super::ops::kind(&op),
            path,
            from,
            purged,
            results,
            author: op.author,
            verified,
            why: op.why,
            reference: op.reference,
        })
    });
    changes.collect()
}
