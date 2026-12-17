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
    git::{self, Change, ExportError, Exported, Git},
    store::StoreError,
    text::shown,
    time,
};

/// How many times an export runs at most, if purges keep coming while it runs.
const AGAIN: usize = 3;
/// What the reply says if they did.
const LATE: &str = "Purges came while the export ran, so the branch may still have content that \
                    was purged; the next export takes it out.";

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

        // One at a time, so that two do not write the same branch. Nor does a collection run
        // meanwhile, as after a purge, so that the export can read all that it saw here
        // (`until_no_purge` has the rare deletion that outlives its collection).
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
        let (open, git, branch, folder, rules) = (&open, &git, &branch, &folder, &rules);
        let run = move || async move {
            // Only what needs the engine is done there: it waits meanwhile.
            let (ops, void, before) = open.folder.view(|engine| view(engine.state())).await?;
            let changes = changes(ops, rules);
            let exported = git::export(git, branch, folder, &changes, &void, &options, store);
            let exported = exported.await;
            let now = open.folder.view(|engine| purged(engine.state()));
            Ok((exported, now.await? != before))
        };
        let exported = until_no_purge(run).await?;
        Ok(GitExportReply {
            repo: repo.display().to_string(),
            branch: branch.clone(),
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

/// An op that counts, as `view` gives it.
struct Counted {
    id: OpId,
    op: Op,
    /// Whether the owner purged the content that it wrote.
    purged: bool,
    /// Whether its device was bound to the agent and person that it names.
    verified: bool,
}

/// What the export needs of the folder: the ops that count, in order; the ops that wrote content
/// and no longer count; and the ops whose content the owner purged, whether they count or not.
fn view(state: &FolderState) -> (Vec<Counted>, BTreeSet<OpId>, BTreeSet<OpId>) {
    let (mut counted, mut void, mut purged) = (Vec::new(), BTreeSet::new(), BTreeSet::new());
    for entry in state.in_order() {
        let is_purged = is_purged(state, entry.op);
        if is_purged {
            purged.insert(entry.id);
        }
        if entry.counts {
            counted.push(Counted {
                id: entry.id,
                op: entry.op.clone(),
                purged: is_purged,
                verified: entry.verified,
            });
        } else if entry.op.kind.content().is_some() {
            void.insert(entry.id);
        }
    }
    (counted, void, purged)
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

/// Runs an export until no purge came while it ran, at most [`AGAIN`] times: content that a purge
/// took may be in the commits of a run that it came too late for, and the next run writes them
/// again without it. `run` returns what the export did, and whether a purge came meanwhile. If one
/// came while the last run ran, the reply says so.
///
/// A run that could not read content is tried again too, if a purge came or the content went
/// while the run read it: the next run leaves it out. A collection and an export take turns
/// (upkeep.rs), but a deletion can go on after its collection gave up or was dropped
/// (store/iroh.rs).
async fn until_no_purge<F>(mut run: impl FnMut() -> F) -> Result<Exported, ApiError>
where
    F: Future<Output = Result<(Result<Exported, ExportError>, bool), ApiError>>,
{
    let mut tries = 0;
    loop {
        tries += 1;
        let (exported, purged) = run().await?;
        let last = tries == AGAIN;
        match exported {
            Err(ExportError::Store(error))
                if !last && (purged || matches!(error, StoreError::Missing(_))) => {}
            Err(error) => return Err(error.into()),
            Ok(exported) if !purged => return Ok(exported),
            Ok(mut exported) if last => {
                let kept = exported.kept.take().into_iter().chain([LATE.to_owned()]);
                exported.kept = Some(kept.collect::<Vec<_>>().join(" "));
                return Ok(exported);
            }
            Ok(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, collections::VecDeque};

    use mylla_core::{chunk::ContentError, id::Hash};

    use super::*;

    fn exported(kept: Option<&str>) -> Exported {
        Exported {
            head: None,
            commits: 1,
            written: 1,
            replaced: 0,
            missing: 0,
            pruned: false,
            kept: kept.map(str::to_owned),
        }
    }

    fn damaged() -> ExportError {
        let blob = ContentError::BadBlob(Hash([1; 32]));
        ExportError::Store(StoreError::Content(blob))
    }

    /// `n` runs that each saw a purge.
    fn purging(n: usize) -> Vec<(Result<Exported, ExportError>, bool)> {
        (0..n).map(|_| (Ok(exported(None)), true)).collect()
    }

    /// Runs `until_no_purge` with runs that go as `runs` says, and returns how it went and how many
    /// runs it took.
    async fn with(
        runs: Vec<(Result<Exported, ExportError>, bool)>,
    ) -> (Result<Exported, ApiError>, usize) {
        let runs = RefCell::new(VecDeque::from(runs));
        let count = RefCell::new(0);
        let run = || {
            *count.borrow_mut() += 1;
            let next = runs.borrow_mut().pop_front().expect("no more runs");
            async move { Ok(next) }
        };
        let result = until_no_purge(run).await;
        (result, count.into_inner())
    }

    /// A purge that came while the export ran makes it run again, and the last run says that its
    /// commits may still have what a purge took.
    #[tokio::test]
    async fn an_export_runs_again_after_a_purge_and_says_if_it_kept_coming() {
        let (settled, runs) = with(vec![
            (Ok(exported(None)), true),
            (Ok(exported(None)), false),
        ])
        .await;
        assert_eq!((settled.unwrap().kept, runs), (None, 2));

        let (late, runs) = with(purging(AGAIN)).await;
        assert_eq!((late.unwrap().kept.as_deref(), runs), (Some(LATE), AGAIN));
        let mut purges = purging(AGAIN);
        purges[AGAIN - 1].0 = Ok(exported(Some("A ref still has them.")));
        let kept = with(purges).await.0.unwrap().kept.unwrap();
        assert_eq!(kept, format!("A ref still has them. {LATE}"));
    }

    /// Content that a purge deleted while the export read it fails that run, not the export.
    #[tokio::test]
    async fn content_that_a_purge_deleted_meanwhile_is_tried_again() {
        let (settled, runs) = with(vec![(Err(damaged()), true), (Ok(exported(None)), false)]).await;
        assert_eq!((settled.unwrap().kept, runs), (None, 2));
        // Without a purge, the store failed.
        let (failed, runs) = with(vec![(Err(damaged()), false)]).await;
        assert_eq!((failed.unwrap_err().code, runs), ("internal", 1));
        let mut purges = purging(AGAIN);
        purges[AGAIN - 1] = (Err(damaged()), true);
        assert!(with(purges).await.0.is_err());
    }

    /// Content that went while the export read it, as when a deletion goes on after its collection
    /// gave up, is tried again without a purge too, but not for ever.
    #[tokio::test]
    async fn content_that_went_meanwhile_is_tried_again() {
        let went = || ExportError::Store(StoreError::Missing(Hash([2; 32])));
        let (settled, runs) = with(vec![(Err(went()), false), (Ok(exported(None)), false)]).await;
        assert_eq!((settled.unwrap().kept, runs), (None, 2));
        let (failed, runs) = with((0..AGAIN).map(|_| (Err(went()), false)).collect()).await;
        assert_eq!((failed.unwrap_err().code, runs), ("internal", AGAIN));
    }
}
