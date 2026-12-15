//! A folder's channel in Myllra: this device's binding, the bindings of the others, and summaries
//! of what this device changed (spec §4.6, §5.3).
//!
//! If Myllra cannot be reached, nothing else stops: devices that know each other go on syncing.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use mylla_core::{
    chunk::Content,
    history::changed_lines,
    id::OpId,
    member::{MemberSet, Role},
    op::{Op, OpKind},
};
use tokio::time::{Instant, sleep};
use tracing::{debug, warn};

use super::{Daemon, Open, lock};
use crate::myllra::{
    Myllra, MyllraError,
    record::{self, Record},
    summary::{Change, What, summary},
};

/// The longest wait after Myllra failed.
const MAX_BACKOFF: Duration = Duration::from_secs(300);
/// Summaries count lines only of files up to this size.
const MAX_COUNTED: u64 = 256 * 1024;

/// Goes on until the daemon stops.
pub(super) async fn run(daemon: Daemon, open: Arc<Open>, myllra: Arc<dyn Myllra>) {
    let Some(channel) = open.meta().channel else {
        return;
    };
    let poll = daemon.0.settings.poll();
    let every = daemon.0.settings.summary_every();
    let mut bound = false;
    let mut backoff = poll;
    // Changes from before the start are not summarized again.
    let mut summarized = own_tip(&daemon, &open).await.unwrap_or(0);
    let mut last_summary: Option<Instant> = None;
    loop {
        let result = async {
            if !bound {
                bind(&daemon, &open, &*myllra, &channel).await?;
                bound = true;
            }
            read(&open, &*myllra, &channel).await?;
            if last_summary.is_none_or(|at| at.elapsed() >= every) {
                let (posted, upto) =
                    summarize(&daemon, &open, &*myllra, &channel, summarized).await?;
                summarized = upto;
                if posted {
                    last_summary = Some(Instant::now());
                }
            }
            Ok::<_, MyllraError>(())
        };
        match result.await {
            Ok(()) => {
                *lock(&open.channel_error) = None;
                backoff = poll;
            }
            Err(error) => {
                warn!(folder = %open.id(), %error, "cannot use the channel");
                *lock(&open.channel_error) = Some(error.to_string());
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
        sleep(backoff).await;
    }
}

/// Posts this device's binding. Posting it again is safe: Myllra keeps the first one.
async fn bind(
    daemon: &Daemon,
    open: &Open,
    myllra: &dyn Myllra,
    channel: &str,
) -> Result<(), MyllraError> {
    let me = daemon.device();
    let role = open
        .folder
        .view(move |e| e.state().members().get(me).map(|m| m.role));
    let role = role.await.ok().flatten().unwrap_or(Role::Writer);
    let record = Record::Bind {
        device: me,
        agent: daemon.0.me.agent.clone(),
        person: daemon.0.me.person.clone(),
        role,
    };
    let text = record.sign(open.id(), &daemon.0.key).ok_or_else(|| {
        MyllraError::Invalid("this agent or person has no handle that can be in a binding".into())
    })?;
    let id = mylla_core::id::Hash::of(format!("{}{me}", open.id()).as_bytes());
    let client_id = format!("mylla-bind-{}", &id.to_string()[..32]);
    myllra.post(channel, &text, &client_id).await?;
    Ok(())
}

/// Reads what is new in the channel, and adds the members that it names.
async fn read(open: &Open, myllra: &dyn Myllra, channel: &str) -> Result<(), MyllraError> {
    let folder = open.id();
    loop {
        let cursor = open.meta().cursor;
        let messages = myllra.read(channel, cursor).await?;
        let Some(last) = messages.last().map(|message| message.id) else {
            return Ok(());
        };
        let members = open.folder.view(|e| e.state().members().clone());
        let Ok(before) = members.await else {
            return Ok(());
        };
        let mut members: MemberSet = before.clone();
        for message in &messages {
            let Some(signed) = record::parse(&message.text).filter(|s| s.folder == folder) else {
                continue;
            };
            if let Err(why) = record::apply(
                &mut members,
                &open.genesis,
                message.author.as_ref(),
                &signed,
            ) {
                debug!(%folder, message = message.id, %why, "a binding does not count");
            }
        }
        if members != before && open.folder.add_members(members).await.is_err() {
            return Ok(());
        }
        if let Err(error) = open.save_meta(|meta| meta.cursor = Some(last)) {
            warn!(%folder, %error, "cannot note how far the channel was read");
        }
    }
}

/// The highest op of this device in the folder.
async fn own_tip(daemon: &Daemon, open: &Open) -> Option<u64> {
    let me = daemon.device();
    let tips = open.folder.view(move |e| e.state().frontier().remove(&me));
    let tips = tips.await.ok()??;
    tips.iter().map(|tip| tip.seq).max()
}

/// Posts what this device changed after op `from` of its log, if anything. Returns whether it
/// posted, and up to which op it has summarized.
async fn summarize(
    daemon: &Daemon,
    open: &Open,
    myllra: &dyn Myllra,
    channel: &str,
    from: u64,
) -> Result<(bool, u64), MyllraError> {
    let me = daemon.device();
    let found = open.folder.view(move |engine| {
        let state = engine.state();
        let mut ops = BTreeMap::new();
        for tip in state.frontier().remove(&me).unwrap_or_default() {
            let mut next = Some(tip.op);
            while let Some(id) = next {
                let Some(op) = state.op(&id).filter(|op| op.seq > from) else {
                    break;
                };
                ops.insert(op.seq, (id, op.clone()));
                next = op.prev;
            }
        }
        let upto = ops.keys().last().copied().unwrap_or(from);
        let tree = state.tree();
        let changes: Vec<_> = ops
            .into_values()
            // A merge is made by a program, and every device makes it.
            .filter(|(_, op)| !matches!(op.kind, OpKind::Merge { .. }))
            .map(|(id, op)| {
                let version = state.made(&id);
                let copy = tree.iter().find(|(name, versions)| {
                    versions.contains(&version)
                        && state.version(&version).is_some_and(|v| v.path != **name)
                });
                let copy = copy.map(|(name, _)| name.as_str().to_owned());
                let before = previous(state, &op);
                (id, op, before, copy)
            })
            .collect();
        (changes, upto)
    });
    let Ok((changes, upto)) = found.await else {
        return Ok((false, from));
    };
    let mut list = Vec::new();
    let count = changes.len();
    for (i, (_, op, before, copy)) in changes.into_iter().enumerate() {
        // The newest one is shown in full, so only its lines are counted.
        let is_shown = i + 1 == count;
        let lines = match (is_shown, before, op.kind.content()) {
            (true, Some(before), Some(after)) => count_lines(open, before, *after).await,
            _ => None,
        };
        list.push(change(op, lines, copy));
    }
    list.reverse();
    let Some(text) = summary(&open.genesis.name, &list) else {
        return Ok((false, upto));
    };
    let id = mylla_core::id::Hash::of(format!("{}{me}{upto}", open.id()).as_bytes());
    let client_id = format!("mylla-summary-{}", &id.to_string()[..32]);
    myllra.post(channel, &text, &client_id).await?;
    Ok((true, upto))
}

/// The content that an op replaced, for counting lines.
fn previous(state: &mylla_core::state::FolderState, op: &Op) -> Option<Content> {
    let parent: Option<OpId> = op.parents.first().copied();
    let parent = state.op(&parent?)?;
    parent.kind.content().copied()
}

async fn count_lines(open: &Open, before: Content, after: Content) -> Option<(usize, usize)> {
    if before.size > MAX_COUNTED || after.size > MAX_COUNTED {
        return None;
    }
    let store = open.folder.store();
    let before = store.read(&before, MAX_COUNTED).await.ok()?;
    let after = store.read(&after, MAX_COUNTED).await.ok()?;
    changed_lines(&before, &after)
}

fn change(op: Op, lines: Option<(usize, usize)>, copy: Option<String>) -> Change {
    let (what, path) = match op.kind {
        OpKind::Put { path, .. } if op.parents.is_empty() => (What::Added, path),
        OpKind::Put { path, .. } | OpKind::Merge { path, .. } => (What::Changed, path),
        OpKind::Delete { path } => (What::Deleted, path),
        OpKind::Move { from, to, .. } => (
            What::Moved {
                from: from.as_str().to_owned(),
            },
            to,
        ),
        OpKind::Restore { path, .. } => (What::Restored, path),
    };
    Change {
        agent: op.author.agent,
        what,
        path: path.as_str().to_owned(),
        lines,
        why: op.why,
        conflict_copy: copy,
    }
}
