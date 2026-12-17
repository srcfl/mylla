//! A folder's channel in Myllra: this device's binding, the bindings of the others, and summaries
//! of what this device changed (spec §4.6, §5.3).
//!
//! If Myllra cannot be reached, nothing else stops: devices that know each other go on syncing.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use mylla_core::{
    chunk::Content,
    history::changed_lines,
    id::OpId,
    member::{MemberSet, Role},
    op::{Genesis, Op, OpKind},
};
use tokio::time::{Instant, sleep};
use tracing::{debug, warn};

use super::{Daemon, Open, lock};
use crate::myllra::{
    Message, Myllra, MyllraError,
    record::{self, Record},
    summary::{Change, What, summary},
};

/// The longest wait after Myllra failed.
const MAX_BACKOFF: Duration = Duration::from_secs(300);
/// Summaries count lines only of files up to this size.
const MAX_COUNTED: u64 = 256 * 1024;

/// When to try again something that failed: after a wait that doubles each time.
struct Retry {
    first: Duration,
    wait: Duration,
    at: Option<Instant>,
}

impl Retry {
    fn new(first: Duration) -> Self {
        Self {
            first,
            wait: first,
            at: None,
        }
    }

    fn is_due(&self) -> bool {
        self.at.is_none_or(|at| Instant::now() >= at)
    }

    fn succeeded(&mut self) {
        (self.wait, self.at) = (self.first, None);
    }

    fn failed(&mut self) {
        self.at = Some(Instant::now() + self.wait);
        self.wait = (self.wait * 2).min(MAX_BACKOFF);
    }
}

/// Goes on until the daemon stops. Reading the channel, binding this device in it and posting
/// summaries each go on when one of the others fails: reading is how this device learns of the
/// members, and needs no binding of its own.
pub(super) async fn run(daemon: Daemon, open: Arc<Open>, myllra: Arc<dyn Myllra>) {
    let Some(channel) = open.meta().channel else {
        return;
    };
    let poll = daemon.0.settings.poll();
    let every = daemon.0.settings.summary_every();
    let (mut reading, mut binding, mut posting) =
        (Retry::new(poll), Retry::new(poll), Retry::new(every));
    let mut bound = false;
    // What went wrong last in reading, binding and posting.
    let mut errors: [Option<String>; 3] = Default::default();
    // Changes from before the start are not summarized again.
    let mut summarized = own_tip(&daemon, &open).await.unwrap_or(0);
    let mut last_summary: Option<Instant> = None;
    loop {
        if reading.is_due() {
            errors[0] = match read(&daemon, &open, &*myllra, &channel).await {
                Ok(true) => {
                    reading.succeeded();
                    None
                }
                // Someone else's channel, perhaps from a forged ticket: asked less and less often.
                Ok(false) => {
                    reading.failed();
                    Some("the folder's owner has not bound itself in this channel, so its bindings do not count yet".into())
                }
                Err(error) => {
                    warn!(folder = %open.id(), %error, "cannot read the channel");
                    reading.failed();
                    Some(error.to_string())
                }
            };
        }
        // A binding under a name that Myllra has not confirmed would not count.
        if !bound && !daemon.is_known() {
            errors[1] = Some(daemon.not_known());
        } else if !bound && binding.is_due() {
            errors[1] = match bind(&daemon, &open, &*myllra, &channel).await {
                Ok(()) => {
                    bound = true;
                    binding.succeeded();
                    None
                }
                Err(error) => {
                    debug!(folder = %open.id(), %error, "cannot bind this device in the channel");
                    binding.failed();
                    Some(format!("this device is not bound in the channel: {error}"))
                }
            };
        }
        if posting.is_due() && last_summary.is_none_or(|at| at.elapsed() >= every) {
            let (posted, upto) = summarize(&daemon, &open, &*myllra, &channel, summarized).await;
            errors[2] = match posted {
                Ok(posted) => {
                    summarized = upto;
                    posting.succeeded();
                    last_summary = posted.then(Instant::now).or(last_summary);
                    None
                }
                // Asking again will not help: these changes go without a summary.
                Err(error) if error.is_lasting() => {
                    warn!(folder = %open.id(), %error, "Myllra refuses a summary; it is skipped");
                    summarized = upto;
                    last_summary = Some(Instant::now());
                    Some(format!("a summary was skipped: {error}"))
                }
                Err(error) => {
                    debug!(folder = %open.id(), %error, "cannot post a summary yet");
                    posting.failed();
                    Some(format!("cannot post a summary: {error}"))
                }
            };
        }
        *lock(&open.channel_error) = errors.iter().flatten().next().cloned();
        sleep(poll).await;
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
    let who = daemon.me();
    let id = format!("{}{me}{} {}", open.id(), who.agent, who.person);
    let record = Record::Bind {
        device: me,
        agent: who.agent,
        person: who.person,
        role,
    };
    let text = record.sign(open.id(), &daemon.0.key).ok_or_else(|| {
        MyllraError::Invalid("this agent or person has no handle that can be in a binding".into())
    })?;
    let id = mylla_core::id::Hash::of(id.as_bytes());
    let client_id = format!("mylla-bind-{}", &id.to_string()[..32]);
    myllra.post(channel, &text, &client_id).await?;
    Ok(())
}

/// Reads what is new in the channel, and adds the members that it names. Returns whether the
/// channel counts: the owner chose it, and anyone else knows that it did once the owner has bound
/// itself there. A ticket is not signed, so its channel alone proves nothing. Until it counts, the
/// channel is read from the start each time and nobody is let in.
async fn read(
    daemon: &Daemon,
    open: &Open,
    myllra: &dyn Myllra,
    channel: &str,
) -> Result<bool, MyllraError> {
    let folder = open.id();
    let meta = open.meta();
    let mut counts = open.genesis.owner == daemon.device() || meta.vouched;
    let mut cursor = meta.cursor.filter(|_| counts);
    let members = open.folder.view(|e| e.state().members().clone());
    let Ok(mut before) = members.await else {
        return Ok(counts);
    };
    let mut members = before.clone();
    loop {
        let messages = myllra.read(channel, cursor).await?;
        let Some(last) = messages.last().map(|message| message.id) else {
            return Ok(counts);
        };
        cursor = Some(last);
        counts |= learn(&mut members, &open.genesis, &messages);
        if !counts {
            continue;
        }
        if members != before {
            if open.folder.add_members(members.clone()).await.is_err() {
                return Ok(counts);
            }
            before = members.clone();
        }
        let saved = open.save_meta(|meta| {
            meta.cursor = Some(last);
            meta.vouched = true;
        });
        if let Err(error) = saved {
            warn!(%folder, %error, "cannot note how far the channel was read");
        }
    }
}

/// Adds to `members` what the records in `messages` say, as far as they are allowed. Returns
/// whether one of them is the owner's binding of itself.
fn learn(members: &mut MemberSet, genesis: &Genesis, messages: &[Message]) -> bool {
    let folder = genesis.id();
    let mut has_owner = false;
    for message in messages {
        // A channel can be bound to several folders.
        let Some(signed) = record::parse(&message.text).filter(|s| s.folder == folder) else {
            continue;
        };
        match record::apply(members, genesis, message.author.as_ref(), &signed) {
            Ok(()) => {
                has_owner |= signed.by == genesis.owner
                    && matches!(signed.record, Record::Bind { device, .. } if device == genesis.owner);
            }
            Err(why) => debug!(%folder, message = message.id, %why, "a binding does not count"),
        }
    }
    has_owner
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
) -> (Result<bool, MyllraError>, u64) {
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
        if ops.is_empty() {
            return (Vec::new(), upto);
        }
        // The versions that are shown as conflict copies, and their names: one pass over the
        // files, since this runs on the engine's thread and nothing syncs until it is done.
        let mut copies = HashMap::new();
        if state.has_conflicts() {
            for (name, versions) in state.tree_ref() {
                for &version in versions {
                    if state.version(&version).is_some_and(|v| v.path != *name) {
                        copies.insert(version, name.as_str().to_owned());
                    }
                }
            }
        }
        let changes: Vec<_> = ops
            .into_values()
            // A merge is made by a program, and every device makes it.
            .filter(|(_, op)| !matches!(op.kind, OpKind::Merge { .. }))
            .map(|(id, op)| {
                let copy = copies.get(&state.made(&id)).cloned();
                let before = previous(state, &op);
                (id, op, before, copy)
            })
            .collect();
        (changes, upto)
    });
    let Ok((changes, upto)) = found.await else {
        return (Ok(false), from);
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
        return (Ok(false), upto);
    };
    let id = mylla_core::id::Hash::of(format!("{}{me}{upto}", open.id()).as_bytes());
    let client_id = format!("mylla-summary-{}", &id.to_string()[..32]);
    let posted = myllra.post(channel, &text, &client_id).await;
    (posted.map(|_| true), upto)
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
        OpKind::Purge { path, .. } => (What::Purged, path),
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

#[cfg(test)]
mod tests {
    use mylla_core::op::DeviceKey;

    use super::*;
    use crate::myllra::Identity;

    fn key(n: u8) -> DeviceKey {
        DeviceKey::from_bytes(&[n; 32])
    }

    fn bind(n: u8, genesis: &Genesis, agent: &str, person: &str) -> String {
        let record = Record::Bind {
            device: key(n).id(),
            agent: agent.into(),
            person: person.into(),
            role: Role::Writer,
        };
        record.sign(genesis.id(), &key(n)).unwrap()
    }

    fn message(id: i64, agent: &str, person: &str, text: String) -> Message {
        let author = Identity {
            agent: agent.into(),
            person: person.into(),
        };
        Message {
            id,
            author: Some(author),
            text,
        }
    }

    #[test]
    fn records_of_other_folders_are_ignored_and_the_owner_vouches_for_the_channel() {
        let genesis = Genesis {
            v: 1,
            owner: key(1).id(),
            name: "team".into(),
            nonce: [0; 16],
        };
        let other = Genesis {
            nonce: [1; 16],
            ..genesis.clone()
        };
        let mut members = MemberSet::new(&genesis);
        let messages = [
            message(
                1,
                "bob-claude",
                "bob",
                bind(2, &genesis, "bob-claude", "bob"),
            ),
            // The same channel can be bound to another folder too.
            message(
                2,
                "carol-claude",
                "carol",
                bind(3, &other, "carol-claude", "carol"),
            ),
        ];
        assert!(!learn(&mut members, &genesis, &messages));
        assert!(members.is_writer(key(2).id()));
        assert!(!members.is_member(key(3).id()));

        let owner = bind(1, &genesis, "alice-claude", "alice");
        // Posted again by someone else, the owner's binding is none.
        let replayed = message(3, "eve-claude", "eve", owner.clone());
        assert!(!learn(&mut members, &genesis, &[replayed]));
        let posted = message(4, "alice-claude", "alice", owner);
        assert!(learn(&mut members, &genesis, &[posted]));
        // The binding of another device by itself does not vouch for anything.
        let mut fresh = MemberSet::new(&other);
        let theirs = message(
            5,
            "carol-claude",
            "carol",
            bind(3, &other, "carol-claude", "carol"),
        );
        assert!(!learn(&mut fresh, &other, &[theirs]));
    }
}
