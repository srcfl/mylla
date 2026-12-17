//! The state of a folder: every op, and what follows from them.
//!
//! The state depends on which ops and members it has been given, and not on their order (decision
//! D1). Two peers with the same ops and members have the same state, down to the names of the
//! conflict copies.

use std::{
    cell::OnceCell,
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, VecDeque, btree_map::Entry},
};

use crate::{
    chunk::Content,
    engine::blobs,
    id::{DeviceId, Hash, OpId, VersionId},
    member::MemberSet,
    op::{Author, Genesis, Op, OpError, OpKind, Precision, SignedOp, Tip, encode},
    path::RelPath,
    project::TreeCache,
};

/// How many ops may wait for something. With [`Op::MAX_LEN`], it bounds them to 32 MiB as they came,
/// and to about twice that in memory.
pub const MAX_HELD: usize = 4096;

/// How many of these may be by devices that are not bound. Anyone can make keys, so the rest of the
/// queue is for the members.
pub const MAX_STRANGERS: usize = MAX_HELD / 2;

/// How many of these may come from one peer, so that a broken one leaves room for the others. If
/// there are more, the ones that others build on stay (see [`FolderState::ask_again`]).
pub const MAX_HELD_PER_PEER: usize = MAX_HELD / 4;

/// Compact ordered set storing 0 or 1 element inline without allocating a BTree node.
///
/// Almost every version has a single op, and almost every path has a single head and a single
/// replacing op per version; avoiding a ~400-byte BTree node allocation per entry saves tens of
/// megabytes on folders with thousands of files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TinySet<T>(TinyInner<T>);

impl<T> Default for TinySet<T> {
    fn default() -> Self {
        Self(TinyInner::Empty)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum TinyInner<T> {
    Empty,
    One(T),
    Many(BTreeSet<T>),
}

impl<T: Ord> TinySet<T> {
    pub fn new() -> Self {
        Self(TinyInner::Empty)
    }

    pub fn is_empty(&self) -> bool {
        matches!(self.0, TinyInner::Empty)
    }

    pub fn len(&self) -> usize {
        match &self.0 {
            TinyInner::Empty => 0,
            TinyInner::One(_) => 1,
            TinyInner::Many(set) => set.len(),
        }
    }

    pub fn contains(&self, value: &T) -> bool {
        match &self.0 {
            TinyInner::Empty => false,
            TinyInner::One(one) => one == value,
            TinyInner::Many(set) => set.contains(value),
        }
    }

    pub fn insert(&mut self, value: T) -> bool {
        match &mut self.0 {
            TinyInner::Empty => {
                self.0 = TinyInner::One(value);
                true
            }
            TinyInner::One(one) if *one == value => false,
            TinyInner::One(_) => {
                let TinyInner::One(first) = std::mem::replace(&mut self.0, TinyInner::Empty) else {
                    unreachable!();
                };
                let mut set = BTreeSet::new();
                set.insert(first);
                set.insert(value);
                self.0 = TinyInner::Many(set);
                true
            }
            TinyInner::Many(set) => set.insert(value),
        }
    }

    pub fn remove(&mut self, value: &T) -> bool {
        match &mut self.0 {
            TinyInner::Empty => false,
            TinyInner::One(one) if one == value => {
                self.0 = TinyInner::Empty;
                true
            }
            TinyInner::One(_) => false,
            TinyInner::Many(set) => {
                let removed = set.remove(value);
                if removed && set.len() == 1 {
                    let only = set.pop_first().expect("len is 1");
                    self.0 = TinyInner::One(only);
                } else if set.is_empty() {
                    self.0 = TinyInner::Empty;
                }
                removed
            }
        }
    }

    pub fn is_disjoint(&self, other: &BTreeSet<T>) -> bool {
        match &self.0 {
            TinyInner::Empty => true,
            TinyInner::One(one) => !other.contains(one),
            TinyInner::Many(set) => set.is_disjoint(other),
        }
    }

    pub fn iter(&self) -> TinyIter<'_, T> {
        match &self.0 {
            TinyInner::Empty => TinyIter::One(None),
            TinyInner::One(one) => TinyIter::One(Some(one)),
            TinyInner::Many(set) => TinyIter::Many(set.iter()),
        }
    }
}

pub enum TinyIter<'a, T> {
    One(Option<&'a T>),
    Many(std::collections::btree_set::Iter<'a, T>),
}

impl<'a, T> Iterator for TinyIter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::One(opt) => opt.take(),
            Self::Many(iter) => iter.next(),
        }
    }
}

impl<'a, T: Ord> IntoIterator for &'a TinySet<T> {
    type Item = &'a T;
    type IntoIter = TinyIter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T: Ord, const N: usize> From<[T; N]> for TinySet<T> {
    fn from(items: [T; N]) -> Self {
        let mut set = Self::new();
        for item in items {
            set.insert(item);
        }
        set
    }
}

/// Inline storage for the 0, 1, or 2 versions an op makes (avoids a heap `Vec` per op).
#[derive(Clone, Copy, Debug)]
enum Made {
    Empty,
    One(VersionId),
    Two(VersionId, VersionId),
}

impl Made {
    fn push(&mut self, id: VersionId) {
        *self = match *self {
            Self::Empty => Self::One(id),
            Self::One(a) => Self::Two(a, id),
            Self::Two(_, _) => panic!("an op makes at most two versions"),
        };
    }

    fn last(&self) -> Option<&VersionId> {
        match self {
            Self::Empty => None,
            Self::One(a) | Self::Two(_, a) => Some(a),
        }
    }

    fn iter(&self) -> impl Iterator<Item = &VersionId> {
        let (a, b) = match self {
            Self::Empty => (None, None),
            Self::One(a) => (Some(a), None),
            Self::Two(a, b) => (Some(a), Some(b)),
        };
        a.into_iter().chain(b)
    }
}

/// What one path held at some point: content, or a deletion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    pub id: VersionId,
    pub path: RelPath,
    /// `None` when the file was deleted.
    pub content: Option<Content>,
    /// The versions of the same path that this one replaced. Sorted.
    pub parents: Vec<VersionId>,
    /// One more than the greatest depth of the parents. Unlike the lamport time of an op, it
    /// follows from the id.
    pub depth: u64,
    /// The order in which a merge puts two versions: the lamport time and the writer of the op. Two
    /// devices can do the same merge at different lamport times, so for a merge it follows from the
    /// parents instead.
    pub order: (u64, DeviceId),
    /// The ops that made this version. One, unless several devices did the same merge.
    pub ops: TinySet<OpId>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Admit {
    /// The op was applied, or it has shown that another one is needed, and that one was applied.
    Applied(Changes),
    Duplicate,
    /// Waits in memory for something that may still come (decision D14).
    Held(HeldReason),
    /// Not kept. A peer has to send the op again: when there is room in the queue, or when this
    /// device has a program that can read it.
    Dropped(DropReason),
    /// Can never be valid.
    Invalid(OpError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum HeldReason {
    /// The device is not bound to this folder, as far as we know.
    Unbound(DeviceId),
    /// The op builds on one that we do not have.
    Missing(OpId),
    /// The op came from its writer, after the last one that counts. It is only needed if another op
    /// builds on it. Without this, a reader could fill our disk.
    Late(DeviceId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropReason {
    QueueFull,
    /// The op has this version of the format.
    Newer(u8),
}

/// What an op or a change of members led to.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Changes {
    /// The ops that were applied, each after the ones it builds on. Includes ops that had been
    /// waiting. Store them in this order, and then pass on all of them: if their writer went back to
    /// a backup, this device may be the only one that has them.
    pub ops: Vec<SignedOp>,
    /// The paths that may have other heads now, or heads in another order.
    pub paths: BTreeSet<RelPath>,
}

/// A change that someone made on this device.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalWrite {
    pub kind: OpKind,
    /// The versions that the writer saw, at the paths that `kind` changes (decision D2). If the
    /// writer saw that the file was gone, that is the deletion.
    pub base: Vec<VersionId>,
    pub author: Author,
    pub precision: Precision,
    pub why: Option<String>,
    pub reference: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DraftError {
    #[error("this device may not write to the folder")]
    NotAWriter,
    #[error("version {0} is not in this folder")]
    UnknownVersion(VersionId),
    /// After a restored backup, for example. The missing ops may still come from a peer. If nobody
    /// has them, the device needs a new key.
    #[error("this device's log has later ops, which are not here yet")]
    Behind,
    /// Write the same thing in steps: the first op names [`Op::MAX_PARENTS`] versions, and each one
    /// after it names the version before it and some of the rest.
    #[error("one op cannot replace more than {} versions", Op::MAX_PARENTS)]
    TooManyVersions,
    /// The device needs a new key (decision D8).
    #[error("this device's log has forked, so it cannot continue")]
    Forked,
    /// The folder's owner removed this content from every device (spec §4.8).
    #[error("this content was purged from the folder, so it cannot be written again")]
    Purged,
    #[error(transparent)]
    Op(#[from] OpError),
}

/// One line of a file's history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogEntry<'a> {
    pub id: OpId,
    pub op: &'a Op,
    pub version: &'a Version,
    /// Whether the person and agent in the op are the ones that the device was bound to. If not,
    /// the op only claims them.
    pub verified: bool,
    /// Whether the op counts. It does not if its device could no longer write.
    pub counts: bool,
}

pub struct FolderState {
    genesis: Genesis,
    members: MemberSet,
    ops: BTreeMap<OpId, KnownOp>,
    logs: BTreeMap<DeviceId, Log>,
    versions: BTreeMap<VersionId, Version>,
    pub(crate) paths: BTreeMap<RelPath, PathState>,
    /// The ops that build on each version, also those that do not count. Only for retention, which
    /// each device decides for itself (spec §4.8).
    replaced_by: BTreeMap<VersionId, TinySet<OpId>>,
    /// The content that the owner purged, without the executable bit, with the ops that did it.
    purged: BTreeMap<Content, BTreeSet<OpId>>,
    /// The ops that do not count, since their device could no longer write.
    void: BTreeSet<OpId>,
    held: BTreeMap<OpId, (HeldReason, Pending)>,
    /// The ids in `held`, by reason.
    waiting: BTreeMap<HeldReason, BTreeSet<OpId>>,
    /// Ops of a writer that were dropped, so that this device knows that its own log is longer than
    /// what it has. Not part of the state that peers agree on.
    dropped: BTreeMap<DeviceId, Dropped>,
    /// The peers that sent ops for which there was no room.
    crowded: BTreeSet<DeviceId>,
    /// Whether more of them can be taken now.
    has_changed: bool,
    /// Lazily computed and incrementally maintained projection of `paths`.
    pub(crate) tree_cache: OnceCell<TreeCache>,
}

/// Later ops of a writer that were dropped.
struct Dropped {
    /// The last of them.
    tip: Tip,
    /// The devices that sent them. Each has what they build on, and sends them again when there is
    /// room.
    from: BTreeSet<DeviceId>,
    /// Whether one of them is in a newer format, which only a newer program can read.
    is_newer: bool,
}

struct KnownOp {
    op: Op,
    sig: [u8; 64],
    /// The versions it made, in the order of [`OpKind::results`]. For a purge, which makes none,
    /// the version whose content it purged.
    made: Made,
}

#[derive(Default)]
struct Log {
    ops: BTreeSet<Tip>,
    /// The ops that no other op follows. One, unless the log has forked.
    tips: BTreeSet<Tip>,
}

#[derive(Default)]
pub(crate) struct PathState {
    versions: TinySet<VersionId>,
    /// The versions that count and that no version that counts builds on.
    pub(crate) heads: TinySet<VersionId>,
}

/// An op that is fine on its own.
struct Pending {
    id: OpId,
    op: Op,
    sig: [u8; 64],
    /// The peer that sent it.
    from: Option<DeviceId>,
}

enum Refused {
    Held(HeldReason),
    Invalid(OpError),
}

impl From<OpError> for Refused {
    fn from(error: OpError) -> Self {
        Self::Invalid(error)
    }
}

impl FolderState {
    /// A folder without any ops. Until [`add_members`](Self::add_members), only the owner writes.
    pub fn new(genesis: Genesis) -> Self {
        Self {
            members: MemberSet::new(&genesis),
            genesis,
            ops: BTreeMap::new(),
            logs: BTreeMap::new(),
            versions: BTreeMap::new(),
            paths: BTreeMap::new(),
            replaced_by: BTreeMap::new(),
            purged: BTreeMap::new(),
            void: BTreeSet::new(),
            held: BTreeMap::new(),
            waiting: BTreeMap::new(),
            dropped: BTreeMap::new(),
            crowded: BTreeSet::new(),
            has_changed: false,
            tree_cache: OnceCell::new(),
        }
    }

    pub fn genesis(&self) -> &Genesis {
        &self.genesis
    }

    pub fn members(&self) -> &MemberSet {
        &self.members
    }

    /// Adds what `members` knows to what this folder knows. So a set that is not up to date does no
    /// harm, and cannot bring a removed device back.
    pub fn add_members(&mut self, members: MemberSet) -> Changes {
        // A device that was known only from an invitation that does not count may be bound now,
        // and then all its ops count.
        let writers: Vec<_> = self.logs.keys().copied().collect();
        let before: Vec<_> = writers.iter().map(|w| self.members.last_op(*w)).collect();
        self.members.merge(members);
        let mut changes = Changes::default();
        for (writer, before) in writers.into_iter().zip(before) {
            if before.is_some() || self.members.last_op(writer).is_some() {
                changes.paths.append(&mut self.recount(writer));
            }
        }
        let bound = |reason: &HeldReason| match reason {
            HeldReason::Unbound(device) => self.members.takes_ops_of(*device),
            HeldReason::Missing(_) | HeldReason::Late(_) => false,
        };
        let reasons: Vec<_> = self.waiting.keys().copied().filter(bound).collect();
        let ready = reasons.iter().flat_map(|reason| self.release(reason));
        let mut ready: VecDeque<_> = ready.collect();
        // The last op that counts may be another one now.
        let late = self.held.iter().filter(|(id, (reason, pending))| {
            matches!(reason, HeldReason::Late(_)) && !self.is_late(**id, &pending.op)
        });
        let in_time: Vec<_> = late.map(|(id, _)| *id).collect();
        ready.extend(in_time.iter().filter_map(|id| self.take(id)));
        self.apply_all(ready, &mut changes);
        self.update_tree_cache(&changes.paths);
        self.has_changed = true;
        changes
    }

    /// Takes an op of this device or from its store.
    pub fn admit(&mut self, signed: SignedOp) -> Admit {
        self.admit_op(None, signed)
    }

    /// Takes an op that a peer sent, by whichever writer.
    pub fn admit_from(&mut self, peer: DeviceId, signed: SignedOp) -> Admit {
        self.admit_op(Some(peer), signed)
    }

    /// The peers that should send again what we lack. There was no room for some of it, and now there
    /// is, or it has turned out that another op builds on it.
    pub fn ask_again(&mut self) -> BTreeSet<DeviceId> {
        match std::mem::take(&mut self.has_changed) {
            true => std::mem::take(&mut self.crowded),
            false => BTreeSet::new(),
        }
    }

    fn admit_op(&mut self, from: Option<DeviceId>, signed: SignedOp) -> Admit {
        let id = signed.id();
        if self.ops.contains_key(&id) {
            return Admit::Duplicate;
        }
        let op = match (signed.open(), signed.header()) {
            (Ok(op), _) => op,
            (Err(OpError::Newer(_)), Ok(header)) if header.folder != self.genesis.id() => {
                return Admit::Invalid(OpError::OtherFolder);
            }
            (Err(OpError::Newer(v)), Ok(header)) => {
                let tip = Tip {
                    seq: header.seq,
                    op: id,
                };
                self.remember_dropped(header.writer, tip, from, true);
                return Admit::Dropped(DropReason::Newer(v));
            }
            (Err(error), _) => return Admit::Invalid(error),
        };
        let reason = match self.place(&op) {
            Ok(()) | Err(Refused::Held(_)) if from == Some(op.writer) && self.is_late(id, &op) => {
                Some(HeldReason::Late(op.writer))
            }
            Ok(()) => None,
            Err(Refused::Held(reason)) => Some(reason),
            Err(Refused::Invalid(error)) => return Admit::Invalid(error),
        };
        let (held, is_known) = (self.held(), self.held.contains_key(&id));
        if let Some(reason) = reason
            && !is_known
        {
            if !self.make_room(id, &reason, from) {
                self.drop_op(id, &op, from);
                return Admit::Dropped(DropReason::QueueFull);
            }
            // Until now, nobody knew that this one is needed.
            self.has_changed |=
                matches!(reason, HeldReason::Missing(id) if !self.held.contains_key(&id));
        }
        let sig = signed.sig;
        let pending = Pending { id, op, sig, from };
        // It may have come from its writer before, and now from another device.
        self.take(&id);
        if let Some(reason @ HeldReason::Late(_)) = reason {
            self.hold(reason, pending);
            return Admit::Held(reason);
        }
        let mut changes = Changes::default();
        self.apply_all(VecDeque::from([pending]), &mut changes);
        self.update_tree_cache(&changes.paths);
        self.has_changed |= self.held() < held;
        match reason {
            Some(reason) if changes.ops.is_empty() => Admit::Held(reason),
            _ => Admit::Applied(changes),
        }
    }

    /// Whether we need not take this op from its writer: it does not count, and no other op that we
    /// have builds on it.
    fn is_late(&self, id: OpId, op: &Op) -> bool {
        let tip = Tip {
            seq: op.seq,
            op: id,
        };
        !self.is_in_time(op.writer, tip) && !self.is_needed(id) && !self.is_below_needed(op)
    }

    /// Whether another op waits for this one.
    fn is_needed(&self, id: OpId) -> bool {
        self.waiting.contains_key(&HeldReason::Missing(id))
    }

    /// Whether a later op of the same log is needed, and so this one as well. If the log has forked,
    /// we cannot tell whether it is on the right branch. So take only one op for each place in the
    /// log, or the device could make us store any number of them.
    fn is_below_needed(&self, op: &Op) -> bool {
        let late = self.waiting.get(&HeldReason::Late(op.writer));
        // Mostly, nothing else waits, and then there is no need to look at all of it.
        if self.held() == late.map_or(0, BTreeSet::len) {
            return false;
        }
        let is_later = |(reason, pending): &(HeldReason, Pending)| {
            let Op { writer, seq, .. } = pending.op;
            matches!(reason, HeldReason::Missing(_)) && writer == op.writer && seq > op.seq
        };
        let place = [[0; 32], [0xff; 32]].map(|id| Tip {
            seq: op.seq,
            op: OpId(Hash(id)),
        });
        let log = self.logs.get(&op.writer);
        let is_free = log.is_none_or(|log| log.ops.range(place[0]..=place[1]).next().is_none());
        is_free && self.held.values().any(is_later)
    }

    /// Whether an op counts that is not in the log yet.
    fn is_in_time(&self, writer: DeviceId, tip: Tip) -> bool {
        match self.members.last_op(writer) {
            None => true,
            Some(None) => false,
            Some(Some(last)) => {
                // If the last op that counts is here, so is all that it builds on. This is neither,
                // so it is on another branch of the log.
                let log = self.logs.get(&writer);
                let is_here = log.is_some_and(|log| log.ops.contains(&last));
                tip == last || (tip.seq < last.seq && !is_here)
            }
        }
    }

    /// The op to sign for a change made on this device.
    pub fn draft(
        &self,
        writer: DeviceId,
        wall_ms: i64,
        write: LocalWrite,
    ) -> Result<Op, DraftError> {
        let last = self.last_op(writer)?;
        if write
            .kind
            .content()
            .is_some_and(|content| self.is_purged(content))
        {
            return Err(DraftError::Purged);
        }
        let mut parents = BTreeSet::new();
        for base in &write.base {
            let version = self.versions.get(base);
            let version = version.ok_or(DraftError::UnknownVersion(*base))?;
            parents.insert(self.maker(version).0);
        }
        if parents.len() > Op::MAX_PARENTS {
            return Err(DraftError::TooManyVersions);
        }
        let mut op = Op {
            v: Op::VERSION,
            folder: self.genesis.id(),
            writer,
            seq: 1 + last.map_or(0, |tip| tip.seq),
            prev: last.map(|tip| tip.op),
            lamport: 0,
            wall_ms,
            kind: write.kind,
            parents: parents.into_iter().collect(),
            author: write.author,
            precision: write.precision,
            why: write.why,
            reference: write.reference,
        };
        op.lamport = self.lamport(&op);
        op.check()?;
        match self.place(&op) {
            Ok(()) => Ok(op),
            Err(Refused::Invalid(error)) => Err(error.into()),
            // All other ops that it names were just looked up.
            Err(Refused::Held(_)) => Err(OpError::BadRestore.into()),
        }
    }

    /// The last op of a device that can go on with its log.
    pub(crate) fn last_op(&self, writer: DeviceId) -> Result<Option<Tip>, DraftError> {
        if !self.members.is_writer(writer) {
            return Err(DraftError::NotAWriter);
        }
        let mut tips = self.logs.get(&writer).into_iter().flat_map(|log| &log.tips);
        let last = tips.next();
        if tips.next().is_some() {
            return Err(DraftError::Forked);
        }
        let mut waiting = self.held.values();
        if waiting.any(|(_, pending)| pending.op.writer == writer) || self.lacks(writer).is_some() {
            return Err(DraftError::Behind);
        }
        Ok(last.copied())
    }

    /// The versions that a write names, one for each op that made them, in the order of `base`.
    /// An op names those ops, so more versions of one op add nothing. Each is checked as for an op,
    /// so that a write in steps is refused before the first one is made.
    pub(crate) fn base(
        &self,
        kind: &OpKind,
        base: &[VersionId],
    ) -> Result<Vec<VersionId>, DraftError> {
        let mut makers = BTreeSet::new();
        let mut distinct = Vec::new();
        for id in base {
            let version = self.versions.get(id);
            let version = version.ok_or(DraftError::UnknownVersion(*id))?;
            let maker = self.maker(version).0;
            if makers.insert(maker) {
                if !self.can_build_on(kind, maker) {
                    return Err(OpError::BadParents.into());
                }
                distinct.push(*id);
            }
        }
        Ok(distinct)
    }

    /// Whether an op of this kind can name `parent`: that one made a version at a path that it
    /// changes.
    fn can_build_on(&self, kind: &OpKind, parent: OpId) -> bool {
        kind.results()
            .any(|(path, _)| self.made_at(parent, path).is_some())
    }

    /// Checks an op against the ones it builds on.
    fn place(&self, op: &Op) -> Result<(), Refused> {
        if op.folder != self.genesis.id() {
            return Err(OpError::OtherFolder.into());
        }
        // Without this, anyone could fill our disk. The ops of a reader or a removed device do not
        // count, but they are taken, since a writer may have built on them before it heard.
        if !self.members.takes_ops_of(op.writer) {
            return Err(Refused::Held(HeldReason::Unbound(op.writer)));
        }
        if let Some(missing) = op.names().find(|id| !self.ops.contains_key(id)) {
            return Err(Refused::Held(HeldReason::Missing(missing)));
        }
        if let Some(prev) = &op.prev {
            let prev = &self.ops[prev].op;
            if prev.writer != op.writer || prev.seq + 1 != op.seq {
                return Err(OpError::BrokenChain.into());
            }
        }
        if !op
            .parents
            .iter()
            .all(|parent| self.can_build_on(&op.kind, *parent))
        {
            return Err(OpError::BadParents.into());
        }
        // Without this, a plain write could pass for a merge, and be lost like one.
        if let OpKind::Merge { path, .. } = &op.kind
            && self.replaced(op, path).len() < 2
        {
            return Err(OpError::NothingToMerge.into());
        }
        if let OpKind::Restore { of, content, .. } = &op.kind
            && self.ops[of].op.kind.content() != Some(content)
        {
            return Err(OpError::BadRestore.into());
        }
        if let OpKind::Purge { path, of, content } = &op.kind {
            if op.writer != self.genesis.owner {
                return Err(OpError::NotOwner.into());
            }
            let mut results = self.ops[of].op.kind.results();
            if !results.any(|(at, put)| at == path && put == Some(content)) {
                return Err(OpError::BadPurge.into());
            }
        }
        if op.lamport != self.lamport(op) {
            return Err(OpError::BadLamport.into());
        }
        Ok(())
    }

    /// The lamport time that an op must have.
    fn lamport(&self, op: &Op) -> u64 {
        let named = op.names().filter_map(|id| self.ops.get(&id));
        1 + named.map(|named| named.op.lamport).max().unwrap_or(0)
    }

    /// The number of ops that wait for something.
    pub fn held(&self) -> usize {
        self.held.len()
    }

    /// Looks for room in the queue for an op. An op that nobody needs gives way to one that may be.
    fn make_room(&mut self, id: OpId, reason: &HeldReason, from: Option<DeviceId>) -> bool {
        let strangers = self
            .waiting
            .iter()
            .filter_map(|(reason, ops)| match reason {
                HeldReason::Unbound(_) => Some(ops.len()),
                HeldReason::Missing(_) | HeldReason::Late(_) => None,
            });
        if matches!(reason, HeldReason::Unbound(_)) && strangers.sum::<usize>() >= MAX_STRANGERS {
            return false;
        }
        let by_peer = || {
            let waiting = self.held.values();
            waiting.filter(|(_, pending)| pending.from == from).count()
        };
        if self.held() < MAX_HELD && (from.is_none() || by_peer() < MAX_HELD_PER_PEER) {
            return true;
        }
        let is_late = |reason: &HeldReason| matches!(reason, HeldReason::Late(_));
        if is_late(reason) {
            return false;
        }
        // What waits for this one is of no use without it, so it gives way as well, from the end.
        let is_needed = self.is_needed(id);
        let others = self.held.iter().filter(|(id, (reason, pending))| {
            pending.from == from && (is_needed || is_late(reason)) && !self.is_needed(**id)
        });
        let least =
            others.max_by_key(|(_, (reason, pending))| (is_late(reason), pending.op.lamport));
        let Some(least) = least.map(|(id, _)| *id) else {
            return false;
        };
        let Pending { id, op, from, .. } = self.take(&least).expect("it was just found");
        self.drop_op(id, &op, from);
        true
    }

    /// Notes that there is no room for an op.
    fn drop_op(&mut self, id: OpId, op: &Op, from: Option<DeviceId>) {
        self.crowded.extend(from);
        let tip = Tip {
            seq: op.seq,
            op: id,
        };
        self.remember_dropped(op.writer, tip, from, false);
    }

    fn remember_dropped(
        &mut self,
        writer: DeviceId,
        tip: Tip,
        from: Option<DeviceId>,
        is_newer: bool,
    ) {
        // Bounded, since anyone can make keys.
        if self.members.get(writer).is_none() && self.dropped.len() >= MAX_HELD {
            return;
        }
        let has_come = |dropped: &Dropped| self.ops.contains_key(&dropped.tip.op);
        let new = Dropped {
            tip,
            from: from.into_iter().collect(),
            is_newer,
        };
        match self.dropped.entry(writer) {
            Entry::Occupied(mut dropped) if !has_come(dropped.get()) => {
                let dropped = dropped.get_mut();
                dropped.tip = tip.max(dropped.tip);
                dropped.from.extend(new.from);
                dropped.is_newer |= is_newer;
            }
            // Those have all come since.
            Entry::Occupied(mut dropped) => {
                dropped.insert(new);
            }
            Entry::Vacant(dropped) => {
                dropped.insert(new);
            }
        }
    }

    /// The later ops of a writer that were dropped and have not come since.
    fn lacks(&self, writer: DeviceId) -> Option<&Dropped> {
        let dropped = self.dropped.get(&writer)?;
        (!self.ops.contains_key(&dropped.tip.op)).then_some(dropped)
    }

    /// Forgets the later ops of a writer that are not here yet: those that wait in the queue, and
    /// those that were dropped. If this device is the writer, it can then go on with its log, and
    /// that forks the log if they exist (decision D8).
    ///
    /// Not while a device that sent one of them `is_here`, since it has what they build on and
    /// sends them again when there is room. Nor if one is in a newer format: that one exists, and a
    /// newer program can read it.
    pub(crate) fn stop_waiting(&mut self, writer: DeviceId, is_here: impl Fn(&DeviceId) -> bool) {
        let held = self.held.values().map(|(_, pending)| pending);
        let held: Vec<_> = held.filter(|pending| pending.op.writer == writer).collect();
        let dropped = self.lacks(writer);
        let senders = held.iter().filter_map(|pending| pending.from.as_ref());
        let mut senders = senders.chain(dropped.iter().flat_map(|dropped| &dropped.from));
        if dropped.is_some_and(|dropped| dropped.is_newer) || senders.any(is_here) {
            return;
        }
        let held: Vec<_> = held.iter().map(|pending| pending.id).collect();
        self.dropped.remove(&writer);
        // There is room in the queue now.
        self.has_changed |= !held.is_empty();
        for id in held {
            self.take(&id);
        }
    }

    fn hold(&mut self, reason: HeldReason, pending: Pending) {
        self.waiting.entry(reason).or_default().insert(pending.id);
        self.held.insert(pending.id, (reason, pending));
    }

    /// Takes an op out of the queue.
    fn take(&mut self, id: &OpId) -> Option<Pending> {
        let (reason, pending) = self.held.remove(id)?;
        if let Entry::Occupied(mut waiting) = self.waiting.entry(reason) {
            waiting.get_mut().remove(id);
            if waiting.get().is_empty() {
                waiting.remove();
            }
        }
        Some(pending)
    }

    fn release(&mut self, reason: &HeldReason) -> Vec<Pending> {
        let ids = self.waiting.remove(reason).unwrap_or_default();
        let ops = ids.iter().filter_map(|id| self.held.remove(id));
        ops.map(|(_, pending)| pending).collect()
    }

    /// Applies ops, and then the ones that were waiting for them.
    fn apply_all(&mut self, mut ready: VecDeque<Pending>, changes: &mut Changes) {
        while let Some(pending) = ready.pop_front() {
            match self.place(&pending.op) {
                Ok(()) => {
                    ready.extend(self.release(&HeldReason::Missing(pending.id)));
                    let mut paths = self.apply(pending.id, pending.op, pending.sig);
                    changes.paths.append(&mut paths);
                    changes.ops.extend(self.signed(&pending.id));
                }
                // There is room in the queue, since this op has just left it.
                Err(Refused::Held(reason)) => {
                    self.hold(reason, pending);
                    // Whoever wrote it did not know yet that the other one could no longer write.
                    if let HeldReason::Missing(id) = reason
                        && let Some((HeldReason::Late(_), _)) = self.held.get(&id)
                    {
                        ready.extend(self.take(&id));
                    }
                }
                // It waited for an op that it cannot build on. It is refused if it comes again.
                Err(Refused::Invalid(_)) => {}
            }
        }
    }

    /// Adds an op that fits. Returns the paths that changed.
    fn apply(&mut self, id: OpId, op: Op, sig: [u8; 64]) -> BTreeSet<RelPath> {
        let (writer, tip) = (
            op.writer,
            Tip {
                seq: op.seq,
                op: id,
            },
        );
        let counts = self.is_in_time(writer, tip);
        let log = self.logs.entry(writer).or_default();
        if let Some(op) = op.prev {
            let seq = tip.seq - 1;
            log.tips.remove(&Tip { seq, op });
        }
        log.tips.insert(tip);
        log.ops.insert(tip);

        if !counts {
            self.void.insert(id);
        }

        let versions: Vec<_> = op
            .kind
            .results()
            .map(|(path, content)| self.version_after(id, &op, path, content))
            .collect();
        let mut made = Made::Empty;
        for version in &versions {
            made.push(version.id);
        }
        if let OpKind::Purge { path, of, content } = &op.kind {
            if let Some(version) = self.made_at(*of, path) {
                made.push(version);
            }
            let ops = self.purged.entry(blobs(content)).or_default();
            ops.insert(id);
        }
        let mut paths: BTreeSet<_> = versions.iter().map(|v| v.path.clone()).collect();
        self.ops.insert(id, KnownOp { op, sig, made });
        for version in versions {
            self.add_version(id, version, counts);
        }
        // Now we know which branch of the log counts.
        if self.members.last_op(writer) == Some(Some(tip)) {
            paths.append(&mut self.recount(writer));
        }
        paths
    }

    /// The versions at `path` that `op` replaces.
    fn replaced(&self, op: &Op, path: &RelPath) -> BTreeSet<VersionId> {
        let parents = op.parents.iter();
        parents.filter_map(|op| self.made_at(*op, path)).collect()
    }

    /// The version that `op` leaves at `path`.
    fn version_after(
        &self,
        id: OpId,
        op: &Op,
        path: &RelPath,
        content: Option<&Content>,
    ) -> Version {
        let parents: Vec<_> = self.replaced(op, path).into_iter().collect();
        let depths = parents.iter().map(|parent| self.versions[parent].depth);
        let orders = parents.iter().map(|parent| self.versions[parent].order.0);
        let (by, order) = match op.kind {
            OpKind::Merge { .. } => {
                let latest = orders.max().unwrap_or(0);
                (None, (latest + 1, DeviceId([0; 32])))
            }
            _ => (Some(id), (op.lamport, op.writer)),
        };
        Version {
            id: VersionId::of(path, content, &parents, by),
            path: path.clone(),
            content: content.copied(),
            depth: 1 + depths.max().unwrap_or(0),
            order,
            parents,
            ops: TinySet::new(),
        }
    }

    /// The versions that an op replaced, at every path that it changed.
    pub(crate) fn replaced_by_op(&self, id: &OpId) -> BTreeSet<VersionId> {
        let op = &self.ops[id].op;
        let paths = op.kind.results().map(|(path, _)| path);
        paths.flat_map(|path| self.replaced(op, path)).collect()
    }

    /// The version that an op made at `path`, if it changed that path.
    fn made_at(&self, op: OpId, path: &RelPath) -> Option<VersionId> {
        let KnownOp { op, made, .. } = &self.ops[&op];
        let mut made = op.kind.results().zip(made.iter());
        made.find_map(|((changed, _), version)| (changed == path).then_some(*version))
    }

    fn add_version(&mut self, op: OpId, version: Version, counts: bool) {
        let (id, path) = (version.id, version.path.clone());
        for parent in &version.parents {
            self.replaced_by.entry(*parent).or_default().insert(op);
        }
        let is_new = !self.versions.contains_key(&id);
        let counted = !is_new && self.counts(&id);
        self.versions.entry(id).or_insert(version).ops.insert(op);
        let state = self.paths.entry(path.clone()).or_default();
        state.versions.insert(id);
        if !counts || counted {
            return;
        }
        if !is_new {
            return self.find_heads(&path);
        }
        // The common case, without a look at the whole history: nothing builds on the new version
        // yet, so it is a head. The heads that it builds on no longer are.
        let mut heads = std::mem::take(&mut state.heads);
        let mut covered = self.versions[&id].parents.clone();
        let mut seen = BTreeSet::new();
        while let Some(version) = covered.pop() {
            if !heads.remove(&version) && !self.counts(&version) && seen.insert(version) {
                covered.extend(&self.versions[&version].parents);
            }
        }
        heads.insert(id);
        self.paths.entry(path).or_default().heads = heads;
    }

    /// Whether any op that made this version counts.
    pub(crate) fn counts(&self, version: &VersionId) -> bool {
        let ops = &self.versions[version].ops;
        ops.iter().any(|op| !self.is_void(op))
    }

    /// Whether an op does not count, since its device could no longer write.
    pub(crate) fn is_void(&self, op: &OpId) -> bool {
        self.void.contains(op)
    }

    /// Works out the heads of a path from all its versions.
    fn find_heads(&mut self, path: &RelPath) {
        let Some(state) = self.paths.get(path) else {
            return;
        };
        let mut versions: Vec<_> = state.versions.iter().map(|id| &self.versions[id]).collect();
        // Children before parents.
        versions.sort_by_key(|version| Reverse(version.depth));
        let (mut heads, mut covered) = (TinySet::new(), BTreeSet::<VersionId>::new());
        for version in versions {
            let (counts, is_covered) = (self.counts(&version.id), covered.contains(&version.id));
            if counts && !is_covered {
                heads.insert(version.id);
            }
            if counts || is_covered {
                covered.extend(&version.parents);
            }
        }
        self.paths.entry(path.clone()).or_default().heads = heads;
    }

    /// Works out which ops of a device count: all of a writer's, and of a device that can no
    /// longer write, those up to its last op that counts. Returns the paths that changed.
    fn recount(&mut self, writer: DeviceId) -> BTreeSet<RelPath> {
        let Some(log) = self.logs.get(&writer) else {
            return BTreeSet::new();
        };
        let last = self.members.last_op(writer);
        // The branch of the log that ends with the last op that counts, if we have that op.
        let mut branch = BTreeSet::new();
        let last_here = last.flatten().filter(|last| log.ops.contains(last));
        let mut next = last_here.map(|tip| tip.op);
        while let Some(op) = next {
            branch.insert(op);
            next = self.ops[&op].op.prev;
        }
        let mut changed = Vec::new();
        for tip in &log.ops {
            let counts = match last {
                None => true,
                Some(Some(last)) if branch.is_empty() => tip.seq < last.seq,
                Some(_) => branch.contains(&tip.op),
            };
            let differs = match counts {
                true => self.void.remove(&tip.op),
                false => self.void.insert(tip.op),
            };
            if differs {
                changed.push(tip.op);
            }
        }

        let kinds = changed.iter().map(|op| &self.ops[op].op.kind);
        let paths: BTreeSet<_> = kinds
            .flat_map(OpKind::results)
            .map(|(path, _)| path.clone())
            .collect();
        for path in &paths {
            self.find_heads(path);
        }
        paths
    }

    pub(crate) fn ops(&self) -> impl Iterator<Item = OpId> {
        self.ops.keys().copied()
    }

    pub fn op_count(&self) -> usize {
        self.ops.len()
    }

    /// The version that an op left at the last path that it changed. For a move, that is the new one.
    ///
    /// Panics if the op is not here.
    pub fn made(&self, id: &OpId) -> VersionId {
        *self.ops[id].made.last().expect("every op makes a version")
    }

    pub fn op(&self, id: &OpId) -> Option<&Op> {
        self.ops.get(id).map(|known| &known.op)
    }

    /// Whether a head anywhere in the folder has this content, whatever its executable bit.
    pub fn is_shown(&self, content: &Content) -> bool {
        let content = blobs(content);
        let heads = self.paths.values().flat_map(|state| &state.heads);
        heads
            .filter_map(|id| self.versions[id].content.as_ref())
            .any(|it| blobs(it) == content)
    }

    /// Whether the owner purged this content (spec §4.8).
    pub fn is_purged(&self, content: &Content) -> bool {
        self.purged.contains_key(&blobs(content))
    }

    /// The purged contents, without the executable bit, and the ops that purged each.
    pub fn purged(&self) -> &BTreeMap<Content, BTreeSet<OpId>> {
        &self.purged
    }

    /// Whether a device keeps the content of this version, if it keeps all content that was replaced
    /// at `cutoff` (milliseconds since 1970) or later. With `None`, it keeps all content.
    ///
    /// The content of every head is kept, and the content of no purged version, nor of one that only
    /// ops that do not count made. A version counts as replaced at the latest wall time of the ops
    /// that count and build on it, as their writers' clocks had it, but never before the op that
    /// made it. So no clock that is behind can make a version go sooner than another device's op
    /// replaced it, or than its own writer wrote it.
    pub fn is_kept(&self, version: &Version, cutoff: Option<i64>) -> bool {
        let Some(content) = &version.content else {
            return false;
        };
        if self.is_purged(content) || !self.counts(&version.id) {
            return false;
        }
        let Some(cutoff) = cutoff else {
            return true;
        };
        let is_head = |state: &PathState| state.heads.contains(&version.id);
        self.replaced_at(version) >= cutoff || self.paths.get(&version.path).is_some_and(is_head)
    }

    /// When a version that counts was replaced, for retention (see [`is_kept`](Self::is_kept)).
    ///
    /// An op that does not count replaced nothing, but the ops that count and build on what it made
    /// did: so a version that a removed device changed goes with the change that came after it.
    fn replaced_at(&self, version: &Version) -> i64 {
        let wall = |op: &OpId| self.ops[op].op.wall_ms;
        let made = version.ops.iter().filter(|op| !self.is_void(op));
        let mut at = made.map(wall).max().unwrap_or(i64::MAX);
        let (mut next, mut seen) = (vec![version.id], BTreeSet::new());
        while let Some(id) = next.pop() {
            for op in self.replaced_by.get(&id).into_iter().flatten() {
                if !self.is_void(op) {
                    at = at.max(wall(op));
                } else if let Some(child) = self.made_at(*op, &version.path)
                    && seen.insert(child)
                {
                    next.push(child);
                }
            }
        }
        at
    }

    /// The contents of all versions that a device keeps, without the executable bit (see
    /// [`is_kept`](Self::is_kept)).
    pub fn kept(&self, cutoff: Option<i64>) -> BTreeSet<Content> {
        self.kept_by_path(cutoff).into_iter().collect()
    }

    /// The same, each once, path by path, so that the versions of a file come together.
    pub fn kept_by_path(&self, cutoff: Option<i64>) -> Vec<Content> {
        let (mut seen, mut kept) = (BTreeSet::new(), Vec::new());
        for state in self.paths.values() {
            for version in state.versions.iter().map(|id| &self.versions[id]) {
                if self.is_kept(version, cutoff)
                    && let Some(content) = version.content.as_ref().map(blobs)
                    && seen.insert(content)
                {
                    kept.push(content);
                }
            }
        }
        kept
    }

    /// The op as it was signed, to store it or to send it.
    pub fn signed(&self, id: &OpId) -> Option<SignedOp> {
        let KnownOp { op, sig, .. } = self.ops.get(id)?;
        // An op has only one encoding, or it would have been refused.
        let body = encode(op).into();
        Some(SignedOp { body, sig: *sig })
    }

    pub fn version(&self, id: &VersionId) -> Option<&Version> {
        self.versions.get(id)
    }

    /// The versions at a path that nothing has replaced yet, the winner first. More than one means
    /// that people wrote at the same time. A head can be a deletion.
    pub fn heads(&self, path: &RelPath) -> Vec<&Version> {
        match self.paths.get(path) {
            Some(state) => self.ranked(state),
            None => Vec::new(),
        }
    }

    pub(crate) fn ranked(&self, state: &PathState) -> Vec<&Version> {
        let mut heads: Vec<_> = state.heads.iter().map(|id| &self.versions[id]).collect();
        heads.sort_by_cached_key(|version| Reverse(self.rank(version)));
        heads
    }

    /// The order in which versions win: lamport time, writer, id.
    pub(crate) fn rank(&self, version: &Version) -> (u64, DeviceId, VersionId) {
        let (_, op) = self.maker(version);
        (op.lamport, op.writer, version.id)
    }

    /// The op that stands for a version if several devices did the same merge: the highest that
    /// counts.
    pub fn maker(&self, version: &Version) -> (OpId, &Op) {
        let ops = version.ops.iter().map(|id| (*id, &self.ops[id].op));
        ops.max_by_key(|(id, op)| (!self.void.contains(id), op.lamport, op.writer, *id))
            .expect("every version was made by an op")
    }

    /// The nearest version that both build on, to merge against. The same on every peer, also when
    /// there are several to choose from.
    pub fn merge_base(&self, a: &VersionId, b: &VersionId) -> Option<VersionId> {
        // Walks down from both, deepest first. All that builds on a version is visited before it.
        let mut next = BTreeMap::new();
        for (id, side) in [(a, [true, false]), (b, [false, true])] {
            visit(&mut next, self.versions.get(id)?, side);
        }
        while let Some(((_, id), sides)) = next.pop_last() {
            if sides == [true, true] {
                return Some(id);
            }
            for parent in &self.versions[&id].parents {
                visit(&mut next, &self.versions[parent], sides);
            }
        }
        None
    }

    /// The last op of every writer. A writer has several if its log has forked.
    pub fn frontier(&self) -> BTreeMap<DeviceId, Vec<Tip>> {
        let tips = |log: &Log| log.tips.iter().copied().collect();
        self.logs.iter().map(|(id, log)| (*id, tips(log))).collect()
    }

    /// The ops by `writer` that a peer does not have, if `theirs` are the last ones it has.
    ///
    /// `None` if one of these is later than all that we have. Then the log of the peer goes on from
    /// ours, and it lacks nothing, or the log has forked. Only the peer can tell the two apart, and
    /// either way it has ops that we lack. Ask again when they are here, even if they wait.
    ///
    /// If the log has forked, some of the ops can be ones that the peer has.
    pub fn lacking(&self, writer: DeviceId, theirs: &[Tip]) -> Option<Vec<OpId>> {
        let log = self.logs.get(&writer);
        let last = log.and_then(|log| log.ops.last()).map_or(0, |tip| tip.seq);
        let mut has = BTreeSet::new();
        for tip in theirs {
            let mut next = Some(*tip);
            // What waits here may wait for an op that only we can tell the peer about.
            while let Some((_, waiting)) = next.and_then(|tip| self.held.get(&tip.op)) {
                let seq = waiting.op.seq.saturating_sub(1);
                next = waiting.op.prev.map(|op| Tip { seq, op });
            }
            if next.is_some_and(|tip| tip.seq > last) {
                return None;
            }
            has.extend(next.map(|tip| tip.op));
        }
        let mut lacking = BTreeSet::new();
        for tip in log.iter().flat_map(|log| &log.tips) {
            let mut next = Some(tip.op);
            while let Some(op) = next.filter(|op| !has.contains(op) && lacking.insert(*op)) {
                next = self.ops[&op].op.prev;
            }
        }
        Some(lacking.into_iter().collect())
    }

    /// The entry of one op in the history of the path where it left its last version, as
    /// [`history`](Self::history) has it, without walking that history.
    pub fn entry(&self, id: &OpId) -> Option<LogEntry<'_>> {
        let KnownOp { op, made, .. } = self.ops.get(id)?;
        let version = self.versions.get(made.last()?)?;
        Some(LogEntry {
            id: *id,
            op,
            version,
            verified: self.members.vouches_for(op.writer, &op.author),
            counts: !self.void.contains(id),
        })
    }

    /// Every op that is here, each after the ops that it names: by lamport time, then writer and id,
    /// as [`history`](Self::history) orders a file's, oldest first. The same on every peer that has
    /// the same ops, whatever order they came in.
    pub fn in_order(&self) -> Vec<LogEntry<'_>> {
        let mut entries: Vec<_> = self.ops.keys().filter_map(|id| self.entry(id)).collect();
        entries.sort_by_key(|entry| (entry.op.lamport, entry.op.writer, entry.id));
        entries
    }

    /// Everything that happened to a file, latest first. Follows the file back through moves.
    pub fn history(&self, path: &RelPath) -> Vec<LogEntry<'_>> {
        let versions = self.paths.get(path).map(|state| &state.versions);
        let mut next: Vec<_> = versions.into_iter().flatten().copied().collect();
        let (mut seen, mut entries) = (BTreeSet::new(), Vec::new());
        while let Some(id) = next.pop() {
            if !seen.insert(id) {
                continue;
            }
            let version = &self.versions[&id];
            next.extend(&version.parents);
            for id in &version.ops {
                let op = &self.ops[id].op;
                if let OpKind::Move { from, to, .. } = &op.kind
                    && *to == version.path
                {
                    next.extend(op.parents.iter().filter_map(|op| self.made_at(*op, from)));
                }
                entries.push(LogEntry {
                    id: *id,
                    op,
                    version,
                    verified: self.members.vouches_for(op.writer, &op.author),
                    counts: !self.void.contains(id),
                });
            }
        }
        // A purge stays in the history of the file, with the version that it purged.
        for id in self.purged.values().flatten() {
            let known = &self.ops[id];
            if let Some(version) = known.made.iter().find(|version| seen.contains(*version)) {
                entries.push(LogEntry {
                    id: *id,
                    op: &known.op,
                    version: &self.versions[version],
                    verified: self.members.vouches_for(known.op.writer, &known.op.author),
                    counts: !self.void.contains(id),
                });
            }
        }
        entries.sort_by_key(|entry| Reverse((entry.op.lamport, entry.op.writer, entry.id)));
        entries
    }

    /// A hash of everything that peers must agree on. Ops that wait are not part of it.
    pub fn digest(&self) -> Hash {
        let ids = |versions: Vec<&Version>| -> Vec<_> { versions.iter().map(|v| v.id).collect() };
        let heads = self.paths.iter();
        let heads: Vec<_> = heads.map(|(path, s)| (path, ids(self.ranked(s)))).collect();
        let ops: Vec<_> = self.ops.keys().collect();
        let record = (
            self.genesis.id(),
            &self.members,
            ops,
            &self.void,
            heads,
            self.tree_ref(),
        );
        Hash::of_record("mylla 2026-12-14 state", &encode(&record))
    }
}

/// Versions to visit, by depth, and which of two versions build on them.
type Visits = BTreeMap<(u64, VersionId), [bool; 2]>;

fn visit(next: &mut Visits, version: &Version, sides: [bool; 2]) {
    let visited = next.entry((version.depth, version.id)).or_default();
    *visited = [visited[0] || sides[0], visited[1] || sides[1]];
}
