//! What a device does with a folder: what to store, what to tell whom, and what to fetch.
//!
//! The engine is told what happened and answers with what to do. It never waits and has no clock,
//! network or threads, so the simulation can run the same code as the daemon (decision D1).

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::{
    chunk::{Content, ContentError},
    files::{FileSystem, Files, FilesChange},
    id::{DeviceId, OpId, VersionId},
    member::MemberSet,
    op::{DeviceKey, Op, OpStore, SignedOp, Tip},
    path::RelPath,
    proto::{Frontier, MAX_MSG, Msg, Priority},
    state::{Admit, Changes, DraftError, FolderState, LocalWrite},
};

/// The most ops in one message. It bounds the time that one step takes.
pub const MAX_OPS: usize = 256;
/// A message is full when its ops are longer than this. One more op always fits, and so do the
/// lengths that go before each op.
const FULL: usize = MAX_MSG / 2;
const _: () = assert!(FULL + Op::MAX_LEN + 64 + MAX_OPS * 8 < MAX_MSG);
/// How many messages with ops can be on their way to a peer.
pub const WINDOW: u32 = 4;
/// The most branches of one forked log that we tell a peer about. If there are more, some of its
/// ops are sent again.
const MAX_TIPS: usize = 16;
/// A file up to this size goes before larger ones.
pub const SMALL: u64 = 1024 * 1024;

/// When to fetch content, after the ops (spec §4.2): small files first, then files that someone
/// waits for (`is_asked`), then the large files that a head shows (`is_shown`), then older
/// versions. So a 2 KB note never waits behind a large file that someone wants. Among the small
/// files, one that someone waits for goes first, also an older version.
pub fn priority(content: &Content, is_shown: bool, is_asked: bool) -> Priority {
    let is_small = content.size <= SMALL;
    match () {
        () if is_small && is_asked => Priority::AskedSmall,
        () if is_small && is_shown => Priority::Small,
        () if is_asked => Priority::Asked,
        () if is_shown => Priority::Large,
        () => Priority::Old,
    }
}

/// The wait before content is asked for again, in milliseconds. It doubles up to the longest.
const FIRST_RETRY: u64 = 100;
const LAST_RETRY: u64 = 30_000;
/// The longest wait for an older version. Maybe nobody has it any more.
const LAST_RETRY_OLD: u64 = 60 * 60 * 1000;

/// How many contents by one device are fetched at a time, whoever sends them. If nobody does, only
/// the files of that device have to wait.
pub const fn at_a_time(priority: Priority) -> usize {
    match priority {
        Priority::Old => 4,
        Priority::Large => 2,
        Priority::Small | Priority::Asked | Priority::AskedSmall => 16,
    }
}

/// A stream to a peer about this folder. The caller numbers them, and never uses a number twice.
///
/// There can be two to the same device for a while: if both connect at once, or if one has lost the
/// connection and the other has not noticed. They know nothing of each other, and that is fine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Link(pub u64);

#[derive(Debug)]
pub enum Event {
    /// There is a stream to this device.
    Up(Link, DeviceId),
    Down(Link),
    Msg(Link, Msg),
    /// What we learned about members. Whoever did has checked that it is allowed.
    Members(MemberSet),
    /// How an [`Effect::Fetch`] went.
    Fetched(Content, Fetched),
    /// The time of [`Engine::wake_at`] has come.
    Tick,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fetched {
    All,
    /// Not all of it, but more than before.
    Some,
    Nothing,
    /// Its record is wrong: its tree or its chunks cannot be the file's. No copy of its blobs helps,
    /// so it is not asked for again until the next start.
    Bad(ContentError),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Effect {
    Send(Link, Msg),
    /// End the stream. There is no [`Event::Down`] for it.
    Close(Link),
    /// Get what is missing of this content, if anything is, from the peers that are
    /// [`ready`](Engine::ready), also from those that come later. Say how it went with
    /// [`Event::Fetched`].
    ///
    /// If it is on its way already, it has become more urgent. Start again, and say nothing about
    /// the first try.
    Fetch {
        content: Content,
        /// [`Old`](Priority::Old) if no file has this content any more.
        priority: Priority,
        /// Who wrote it, and so has it. The others may still be getting it themselves.
        writers: BTreeSet<DeviceId>,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum WriteError<E> {
    #[error(transparent)]
    Draft(#[from] DraftError),
    /// As for [`Engine::step`], the engine is of no more use.
    #[error("cannot store the op: {0}")]
    Store(E),
}

pub struct Engine<S> {
    pub(crate) state: FolderState,
    pub(crate) store: S,
    pub(crate) key: DeviceKey,
    /// What is on disk.
    pub(crate) files: Files,
    pub(crate) file_system: FileSystem,
    pub(crate) refused: BTreeMap<RelPath, DraftError>,
    /// The versions that a program could not put together. We find out again after a restart.
    pub(crate) conflicts: BTreeSet<Vec<VersionId>>,
    /// Content that was replaced before this wall time is not kept (spec §4.8). `None` keeps all.
    cutoff: Option<i64>,
    /// The person and agent that this device's changes on disk and merges are made by, if the
    /// caller has said. Else the names that the device was bound to.
    pub(crate) writes_as: Option<(String, String)>,
    peers: BTreeMap<Link, Peer>,
    /// The devices that have told us what they have, since the start.
    heard: BTreeSet<DeviceId>,
    /// What each of them told us the last time, also if that link is gone.
    told: BTreeMap<DeviceId, Frontier>,
    /// The last ops of ours that devices had when their links went down, if we lack some of them.
    claims: BTreeMap<DeviceId, Vec<Tip>>,
    contents: BTreeMap<Content, Arrival>,
    turns: BTreeMap<Turn, Turns>,
    /// What the caller is fetching, and the turn that each takes.
    running: BTreeMap<Content, Turn>,
    /// When to ask for content again. At most one time for each, the one in [`Wanted::retry`].
    retries: BTreeSet<(u64, Content)>,
    /// Content whose last try came while no peer was there to ask. It is asked for again when one
    /// comes, and when other content comes: files share chunks, so it may be all here then.
    alone: BTreeSet<Content>,
    effects: Vec<Effect>,
}

/// The other end of a link.
struct Peer {
    device: DeviceId,
    /// Whether it has told us what it has.
    ready: bool,
    /// The ops to send, by lamport time: an op has a higher one than all that it builds on.
    todo: BTreeSet<(u64, OpId)>,
    /// The messages with ops that it is not done with.
    unacked: u32,
    /// The last ops that it has, for the writers of which we cannot tell yet what it lacks.
    ahead: Frontier,
}

/// Whether the blobs of some content are here.
enum Arrival {
    Here,
    Wanted(Wanted),
    /// Its record is wrong, so it can never be put together. Only after a start is it looked at
    /// again.
    Bad(ContentError),
    /// It is not kept: no head has it, and its versions were replaced before the cutoff, or it was
    /// purged. It is neither fetched nor counted as here.
    Gone,
}

#[derive(Default)]
struct Wanted {
    /// The files that have this content now, as far as we know. Some may have moved on. If there are
    /// none, it is only for the history.
    paths: BTreeSet<RelPath>,
    /// The ops that brought it.
    ops: BTreeSet<OpId>,
    /// The queue in which it waits for its turn.
    queued: Option<Turn>,
    /// The wait after the last try.
    wait: u64,
    /// When it is asked for again, if it does not wait for its turn or a peer.
    retry: Option<u64>,
}

/// What waits for each other: the contents by one device with the same priority.
type Turn = (DeviceId, Priority);

#[derive(Default)]
struct Turns {
    running: usize,
    /// What is next. Some of these may have moved to another queue since.
    queue: VecDeque<Content>,
}

impl<S: OpStore> Engine<S> {
    /// Goes on with a folder as it was stored. `state` and `files` are what `store` has.
    pub fn new(state: FolderState, files: Files, store: S, key: DeviceKey) -> Self {
        let mut engine = Self {
            state,
            store,
            key,
            files,
            file_system: FileSystem::default(),
            refused: BTreeMap::new(),
            conflicts: BTreeSet::new(),
            cutoff: None,
            writes_as: None,
            peers: BTreeMap::new(),
            heard: BTreeSet::new(),
            told: BTreeMap::new(),
            claims: BTreeMap::new(),
            contents: BTreeMap::new(),
            turns: BTreeMap::new(),
            running: BTreeMap::new(),
            retries: BTreeSet::new(),
            alone: BTreeSet::new(),
            effects: Vec::new(),
        };
        // A crash may have cost us some blobs, so look at all of them. This is for the first tick.
        let paths = engine.state.paths.keys().cloned().collect();
        for content in engine.want(paths, engine.state.ops().collect()) {
            engine.retry(content, Some(0));
        }
        engine
    }

    /// The same as [`set_cutoff`](Self::set_cutoff), for a folder that was just loaded: nothing is
    /// fetched before the first step, and then only what is kept.
    pub fn with_cutoff(mut self, cutoff: Option<i64>) -> Self {
        self.cutoff = cutoff;
        self
    }

    /// Who this device's changes on disk and merges are made by from now on: the person and agent
    /// that the program runs as. Whether they are verified is for the bindings to say, as for any op.
    pub fn write_as(&mut self, person: String, agent: String) {
        self.writes_as = Some((person, agent));
    }

    pub fn state(&self) -> &FolderState {
        &self.state
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Whether all other members have told us what they have since the start. If this device went
    /// back to a backup, only they can know, and maybe only one of them does. So wait a moment for
    /// this before the first write (decision D8).
    pub fn has_heard_from_all(&self) -> bool {
        let me = self.key.id();
        let mut members = self.state.members().devices();
        members.all(|device| device == me || self.heard.contains(&device))
    }

    /// Whether another device has told us what it has since the start. It sends what it knows of
    /// the members at the same time.
    pub fn has_heard_from_another(&self) -> bool {
        let me = self.key.id();
        self.heard.iter().any(|device| *device != me)
    }

    /// Whether we have all ops that the members have told us of. A device that joins with files
    /// should wait for this before it looks at them, or old ones can look like new ones. Ops that a
    /// member told us of on a link that is gone are still to come.
    pub fn is_caught_up(&self) -> bool {
        let members = self.state.members();
        let told = self.told.iter();
        let mut told = told.filter(|(device, _)| members.is_member(**device));
        let has =
            |(writer, tips): (&DeviceId, &Vec<Tip>)| self.state.lacking(*writer, tips).is_some();
        self.has_heard_from_all() && told.all(|(_, frontier)| frontier.iter().all(has))
    }

    /// The connected devices that have been sent every op that this device has, and have taken
    /// them. Their content may still be on its way.
    pub fn shared_with(&self) -> BTreeSet<DeviceId> {
        let peers = self.peers.values();
        let done = peers.filter(|peer| peer.ready && peer.todo.is_empty() && peer.unacked == 0);
        done.map(|peer| peer.device).collect()
    }

    /// How many streams to peers there are.
    pub fn links(&self) -> usize {
        self.peers.len()
    }

    /// The peers that have told us what they have. One that does not share the folder with us ends
    /// the stream instead.
    pub fn ready(&self) -> BTreeMap<Link, DeviceId> {
        let ready = self.peers.iter().filter(|(_, peer)| peer.ready);
        ready.map(|(link, peer)| (*link, peer.device)).collect()
    }

    /// Whether all of some content is here. Only known for what an op has brought.
    pub fn has(&self, content: &Content) -> bool {
        matches!(self.contents.get(&blobs(content)), Some(Arrival::Here))
    }

    /// Whether an op has brought this content, be it here or not. A temporary file that has it is one
    /// that we wrote, or someone's change that is in the history. So it can be removed.
    pub fn knows(&self, content: &Content) -> bool {
        self.contents.contains_key(&blobs(content))
    }

    /// The op of `writer` that a removal names as its last one that counts: its newest op here
    /// whose content is here too, or no longer kept, so that the others can fetch the newest change
    /// that counts from this device. An older op whose content is not here still counts, and if
    /// only the removed device had that content, it is lost. `None` if no op of it is here, or none
    /// whose content is.
    pub fn last_here(&self, writer: DeviceId) -> Option<Tip> {
        let kept = self.kept();
        let tips = self.state.frontier().remove(&writer)?;
        let mut next = tips.into_iter().max();
        while let Some(tip) = next {
            let op = self.state.op(&tip.op)?;
            let content = op.kind.content().map(blobs);
            if content.is_none_or(|content| self.has(&content) || !kept.contains(&content)) {
                return Some(tip);
            }
            let seq = tip.seq.saturating_sub(1);
            next = op.prev.map(|op| Tip { seq, op });
        }
        None
    }

    /// Keeps only the content that was replaced at `cutoff` or later, in milliseconds since 1970,
    /// and the content of every head (spec §4.8). With `None`, all content. What is no longer kept
    /// is not fetched, and a garbage collection of the store may take it away. What is kept again
    /// is fetched again, if a peer still has it.
    pub fn set_cutoff(&mut self, cutoff: Option<i64>) -> Vec<Effect> {
        self.cutoff = cutoff;
        let kept = self.state.kept(cutoff);
        let mut again = Vec::new();
        for (content, arrival) in &mut self.contents {
            match arrival {
                Arrival::Here | Arrival::Wanted(_) if !kept.contains(content) => {
                    again.push(*content);
                }
                Arrival::Gone if kept.contains(content) => {
                    *arrival = Arrival::Wanted(Wanted::default());
                    again.push(*content);
                }
                _ => {}
            }
        }
        let paths = self.state.paths.keys().cloned().collect();
        let ops = self.state.ops().collect();
        again.extend(self.want(paths, ops));
        for content in again {
            match kept.contains(&content) {
                true => self.ask_for(content),
                false => self.collect(content),
            }
        }
        self.finish()
    }

    /// The content that this device keeps and has, path by path (see
    /// [`set_cutoff`](Self::set_cutoff)).
    pub fn kept_here(&self) -> Vec<Content> {
        let mut kept = self.state.kept_by_path(self.cutoff);
        kept.retain(|content| matches!(self.contents.get(content), Some(Arrival::Here)));
        kept
    }

    /// The content that this device keeps, whether it has it or not.
    pub fn kept(&self) -> BTreeSet<Content> {
        self.state.kept(self.cutoff)
    }

    /// Whether the content of this version is gone from this device for good, or until a peer has it
    /// again: no version that the device keeps has it, since each was replaced before the cutoff, or
    /// it was purged. Not for a version that only ops that do not count made, whose content no
    /// device fetches in the first place. `kept` is what [`kept`](Self::kept) says, which takes a
    /// look at every version, so ask once for many.
    pub fn is_collected(&self, version: &crate::state::Version, kept: &BTreeSet<Content>) -> bool {
        let content = version.content.as_ref().map(blobs);
        content.is_some_and(|content| !kept.contains(&content)) && self.state.counts(&version.id)
    }

    /// Notes that some content is not kept.
    fn collect(&mut self, content: Content) {
        self.retry(content, None);
        if let Some(arrival) = self.contents.get_mut(&content) {
            *arrival = Arrival::Gone;
        }
    }

    /// Notes that some content can never be put together, since its record is wrong. It is neither
    /// here nor asked for until the next start, so it is not written to disk either.
    pub fn mark_bad(&mut self, content: &Content, error: ContentError) {
        let content = blobs(content);
        if self.contents.contains_key(&content) {
            self.retry(content, None);
            self.contents.insert(content, Arrival::Bad(error));
        }
    }

    /// The files whose newest version can never be put together, and why. Only a new version mends
    /// that, so the files are not in sync.
    pub fn bad(&self) -> BTreeMap<RelPath, ContentError> {
        let is_bad = |arrival: &Arrival| matches!(arrival, Arrival::Bad(_));
        if !self.contents.values().any(is_bad) {
            return BTreeMap::new();
        }
        let mut bad = BTreeMap::new();
        for path in self.state.paths.keys() {
            for head in self.state.heads(path) {
                let arrival = head.content.and_then(|it| self.contents.get(&blobs(&it)));
                if let Some(Arrival::Bad(error)) = arrival {
                    bad.insert(path.clone(), *error);
                }
            }
        }
        bad
    }

    /// How many contents should be in the folder and are not here yet.
    pub fn wanted(&self) -> usize {
        self.count(|wanted| !wanted.paths.is_empty())
    }

    /// How many contents of older versions are not here yet.
    pub fn wanted_for_history(&self) -> usize {
        self.count(|wanted| wanted.paths.is_empty())
    }

    fn count(&self, filter: impl Fn(&Wanted) -> bool) -> usize {
        let is_counted =
            |arrival: &&Arrival| matches!(arrival, Arrival::Wanted(wanted) if filter(wanted));
        self.contents.values().filter(is_counted).count()
    }

    /// When the engine wants an [`Event::Tick`], on the clock of [`step`](Self::step).
    pub fn wake_at(&self) -> Option<u64> {
        self.retries.first().map(|(at, _)| *at)
    }

    /// Tells the engine what happened. All ops that the effects give away are stored before this
    /// returns (decision D8).
    ///
    /// `now_ms` is from any clock that only goes forward.
    ///
    /// After an error, throw the engine away and make a new one from the store.
    pub fn step(&mut self, now_ms: u64, event: Event) -> Result<Vec<Effect>, S::Error> {
        match event {
            Event::Up(link, device) => self.up(link, device),
            Event::Down(link) => self.down(link),
            Event::Msg(link, Msg::Have(theirs)) => self.have(link, theirs),
            Event::Msg(link, Msg::Ops(ops)) => self.ops(link, ops)?,
            Event::Msg(link, Msg::Ack) => {
                if let Some(peer) = self.peers.get_mut(&link) {
                    peer.unacked = peer.unacked.saturating_sub(1);
                }
            }
            // For whoever runs the engine: members come with `Event::Members`.
            Event::Msg(_, Msg::Records(_)) => {}
            Event::Members(members) => self.members(members)?,
            Event::Fetched(content, result) => self.fetched(now_ms, content, result),
            Event::Tick => {
                while let Some((at, content)) = self.retries.first().copied()
                    && at <= now_ms
                {
                    self.retries.pop_first();
                    if let Some(Arrival::Wanted(wanted)) = self.contents.get_mut(&content) {
                        wanted.retry = None;
                    }
                    self.ask_for(content);
                }
            }
        }
        self.ask_again();
        Ok(self.finish())
    }

    /// Makes an op of a change on this device. The content has to be in the content store already.
    ///
    /// A version that the base names more than once, or another version of the same op, adds
    /// nothing. If the base names more than [`Op::MAX_PARENTS`] ops, the change is made
    /// [`in_steps`]. Returns the last op.
    pub fn write(
        &mut self,
        wall_ms: i64,
        mut write: LocalWrite,
    ) -> Result<(OpId, Vec<Effect>), WriteError<S::Error>> {
        self.can_write()?;
        // Each step checks only its own part. So all of it is checked first, and a write is refused
        // before its first op rather than halfway.
        let base = self
            .state
            .base(&write.kind, &std::mem::take(&mut write.base))?;
        let content = write.kind.content().copied();
        let id = in_steps(&base, |base| -> Result<_, WriteError<S::Error>> {
            let step = LocalWrite {
                base,
                ..write.clone()
            };
            let (id, changes) = self.sign(wall_ms, step)?;
            content.inspect(|content| self.imported(content));
            let stored = self.applied(changes, FilesChange::default(), None);
            stored.map_err(WriteError::Store)?;
            Ok((id, self.state.made(&id)))
        })?;
        Ok((id, self.finish()))
    }

    /// Whether this device can go on with its log now.
    pub fn can_write(&self) -> Result<(), DraftError> {
        let me = self.key.id();
        self.state.last_op(me)?;
        // A peer has later ops of ours, and is about to send them. Or it will be back.
        let mut claims = self.claims.values();
        if self.peers.values().any(|peer| peer.ahead.contains_key(&me))
            || claims.any(|tips| self.state.lacking(me, tips).is_none())
        {
            return Err(DraftError::Behind);
        }
        Ok(())
    }

    /// Notes that some content is in the content store now, if an op has brought it.
    pub(crate) fn imported(&mut self, content: &Content) {
        let content = blobs(content);
        if self.contents.contains_key(&content) {
            self.arrived(content);
        }
    }

    fn arrived(&mut self, content: Content) {
        if self.state.is_purged(&content) {
            return self.collect(content);
        }
        self.retry(content, None);
        self.contents.insert(content, Arrival::Here);
        self.ask_alone();
    }

    /// Asks again for the content that waits for a peer, since blobs have come that it may share.
    fn ask_alone(&mut self) {
        for content in std::mem::take(&mut self.alone) {
            self.ask_for(content);
        }
    }

    /// Makes an op, if [`can_write`](Self::can_write) allows it. It still has to be stored.
    pub(crate) fn sign(
        &mut self,
        wall_ms: i64,
        write: LocalWrite,
    ) -> Result<(OpId, Changes), DraftError> {
        let content = write.kind.content().copied();
        let op = self.state.draft(self.key.id(), wall_ms, write)?;
        let op = self.key.sign(&op);
        let id = op.id();
        let Admit::Applied(changes) = self.state.admit(op) else {
            unreachable!("a draft fits the state that it was made from");
        };
        if let Some(content) = content {
            // It is only here if someone has imported it, see `imported`.
            let arrival = self.contents.entry(blobs(&content));
            arrival.or_insert(Arrival::Wanted(Wanted::default()));
        }
        Ok((id, changes))
    }

    /// Forgets later ops of ours that devices that are gone have said they have, or that they sent
    /// and that wait in the queue or had no room there. Nobody can tell when they will be back, so
    /// call this when a [`write`](Self::write) has waited for long enough. If the ops exist, the
    /// write forks the log (decision D8).
    ///
    /// Ops that a device that is still here sent are still waited for, and so is one in a newer
    /// format, which a newer program can read.
    pub fn stop_waiting(&mut self) {
        self.claims.clear();
        let here: BTreeSet<_> = self.peers.values().map(|peer| peer.device).collect();
        let is_here = |device: &DeviceId| here.contains(device);
        self.state.stop_waiting(self.key.id(), is_here);
    }

    fn up(&mut self, link: Link, device: DeviceId) {
        if !self.state.members().is_member(device) {
            return self.effects.push(Effect::Close(link));
        }
        let peer = Peer {
            device,
            ready: false,
            todo: BTreeSet::new(),
            unacked: 0,
            ahead: Frontier::new(),
        };
        self.peers.insert(link, peer);
        self.effects.push(Effect::Send(link, self.frontier()));
    }

    fn down(&mut self, link: Link) {
        if let Some(mut peer) = self.peers.remove(&link)
            && let Some(tips) = peer.ahead.remove(&self.key.id())
        {
            self.claims.entry(peer.device).or_default().extend(tips);
        }
    }

    fn frontier(&self) -> Msg {
        let mut frontier = self.state.frontier();
        for tips in frontier.values_mut() {
            tips.drain(..tips.len().saturating_sub(MAX_TIPS));
        }
        Msg::Have(frontier)
    }

    fn have(&mut self, link: Link, theirs: Frontier) {
        let Some(peer) = self.peers.get_mut(&link) else {
            return;
        };
        self.heard.insert(peer.device);
        self.told.insert(peer.device, theirs.clone());
        self.claims.remove(&peer.device);
        peer.ready = true;
        peer.todo.clear();
        // Of the writers that it does not name, it has nothing.
        let ours = self.state.frontier().into_keys();
        peer.ahead = ours.map(|writer| (writer, Vec::new())).collect();
        peer.ahead.extend(theirs);
        peer.compare(&self.state);
        // It may have what nobody else did, or get it soon.
        let mut wanted = Vec::new();
        for (content, arrival) in &mut self.contents {
            if let Arrival::Wanted(arrival) = arrival {
                arrival.wait = 0;
                wanted.push(*content);
            }
        }
        // This is the next try, so the one that was planned is not.
        self.alone.clear();
        for content in wanted {
            self.retry(content, None);
            self.ask_for(content);
        }
    }

    fn ops(&mut self, link: Link, ops: Vec<SignedOp>) -> Result<(), S::Error> {
        let Some(peer) = self.peers.get_mut(&link) else {
            return Ok(());
        };
        let device = peer.device;
        let (mut changes, mut sent, mut is_bad) = (Changes::default(), BTreeSet::new(), false);
        for op in ops {
            sent.insert(op.id());
            match self.state.admit_from(device, op) {
                Admit::Applied(mut more) => {
                    changes.ops.append(&mut more.ops);
                    changes.paths.append(&mut more.paths);
                }
                Admit::Duplicate | Admit::Held(_) | Admit::Dropped(_) => {}
                // It has checked the op as we do, so something is wrong with it.
                Admit::Invalid(_) => {
                    is_bad = true;
                    break;
                }
            }
        }
        if is_bad {
            self.close(link);
        }
        self.applied(changes, FilesChange::default(), Some((link, sent)))?;
        if !is_bad {
            self.effects.push(Effect::Send(link, Msg::Ack));
        }
        Ok(())
    }

    fn members(&mut self, members: MemberSet) -> Result<(), S::Error> {
        self.store.add_members(&members)?;
        let changes = self.state.add_members(members);
        let members = self.state.members();
        let gone =
            |(link, peer): (&Link, &Peer)| (!members.is_member(peer.device)).then_some(*link);
        let gone: Vec<_> = self.peers.iter().filter_map(gone).collect();
        self.claims.retain(|device, _| members.is_member(*device));
        for link in gone {
            self.peers.remove(&link);
            self.effects.push(Effect::Close(link));
        }
        self.applied(changes, FilesChange::default(), None)?;
        // Older ops that did not count before may count now.
        for content in self.want(BTreeSet::new(), self.state.ops().collect()) {
            self.ask_for(content);
        }
        Ok(())
    }

    fn close(&mut self, link: Link) {
        self.down(link);
        self.effects.push(Effect::Close(link));
    }

    /// Stores ops that were applied, and what is new about the files on disk. Then plans what
    /// follows. `from` is the peer that has just sent some of the ops.
    pub(crate) fn applied(
        &mut self,
        changes: Changes,
        files: FilesChange,
        from: Option<(Link, BTreeSet<OpId>)>,
    ) -> Result<(), S::Error> {
        if !changes.ops.is_empty() || !files.is_empty() {
            self.store.save(&changes.ops, &files)?;
        }
        // Pass on all of them, also those that had been waiting here. If their writer went back to a
        // backup, nobody else may have them.
        for id in changes.ops.iter().map(|op| op.id()) {
            let op = self.state.op(&id).expect("it was applied");
            for (link, peer) in &mut self.peers {
                let has_it =
                    matches!(&from, Some((from, sent)) if from == link && sent.contains(&id));
                if peer.ready && !has_it && !peer.ahead.contains_key(&op.writer) {
                    peer.todo.insert((op.lamport, id));
                }
            }
        }
        for peer in self.peers.values_mut().filter(|peer| peer.ready) {
            peer.compare(&self.state);
        }
        let ops: Vec<_> = changes.ops.iter().map(SignedOp::id).collect();
        let purged: Vec<_> = ops
            .iter()
            .filter_map(|id| self.state.op(id)?.kind.purged().map(blobs))
            .collect();
        for content in purged {
            self.contents.entry(content).or_insert(Arrival::Gone);
            self.collect(content);
        }
        for content in self.want(changes.paths, ops) {
            self.ask_for(content);
        }
        Ok(())
    }

    /// Asks for the ops that we had to drop, if it makes sense now.
    fn ask_again(&mut self) {
        let devices = self.state.ask_again();
        if devices.is_empty() {
            return;
        }
        let frontier = self.frontier();
        for (link, peer) in &self.peers {
            if devices.contains(&peer.device) {
                self.effects.push(Effect::Send(*link, frontier.clone()));
            }
        }
    }

    /// Notes what should be on disk at these paths, and what these ops brought, for the history.
    /// Returns what to ask for.
    fn want(&mut self, paths: BTreeSet<RelPath>, ops: Vec<OpId>) -> Vec<Content> {
        let mut new = Vec::new();
        for path in paths {
            for head in self.state.heads(&path) {
                let Some(content) = head.content.as_ref().map(blobs) else {
                    continue;
                };
                if self.state.is_purged(&content) {
                    continue;
                }
                let arrival = self.contents.entry(content).or_insert(Arrival::Gone);
                if let Arrival::Gone = arrival {
                    *arrival = Arrival::Wanted(Wanted::default());
                }
                let Arrival::Wanted(wanted) = arrival else {
                    continue;
                };
                // If it was only for the history until now, then its turn may be far away.
                if wanted.paths.is_empty() {
                    wanted.wait = 0;
                    new.push(content);
                }
                wanted.paths.insert(path.clone());
                wanted.ops.insert(self.state.maker(head).0);
            }
        }
        for id in &ops {
            let op = self.state.op(id).expect("it was applied");
            let Some(content) = op.kind.content().map(blobs) else {
                continue;
            };
            let arrival = self.contents.entry(content).or_insert_with(|| {
                new.push(content);
                Arrival::Wanted(Wanted::default())
            });
            if let Arrival::Wanted(wanted) = arrival {
                wanted.ops.insert(*id);
            }
        }
        new.extend(self.kept_again(&ops));
        new
    }

    /// The contents of old versions that these ops replaced, and that this device keeps again since
    /// an op that counts replaced them just now (see [`FolderState::is_kept`]): the base of a merge
    /// with a device that was away, for one (5.4). Otherwise they would wait for the next
    /// [`set_cutoff`](Self::set_cutoff), and the merge with them. What only ops that do not count
    /// made is gone through, to what it replaced.
    fn kept_again(&mut self, ops: &[OpId]) -> Vec<Content> {
        let state = &self.state;
        let counting = ops.iter().filter(|id| !state.is_void(id));
        let mut next: Vec<_> = counting.flat_map(|id| state.replaced_by_op(id)).collect();
        let (mut seen, mut again) = (BTreeSet::new(), Vec::new());
        while let Some(id) = next.pop() {
            if !seen.insert(id) {
                continue;
            }
            let version = state.version(&id).expect("an op replaced it");
            if !state.counts(&id) {
                next.extend(&version.parents);
                continue;
            }
            let Some(content) = version.content.as_ref().map(blobs) else {
                continue;
            };
            let is_gone = matches!(self.contents.get(&content), None | Some(Arrival::Gone));
            if is_gone && state.is_kept(version, self.cutoff) {
                let wanted = Wanted {
                    ops: [state.maker(version).0].into(),
                    ..Wanted::default()
                };
                self.contents.insert(content, Arrival::Wanted(wanted));
                again.push(content);
            }
        }
        again
    }

    /// Puts content in the queue, unless it is here, on its way or no longer needed.
    fn ask_for(&mut self, content: Content) {
        let Some((turn, _)) = self.turn(content) else {
            return;
        };
        // If it is on its way as an old version, it can take until all else is here.
        let running = self.running.get(&content);
        if running.is_none_or(|(_, priority)| *priority < turn.1) {
            self.queue(content, turn);
        }
    }

    fn queue(&mut self, content: Content, turn: Turn) {
        if let Some(Arrival::Wanted(wanted)) = self.contents.get_mut(&content)
            && wanted.queued.replace(turn) != Some(turn)
        {
            self.turns.entry(turn).or_default().queue.push_back(content);
        }
    }

    /// What some content has to wait for now, and who wrote it. `None` if it is here or no longer
    /// needed.
    fn turn(&mut self, content: Content) -> Option<(Turn, BTreeSet<DeviceId>)> {
        let state = &self.state;
        let Some(Arrival::Wanted(wanted)) = self.contents.get_mut(&content) else {
            return None;
        };
        wanted.paths.retain(|path| {
            let mut heads = state.heads(path).into_iter();
            heads.any(|head| head.content.as_ref().map(blobs) == Some(content))
        });
        // Without this, a reader could fill our disk.
        wanted.ops.retain(|id| !state.is_void(id));
        let writer = |id| state.op(id).expect("it was applied").writer;
        let writers: BTreeSet<_> = wanted.ops.iter().map(writer).collect();
        let Some(first) = writers.first() else {
            self.retry(content, None);
            self.contents.remove(&content);
            return None;
        };
        // Old versions are fetched only while they are kept (spec §4.8).
        let is_kept = |id: &OpId| {
            let version = state.version(&state.made(id));
            version.is_some_and(|version| state.is_kept(version, self.cutoff))
        };
        if state.is_purged(&content) || wanted.paths.is_empty() && !wanted.ops.iter().any(is_kept) {
            self.collect(content);
            return None;
        }
        // One that is here can send it.
        let mut ready = self.peers.values().filter(|peer| peer.ready);
        let by = ready.find(|peer| writers.contains(&peer.device));
        let priority = priority(&content, !wanted.paths.is_empty(), false);
        Some(((by.map_or(*first, |peer| peer.device), priority), writers))
    }

    /// Starts to fetch what has its turn.
    fn fetch(&mut self) {
        let mut turns: Vec<_> = self.turns.keys().copied().collect();
        while let Some(turn) = turns.pop() {
            while let Some(content) = self.next(turn) {
                // It may have waited for long, and what counts is how things are now. If a file is
                // saved faster than it can be sent, the latest version must not come last.
                match self.turn(content) {
                    Some((now, writers)) if now == turn => {
                        self.stop(content);
                        self.running.insert(content, turn);
                        self.turns.entry(turn).or_default().running += 1;
                        self.effects.push(Effect::Fetch {
                            content,
                            priority: turn.1,
                            writers,
                        });
                    }
                    Some((now, _)) => {
                        self.queue(content, now);
                        turns.push(now);
                    }
                    None => {}
                }
            }
        }
    }

    /// Takes the next content out of a queue, if one more can be fetched.
    fn next(&mut self, turn: Turn) -> Option<Content> {
        let Turns { running, queue } = self.turns.get_mut(&turn)?;
        while *running < at_a_time(turn.1) {
            let content = queue.pop_front()?;
            if let Some(Arrival::Wanted(wanted)) = self.contents.get_mut(&content)
                && wanted.queued == Some(turn)
            {
                wanted.queued = None;
                return Some(content);
            }
        }
        None
    }

    /// Notes that the caller no longer fetches this content.
    fn stop(&mut self, content: Content) -> Option<Turn> {
        let turn = self.running.remove(&content)?;
        self.turns.entry(turn).or_default().running -= 1;
        Some(turn)
    }

    fn fetched(&mut self, now_ms: u64, content: Content, result: Fetched) {
        let Some((_, priority)) = self.stop(content) else {
            return;
        };
        match result {
            Fetched::All => return self.arrived(content),
            Fetched::Bad(error) => return self.mark_bad(&content, error),
            Fetched::Some => self.ask_alone(),
            Fetched::Nothing => {}
        }
        let Some(Arrival::Wanted(wanted)) = self.contents.get_mut(&content) else {
            return;
        };
        // It has become more urgent, so it is in the queue again.
        if wanted.queued.is_some() {
            return;
        }
        let longest = match priority {
            Priority::Old => LAST_RETRY_OLD,
            _ => LAST_RETRY,
        };
        wanted.wait = match result {
            Fetched::Nothing => (wanted.wait * 2).clamp(FIRST_RETRY, longest),
            // A peer that is fetching it as well is a little ahead of us. Keep up with it.
            _ => FIRST_RETRY,
        };
        // Without a peer, there is nothing to do until one comes, or other content.
        let at = now_ms + wanted.wait;
        let at = self.peers.values().any(|peer| peer.ready).then_some(at);
        if at.is_none() {
            self.alone.insert(content);
        }
        self.retry(content, at);
    }

    /// Asks for content again at this time, or never if `None`, and at no other time. Otherwise
    /// each try would plan one more, and some never stop.
    fn retry(&mut self, content: Content, at: Option<u64>) {
        let Some(Arrival::Wanted(wanted)) = self.contents.get_mut(&content) else {
            return;
        };
        if let Some(before) = std::mem::replace(&mut wanted.retry, at) {
            self.retries.remove(&(before, content));
        }
        if let Some(at) = at {
            self.retries.insert((at, content));
        }
    }

    /// Does what there is room for, with the peers and for content.
    pub(crate) fn finish(&mut self) -> Vec<Effect> {
        self.fetch();
        for (link, peer) in &mut self.peers {
            while peer.unacked < WINDOW && !peer.todo.is_empty() {
                let (mut ops, mut len) = (Vec::new(), 0);
                while ops.len() < MAX_OPS
                    && len < FULL
                    && let Some((_, id)) = peer.todo.pop_first()
                {
                    let op = self.state.signed(&id).expect("it was applied");
                    len += op.body.len() + op.sig.len();
                    ops.push(op);
                }
                peer.unacked += 1;
                self.effects.push(Effect::Send(*link, Msg::Ops(ops)));
            }
        }
        std::mem::take(&mut self.effects)
    }
}

impl Peer {
    /// Works out what the peer lacks, for the writers of which we can tell now.
    fn compare(&mut self, state: &FolderState) {
        self.ahead.retain(|writer, theirs| {
            let Some(ops) = state.lacking(*writer, theirs) else {
                return true;
            };
            let lamport = |id| state.op(&id).expect("it was applied").lamport;
            self.todo
                .extend(ops.into_iter().map(|id| (lamport(id), id)));
            false
        });
    }
}

/// The content as the content store sees it. There, the executable bit makes no difference.
pub(crate) fn blobs(content: &Content) -> Content {
    Content {
        exec: false,
        ..*content
    }
}

/// Makes one change over all versions in `base`, which an op can only name 16 of. So `step` makes
/// an op for some of them, and returns what to give back and the version that it made. The first op
/// names 16, and each one after it the version before it and up to 15 more (docs/PLAN.md, 5.2).
/// Returns what the last step gave back.
pub(crate) fn in_steps<T, E>(
    base: &[VersionId],
    mut step: impl FnMut(Vec<VersionId>) -> Result<(T, VersionId), E>,
) -> Result<T, E> {
    let (first, rest) = base.split_at(base.len().min(Op::MAX_PARENTS));
    let (mut last, mut made) = step(first.to_vec())?;
    for more in rest.chunks(Op::MAX_PARENTS - 1) {
        (last, made) = step([&[made], more].concat())?;
    }
    Ok(last)
}
