//! What a device does with a folder: what to store, what to tell whom, and what to fetch.
//!
//! The engine is told what happened and answers with what to do. It never waits and has no clock,
//! network or threads, so the simulation can run the same code as the daemon (decision D1).

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    chunk::Content,
    id::{DeviceId, OpId},
    member::MemberSet,
    op::{DeviceKey, OpStore, SignedOp},
    path::RelPath,
    proto::{Frontier, MAX_MSG, Msg},
    state::{Admit, Changes, DraftError, DropReason, FolderState, LocalWrite},
};

/// The most ops in one message. It bounds the time that one step takes.
pub const MAX_OPS: usize = 256;
/// A message is full when its ops are longer than this. One more op always fits.
const FULL: usize = MAX_MSG / 2;
/// How many messages with ops can be on their way to a peer.
pub const WINDOW: u32 = 4;
/// The most branches of one forked log that we tell a peer about. If there are more, some of its
/// ops are sent again.
const MAX_TIPS: usize = 16;
/// The wait before content is asked for again, in milliseconds. It doubles up to the longest.
const FIRST_RETRY: u64 = 100;
const LAST_RETRY: u64 = 30_000;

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
}

#[derive(Debug, PartialEq, Eq)]
pub enum Effect {
    Send(Link, Msg),
    /// End the stream. There is no [`Event::Down`] for it.
    Close(Link),
    /// Get what is missing of this content, if anything is, and say how it went with
    /// [`Event::Fetched`]. The peers come in the order in which to ask them.
    Fetch {
        content: Content,
        from: Vec<DeviceId>,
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
    state: FolderState,
    store: S,
    key: DeviceKey,
    peers: BTreeMap<Link, Peer>,
    heard: bool,
    contents: BTreeMap<Content, Arrival>,
    /// When to ask for content again.
    retries: BTreeSet<(u64, Content)>,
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
    /// Whether we had no room for some of its ops.
    dropped: bool,
}

/// Whether the blobs of some content are here.
enum Arrival {
    Here,
    Wanted {
        /// The files that this content is for, as far as we know. Some may have moved on.
        paths: BTreeSet<RelPath>,
        is_running: bool,
        /// The wait after the last try.
        wait: u64,
    },
}

impl<S: OpStore> Engine<S> {
    /// Goes on with a folder as it was stored. `state` is what `store` has.
    pub fn new(state: FolderState, store: S, key: DeviceKey) -> Self {
        let mut engine = Self {
            state,
            store,
            key,
            peers: BTreeMap::new(),
            heard: false,
            contents: BTreeMap::new(),
            retries: BTreeSet::new(),
            effects: Vec::new(),
        };
        // A crash may have cost us some blobs, so look at all files. This is for the first tick.
        for content in engine.want(engine.state.paths.keys().cloned().collect()) {
            engine.retries.insert((0, content));
        }
        engine
    }

    pub fn state(&self) -> &FolderState {
        &self.state
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Whether a peer has told us what it has since the start. If this device went back to a
    /// backup, only a peer can know, so wait a moment for this before the first write (decision D8).
    pub fn has_heard(&self) -> bool {
        self.heard
    }

    /// How many streams to peers there are.
    pub fn links(&self) -> usize {
        self.peers.len()
    }

    /// Whether all of some content is here. Only known for what is or was the latest of a file.
    pub fn has(&self, content: &Content) -> bool {
        matches!(self.contents.get(&blobs(content)), Some(Arrival::Here))
    }

    /// How many contents should be in the folder and are not here yet.
    pub fn wanted(&self) -> usize {
        let wanted = |arrival: &&Arrival| matches!(arrival, Arrival::Wanted { .. });
        self.contents.values().filter(wanted).count()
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
        let held = self.state.held();
        let mut has_room = false;
        match event {
            Event::Up(link, device) => self.up(link, device),
            Event::Down(link) => drop(self.peers.remove(&link)),
            Event::Msg(link, Msg::Have(theirs)) => self.have(link, theirs),
            Event::Msg(link, Msg::Ops(ops)) => self.ops(link, ops)?,
            Event::Msg(link, Msg::Ack) => {
                if let Some(peer) = self.peers.get_mut(&link) {
                    peer.unacked = peer.unacked.saturating_sub(1);
                }
            }
            Event::Members(members) => {
                self.members(members)?;
                has_room = true;
            }
            Event::Fetched(content, result) => self.fetched(now_ms, content, result),
            Event::Tick => {
                while let Some((at, content)) = self.retries.first().copied()
                    && at <= now_ms
                {
                    self.retries.pop_first();
                    self.fetch(content);
                }
            }
        }
        if has_room || self.state.held() < held {
            self.ask_again();
        }
        Ok(self.finish())
    }

    /// Makes an op of a change on this device. The content has to be in the content store already.
    pub fn write(
        &mut self,
        wall_ms: i64,
        write: LocalWrite,
    ) -> Result<(OpId, Vec<Effect>), WriteError<S::Error>> {
        let me = self.key.id();
        // A peer has later ops of ours, and is about to send them.
        if self.peers.values().any(|peer| peer.ahead.contains_key(&me)) {
            return Err(DraftError::Behind.into());
        }
        let content = write.kind.content().copied();
        let op = self.state.draft(me, wall_ms, write)?;
        let op = self.key.sign(&op);
        let id = op.id();
        let Admit::Applied(changes) = self.state.admit(op) else {
            unreachable!("a draft fits the state that it was made from");
        };
        if let Some(content) = content {
            self.contents.insert(blobs(&content), Arrival::Here);
        }
        self.applied(changes, None).map_err(WriteError::Store)?;
        Ok((id, self.finish()))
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
            dropped: false,
        };
        self.peers.insert(link, peer);
        self.effects.push(Effect::Send(link, self.frontier()));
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
        self.heard = true;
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
            if let Arrival::Wanted { wait, .. } = arrival {
                *wait = 0;
                wanted.push(*content);
            }
        }
        for content in wanted {
            self.fetch(content);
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
                Admit::Duplicate | Admit::Held(_) | Admit::Dropped(DropReason::Newer(_)) => {}
                Admit::Dropped(DropReason::QueueFull) => peer.dropped = true,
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
        self.applied(changes, Some((link, sent)))?;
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
        for link in self.peers.iter().filter_map(gone).collect::<Vec<_>>() {
            self.close(link);
        }
        self.applied(changes, None)
    }

    fn close(&mut self, link: Link) {
        self.peers.remove(&link);
        self.effects.push(Effect::Close(link));
    }

    /// Stores ops that were applied, and then plans what follows. `from` is the peer that has just
    /// sent some of them.
    fn applied(
        &mut self,
        changes: Changes,
        from: Option<(Link, BTreeSet<OpId>)>,
    ) -> Result<(), S::Error> {
        if !changes.ops.is_empty() {
            self.store.append(&changes.ops)?;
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
        for content in self.want(changes.paths) {
            self.fetch(content);
        }
        Ok(())
    }

    /// There may be room now for ops that we had to drop.
    fn ask_again(&mut self) {
        if !self.peers.values().any(|peer| peer.dropped) {
            return;
        }
        let frontier = self.frontier();
        for (link, peer) in &mut self.peers {
            if std::mem::take(&mut peer.dropped) {
                self.effects.push(Effect::Send(*link, frontier.clone()));
            }
        }
    }

    /// Notes what should be on disk at these paths. Returns the contents that are new to us.
    fn want(&mut self, paths: BTreeSet<RelPath>) -> Vec<Content> {
        let mut new = Vec::new();
        for path in paths {
            for head in self.state.heads(&path) {
                let Some(content) = head.content.as_ref().map(blobs) else {
                    continue;
                };
                let arrival = self.contents.entry(content).or_insert_with(|| {
                    new.push(content);
                    Arrival::Wanted {
                        paths: BTreeSet::new(),
                        is_running: false,
                        wait: 0,
                    }
                });
                if let Arrival::Wanted { paths, .. } = arrival {
                    paths.insert(path.clone());
                }
            }
        }
        new
    }

    /// Asks for content, unless it is here, on its way or no longer needed.
    fn fetch(&mut self, content: Content) {
        let Some(Arrival::Wanted {
            paths,
            is_running: is_running @ false,
            ..
        }) = self.contents.get_mut(&content)
        else {
            return;
        };
        let mut writers: BTreeSet<DeviceId> = BTreeSet::new();
        paths.retain(|path| {
            let heads = self.state.heads(path).into_iter();
            let heads = heads.filter(|head| head.content.as_ref().map(blobs) == Some(content));
            let by: Vec<DeviceId> = heads.map(|head| self.state.maker(head).1.writer).collect();
            writers.extend(&by);
            !by.is_empty()
        });
        if paths.is_empty() {
            self.contents.remove(&content);
            return;
        }
        *is_running = true;
        let ready = self.peers.values().filter(|peer| peer.ready);
        let devices: BTreeSet<_> = ready.map(|peer| peer.device).collect();
        // Who wrote it has it. The others may still be fetching it themselves.
        let (mut from, others): (Vec<_>, Vec<_>) = devices
            .into_iter()
            .partition(|device| writers.contains(device));
        from.extend(others);
        self.effects.push(Effect::Fetch { content, from });
    }

    fn fetched(&mut self, now_ms: u64, content: Content, result: Fetched) {
        let Some(Arrival::Wanted {
            is_running, wait, ..
        }) = self.contents.get_mut(&content)
        else {
            return;
        };
        *is_running = false;
        *wait = match result {
            Fetched::All => {
                self.contents.insert(content, Arrival::Here);
                return;
            }
            // A peer that is fetching it as well is a little ahead of us. Keep up with it.
            Fetched::Some => FIRST_RETRY,
            Fetched::Nothing => (*wait * 2).clamp(FIRST_RETRY, LAST_RETRY),
        };
        // Without a peer, there is nothing to do until one comes.
        if self.peers.values().any(|peer| peer.ready) {
            self.retries.insert((now_ms + *wait, content));
        }
    }

    /// Sends what the peers have room for.
    fn finish(&mut self) -> Vec<Effect> {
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
fn blobs(content: &Content) -> Content {
    Content {
        exec: false,
        ..*content
    }
}
