//! Runs a few engines through random writes and random trouble, and checks that they end up with
//! the same folder and that no write is lost.
//!
//! One seed decides everything, so a failure can be run again:
//!
//! ```sh
//! MYLLA_SIM_SEED=17 cargo test -p mylla-core --test sim
//! ```
//!
//! `MYLLA_SIM_SEEDS=5000` tries that many seeds.
//!
//! The network is like QUIC: what comes through a link is whole and in order, but the link can
//! break at any time, and each end notices that in its own time. `tests/state.rs` has the ops
//! arrive in any order.

#[path = "../common/mod.rs"]
mod common;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use common::*;
use mylla_core::{
    chunk::Content,
    engine::{Effect, Engine, Event, Fetched, Link, WriteError, at_a_time},
    id::{DeviceId, Hash, OpId, VersionId},
    member::{MemberSet, Role},
    op::{Op, OpKind, SignedOp, Tip},
    proto::{Frontier, Msg, Priority},
    state::{DraftError, FolderState, LogEntry},
};
use rand::{Rng, RngExt, SeedableRng, rngs::ChaCha8Rng, seq::IndexedRandom};

const SEEDS: u64 = 100;
const PEERS: usize = 4;
const STEPS: usize = 250;
/// More than enough for all to settle, once the trouble has ended.
const MAX_SETTLE: usize = 100_000;
const PATHS: [&str; 8] = [
    "notes.md",
    "Notes.md",
    "plan",
    "plan/a.md",
    "Plan/A.md/b",
    "todo.md",
    "notes.conflict-agent1-20261214T1200.md",
    "é/log.txt",
];

struct Peer {
    n: u32,
    engine: Engine<Disk>,
    /// The content store.
    blobs: BTreeSet<Content>,
    backup: (Disk, BTreeSet<Content>),
    /// Peers on different sides cannot reach each other.
    side: bool,
    /// Its own clock.
    wall: i64,
    /// The last that each other device has said about later ops of this one, and on which link.
    /// Until these are here, it must not write, unless it has given up.
    told: BTreeMap<DeviceId, (Link, Vec<Tip>)>,
}

impl Peer {
    fn state(&self) -> &FolderState {
        self.engine.state()
    }

    fn disk(&self) -> &Disk {
        self.engine.store()
    }

    fn id(&self) -> DeviceId {
        key(self.n).id()
    }

    /// The contents that it should have: of all files, and of all that they were before.
    fn contents(&self) -> BTreeSet<Content> {
        let paths = PATHS.map(path).into_iter();
        let history = paths.flat_map(|path| self.state().history(&path));
        let counts = history.filter(|entry| entry.counts);
        counts.filter_map(|entry| entry.version.content).collect()
    }
}

/// A link between two peers, of which each end has its own view.
struct Wire {
    ends: [End; 2],
    is_broken: bool,
}

struct End {
    peer: usize,
    device: DeviceId,
    /// What is on its way to this end.
    inbox: VecDeque<News>,
    /// Whether this end no longer knows the link.
    is_gone: bool,
}

enum News {
    Up,
    Msg(Msg),
    Down,
}

struct Fetch {
    peer: usize,
    content: Content,
    priority: Priority,
}

/// How often each kind of trouble happened, to show that the simulation is not too kind.
type Seen = BTreeMap<&'static str, u32>;

struct World {
    rng: ChaCha8Rng,
    /// Milliseconds since the start.
    now: u64,
    peers: Vec<Peer>,
    /// What the peers will learn about members sooner or later.
    members: MemberSet,
    wires: BTreeMap<Link, Wire>,
    fetches: Vec<Fetch>,
    written: Vec<SignedOp>,
    /// Who wrote which content.
    contents: BTreeSet<(DeviceId, Content)>,
    /// Ops that were on a disk before it was replaced by its backup.
    rolled_back: BTreeSet<OpId>,
    /// The last op that counts, of devices that may no longer write.
    stopped: BTreeMap<DeviceId, Option<OpId>>,
    /// Contents that some peer has lost.
    lost: BTreeSet<Content>,
    next_key: u32,
    next_link: u64,
    next_text: u32,
    /// Whether the trouble has ended.
    is_calm: bool,
    seen: Seen,
    trace: blake3::Hasher,
}

impl World {
    fn new(seed: u64) -> Self {
        let members = writers(PEERS as u32);
        let peer = |n| {
            let disk = Disk::new(&members);
            Peer {
                n,
                engine: Engine::new(disk.load(), disk.clone(), key(n)),
                blobs: BTreeSet::new(),
                backup: (disk, BTreeSet::new()),
                side: false,
                wall: NOON,
                told: BTreeMap::new(),
            }
        };
        let mut world = Self {
            rng: ChaCha8Rng::seed_from_u64(seed),
            now: 0,
            peers: (0..PEERS as u32).map(peer).collect(),
            members,
            wires: BTreeMap::new(),
            fetches: Vec::new(),
            written: Vec::new(),
            contents: BTreeSet::new(),
            rolled_back: BTreeSet::new(),
            stopped: BTreeMap::new(),
            lost: BTreeSet::new(),
            next_key: PEERS as u32,
            next_link: 0,
            next_text: 100,
            is_calm: false,
            seen: Seen::default(),
            trace: blake3::Hasher::new(),
        };
        for i in 0..PEERS {
            (0..i).for_each(|j| world.connect(i, j));
        }
        world
    }

    fn saw(&mut self, trouble: &'static str) {
        *self.seen.entry(trouble).or_default() += 1;
    }

    fn step(&mut self) {
        let i = self.rng.random_range(0..PEERS);
        let j = (i + self.rng.random_range(1..PEERS)) % PEERS;
        let action = self.rng.random_range(0..100);
        match action {
            0..30 => self.write(i),
            30..33 => self.merge(i),
            33..76 => (0..8).for_each(|_| self.go_on()),
            76..84 => self.connect(i, j),
            84..87 => self.break_link(),
            87..91 => self.tell_members(i),
            91..93 => self.change_side(i),
            93..96 => self.restart(i),
            96..97 => {
                let Peer { engine, blobs, .. } = &self.peers[i];
                self.peers[i].backup = (engine.store().clone(), blobs.clone());
            }
            97..98 => {
                self.restore_backup(i);
                // It goes on as if nothing had happened.
                self.connect(i, j);
                for _ in 0..8 {
                    (0..4).for_each(|_| self.go_on());
                    if self.rng.random_ratio(1, 4) {
                        self.links(i).into_iter().for_each(|link| self.cut(link));
                    }
                    self.write(i);
                }
            }
            98..99 => self.stop(i),
            _ => self.peers[i].wall += self.rng.random_range(-90_000..90_000),
        }
        self.trace.update(&[action, i as u8]);
    }

    /// One thing that was going to happen: a message or a file arrives, or a peer wakes up.
    fn go_on(&mut self) {
        self.now += self.rng.random_range(0..20);
        for i in 0..PEERS {
            let at = self.peers[i].engine.wake_at();
            if at.is_some_and(|at| at <= self.now) {
                self.tell(i, Event::Tick);
            }
        }
        let mut waiting = Vec::new();
        for (link, wire) in &self.wires {
            let ends = (0..2).filter(|end| !wire.ends[*end].inbox.is_empty());
            waiting.extend(ends.map(|end| (*link, end)));
        }
        let count = waiting.len() + self.fetches.len();
        if count == 0 {
            return;
        }
        let at = self.rng.random_range(0..count);
        match waiting.get(at) {
            Some((link, end)) => self.deliver(*link, *end),
            None => self.fetch(at - waiting.len()),
        }
    }

    fn is_quiet(&self) -> bool {
        let mut ends = self.wires.values().flat_map(|wire| &wire.ends);
        ends.all(|end| end.inbox.is_empty()) && self.fetches.is_empty()
    }

    fn tell(&mut self, i: usize, event: Event) {
        let Ok(effects) = self.peers[i].engine.step(self.now, event);
        self.act(i, effects);
    }

    fn act(&mut self, i: usize, effects: Vec<Effect>) {
        for effect in effects {
            if !self.is_calm && self.rng.random_ratio(1, 1000) {
                self.saw("crash");
                return self.restart(i);
            }
            match effect {
                Effect::Send(link, msg) => self.send(i, link, msg),
                Effect::Close(link) => {
                    let end = self.end(i, link);
                    self.leave(link, end);
                }
                Effect::Fetch {
                    content,
                    priority,
                    writers,
                } => {
                    if priority == Priority::Old {
                        self.saw("old version");
                    }
                    for by in &writers {
                        assert!(self.contents.contains(&(*by, content)));
                    }
                    // This one takes the place of one that is less urgent.
                    let is_same = |fetch: &Fetch| fetch.peer == i && fetch.content == content;
                    if let Some(at) = self.fetches.iter().position(is_same) {
                        let before = self.fetches.swap_remove(at);
                        assert!(before.priority < priority);
                        self.saw("more urgent");
                    }
                    self.fetches.push(Fetch {
                        peer: i,
                        content,
                        priority,
                    });
                    self.check_turns(i);
                }
            }
        }
    }

    /// The engine must not ask for too much at once. All contents here are small.
    fn check_turns(&self, i: usize) {
        let mut running = BTreeMap::<_, usize>::new();
        for fetch in self.fetches.iter().filter(|fetch| fetch.peer == i) {
            *running.entry(fetch.priority).or_default() += 1;
        }
        let writers = self.peers[i].state().frontier().len();
        for (priority, count) in running {
            assert!(count <= writers * at_a_time(priority), "{priority:?}");
        }
    }

    /// Which end of the link this peer is.
    fn end(&self, i: usize, link: Link) -> usize {
        usize::from(self.wires[&link].ends[0].peer != i)
    }

    fn send(&mut self, i: usize, link: Link, msg: Msg) {
        let end = self.end(i, link);
        let wire = self.wires.get_mut(&link).unwrap();
        let other = &mut wire.ends[1 - end];
        let state = self.peers[i].state();
        assert!(state.members().is_member(other.device), "for members only");
        if let Msg::Ops(ops) = &msg {
            for op in ops {
                // Decision D8: what others know of is stored.
                assert!(self.peers[i].disk().has(op.id()));
                self.trace.update(op.id().as_ref());
            }
        }
        if !wire.is_broken && !other.is_gone {
            other.inbox.push_back(News::Msg(msg));
        }
    }

    fn deliver(&mut self, link: Link, end: usize) {
        let wire = self.wires.get_mut(&link).unwrap();
        let other = wire.ends[1 - end].device;
        let End { peer, inbox, .. } = &mut wire.ends[end];
        let i = *peer;
        match inbox.pop_front().unwrap() {
            News::Up => self.tell(i, Event::Up(link, other)),
            News::Msg(msg) => {
                let held = self.peers[i].state().held();
                if let Msg::Have(theirs) = &msg {
                    self.hear(i, link, other, theirs);
                }
                self.tell(i, Event::Msg(link, msg));
                if self.peers[i].state().held() > held {
                    self.saw("held");
                }
            }
            News::Down => {
                self.leave(link, end);
                self.tell(i, Event::Down(link));
            }
        }
    }

    /// Notes which later ops of ours another device has.
    fn hear(&mut self, i: usize, link: Link, other: DeviceId, theirs: &Frontier) {
        let me = self.peers[i].id();
        let ours = self.peers[i].state().frontier();
        let last = |tips: Option<&Vec<Tip>>| tips.into_iter().flatten().map(|tip| tip.seq).max();
        let mut later = theirs.get(&me).cloned().unwrap_or_default();
        later.retain(|tip| Some(tip.seq) > last(ours.get(&me)));
        self.peers[i].told.insert(other, (link, later));
    }

    /// Asks the peers for a file, and gets it, some of it or nothing.
    fn fetch(&mut self, at: usize) {
        let Fetch { peer, content, .. } = self.fetches.swap_remove(at);
        let me = &self.peers[peer];
        let has_it = me.blobs.contains(&content);
        // Also those that came after it was asked for.
        let ready: BTreeSet<_> = me.engine.ready().into_values().collect();
        let members = me.state().members();
        assert!(ready.iter().all(|device| members.is_member(*device)));
        let can_ask = |other: &&Peer| {
            ready.contains(&other.id())
                && other.side == me.side
                && other.state().members().is_member(me.id())
                && other.blobs.contains(&content)
        };
        let found = self.peers.iter().any(|other| can_ask(&other));
        let luck = match self.is_calm {
            true => 9,
            false => self.rng.random_range(0..10),
        };
        let result = match luck {
            _ if has_it => Fetched::All,
            2.. if found => Fetched::All,
            1 if found => Fetched::Some,
            _ => Fetched::Nothing,
        };
        match result {
            Fetched::All => drop(self.peers[peer].blobs.insert(content)),
            Fetched::Some => {}
            Fetched::Nothing => self.saw("not there yet"),
        }
        self.tell(peer, Event::Fetched(content, result));
    }

    fn connect(&mut self, i: usize, j: usize) {
        if self.peers[i].side != self.peers[j].side {
            return;
        }
        let is_open = |wire: &&Wire| {
            let ends = wire.ends.each_ref().map(|end| end.peer);
            !wire.is_broken && ends.contains(&i) && ends.contains(&j)
        };
        match self.wires.values().filter(is_open).count() {
            0 => {}
            1 => self.saw("two links"),
            _ => return,
        }
        let ends = [i, j].map(|peer| End {
            peer,
            device: self.peers[peer].id(),
            inbox: [News::Up].into(),
            is_gone: false,
        });
        let wire = Wire {
            ends,
            is_broken: false,
        };
        self.wires.insert(Link(self.next_link), wire);
        self.next_link += 1;
    }

    fn break_link(&mut self) {
        let links: Vec<_> = self.wires.keys().copied().collect();
        if let Some(link) = links.choose(&mut self.rng) {
            self.cut(*link);
        }
    }

    /// Some of what was on its way still arrives, and then both ends notice.
    fn cut(&mut self, link: Link) {
        let wire = self.wires.get_mut(&link).unwrap();
        if std::mem::replace(&mut wire.is_broken, true) {
            return;
        }
        for end in wire.ends.iter_mut().filter(|end| !end.is_gone) {
            let arrives = self.rng.random_range(0..=end.inbox.len());
            end.inbox.truncate(arrives);
            end.inbox.push_back(News::Down);
        }
    }

    /// This end gives up the link, so the other one will find that it is broken.
    fn leave(&mut self, link: Link, end: usize) {
        self.cut(link);
        let wire = self.wires.get_mut(&link).unwrap();
        wire.ends[end].is_gone = true;
        wire.ends[end].inbox.clear();
        if wire.ends.iter().all(|end| end.is_gone) {
            self.wires.remove(&link);
        }
    }

    fn change_side(&mut self, i: usize) {
        self.peers[i].side ^= true;
        for link in self.links(i) {
            let [a, b] = self.wires[&link].ends.each_ref().map(|end| end.peer);
            if self.peers[a].side != self.peers[b].side {
                self.cut(link);
            }
        }
    }

    /// The links that this peer knows.
    fn links(&self, i: usize) -> Vec<Link> {
        let has = |wire: &Wire| wire.ends.iter().any(|end| end.peer == i && !end.is_gone);
        let links = self.wires.iter().filter(|(_, wire)| has(wire));
        links.map(|(link, _)| *link).collect()
    }

    fn write(&mut self, i: usize) {
        let rng = &mut self.rng;
        let state = self.peers[i].engine.state();
        let [at, to] = [(); 2].map(|()| *PATHS.choose(rng).unwrap());
        // Some of the files are the same.
        let text = match rng.random() {
            true => rng.random_range(0..5),
            false => self.next_text,
        };
        self.next_text += 1;
        let text = text.to_string();
        let history = state.history(&path(at));
        let older = history
            .choose(rng)
            .map(|entry| (entry.id, entry.op.kind.content()));
        let kind = match (rng.random_range(0..10), older) {
            (0, _) => delete(at),
            (1, _) if at != to => rename(at, to, &text),
            (2, Some((of, Some(content)))) if self.peers[i].blobs.contains(content) => {
                OpKind::Restore {
                    path: path(at),
                    of,
                    content: *content,
                }
            }
            _ => put(at, &text),
        };
        // Mostly, the writer saw everything. Else, it saw some of it, or an old version.
        let mut base = heads(state, &kind);
        if rng.random_ratio(1, 4) {
            base.retain(|_| rng.random());
            base.extend(
                history
                    .choose(rng)
                    .map(|entry| entry.version)
                    .filter(|v| v.path == path(at))
                    .map(|v| v.id),
            );
        }
        base.truncate(Op::MAX_PARENTS);
        self.sign(i, kind, base);
    }

    /// Merges the first two heads of a path, as any device would do it.
    fn merge(&mut self, i: usize) {
        let state = self.peers[i].state();
        let paths = PATHS.map(|at| (at, state.heads(&path(at))));
        let mut forks = paths.iter().filter(|(_, heads)| heads.len() > 1);
        if let Some((at, heads)) = forks.next() {
            let text = format!("{:?} + {:?}", heads[0].content, heads[1].content);
            let base = vec![heads[0].id, heads[1].id];
            self.sign(i, merge(at, &text), base);
        }
    }

    fn sign(&mut self, i: usize, kind: OpKind, base: Vec<VersionId>) {
        let Peer {
            n,
            engine,
            blobs,
            wall,
            told,
            ..
        } = &mut self.peers[i];
        blobs.extend(kind.content());
        self.contents
            .extend(kind.content().map(|content| (key(*n).id(), *content)));
        let effects = match engine.write(*wall, local_write(*n, kind, base)) {
            Ok((id, effects)) => {
                assert!(engine.store().has(id));
                // Decision D8. It knew that its log was longer.
                let members = engine.state().members();
                for (other, (_, tips)) in told {
                    for tip in tips.iter().filter(|_| members.is_member(*other)) {
                        assert!(engine.store().has(tip.op), "{other} has {tip:?}");
                    }
                }
                self.written.push(engine.state().signed(&id).unwrap());
                effects
            }
            Err(WriteError::Draft(DraftError::Forked | DraftError::NotAWriter)) => {
                return self.new_key(i);
            }
            // Its own ops are on their way to it.
            Err(WriteError::Draft(DraftError::Behind)) => {
                if self.rng.random_ratio(1, 4) {
                    engine.stop_waiting();
                    // It still has to wait for those that are here.
                    let (before, ready) = (told.len(), engine.ready());
                    told.retain(|_, (link, _)| ready.contains_key(link));
                    if told.len() < before {
                        self.saw("gave up");
                    }
                }
                return self.saw("behind");
            }
            Err(error) => panic!("{error}"),
        };
        self.act(i, effects);
    }

    fn tell_members(&mut self, i: usize) {
        self.tell(i, Event::Members(self.members.clone()));
    }

    /// The process ends and starts again, with what is on its disk.
    fn restart(&mut self, i: usize) {
        let peer = &self.peers[i];
        let after = peer.disk().load();
        assert_eq!(
            after.digest(),
            peer.state().digest(),
            "after a restart of {i}"
        );
        assert_eq!(after.held(), 0);
        // A file can be gone as well.
        if self.rng.random_ratio(1, 4) {
            let blobs: Vec<_> = peer.blobs.iter().copied().collect();
            if let Some(content) = blobs.choose(&mut self.rng) {
                self.lose(i, [*content]);
            }
        }
        self.start(i, self.peers[i].disk().clone());
    }

    fn start(&mut self, i: usize, disk: Disk) {
        for link in self.links(i) {
            let end = self.end(i, link);
            self.leave(link, end);
        }
        self.fetches.retain(|fetch| fetch.peer != i);
        let peer = &mut self.peers[i];
        peer.engine = Engine::new(disk.load(), disk, key(peer.n));
        peer.told.clear();
    }

    fn lose(&mut self, i: usize, contents: impl IntoIterator<Item = Content>) {
        for content in contents {
            self.peers[i].blobs.remove(&content);
            self.lost.insert(content);
        }
        self.saw("lost file");
    }

    fn restore_backup(&mut self, i: usize) {
        let peer = &self.peers[i];
        let (backup, blobs) = peer.backup.clone();
        let ops = peer.disk().ops.iter().map(SignedOp::id);
        self.rolled_back.extend(ops.filter(|id| !backup.has(*id)));
        let newer: Vec<_> = peer.blobs.difference(&blobs).copied().collect();
        self.lose(i, newer);
        self.start(i, backup);
        self.saw("restored");
    }

    /// The owner removes a device or makes it a reader, as of some op that the owner knows.
    fn stop(&mut self, i: usize) {
        let Peer { n, .. } = self.peers[i];
        let id = key(n).id();
        if i == 0 || !self.members.is_writer(id) {
            return;
        }
        let owner = &self.peers[0].disk().ops;
        let known = owner.iter().filter(|op| op.header().unwrap().writer == id);
        let last = known
            .collect::<Vec<_>>()
            .choose(&mut self.rng)
            .map(|op| tip(op));
        self.stopped.insert(id, last.map(|last| last.op));
        if self.rng.random() {
            self.members.remove(id, last);
            self.saw("removed");
        } else {
            self.members.bind(id, member(n, Role::Reader(last)));
            self.saw("made a reader");
        }
    }

    /// A device that cannot go on gets a new key, as if it were new.
    fn new_key(&mut self, i: usize) {
        self.saw("new key");
        let n = self.next_key;
        self.next_key += 1;
        self.members.bind(key(n).id(), member(n, Role::Writer));
        self.peers[i].n = n;
        self.start(i, self.peers[i].disk().clone());
        self.tell_members(i);
    }

    /// All trouble ends. The peers are connected somehow, though not all to each other, and must
    /// agree in the end.
    fn heal(&mut self) {
        self.is_calm = true;
        for link in self.wires.keys().copied().collect::<Vec<_>>() {
            self.cut(link);
        }
        for i in 0..PEERS {
            self.peers[i].side = false;
            self.tell_members(i);
            // Some of those that were removed join again.
            if !self.members.is_member(self.peers[i].id()) && self.rng.random() {
                self.new_key(i);
            }
        }
        for i in 0..PEERS {
            self.tell_members(i);
        }
        let members = self.members();
        for (at, i) in members.iter().enumerate().skip(1) {
            let j = members[self.rng.random_range(0..at)];
            self.connect(*i, j);
        }
        for i in (0..PEERS).filter(|i| !members.contains(i)) {
            self.connect(i, members[0]);
        }

        for _ in 0..MAX_SETTLE {
            if !self.is_quiet() {
                self.go_on();
                continue;
            }
            // What nobody has cannot come.
            let has_all = |i: &usize| {
                let peer = &self.peers[*i];
                let contents = peer.contents().into_iter();
                let mut missing = contents.filter(|content| !peer.engine.has(content));
                let has = |content: &Content| {
                    members
                        .iter()
                        .any(|j| self.peers[*j].blobs.contains(content))
                };
                !missing.any(|content| has(&content))
            };
            if members.iter().all(has_all) {
                return;
            }
            let next = members
                .iter()
                .filter_map(|i| self.peers[*i].engine.wake_at());
            self.now = self.now.max(next.min().expect("someone will ask again"));
            self.go_on();
        }
        panic!("it does not settle");
    }

    /// The peers that are members now.
    fn members(&self) -> Vec<usize> {
        let is_member = |i: &usize| self.members.is_member(self.peers[*i].id());
        (0..PEERS).filter(is_member).collect()
    }

    fn check(&mut self) {
        let mut seen = Vec::new();
        // What a device wrote when it no longer could counts for nobody, so it may be anywhere.
        let written = self.written.iter().map(|op| (op.id(), op.read().unwrap()));
        let written: BTreeMap<_, _> = written.collect();
        let mut in_time = BTreeSet::new();
        for last in self.stopped.values() {
            let mut next = *last;
            while let Some(id) = next {
                in_time.insert(id);
                next = written[&id].prev;
            }
        }
        let counts =
            |id: &OpId| !self.stopped.contains_key(&written[id].writer) || in_time.contains(id);
        let ops = |peer: &Peer| {
            let ops = peer.disk().ops.iter().map(SignedOp::id);
            ops.filter(counts).collect::<BTreeSet<_>>()
        };

        let members = self.members();
        let first = &self.peers[members[0]];
        let state = first.state();
        for i in &members {
            let peer = &self.peers[*i];
            assert_eq!(ops(peer), ops(first), "device {}", peer.n);
            for path in PATHS.map(path) {
                let ids = |state: &FolderState| -> Vec<_> {
                    state.heads(&path).iter().map(|head| head.id).collect()
                };
                assert_eq!(ids(peer.state()), ids(state));
            }
            assert_eq!(peer.state().tree(), state.tree());
            let stored = peer.disk().load();
            assert_eq!(stored.digest(), peer.state().digest());
            for content in peer.contents() {
                let has_it = peer.blobs.contains(&content);
                assert_eq!(has_it, peer.engine.has(&content));
                // Others may have had its op in time, but not yet the file.
                let is_cut_off =
                    |i: &usize| !members.contains(i) && self.peers[*i].blobs.contains(&content);
                assert!(
                    has_it || self.lost.contains(&content) || (0..PEERS).any(|i| is_cut_off(&i)),
                    "{content:?} is lost"
                );
            }
        }
        // Only a restored backup can lose an op, and only if nobody else had it. Or it is on a
        // device that was removed before it could pass it on.
        for id in written.keys().filter(|id| counts(id)) {
            let has_it = |i: usize| self.peers[i].disk().has(*id);
            let is_cut_off = || (0..PEERS).any(|i| !members.contains(&i) && has_it(i));
            let is_here = state.op(id).is_some();
            assert!(
                is_here || self.rolled_back.contains(id) || is_cut_off(),
                "{id} is lost"
            );
        }

        let tree = state.tree();
        let mut shown: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for file in tree.values().map(|ids| state.version(&ids[0]).unwrap()) {
            shown.entry(&file.path).or_default().push(file.content);
        }
        for path in PATHS.map(path) {
            // Each head is on disk, and all else that counts is below a head.
            let heads = state.heads(&path);
            if heads.len() > 1 {
                seen.push("conflict");
            }
            for head in heads.iter().filter(|head| head.content.is_some()) {
                assert!(
                    shown[&path].contains(&head.content),
                    "{head:?} is not shown"
                );
            }
            // Every op that counts is shown, unless someone who saw it replaced it. This is worked
            // out from the ops and not from the versions, since those are what is being checked.
            let mut history = state.history(&path);
            history.retain(|entry| entry.version.path == path);
            let mut replaced = BTreeSet::new();
            // An op comes before the ones that it names.
            for entry in &history {
                if entry.counts || replaced.contains(&entry.id) {
                    replaced.extend(entry.op.parents.iter().copied());
                }
            }
            for LogEntry {
                id,
                op,
                version,
                counts,
                ..
            } in history
            {
                // The same merge by someone else is as good as this one.
                let same = match op.kind {
                    OpKind::Merge { .. } => version.ops.clone(),
                    _ => [id].into(),
                };
                if same.len() > 1 {
                    seen.push("same merge");
                }
                if !counts {
                    seen.push("void");
                } else if version.content.is_some() && same.is_disjoint(&replaced) {
                    let shown = shown
                        .get(&path)
                        .is_some_and(|s| s.contains(&version.content));
                    assert!(shown, "{op:?} is lost");
                }
            }
        }
        seen.into_iter().for_each(|trouble| self.saw(trouble));
    }
}

fn run(seed: u64) -> (Hash, Seen) {
    let mut world = World::new(seed);
    for _ in 0..STEPS {
        world.step();
    }
    world.heal();
    world.check();
    world.trace.update(world.peers[0].state().digest().as_ref());
    world.trace.update(&world.rng.next_u64().to_le_bytes());
    (Hash(world.trace.finalize().into()), world.seen)
}

#[test]
fn devices_agree_and_no_write_is_lost() {
    let number = |name| std::env::var(name).ok().map(|value| value.parse().unwrap());
    if let Some(seed) = number("MYLLA_SIM_SEED") {
        let (trace, seen) = run(seed);
        return println!("{trace} {seen:?}");
    }
    let seeds = number("MYLLA_SIM_SEEDS").unwrap_or(SEEDS);
    let mut total = Seen::default();
    for seed in 0..seeds {
        let result = std::panic::catch_unwind(|| run(seed));
        let (_, seen) = result.unwrap_or_else(|_| panic!("run again with MYLLA_SIM_SEED={seed}"));
        for (trouble, count) in seen {
            *total.entry(trouble).or_default() += count;
        }
    }
    println!("{total:?}");
    for trouble in [
        "held",
        "behind",
        "new key",
        "removed",
        "made a reader",
        "restored",
        "conflict",
        "void",
        "same merge",
        "two links",
        "crash",
        "lost file",
        "not there yet",
        "old version",
        "more urgent",
        "gave up",
    ] {
        let count = total.get(trouble).copied().unwrap_or_default();
        assert!(u64::from(count) > seeds / 20, "too kind: {total:?}");
    }
}

#[test]
fn the_same_seed_gives_the_same_run() {
    for seed in 0..5 {
        assert_eq!(run(seed), run(seed));
    }
    assert_ne!(run(0).0, run(1).0);
}
