//! Runs 2 to 5 engines through random writes and random trouble, and checks that they end up with
//! the same folder and the same files on disk, and that no write is lost. docs/SIM.md says what
//! happens in a run, what is checked, and which seeds found bugs.
//!
//! One seed decides everything, so a failure can be run again:
//!
//! ```sh
//! MYLLA_SIM_SEED=17 cargo test -p mylla-core --test sim -- --nocapture
//! ```
//!
//! `MYLLA_SIM_SEEDS=5000` tries that many seeds, from `MYLLA_SIM_FROM` on. The seeds in `seeds.txt`
//! run every time.
//!
//! The network is like QUIC: what comes through a link is whole and in order, but the link can
//! break at any time, and each end notices that in its own time. `tests/state.rs` has the ops
//! arrive in any order.

#[path = "../common/mod.rs"]
mod common;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use common::{
    dir::{Dir, temp},
    *,
};
use mylla_core::{
    chunk::{Content, Part, Walk, read_node},
    engine::{Effect, Engine, Event, Fetched, Link, WriteError, at_a_time},
    files::{FileSystem, Found, Outcome, Room, Skip, Step, Swap},
    fork::How,
    id::{DeviceId, Hash, OpId, VersionId},
    member::{MemberSet, Role},
    merge::{MergeOutcome, merge3},
    op::{DeviceKey, Op, OpKind, SignedOp, Tip},
    path::RelPath,
    proto::{Frontier, Msg, Priority},
    state::{DraftError, FolderState, LogEntry},
};
use rand::{
    Rng, RngExt, SeedableRng,
    rngs::ChaCha8Rng,
    seq::{IndexedRandom, SliceRandom},
};

const SEEDS: u64 = 100;
/// How many devices a run has, at least and at most. The seed decides.
const PEERS: std::ops::RangeInclusive<usize> = 2..=5;
const STEPS: usize = 250;
/// More than enough for all to settle, once the trouble has ended.
const MAX_SETTLE: usize = 100_000;
/// How often all of them may find something to do about their files after that.
const MAX_ROUNDS: usize = 50;
/// How long a collection keeps what was imported, for the op that will name it (`mylla::store::PIN`).
const PIN: u64 = 3_600_000;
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
    /// The content store: the ids of the blobs in it, nodes and chunks alike.
    store: BTreeSet<Hash>,
    /// Blobs that only purged content has, as of the last collection. The store does not send them.
    /// It forgets this when it stops.
    refused: BTreeSet<Hash>,
    /// The trees of purged content, as of the last collection. It forgets this when it stops.
    purged: BTreeSet<Hash>,
    /// Content that was imported, and when, since the start. A collection keeps it for a while.
    pins: Vec<(u64, Content)>,
    /// How many purges the engine knew of the last time we looked.
    purges: usize,
    /// Whether a fetch found a blob here that it refused, or stored one, or an import of content
    /// that is not purged stored one. Then a collection comes soon, which works out again what to
    /// refuse (`Gc::fetched`, `Gc::imported_refused`).
    is_due: bool,
    backup: (Disk, BTreeSet<Hash>),
    /// Its files, which outlive a crash.
    dir: Dir,
    /// Peers on different sides cannot reach each other.
    side: bool,
    /// Its own clock.
    wall: i64,
    /// Content that was replaced before this is not kept (spec §4.8), as its daemon's config says.
    cutoff: Option<i64>,
    /// The last that each other device has said about later ops of this one, and on which link.
    /// Until these are here, it must not write, unless it has given up.
    told: BTreeMap<DeviceId, (Link, Vec<Tip>)>,
    /// How often it has been started.
    starts: u32,
    was_restored: bool,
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

    /// Whether every blob of some content is in the store.
    fn has_all(&self, content: &Content) -> bool {
        parts(content)
            .iter()
            .all(|part| self.store.contains(&part.id()))
    }

    /// Puts content in the store, as when a file is read or an API write comes. A file that shows
    /// purged content is read again and again, and a collection would only find the same.
    fn import(&mut self, now: u64, content: &Content) {
        let ids = parts(content)
            .iter()
            .map(|part| part.id())
            .collect::<Vec<_>>();
        let is_refused = ids.iter().any(|id| self.refused.contains(id));
        self.is_due |= is_refused && !self.purged.contains(&content.tree);
        self.store.extend(ids);
        self.pins.push((now, without_exec(content)));
    }

    /// The contents that it should have: of all files, and of all that they were before, as far as
    /// it keeps them.
    fn contents(&self) -> BTreeSet<Content> {
        let kept = self.engine.kept();
        let paths = PATHS.map(path).into_iter();
        let history = paths.flat_map(|path| self.state().history(&path));
        let counts = history.filter(|entry| entry.counts);
        let contents = counts.filter_map(|entry| entry.version.content);
        let contents = contents.map(|content| without_exec(&content));
        contents.filter(|content| kept.contains(content)).collect()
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

/// One peer has a Mac, and one has a disk that knows no executable files. On half of the runs, all
/// of its files look executable, as on FAT.
fn file_system(n: u32) -> FileSystem {
    FileSystem {
        ignores_case: n == 1,
        keeps_exec: n != 2,
    }
}

/// What a large file starts with: one that is merged as text, or one that is too large for that.
fn large(rng: &mut ChaCha8Rng) -> &'static str {
    match rng.random_ratio(1, 4) {
        true => HUGE,
        false => LARGE,
    }
}

/// What a device must keep, worked out from the ops rather than by `FolderState::kept`: the content
/// of every head, and of each version that an op that counts made, or replaced, at the cutoff or
/// later (spec §4.8, OPEN-QUESTIONS Q10). Not what was purged, nor what only ops that do not count
/// made. Without the executable bit.
fn needed(state: &FolderState, cutoff: Option<i64>) -> BTreeSet<Content> {
    let mut needed = BTreeSet::new();
    for path in PATHS.map(path) {
        let mut history = state.history(&path);
        history.retain(|entry| entry.version.path == path && entry.op.kind.purged().is_none());
        let counts = history.iter().filter(|entry| entry.counts);
        let counts: BTreeSet<_> = counts.map(|entry| entry.version.id).collect();
        let mut kept: BTreeSet<_> = state.heads(&path).iter().map(|head| head.id).collect();
        for entry in history.iter().filter(|entry| entry.counts) {
            if cutoff.is_none_or(|cutoff| entry.op.wall_ms >= cutoff) {
                kept.insert(entry.version.id);
                kept.extend(&entry.version.parents);
            }
        }
        let kept = kept.iter().filter(|id| counts.contains(id));
        let contents = kept.filter_map(|id| state.version(id)?.content);
        let contents = contents.filter(|content| !state.is_purged(content));
        needed.extend(contents.map(|content| without_exec(&content)));
    }
    needed
}

/// The blobs of these contents that a collection keeps, as `mylla::store::gc` marks them: each node
/// of their trees, and all that a node that is here names. A node that is not here is kept, and what
/// is below it cannot be known.
fn mark(store: &BTreeSet<Hash>, contents: &BTreeSet<Content>) -> BTreeSet<Hash> {
    let (mut marks, mut nodes) = (BTreeSet::new(), BTreeSet::new());
    for content in contents.iter().filter(|content| content.size > 0) {
        let mut todo = Vec::new();
        if nodes.insert(content.tree) {
            todo.push(content.tree);
        }
        while let Some(id) = todo.pop() {
            marks.insert(id);
            if !store.contains(&id) {
                continue;
            }
            let node = blob(id);
            let Some((level, ids)) = read_node(&node) else {
                continue;
            };
            for id in ids {
                match level {
                    0 => drop(marks.insert(id)),
                    _ if nodes.insert(id) => todo.push(id),
                    _ => {}
                }
            }
        }
    }
    marks
}

fn start(disk: Disk, key: DeviceKey, file_system: FileSystem) -> Engine<Disk> {
    let mut engine = Engine::new(disk.load(), disk.files.clone(), disk, key);
    engine.mount(file_system);
    engine
}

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
    /// What each content is.
    texts: BTreeMap<Content, String>,
    /// Who wrote which content.
    contents: BTreeSet<(DeviceId, Content)>,
    /// All contents that someone saved or wrote, or that a merge made.
    made: BTreeSet<Content>,
    /// Ops that were on a disk before it was replaced by its backup.
    rolled_back: BTreeSet<OpId>,
    /// The last op that counts, of devices that may no longer write.
    stopped: BTreeMap<DeviceId, Option<OpId>>,
    next_key: u32,
    next_link: u64,
    next_text: u32,
    next_temp: u32,
    /// Whether the trouble has ended.
    is_calm: bool,
    seen: Seen,
    trace: blake3::Hasher,
}

impl World {
    fn new(seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let count = rng.random_range(PEERS);
        let members = writers(count as u32);
        let peer = |n| {
            let disk = Disk::new(&members);
            let mut dir = Dir::new(file_system(n));
            dir.all_exec = seed % 2 == 1;
            Peer {
                n,
                engine: start(disk.clone(), key(n), file_system(n)),
                store: BTreeSet::new(),
                refused: BTreeSet::new(),
                purged: BTreeSet::new(),
                pins: Vec::new(),
                purges: 0,
                is_due: false,
                backup: (disk, BTreeSet::new()),
                dir,
                side: false,
                wall: NOON,
                cutoff: None,
                told: BTreeMap::new(),
                starts: 0,
                was_restored: false,
            }
        };
        let mut world = Self {
            rng,
            now: 0,
            peers: (0..count as u32).map(peer).collect(),
            members,
            wires: BTreeMap::new(),
            fetches: Vec::new(),
            written: Vec::new(),
            texts: BTreeMap::new(),
            contents: BTreeSet::new(),
            made: BTreeSet::new(),
            rolled_back: BTreeSet::new(),
            stopped: BTreeMap::new(),
            next_key: count as u32,
            next_link: 0,
            next_text: 100,
            next_temp: 0,
            is_calm: false,
            seen: Seen::default(),
            trace: blake3::Hasher::new(),
        };
        for i in 0..count {
            (0..i).for_each(|j| world.connect(i, j));
        }
        world
    }

    fn saw(&mut self, trouble: &'static str) {
        *self.seen.entry(trouble).or_default() += 1;
    }

    fn step(&mut self) {
        let count = self.peers.len();
        let i = self.rng.random_range(0..count);
        let j = (i + self.rng.random_range(1..count)) % count;
        let action = self.rng.random_range(0..100);
        match action {
            0..10 => self.write(i),
            10..26 => {
                self.save(i);
                if self.rng.random() {
                    self.look(i);
                }
            }
            26..30 => drop(self.look(i)),
            30..42 => drop(self.apply(i)),
            42..48 => drop(self.merge(i)),
            48..73 => (0..10).for_each(|_| self.go_on()),
            73..74 => self.purge(),
            // As every 6 hours, and a minute after a start.
            74..76 => self.collect(i),
            76..84 => self.connect(i, j),
            84..87 => self.break_link(),
            87..91 => self.tell_members(i),
            91..93 => self.change_side(i),
            93..96 => self.restart(i),
            96..97 => {
                let Peer { engine, store, .. } = &self.peers[i];
                self.peers[i].backup = (engine.store().clone(), store.clone());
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
                    match self.rng.random() {
                        true => self.write(i),
                        false => {
                            self.look(i);
                            self.apply(i);
                        }
                    }
                }
            }
            98..99 => self.stop(i),
            _ => match self.rng.random() {
                true => self.peers[i].wall += self.rng.random_range(-90_000..90_000),
                false => self.keep_less_or_more(i),
            },
        }
        self.trace.update(&[action, i as u8]);
    }

    /// One thing that was going to happen: a message or a file arrives, or a peer wakes up.
    fn go_on(&mut self) {
        self.now += self.rng.random_range(0..20);
        for i in 0..self.peers.len() {
            if self.peers[i].is_due {
                self.saw("a refused blob came again");
                self.collect(i);
            }
        }
        for i in 0..self.peers.len() {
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
        self.count_purges(i);
    }

    /// As the daemon does when the engine knows of a new purge: it stops fetching what was purged,
    /// and starts a collection, so that none of it is left or comes after it.
    fn count_purges(&mut self, i: usize) {
        let count = self.peers[i].state().purged().len();
        if self.peers[i].purges == count {
            return;
        }
        self.peers[i].purges = count;
        let state = self.peers[i].state();
        let is_purged = |fetch: &mut Fetch| fetch.peer == i && state.is_purged(&fetch.content);
        let stopped: Vec<_> = self.fetches.extract_if(.., is_purged).collect();
        for Fetch { content, .. } in stopped {
            self.saw("purge stopped a fetch");
            self.tell(i, Event::Fetched(content, Fetched::Nothing));
        }
        self.collect(i);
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
                    match priority {
                        Priority::Old => self.saw("old version"),
                        Priority::Large => self.saw("large file"),
                        Priority::Small | Priority::Asked | Priority::AskedSmall => {}
                    }
                    for by in &writers {
                        assert!(self.contents.contains(&(*by, content)));
                    }
                    // Spec §4.8: nothing that the device knows was purged comes back.
                    assert!(!self.peers[i].state().is_purged(&content), "purged");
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

    /// Gets what is missing of a file, as `mylla::sync::fetch` does: it walks the file's tree a
    /// window at a time, and asks the devices for the blobs that are not here, each from any device
    /// that has it. A node that has come shows what is below it. It goes on for as long as anything
    /// comes, so it gets all of it, some of it or nothing.
    fn fetch(&mut self, at: usize) {
        let Fetch { peer, content, .. } = self.fetches.swap_remove(at);
        let me = &self.peers[peer];
        // Also those that came after it was asked for.
        let ready: BTreeSet<_> = me.engine.ready().into_values().collect();
        let members = me.state().members();
        assert!(ready.iter().all(|device| members.is_member(*device)));
        let can_ask = |other: &Peer| {
            ready.contains(&other.id())
                && other.side == me.side
                && other.state().members().is_member(me.id())
        };
        let sources: Vec<_> = (0..self.peers.len())
            .filter(|j| can_ask(&self.peers[*j]))
            .collect();
        let window = match self.is_calm {
            true => usize::MAX,
            false => self.rng.random_range(1..=8),
        };
        let (mut walk, mut result) = (Walk::new(&content).unwrap(), Fetched::Nothing);
        let mut from = BTreeSet::new();
        loop {
            let missing = self.next_missing(peer, &mut walk, window);
            if missing.is_empty() {
                result = Fetched::All;
                break;
            }
            let mut rest = missing;
            loop {
                let before = rest.len();
                rest.retain(|part| !self.get_blob(peer, &sources, part.id(), &mut from));
                if rest.len() == before {
                    break;
                }
                result = Fetched::Some;
                if rest.is_empty() {
                    break;
                }
            }
            if !rest.is_empty() {
                break;
            }
            walk.resume();
        }
        match result {
            Fetched::All => assert!(self.peers[peer].has_all(&content)),
            Fetched::Some => self.saw("some of a file"),
            Fetched::Nothing => self.saw("not there yet"),
            Fetched::Bad(_) => unreachable!("every record here is right"),
        }
        if from.len() > 1 {
            self.saw("from several devices");
        }
        self.tell(peer, Event::Fetched(content, result));
    }

    /// The next blobs of a walk that are not here, as `mylla::store::next_missing` finds them: it
    /// goes into each node that is here, and past one that is not, at most `limit` times. A blob
    /// that is here and that the store refuses was purged with other content before this file's op
    /// came, so a collection comes soon (`Gc::fetched`).
    fn next_missing(&mut self, i: usize, walk: &mut Walk, limit: usize) -> Vec<Part> {
        let peer = &mut self.peers[i];
        let (mut missing, mut places) = (Vec::new(), 0);
        while places < limit
            && let Some(part) = walk.next_part()
        {
            let is_here = peer.store.contains(&part.id());
            peer.is_due |= is_here && peer.refused.contains(&part.id());
            match (part, is_here) {
                (Part::Node(id), true) => walk.enter(blob(id)).unwrap(),
                (Part::Chunk(_), true) => {}
                (part, false) => {
                    if let Part::Node(_) = part {
                        walk.skip();
                    }
                    places += 1;
                    if !missing.contains(&part) {
                        missing.push(part);
                    }
                }
            }
        }
        missing
    }

    /// Asks the sources for a blob, in a random order. A device sends what it has, unless it is a
    /// blob of purged content that it refuses. Until all trouble ends, a request can fail.
    fn get_blob(
        &mut self,
        i: usize,
        sources: &[usize],
        id: Hash,
        from: &mut BTreeSet<usize>,
    ) -> bool {
        let mut sources = sources.to_vec();
        sources.shuffle(&mut self.rng);
        for j in sources {
            if !self.is_calm && self.rng.random_ratio(1, 8) {
                continue;
            }
            let other = &self.peers[j];
            if other.store.contains(&id) && !other.refused.contains(&id) {
                let me = &mut self.peers[i];
                me.is_due |= me.refused.contains(&id);
                me.store.insert(id);
                from.insert(j);
                return true;
            }
        }
        false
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
        let text = match rng.random_ratio(1, 8) {
            true => format!("{}{text}\n", large(rng)),
            false => format!("{text}\n"),
        };
        self.texts.insert(content(&text), text.clone());
        let history = state.history(&path(at));
        let older = history
            .choose(rng)
            .map(|entry| (entry.id, entry.op.kind.content()));
        let kind = match (rng.random_range(0..10), older) {
            (0, _) => delete(at),
            (1, _) if at != to => rename(at, to, &text),
            (2, Some((of, Some(content)))) if self.peers[i].has_all(content) => OpKind::Restore {
                path: path(at),
                of,
                content: *content,
            },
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

    /// Someone changes a file on disk.
    fn save(&mut self, i: usize) {
        // Some of the files are conflict copies.
        let names = self.peers[i].dir.texts().into_iter().map(|(name, _)| name);
        let names: Vec<_> = names.map(str::to_owned).collect();
        let name = match names.choose(&mut self.rng) {
            Some(name) if self.rng.random_ratio(3, 4) => name.clone(),
            _ => PATHS.choose(&mut self.rng).unwrap().to_string(),
        };
        self.save_as(i, &name);
    }

    fn save_as(&mut self, i: usize, name: &str) {
        let rng = &mut self.rng;
        let dir = &mut self.peers[i].dir;
        // Often, two saves share a tick of the clock.
        dir.now_ns += rng.random_range(0..3) * 40_000_000;
        match rng.random_range(0..13) {
            0 => drop(dir.remove(name)),
            12 => drop(dir.make_dir(name)),
            1 | 2 => drop(dir.rename(name, PATHS.choose(rng).unwrap())),
            3 if dir.get(name).is_some() => {
                let exec = dir.get(name).unwrap().exec;
                dir.set_exec(name, !exec);
            }
            _ => {
                let text = dir.get(name).map_or("", |file| &file.text);
                let mut lines: Vec<_> = text.lines().map(str::to_owned).collect();
                if lines.is_empty() && rng.random_ratio(1, 8) {
                    lines.push(large(rng).trim_end().to_owned());
                }
                self.next_text += 1;
                let line = match rng.random_ratio(1, 4) {
                    true => rng.random_range(0..5),
                    false => self.next_text,
                };
                let line = line.to_string();
                let at = rng.random_range(0..=lines.len());
                match rng.random_range(0..10) {
                    0 => lines = vec![line],
                    1 | 2 if at < lines.len() => lines[at] = line,
                    3 if at < lines.len() => drop(lines.remove(at)),
                    4 => lines.insert(at, line),
                    _ => lines.push(line),
                }
                let text: String = lines.into_iter().map(|line| line + "\n").collect();
                self.made.insert(content(&text));
                match rng.random() {
                    true => drop(dir.write(name, &text)),
                    false => drop(dir.replace(name, &text)),
                }
            }
        }
    }

    /// Reads a file, and puts it in the content store.
    fn read(&mut self, i: usize, name: &str) -> Option<Found> {
        let peer = &mut self.peers[i];
        let file = peer.dir.read(name)?;
        let text = peer.dir.get(name).unwrap().text.clone();
        peer.import(self.now, &file.content);
        self.texts.insert(content(&text), text);
        Some(file)
    }

    /// The daemon looks at some files, or at all of them.
    fn look(&mut self, i: usize) -> bool {
        let places = match self.is_calm || self.rng.random_ratio(1, 4) {
            true => vec![""],
            false => PATHS.sample(&mut self.rng, 4).copied().collect(),
        };
        self.look_at(i, &places)
    }

    /// Returns whether the device could write down all that was new.
    fn look_at(&mut self, i: usize, places: &[&str]) -> bool {
        let peer = &self.peers[i];
        let found = peer.dir.look(&peer.engine, places);
        for file in found.values().flatten() {
            self.read(i, &file.spelling);
        }
        let is_all = places == [""];
        let outcome = self.tell_files(i, |engine, wall| engine.found(wall, true, found));
        if is_all && outcome {
            let engine = &mut self.peers[i].engine;
            let Ok(()) = engine.looked_at_all(1);
        }
        outcome
    }

    /// Tells the engine about files, and checks the ops that it makes of them.
    fn tell_files(
        &mut self,
        i: usize,
        tell: impl FnOnce(&mut Engine<Disk>, i64) -> Result<Outcome, std::convert::Infallible>,
    ) -> bool {
        let peer = &mut self.peers[i];
        let before = peer.disk().ops.len();
        let Ok(outcome) = tell(&mut peer.engine, peer.wall);
        self.check_ops(i, before);
        let refused: BTreeSet<_> = outcome
            .refused
            .values()
            .map(|error| format!("{error:?}"))
            .collect();
        self.act(i, outcome.effects);
        match refused.first().map(String::as_str) {
            None => return true,
            Some("Behind") => self.wait_or_not(i),
            Some("Forked" | "NotAWriter") => {
                self.saw("refused");
                if !self.is_calm && self.rng.random_ratio(1, 8) {
                    self.new_key(i);
                }
            }
            // Someone saved what the owner purged. It stays on that disk, and goes nowhere.
            Some("Purged") => self.saw("purged, refused"),
            Some(error) => panic!("{error}"),
        }
        false
    }

    /// Checks the last ops of a device, which it has just made.
    fn check_ops(&mut self, i: usize, before: usize) {
        let Peer { engine, told, .. } = &self.peers[i];
        let new = &engine.store().ops[before..];
        if new.is_empty() {
            return;
        }
        // Decision D8. It knew that its log was longer.
        let members = engine.state().members();
        for (other, (_, tips)) in told {
            for tip in tips.iter().filter(|_| members.is_member(*other)) {
                assert!(engine.store().has(tip.op), "{other} has {tip:?}");
            }
        }
        let by = self.peers[i].id();
        for content in new
            .iter()
            .filter_map(|op| op.read().unwrap().kind.content().copied())
        {
            self.contents.insert((by, without_exec(&content)));
            self.made.insert(without_exec(&content));
        }
        self.written.extend(new.iter().cloned());
    }

    /// Its own ops are on their way to it.
    fn wait_or_not(&mut self, i: usize) {
        let Peer { engine, told, .. } = &mut self.peers[i];
        if self.rng.random() {
            engine.stop_waiting();
            // It still has to wait for those that are here.
            let (before, ready) = (told.len(), engine.ready());
            told.retain(|_, (link, _)| ready.contains_key(link));
            if told.len() < before {
                self.saw("gave up");
            }
        }
        self.saw("behind");
    }

    fn merge(&mut self, i: usize) -> bool {
        let Some(fork) = self.peers[i].engine.next_merge() else {
            return false;
        };
        let result = match &fork.how {
            How::Known(content) => Some(*content),
            How::Texts { base, ours, theirs } => {
                let peer = &self.peers[i];
                let [base, ours, theirs] = [base, ours, theirs].map(|content| {
                    assert!(peer.has_all(content));
                    self.texts[&without_exec(content)].as_bytes()
                });
                match merge3(&fork.path, base, ours, theirs) {
                    MergeOutcome::Clean(text) => {
                        let text = String::from_utf8(text).unwrap();
                        let content = content(&text);
                        self.texts.insert(content, text);
                        Some(content)
                    }
                    MergeOutcome::Conflict => None,
                }
            }
        };
        if result.is_none() {
            self.saw("overlap");
        }
        let peer = &mut self.peers[i];
        if let Some(content) = &result {
            peer.import(self.now, content);
        }
        let before = peer.disk().ops.len();
        let effects = peer.engine.merged(peer.wall, fork, result).unwrap();
        self.check_ops(i, before);
        self.saw("merge");
        self.act(i, effects);
        true
    }

    /// The daemon makes the files what they should be, in the steps of `src/files.rs`. Meanwhile,
    /// people go on, and it can crash. Returns whether any file has changed.
    fn apply(&mut self, i: usize) -> bool {
        let room = match self.is_calm {
            true => Room {
                small: usize::MAX,
                large: usize::MAX,
            },
            false => Room {
                small: self.rng.random_range(1..8),
                large: self.rng.random_range(0..3),
            },
        };
        // Mostly, conflict copies wait for the merge.
        let mut merging = self.peers[i].engine.merging();
        merging.retain(|_, _| !self.is_calm && self.rng.random_ratio(3, 4));
        let skip = |path: &RelPath| merging.contains_key(path).then_some(Skip::Merging);
        let Ok(steps) = self.peers[i].engine.plan(skip, room);
        let mut has_news = false;
        let starts = self.peers[i].starts;
        let has_crashed = |world: &mut Self| {
            if !world.is_calm && world.rng.random_ratio(1, 60) {
                world.saw("crash while writing files");
                world.restart(i);
            }
            world.peers[i].starts != starts
        };
        for step in steps {
            let Some(swap) = self.prepare(i, step) else {
                self.look_at(i, &[""]);
                if self.peers[i].starts != starts {
                    return true;
                }
                continue;
            };
            if has_crashed(self) {
                return true;
            }
            let Ok(swaps) = self.peers[i].engine.will_swap(vec![swap.clone()]);
            if swaps.is_empty() {
                self.saw("outdated");
                self.remove(i, &swap.temp);
                continue;
            }
            // Someone saves just then, often the same file.
            if !self.is_calm && self.rng.random_ratio(1, 4) {
                match self.rng.random() {
                    true => self.save(i),
                    false => self.save_as(i, &swap.spelling),
                }
            }
            if has_crashed(self) {
                return true;
            }
            let dir = &mut self.peers[i].dir;
            let name = &swap.spelling;
            let mut is_cleared = false;
            let has_swapped = match (&swap.before, swap.after.is_empty()) {
                (Some(_), false) if dir.get(name).is_some() => {
                    dir.swap(&swap.temp, name);
                    true
                }
                (Some(_), false) => false,
                (Some(_), true) => dir.rename(name, &swap.temp),
                // Nothing syncs empty directories, so one that has the name goes (`mylla::fs`).
                (None, _) => {
                    is_cleared = dir.clear_way(name);
                    dir.get(name).is_none() && dir.rename(&swap.temp, name)
                }
            };
            if is_cleared {
                self.saw("empty directory in the way");
            }
            let dir = &mut self.peers[i].dir;
            if !has_swapped {
                self.saw("in the way");
                let Ok(()) = self.peers[i]
                    .engine
                    .removed(std::slice::from_ref(&swap.temp));
                self.remove(i, &swap.temp);
                continue;
            }
            has_news = true;
            let file = dir.get(name).filter(|_| !swap.after.is_empty());
            let stamp = file.map(|file| (file.stamp(), dir.now_ns));
            if has_crashed(self) {
                return true;
            }
            let Ok(()) = self.peers[i]
                .engine
                .swapped(vec![(swap.temp.clone(), stamp)]);
            // The directory was not synced, and the crash undoes the swap.
            if !self.is_calm && self.rng.random_ratio(1, 60) {
                self.saw("crash undid a swap");
                let dir = &mut self.peers[i].dir;
                match (&swap.before, swap.after.is_empty()) {
                    (Some(_), false) => dir.swap(&swap.temp, name),
                    (Some(_), true) => assert!(dir.rename(&swap.temp, name)),
                    (None, _) => assert!(dir.rename(name, &swap.temp)),
                }
                self.restart(i);
                return true;
            }
            if has_crashed(self) {
                return true;
            }
            self.clean_up(i);
            if self.peers[i].starts != starts {
                return true;
            }
        }
        has_news
    }

    /// Writes the temporary file, if what is there is what we expect.
    fn prepare(&mut self, i: usize, step: Step) -> Option<Swap> {
        self.next_temp += 1;
        let temp = temp(&step.spelling, self.next_temp);
        let peer = &mut self.peers[i];
        let is_expected = match (&step.before, peer.dir.get(&step.spelling)) {
            (None, None) => true,
            (Some(entry), Some(file)) => entry.is_current(file.stamp()),
            _ => false,
        };
        if !is_expected {
            return None;
        }
        if let Some((_, content)) = &step.after {
            let text = &self.texts[&without_exec(content)];
            // The daemon writes a file only when all of it is here, and never what was purged.
            assert!(peer.has_all(content));
            assert!(!peer.state().is_purged(content), "purged");
            if !peer.dir.create(&temp, text, content.exec) {
                // A file is where its directory should be.
                return None;
            }
        }
        Some(step.swap(temp))
    }

    /// Looks at the files that came out of their places, and removes them.
    fn clean_up(&mut self, i: usize) {
        let starts = self.peers[i].starts;
        for (temp, swap) in self.peers[i].engine.files().swaps.clone() {
            if let Some(file) = self.read(i, &temp) {
                let is_kept =
                    self.tell_files(i, |engine, wall| engine.came_out(wall, true, &temp, &file));
                if self.peers[i].starts != starts {
                    return;
                }
                if !is_kept {
                    self.saw("waits to be removed");
                    continue;
                }
                self.remove(i, &temp);
            }
            self.forget(i, &swap);
        }
    }

    /// The swap is over. After a deletion, the directories that are empty now go as well.
    fn forget(&mut self, i: usize, swap: &Swap) {
        let Peer { dir, engine, .. } = &mut self.peers[i];
        if swap.after.is_empty() {
            dir.remove_empty_dirs(&swap.spelling);
        }
        let Ok(()) = engine.removed(std::slice::from_ref(&swap.temp));
    }

    /// Decision D3: the daemon only removes what is in the folder's history for good.
    fn remove(&mut self, i: usize, temp: &str) {
        let Peer { dir, engine, .. } = &mut self.peers[i];
        let Some(file) = dir.get(temp) else {
            return;
        };
        let content = without_exec(&file.content());
        let mut ops = engine.store().ops.iter().map(|op| op.read().unwrap());
        let is_kept = ops.any(|op| op.kind.content().map(without_exec) == Some(content));
        assert!(is_kept, "{:?} is gone", file.text);
        dir.remove(temp);
    }

    /// After a crash: finds out which files have swapped names.
    fn recover(&mut self, i: usize) {
        let starts = self.peers[i].starts;
        for (temp, swap) in self.peers[i].engine.files().swaps.clone() {
            let file = self.read(i, &temp);
            let is_there = self.peers[i].dir.get(&swap.spelling).is_some();
            let is_kept = self.tell_files(i, |engine, wall| {
                engine.recover(wall, true, &temp, file.as_ref(), is_there)
            });
            if self.peers[i].starts != starts {
                return;
            }
            if is_kept {
                self.remove(i, &temp);
                self.forget(i, &swap);
            } else {
                self.saw("waits to be removed");
            }
        }
        self.remove_leftovers(i);
    }

    /// After a crash, there can be temporary files that the index does not know. After a restored
    /// backup, they can be all that is left of what someone saved. Those stay.
    fn remove_leftovers(&mut self, i: usize) {
        for temp in self.peers[i].dir.temps() {
            let Peer { engine, dir, .. } = &self.peers[i];
            let content = dir.get(&temp).unwrap().content();
            if !engine.files().swaps.contains_key(&temp) && engine.knows(&content) {
                self.remove(i, &temp);
            }
        }
    }

    fn sign(&mut self, i: usize, kind: OpKind, base: Vec<VersionId>) {
        let now = self.now;
        let peer = &mut self.peers[i];
        if let Some(content) = kind.content() {
            peer.import(now, content);
        }
        let Peer {
            n, engine, wall, ..
        } = peer;
        let before = engine.store().ops.len();
        let effects = match engine.write(*wall, local_write(*n, kind, base)) {
            Ok((id, effects)) => {
                assert!(engine.store().has(id));
                effects
            }
            Err(WriteError::Draft(DraftError::Forked | DraftError::NotAWriter)) => {
                return self.new_key(i);
            }
            Err(WriteError::Draft(DraftError::Behind)) => return self.wait_or_not(i),
            Err(WriteError::Draft(DraftError::Purged)) => return self.saw("purged, refused"),
            Err(error) => panic!("{error}"),
        };
        self.check_ops(i, before);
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
        // A blob can be gone as well.
        if self.rng.random_ratio(1, 4) {
            let blobs: Vec<_> = peer.store.iter().copied().collect();
            if let Some(id) = blobs.choose(&mut self.rng) {
                self.lose(i, [*id]);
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
        peer.engine = start(disk, key(peer.n), peer.dir.file_system).with_cutoff(peer.cutoff);
        peer.told.clear();
        // What the store kept in memory.
        (peer.pins, peer.refused, peer.purges) = (Vec::new(), BTreeSet::new(), 0);
        peer.purged.clear();
        peer.is_due = false;
        peer.starts += 1;
        self.recover(i);
    }

    /// Makes all files on disk what they should be. Returns whether there was anything to do.
    ///
    /// A file can be where a directory should be. If it is one that a reader wrote, that stays so.
    fn settle_files(&mut self, i: usize) -> bool {
        let before = self.peers[i].disk().ops.len();
        self.peers[i].dir.wait();
        self.look_at(i, &[""]);
        if self.change_purged(i) {
            self.look_at(i, &[""]);
        }
        self.clean_up(i);
        self.remove_leftovers(i);
        while self.merge(i) {}
        self.apply(i) || self.peers[i].disk().ops.len() > before
    }

    /// People change the files that show what the owner purged, as `status` tells them to, and
    /// delete those that a swap left over. Returns whether there were any.
    fn change_purged(&mut self, i: usize) -> bool {
        let Peer { dir, engine, .. } = &mut self.peers[i];
        let temps = engine.files().swaps.keys();
        let shown = |temp: &&String| dir.get(temp).map(|file| without_exec(&file.content()));
        let left_over: Vec<_> = temps
            .filter(|temp| shown(temp).is_some_and(|content| engine.state().is_purged(&content)))
            .cloned()
            .collect();
        for temp in &left_over {
            assert!(dir.remove(temp));
        }
        if !left_over.is_empty() {
            self.saw("purged, left over");
        }
        let refused = self.peers[i].engine.refused().iter();
        let purged = refused.filter(|(_, error)| matches!(error, DraftError::Purged));
        let paths: Vec<_> = purged.map(|(path, _)| path.as_str().to_owned()).collect();
        for path in &paths {
            let dir = &mut self.peers[i].dir;
            // It may be gone since the last look.
            let Some(name) = dir.spelling(path) else {
                continue;
            };
            self.next_text += 1;
            let text = format!("{}{}\n", dir.get(&name).unwrap().text, self.next_text);
            self.made.insert(content(&text));
            assert!(dir.write(&name, &text));
            self.saw("purged, changed");
        }
        !paths.is_empty() || !left_over.is_empty()
    }

    /// Its config changes: it keeps the content that was replaced at some other time or later, or
    /// all of it. The heads, and so the files, are the same for every cutoff.
    fn keep_less_or_more(&mut self, i: usize) {
        let cutoff = match self.rng.random_ratio(1, 4) {
            true => None,
            false => Some(NOON + self.rng.random_range(-60_000..120_000)),
        };
        self.peers[i].cutoff = cutoff;
        self.collect(i);
        let peer = &self.peers[i];
        let (kept, all) = (peer.engine.kept(), peer.state().kept(None));
        if kept.len() < all.len() {
            self.saw("collected");
        }
    }

    /// What a daemon's collection does, as `mylla::sync::Folder::collect`: the engine keeps what it
    /// should, and asks for content that is kept again since the last one, as when an op came that
    /// builds on an old version. Then the store deletes the rest.
    fn collect(&mut self, i: usize) {
        let peer = &mut self.peers[i];
        let effects = peer.engine.set_cutoff(peer.cutoff);
        self.act(i, effects);
        self.gc(i);
    }

    /// A collection of the store, as `mylla::store::gc` does it: it keeps the blobs of the files
    /// that the engine keeps, and of those imported a short while ago, and deletes all else. From
    /// then on it refuses to send the blobs that only purged content has.
    fn gc(&mut self, i: usize) {
        let now = self.now;
        let peer = &mut self.peers[i];
        peer.is_due = false;
        let state = peer.engine.state();
        let purged: BTreeSet<_> = state.purged().keys().copied().collect();
        peer.pins.retain(|(at, _)| now < at + PIN);
        let pinned = peer.pins.iter().map(|(_, content)| *content);
        let mut keep = peer.engine.kept();
        // What a head or a version that it keeps needs (spec §4.8), worked out from the ops. The
        // engine keeps it, not only a pin: those go after an hour, or at a restart.
        let needed = needed(state, peer.cutoff);
        assert!(needed.is_subset(&keep), "{:?}", needed.difference(&keep));
        keep.extend(pinned.filter(|content| !purged.contains(content)));
        let live = mark(&peer.store, &keep);
        let mut gone = mark(&peer.store, &purged);
        let all = gone.len();
        gone.retain(|id| !live.contains(id));
        let is_shared = gone.len() < all;
        let before = peer.store.len();
        peer.store.retain(|id| live.contains(id));
        peer.refused = gone;
        peer.purged = purged.iter().map(|content| content.tree).collect();
        let is_less = peer.store.len() < before;
        if is_shared {
            self.saw("a purge kept a shared blob");
        }
        if is_less {
            self.saw("collected");
        }
        self.check_store(i);
    }

    /// What the engine has is in the store.
    fn check_store(&self, i: usize) {
        let peer = &self.peers[i];
        for content in peer.engine.kept_here() {
            assert!(peer.has_all(&content), "{content:?} on device {i}");
        }
    }

    /// The owner purges a version that no file shows, as `mylla purge` does.
    fn purge(&mut self) {
        let Some(i) = self
            .peers
            .iter()
            .position(|peer| peer.id() == genesis().owner)
        else {
            return;
        };
        let state = self.peers[i].state();
        let mut versions = Vec::new();
        for path in PATHS.map(path) {
            for entry in state.history(&path) {
                let version = entry.version;
                let Some(content) = version.content.filter(|content| content.size > 0) else {
                    continue;
                };
                let mut results = entry.op.kind.results();
                if !state.is_purged(&content)
                    && !state.is_shown(&content)
                    && results.any(|put| put == (&version.path, Some(&content)))
                {
                    versions.push((version.path.clone(), entry.id, content));
                }
            }
        }
        let Some((path, of, content)) = versions.choose(&mut self.rng).cloned() else {
            return;
        };
        let ops = self.peers[i].disk().ops.len();
        self.sign(i, OpKind::Purge { path, of, content }, Vec::new());
        if self.peers[i].disk().ops.len() > ops {
            self.saw("purged");
        }
        self.count_purges(i);
    }

    fn lose(&mut self, i: usize, blobs: impl IntoIterator<Item = Hash>) {
        for id in blobs {
            self.peers[i].store.remove(&id);
        }
        self.saw("lost blob");
    }

    fn restore_backup(&mut self, i: usize) {
        let peer = &self.peers[i];
        let (backup, store) = peer.backup.clone();
        let ops = peer.disk().ops.iter().map(SignedOp::id);
        self.rolled_back.extend(ops.filter(|id| !backup.has(*id)));
        let newer: Vec<_> = peer.store.difference(&store).copied().collect();
        self.lose(i, newer);
        self.start(i, backup);
        self.peers[i].was_restored = true;
        self.saw("restored");
    }

    /// The owner removes a device or makes it a reader. Mostly as `mylla member remove` does, as of
    /// the device's newest op whose content the owner has (`Engine::last_here`), else as of some op
    /// that the owner knows, as a binding in the channel can. Nobody hears of it at once, so the
    /// device may go on writing, and others may build on what it wrote.
    fn stop(&mut self, i: usize) {
        let Peer { n, .. } = self.peers[i];
        let id = key(n).id();
        if i == 0 || !self.members.is_writer(id) {
            return;
        }
        let owner = &self.peers[0];
        let known = owner.disk().ops.iter();
        let known: Vec<_> = known
            .filter(|op| op.header().unwrap().writer == id)
            .collect();
        let last = match self.rng.random_ratio(3, 4) {
            true => owner.engine.last_here(id),
            false => known.choose(&mut self.rng).map(|op| tip(op)),
        };
        self.stopped.insert(id, last.map(|last| last.op));
        if self.rng.random() {
            self.members.remove(id, last);
            self.saw("removed");
        } else {
            self.members.bind(id, member(n, Role::Reader(last)));
            self.saw("made a reader");
        }
        if self.rng.random() {
            let ops = self.peers[i].disk().ops.len();
            for _ in 0..self.rng.random_range(1..=4) {
                match self.rng.random() {
                    true => self.write(i),
                    false => {
                        self.save(i);
                        self.look(i);
                    }
                }
                (0..3).for_each(|_| self.go_on());
            }
            if self.peers[i].disk().ops.len() > ops {
                self.saw("removed while writing");
            }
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
        for i in 0..self.peers.len() {
            self.peers[i].side = false;
            self.tell_members(i);
            // Some of those that were removed join again.
            if !self.members.is_member(self.peers[i].id()) && self.rng.random() {
                self.new_key(i);
            }
        }
        for i in 0..self.peers.len() {
            self.tell_members(i);
        }
        let members = self.members();
        for (at, i) in members.iter().enumerate().skip(1) {
            let j = members[self.rng.random_range(0..at)];
            self.connect(*i, j);
        }
        for i in (0..self.peers.len()).filter(|i| !members.contains(i)) {
            self.connect(i, members[0]);
        }
        // As after a start, which they may all have had meanwhile.
        members.iter().for_each(|i| self.collect(*i));

        let (mut rounds, mut has_collected, mut is_last) = (0, false, false);
        for _ in 0..MAX_SETTLE {
            if !self.is_quiet() {
                self.go_on();
                continue;
            }
            // What nobody has cannot come, nor through a device that does not keep it.
            let all = self.kept_by_all(&members);
            let has_all = |i: &usize| {
                let peer = &self.peers[*i];
                let contents = peer.contents().into_iter().filter(|it| all.contains(it));
                let mut missing = contents.filter(|content| !peer.engine.has(content));
                !missing.any(|content| self.can_come(&members, &content))
            };
            if members.iter().all(has_all) {
                let mut has_news = false;
                for i in &members {
                    has_news |= self.settle_files(*i);
                }
                // Once all is settled, a collection on each, which may leave something to do. A file
                // that showed purged content can still put it in a store, as when it comes out of a
                // swap, until the next collection. So there is one more at the end.
                if !has_news && is_last {
                    return members.iter().for_each(|i| self.gc(*i));
                }
                if !has_news {
                    is_last = true;
                    members.iter().for_each(|i| self.collect(*i));
                    continue;
                }
                rounds += 1;
                assert!(rounds < MAX_ROUNDS, "the files do not settle");
                continue;
            }
            let next = members
                .iter()
                .filter_map(|i| self.peers[*i].engine.wake_at());
            match next.min() {
                Some(next) => self.now = self.now.max(next),
                None => {
                    assert!(!has_collected, "someone will ask again");
                    has_collected = true;
                    members.iter().for_each(|i| self.collect(*i));
                }
            }
            self.go_on();
        }
        panic!("it does not settle");
    }

    /// Whether some content can be put together from what the members have and send.
    fn can_come(&self, members: &[usize], content: &Content) -> bool {
        let sends = |j: &usize, id: Hash| {
            let peer = &self.peers[*j];
            peer.store.contains(&id) && !peer.refused.contains(&id)
        };
        let mut parts = parts(content)
            .iter()
            .map(|part| part.id())
            .collect::<Vec<_>>();
        parts.dedup();
        parts.iter().all(|id| members.iter().any(|j| sends(j, *id)))
    }

    /// The contents that every member keeps. The members are not all linked to each other, and one
    /// gets content only from those that it has a link to.
    fn kept_by_all(&self, members: &[usize]) -> BTreeSet<Content> {
        let mut kept = members.iter().map(|i| self.peers[*i].engine.kept());
        let first = kept.next().unwrap_or_default();
        kept.fold(first, |all, kept| &all & &kept)
    }

    /// The peers that are members now.
    fn members(&self) -> Vec<usize> {
        let is_member = |i: &usize| self.members.is_member(self.peers[*i].id());
        (0..self.peers.len()).filter(is_member).collect()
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
        let all = self.kept_by_all(&members);
        let everyone = 0..self.peers.len();
        self.check_purged(&members);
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
            assert_eq!(&peer.disk().files, peer.engine.files());
            self.check_files(*i, &mut seen);
            for content in peer.contents() {
                let has_it = peer.engine.has(&content);
                assert!(!has_it || peer.has_all(&content));
                // What no member has, as when only a device that was removed had it, or when the
                // only copy was lost, cannot come. Nor can what a member does not keep pass it.
                // Files share blobs, so the store may have all of some other content before the
                // engine asks for it again.
                assert!(
                    has_it || !self.can_come(&members, &content) || !all.contains(&content),
                    "{content:?} is lost"
                );
            }
        }
        // Only a restored backup can lose an op, and only if nobody else had it. Or it is on a
        // device that was removed before it could pass it on.
        for id in written.keys().filter(|id| counts(id)) {
            let has_it = |i: usize| self.peers[i].disk().has(*id);
            let is_cut_off = || everyone.clone().any(|i| !members.contains(&i) && has_it(i));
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
                } else if version.content.is_some()
                    && same.is_disjoint(&replaced)
                    && op.kind.purged().is_none()
                {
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

impl World {
    /// After the last collection, no member has a blob that only purged content has. The daemon never
    /// writes it to disk either (`prepare`). A file on disk can still show it if it was there
    /// before, and `check_files` says which may stay. What may stay is worked out without any
    /// purged content, so that this fails as well if the engine kept some and the collection with it.
    fn check_purged(&self, members: &[usize]) {
        for i in members {
            let peer = &self.peers[*i];
            let state = peer.state();
            let pinned = peer.pins.iter().map(|(_, content)| *content);
            let mut keep = peer.engine.kept();
            keep.extend(pinned);
            keep.retain(|content| !state.is_purged(content));
            let live = mark(&peer.store, &keep);
            for content in state.purged().keys() {
                for part in parts(content).iter() {
                    let id = part.id();
                    assert!(
                        live.contains(&id) || !peer.store.contains(&id),
                        "{part:?} of purged {content:?} on device {i}"
                    );
                }
            }
        }
    }

    /// Check 4, after every step: no file on a disk has content that nobody wrote, at its name or a
    /// temporary one. Each has what someone saved there, or what an op brought. The daemon writes
    /// one only when all of its content is here (`prepare`), so nobody sees a part of a file.
    fn check_disks(&self) {
        for peer in &self.peers {
            for (name, file) in &peer.dir.files {
                let content = without_exec(&file.content());
                let device = peer.n;
                assert!(self.made.contains(&content), "{name:?} on device {device}");
            }
        }
    }

    /// The files on disk are those of the folder.
    fn check_files(&self, i: usize, seen: &mut Vec<&'static str>) {
        let Peer {
            dir,
            engine,
            was_restored,
            ..
        } = &self.peers[i];
        // A reader can have changed some of its files, and nobody will ever see that. They stay.
        if !dir.look(engine, &[""]).is_empty() || !engine.files().swaps.is_empty() {
            assert!(engine.can_write().is_err());
            return seen.push("reader with changes");
        }
        let tree = engine.state().tree();
        let version = |ids: &Vec<VersionId>| engine.state().version(&ids[0]).unwrap();
        // What no member can send cannot come (check 3), so the file at that name stays as it was,
        // or away.
        let lacks =
            |(_, ids): &(&RelPath, &Vec<VersionId>)| !engine.has(&version(ids).content.unwrap());
        let gone: BTreeSet<_> = tree.iter().filter(lacks).map(|(name, _)| name).collect();
        if !gone.is_empty() {
            seen.push("content is gone");
        }
        let files = engine.files().entries.values();
        let on_disk = files.map(|entry| {
            let file = &dir.files[&entry.spelling];
            (entry.path.clone(), (entry.versions.clone(), file.content()))
        });
        let on_disk: BTreeMap<_, _> = on_disk.collect();
        let expected = tree.iter().map(|(name, ids)| {
            let content = version(ids).content.unwrap();
            let content = Content {
                exec: dir.shown_exec(content.exec),
                ..content
            };
            (name.clone(), (ids.clone(), content))
        });
        let expected: BTreeMap<_, _> = expected.collect();
        // A file that shows a change which stopped counting stays as it is (Q21).
        let held: BTreeSet<_> = engine.held().into_iter().collect();
        for name in &held {
            let entry = &engine.files().entries[name];
            let versions = entry.versions.iter();
            assert!(
                versions
                    .map(|id| engine.state().version(id).unwrap())
                    .all(|v| {
                        let ops = v.ops.iter().map(|op| engine.state().entry(op).unwrap());
                        ops.into_iter().all(|op| !op.counts)
                    }),
                "{name:?} on device {i} is held, but counts"
            );
            seen.push("file held");
        }
        let out: BTreeSet<_> = engine.kept_out().into_iter().collect();
        if !out.is_empty() {
            seen.push("held file in the way");
        }
        let here =
            |name: &&RelPath| !held.contains(*name) && !out.contains(*name) && !gone.contains(name);
        for (name, file) in expected.iter().filter(|(name, _)| here(name)) {
            assert_eq!(on_disk.get(name), Some(file), "{name:?} on device {i}");
        }
        let temps = dir.temps();
        let names: Vec<_> = dir.files.keys().collect();
        let paths: Vec<_> = tree.keys().collect();
        let shown = tree
            .keys()
            .filter(here)
            .chain(&held)
            .collect::<BTreeSet<_>>();
        // A file that was moved to the name of a held file, or to one that a held file keeps out,
        // or to one whose content is gone, stays where it was until then (decision D7). No other
        // file waits. A conflict copy was moved if the file it shows was, at the name the folder
        // had for it.
        let state = engine.state();
        let moved_to = |name: &RelPath| {
            let shows = engine.files().entries[name].versions.first();
            let path = shows
                .and_then(|id| state.version(id))
                .map_or(name, |v| &v.path);
            let gone = state
                .heads(path)
                .into_iter()
                .filter(|h| h.content.is_none());
            let to = gone.filter_map(|head| match &state.maker(head).1.kind {
                OpKind::Move { to, .. } => Some(to.clone()),
                _ => None,
            });
            to.collect::<Vec<_>>()
        };
        let stale = on_disk
            .keys()
            .filter(|name| gone.contains(name) && !shown.contains(name));
        let stale = stale.count();
        let waiting = on_disk
            .keys()
            .filter(|name| !shown.contains(name) && !gone.contains(name));
        let waiting: Vec<_> = waiting.collect();
        for name in &waiting {
            let to = moved_to(name);
            assert!(
                to.iter()
                    .any(|to| held.contains(to) || out.contains(to) || gone.contains(&to)),
                "{name:?} on device {i} waits, but was moved to {to:?}, and {held:?} are held, \
                 {out:?} kept out"
            );
        }
        assert_eq!(
            dir.files.len(),
            shown.len() + stale + waiting.len() + temps.len(),
            "{names:?} {paths:?} {held:?} on device {i}"
        );
        if !temps.is_empty() {
            assert!(*was_restored, "{temps:?} on device {i}");
            seen.push("left over");
        }
        seen.push("same files");
    }
}

fn run(seed: u64) -> (Hash, Seen) {
    forget();
    let mut world = World::new(seed);
    for _ in 0..STEPS {
        world.step();
        world.check_disks();
        (0..world.peers.len()).for_each(|i| world.check_store(i));
    }
    world.heal();
    world.check();
    for peer in &world.peers {
        world
            .trace
            .update(format!("{:?}", peer.dir.files).as_bytes());
    }
    world.trace.update(world.peers[0].state().digest().as_ref());
    world.trace.update(&world.rng.next_u64().to_le_bytes());
    (Hash(world.trace.finalize().into()), world.seen)
}

/// The seeds that have found bugs (decision D20), one per line, with what they found after a `#`.
/// They run every time. A change to the simulation gives every seed another meaning, so each bug
/// also has a test of its own.
fn listed() -> Vec<u64> {
    let lines = include_str!("seeds.txt").lines();
    let seeds = lines.filter_map(|line| line.split('#').next()?.trim().parse().ok());
    seeds.collect()
}

/// Runs seeds 0 to 99 and the listed ones. To run one again, or others:
///
/// - `MYLLA_SIM_SEED=<n>`: only this one, with how often each kind of trouble happened.
/// - `MYLLA_SIM_SEEDS=<n>`: that many, from `MYLLA_SIM_FROM` (0) on. A failure does not stop the
///   others, and all that failed are named at the end.
#[test]
fn devices_agree_and_no_write_is_lost() {
    let number = |name| std::env::var(name).ok().map(|value| value.parse().unwrap());
    if let Some(seed) = number("MYLLA_SIM_SEED") {
        let (trace, seen) = run(seed);
        return println!("{trace} {seen:?}");
    }
    let from = number("MYLLA_SIM_FROM").unwrap_or(0);
    let count = number("MYLLA_SIM_SEEDS").unwrap_or(SEEDS);
    let seeds: BTreeSet<u64> = (from..from + count).chain(listed()).collect();
    let mut total = Seen::default();
    let mut failed = Vec::new();
    for seed in &seeds {
        match std::panic::catch_unwind(|| run(*seed)) {
            Ok((_, seen)) => {
                for (trouble, count) in seen {
                    *total.entry(trouble).or_default() += count;
                }
            }
            Err(_) => {
                eprintln!("seed {seed} failed: run it again with MYLLA_SIM_SEED={seed}");
                failed.push(*seed);
            }
        }
    }
    println!("{} seeds: {total:?}", seeds.len());
    assert!(failed.is_empty(), "failed: {failed:?}");
    let seeds = seeds.len() as u64;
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
        "lost blob",
        "not there yet",
        "old version",
        "more urgent",
        "gave up",
        "refused",
        "merge",
        "overlap",
        "crash while writing files",
        "crash undid a swap",
        "in the way",
        "waits to be removed",
        "same files",
        "large file",
        "empty directory in the way",
        "collected",
        "file held",
        "some of a file",
        "from several devices",
        "purged",
        "purged, refused",
        "purge stopped a fetch",
        "a purge kept a shared blob",
        "removed while writing",
    ] {
        let count = total.get(trouble).copied().unwrap_or_default();
        assert!(u64::from(count) > seeds / 50, "too kind: {total:?}");
    }
}

#[test]
fn the_same_seed_gives_the_same_run() {
    for seed in 0..5 {
        assert_eq!(run(seed), run(seed));
    }
    assert_ne!(run(0).0, run(1).0);
}
