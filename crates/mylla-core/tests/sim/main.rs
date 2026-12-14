//! Runs a few devices through random writes and random trouble, and checks that they end up with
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
//! So far, this is about ops and members only. There is no protocol yet, so the simulation itself
//! decides what to send.

#[path = "../common/mod.rs"]
mod common;

use std::collections::{BTreeMap, BTreeSet};

use common::*;
use mylla_core::{
    id::{Hash, OpId, VersionId},
    member::{MemberSet, Role},
    op::{Op, OpKind, SignedOp},
    state::{Admit, Changes, DraftError, FolderState, LogEntry},
};
use rand::{RngExt, SeedableRng, rngs::ChaCha8Rng, seq::IndexedRandom};

const SEEDS: u64 = 100;
const PEERS: usize = 4;
const STEPS: usize = 250;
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
    device: Device,
    /// What is on disk. All else is gone after a restart.
    disk: Disk,
    backup: Disk,
    /// Peers on different sides cannot reach each other.
    side: bool,
}

#[derive(Clone)]
struct Disk {
    members: MemberSet,
    ops: Vec<SignedOp>,
}

impl Disk {
    fn load(&self) -> FolderState {
        let mut state = state(&self.members);
        for op in &self.ops {
            applied(state.admit(op.clone()));
        }
        state
    }

    fn has(&self, id: OpId) -> bool {
        self.ops.iter().any(|op| op.id() == id)
    }
}

/// How often each kind of trouble happened, to show that the simulation is not too kind.
type Seen = BTreeMap<&'static str, u32>;

struct World {
    rng: ChaCha8Rng,
    peers: Vec<Peer>,
    /// What the peers will learn about members sooner or later.
    members: MemberSet,
    /// Ops on their way, and to whom.
    wire: Vec<(usize, SignedOp)>,
    written: Vec<OpId>,
    /// Ops that were on a disk before it was replaced by its backup.
    rolled_back: BTreeSet<OpId>,
    next_key: u32,
    seen: Seen,
    trace: blake3::Hasher,
}

impl World {
    fn saw(&mut self, trouble: &'static str) {
        *self.seen.entry(trouble).or_default() += 1;
    }

    fn new(seed: u64) -> Self {
        let members = writers(PEERS as u32);
        let peer = |n| {
            let disk = Disk {
                members: members.clone(),
                ops: Vec::new(),
            };
            Peer {
                device: Device::new(n, &members),
                backup: disk.clone(),
                disk,
                side: false,
            }
        };
        Self {
            rng: ChaCha8Rng::seed_from_u64(seed),
            peers: (0..PEERS as u32).map(peer).collect(),
            members,
            wire: Vec::new(),
            written: Vec::new(),
            rolled_back: BTreeSet::new(),
            next_key: PEERS as u32,
            seen: Seen::default(),
            trace: blake3::Hasher::new(),
        }
    }

    fn step(&mut self) {
        let i = self.rng.random_range(0..PEERS);
        let j = (i + self.rng.random_range(1..PEERS)) % PEERS;
        let action = self.rng.random_range(0..100);
        match action {
            0..32 => self.write(i),
            32..35 => self.merge(i),
            35..80 => (0..8).for_each(|_| self.deliver()),
            80..87 => self.send_all(i, j),
            87..91 => self.tell_members(i),
            91..93 => self.peers[i].side ^= true,
            93..96 => self.restart(i),
            96..97 => self.peers[i].backup = self.peers[i].disk.clone(),
            97..98 => self.restore_backup(i),
            98..99 => self.stop(i),
            _ => self.peers[i].device.now += self.rng.random_range(-90_000..90_000),
        }
        self.trace.update(&[action, i as u8]);
    }

    fn write(&mut self, i: usize) {
        let rng = &mut self.rng;
        let device = &self.peers[i].device;
        let [at, to] = [(); 2].map(|()| *PATHS.choose(rng).unwrap());
        let text = rng.random_range(0..5).to_string();
        let history = device.state.history(&path(at));
        let older = history
            .choose(rng)
            .map(|entry| (entry.id, entry.op.kind.content()));
        let kind = match (rng.random_range(0..10), older) {
            (0, _) => delete(at),
            (1, _) if at != to => rename(at, to, &text),
            (2, Some((of, Some(content)))) => OpKind::Restore {
                path: path(at),
                of,
                content: *content,
            },
            _ => put(at, &text),
        };
        // Mostly, the writer saw everything. Else, it saw some of it, or an old version.
        let heads = kind
            .results()
            .flat_map(|(path, _)| device.state.heads(path));
        let mut base: Vec<_> = heads.map(|head| head.id).collect();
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
        self.sign(i, kind, &base);
    }

    /// Merges the first two heads of a path, as any device would do it.
    fn merge(&mut self, i: usize) {
        let state = &self.peers[i].device.state;
        let paths = PATHS.map(|at| (at, state.heads(&path(at))));
        let mut forks = paths.iter().filter(|(_, heads)| heads.len() > 1);
        if let Some((at, heads)) = forks.next() {
            let text = format!("{:?} + {:?}", heads[0].content, heads[1].content);
            let base = [heads[0].id, heads[1].id];
            self.sign(i, merge(at, &text), &base);
        }
    }

    fn sign(&mut self, i: usize, kind: OpKind, base: &[VersionId]) {
        let device = &self.peers[i].device;
        let op = match device.draft(kind, base) {
            Ok(op) => device.key.sign(&op),
            Err(DraftError::Forked | DraftError::NotAWriter) => return self.new_key(i),
            // Its missing ops may still come. After a restart, it no longer knows of them.
            Err(DraftError::Behind) => return self.saw("behind"),
            Err(error) => panic!("{error}"),
        };
        self.written.push(op.id());
        self.take(i, op);
        assert!(self.peers[i].disk.has(self.written[self.written.len() - 1]));
    }

    fn take(&mut self, i: usize, op: SignedOp) {
        match self.peers[i].device.state.admit(op) {
            Admit::Applied(changes) => self.applied(i, changes),
            Admit::Held(_) => self.saw("held"),
            Admit::Duplicate => {}
            refused => panic!("{refused:?}"),
        }
    }

    /// Stores what is new and passes it on. That includes ops that had been waiting: this device
    /// may be the only one that has them, if their writer went back to a backup.
    fn applied(&mut self, i: usize, changes: Changes) {
        self.peers[i].disk.ops.extend_from_slice(&changes.ops);
        for op in changes.ops {
            self.trace.update(op.id().as_ref());
            for j in (0..PEERS).filter(|j| *j != i) {
                if !self.peers[j].disk.has(op.id()) {
                    self.send(i, j, op.clone());
                }
            }
        }
    }

    fn send(&mut self, i: usize, j: usize, op: SignedOp) {
        if self.peers[i].side == self.peers[j].side {
            self.wire.push((j, op));
        }
    }

    /// Delivers any op that is on its way, and not the oldest first. Some get lost, some come twice.
    fn deliver(&mut self) {
        if self.wire.is_empty() {
            return;
        }
        let at = self.rng.random_range(0..self.wire.len());
        let (to, op) = match self.rng.random_range(0..10) {
            0 => self.wire[at].clone(),
            1 => return drop(self.wire.swap_remove(at)),
            _ => self.wire.swap_remove(at),
        };
        self.take(to, op);
    }

    /// Sends what the other one does not have.
    fn send_all(&mut self, i: usize, j: usize) {
        for op in self.peers[i].disk.ops.clone() {
            if !self.peers[j].disk.has(op.id()) {
                self.send(i, j, op);
            }
        }
    }

    fn tell_members(&mut self, i: usize) {
        let Peer { device, disk, .. } = &mut self.peers[i];
        disk.members = self.members.clone();
        let changes = device.state.add_members(self.members.clone());
        self.applied(i, changes);
    }

    fn restart(&mut self, i: usize) {
        let Peer { device, disk, .. } = &mut self.peers[i];
        let after = disk.load();
        assert_eq!(after.digest(), device.state.digest(), "after a restart");
        assert_eq!(after.held(), 0);
        device.state = after;
    }

    fn restore_backup(&mut self, i: usize) {
        let Peer {
            device,
            disk,
            backup,
            ..
        } = &mut self.peers[i];
        let lost = disk
            .ops
            .iter()
            .map(SignedOp::id)
            .filter(|id| !backup.has(*id));
        self.rolled_back.extend(lost);
        *disk = backup.clone();
        device.state = disk.load();
        self.saw("restored");
    }

    /// The owner removes a device or makes it a reader, as of some op that the owner knows.
    fn stop(&mut self, i: usize) {
        let id = self.peers[i].device.key.id();
        if i == 0 || !self.members.is_writer(id) {
            return;
        }
        let owner = &self.peers[0].disk.ops;
        let known = owner.iter().filter(|op| op.header().unwrap().writer == id);
        let last = known
            .collect::<Vec<_>>()
            .choose(&mut self.rng)
            .map(|op| tip(op));
        if self.rng.random() {
            self.members.remove(id, last);
            self.saw("removed");
        } else {
            let reader = member(self.peers[i].device.n, Role::Reader(last));
            self.members.bind(id, reader);
            self.saw("made a reader");
        }
    }

    /// A device that cannot go on gets a new key, as if it were new.
    fn new_key(&mut self, i: usize) {
        self.saw("new key");
        let device = &mut self.peers[i].device;
        (device.n, device.key) = (self.next_key, key(self.next_key));
        self.members
            .bind(device.key.id(), member(device.n, Role::Writer));
        self.next_key += 1;
        self.tell_members(i);
    }

    /// All trouble ends. Everyone sends all they have, once, and it arrives in any order.
    fn heal(&mut self) {
        for i in 0..PEERS {
            self.peers[i].side = false;
            self.tell_members(i);
        }
        for i in 0..PEERS {
            for j in (0..PEERS).filter(|j| *j != i) {
                self.send_all(i, j);
            }
        }
        while !self.wire.is_empty() {
            let at = self.rng.random_range(0..self.wire.len());
            let (to, op) = self.wire.swap_remove(at);
            self.take(to, op);
        }
    }

    fn check(&mut self) {
        let mut seen = Vec::new();
        let state = &self.peers[0].device.state;
        for Peer { device, disk, .. } in &self.peers {
            assert_eq!(device.state.digest(), state.digest(), "device {}", device.n);
            assert_eq!(device.state.tree(), state.tree());
            assert_eq!(
                disk.load().digest(),
                state.digest(),
                "disk of device {}",
                device.n
            );
        }
        // Only a restored backup can lose an op, and only if nobody else had it.
        for id in &self.written {
            assert!(
                state.op(id).is_some() || self.rolled_back.contains(id),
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
    world
        .trace
        .update(world.peers[0].device.state.digest().as_ref());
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
