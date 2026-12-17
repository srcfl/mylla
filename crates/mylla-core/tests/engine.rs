//! What the engine tells its caller to do. The simulation checks that it all works out in the end.

mod common;

use std::collections::{BTreeMap, VecDeque};

use common::*;
use mylla_core::{
    chunk::{Content, ContentError},
    engine::{
        Effect, Engine, Event, Fetched, Link, MAX_OPS, SMALL, WINDOW, WriteError, at_a_time,
        priority,
    },
    files::{Files, FilesChange},
    id::{DeviceId, Hash, OpId, VersionId},
    member::{MemberSet, Role},
    op::{Author, Op, OpError, OpKind, OpStore, SignedOp},
    proto::{MAX_MSG, Msg, Priority},
    state::{DraftError, FolderState, MAX_HELD_PER_PEER},
};

/// A device, with links to others that the tests give numbers.
struct Node {
    engine: Engine<Disk>,
    /// What the engine wants to be fetched, and who wrote it.
    fetches: Vec<(Content, Vec<DeviceId>)>,
    /// The same for older versions.
    old_fetches: Vec<(Content, Vec<DeviceId>)>,
    closed: Vec<Link>,
}

/// Messages on their way: to which device, on which link.
type Wire = VecDeque<(u32, Link, Msg)>;

/// Some devices and the links between them.
struct Net {
    nodes: BTreeMap<u32, Node>,
    ends: BTreeMap<Link, [u32; 2]>,
    wire: Wire,
    /// Every op that was sent, and to whom.
    sent: Vec<(u32, OpId)>,
}

impl Node {
    fn new(n: u32, disk: Disk) -> Self {
        Self {
            engine: Engine::new(disk.load(), disk.files.clone(), disk, key(n)),
            fetches: Vec::new(),
            old_fetches: Vec::new(),
            closed: Vec::new(),
        }
    }

    fn state(&self) -> &FolderState {
        self.engine.state()
    }
}

impl Net {
    fn new(members: &MemberSet, nodes: &[u32]) -> Self {
        let nodes = nodes
            .iter()
            .map(|n| (*n, Node::new(*n, Disk::new(members))));
        Self {
            nodes: nodes.collect(),
            ends: BTreeMap::new(),
            wire: Wire::new(),
            sent: Vec::new(),
        }
    }

    fn state(&self, n: u32) -> &FolderState {
        self.nodes[&n].state()
    }

    fn step(&mut self, n: u32, now: u64, event: Event) {
        let node = self.nodes.get_mut(&n).unwrap();
        let effects = node.engine.step(now, event).unwrap();
        self.act(n, effects);
    }

    fn act(&mut self, n: u32, effects: Vec<Effect>) {
        let node = self.nodes.get_mut(&n).unwrap();
        for effect in effects {
            match effect {
                Effect::Send(link, msg) => {
                    let to = self.ends[&link].into_iter().find(|end| *end != n).unwrap();
                    if let Msg::Ops(ops) = &msg {
                        self.sent.extend(ops.iter().map(|op| (to, op.id())));
                    }
                    self.wire.push_back((to, link, msg));
                }
                Effect::Close(link) => node.closed.push(link),
                Effect::Fetch {
                    content,
                    priority,
                    writers,
                } => {
                    let fetches = match priority {
                        Priority::Old => &mut node.old_fetches,
                        _ => &mut node.fetches,
                    };
                    fetches.push((content, writers.into_iter().collect()));
                }
            }
        }
    }

    fn write(&mut self, n: u32, kind: OpKind) -> OpId {
        let node = self.nodes.get_mut(&n).unwrap();
        let write = local_write(n, kind.clone(), heads(node.state(), &kind));
        let (id, effects) = node.engine.write(NOON, write).unwrap();
        self.act(n, effects);
        id
    }

    fn connect(&mut self, link: u64, a: u32, b: u32) {
        self.ends.insert(Link(link), [a, b]);
        self.step(a, 0, Event::Up(Link(link), key(b).id()));
        self.step(b, 0, Event::Up(Link(link), key(a).id()));
    }

    /// Device `n` gets a link to device `other`, which has nothing.
    fn up(&mut self, n: u32, now: u64, link: u64, other: u32) {
        self.ends.insert(Link(link), [n, other]);
        self.step(n, now, Event::Up(Link(link), key(other).id()));
        self.step(n, now, Event::Msg(Link(link), Msg::Have(BTreeMap::new())));
    }

    /// Delivers messages until there are none.
    fn run(&mut self) {
        while let Some((to, link, msg)) = self.wire.pop_front() {
            self.step(to, 0, Event::Msg(link, msg));
        }
    }

    /// A device that lost all that is not in `disk`.
    fn restart(&mut self, n: u32, disk: Disk) {
        self.nodes.insert(n, Node::new(n, disk));
    }

    fn disk(&self, n: u32) -> Disk {
        self.nodes[&n].engine.store().clone()
    }

    #[track_caller]
    fn agree(&self, nodes: &[u32]) {
        for n in nodes {
            let state = self.state(*n);
            assert_eq!(state.digest(), self.state(nodes[0]).digest(), "device {n}");
            assert_eq!(self.disk(*n).load().digest(), state.digest(), "disk of {n}");
        }
    }
}

#[test]
fn two_devices_get_each_others_ops() {
    let mut net = Net::new(&writers(2), &[0, 1]);
    let before = [
        net.write(0, put("a.md", "1")),
        net.write(1, put("b.md", "2")),
    ];
    net.connect(1, 0, 1);
    net.run();
    net.agree(&[0, 1]);

    // And from then on, every op at once.
    let after = net.write(0, put("a.md", "3"));
    net.run();
    net.agree(&[0, 1]);
    assert_eq!(net.sent, [(0, before[1]), (1, before[0]), (1, after)]);
}

#[test]
fn a_device_that_was_away_gets_only_what_it_lacks() {
    let mut net = Net::new(&writers(2), &[0, 1]);
    net.write(0, put("a.md", "1"));
    net.connect(1, 0, 1);
    net.run();
    for n in [0, 1] {
        net.step(n, 0, Event::Down(Link(1)));
    }
    let missed = [
        net.write(0, put("a.md", "2")),
        net.write(0, put("a.md", "3")),
    ];
    net.run();
    net.sent.clear();

    net.connect(2, 0, 1);
    net.run();
    net.agree(&[0, 1]);
    assert_eq!(net.sent, missed.map(|op| (1, op)));
}

#[test]
fn ops_are_passed_on() {
    // 0 and 2 cannot reach each other.
    let mut net = Net::new(&writers(3), &[0, 1, 2]);
    net.connect(1, 0, 1);
    net.connect(2, 1, 2);
    net.write(0, put("a.md", "1"));
    net.write(2, put("b.md", "2"));
    net.run();
    net.agree(&[0, 1, 2]);
    // Nobody is sent what it has just sent itself.
    assert_eq!(net.sent.len(), 4);
}

#[test]
fn a_long_log_comes_in_parts_and_in_order() {
    let mut net = Net::new(&writers(3), &[0, 1]);
    // Each op builds on one by the other writer.
    let mut writers = [0, 2].map(|n| Device::new(n, &writers(3)));
    let count = 8 * MAX_OPS;
    let mut ops: Vec<SignedOp> = Vec::new();
    for i in 0..count {
        let device = &mut writers[i % 2];
        device.take(ops.last());
        ops.push(device.write(put("a.md", &i.to_string())));
    }
    let mut disk = net.disk(0);
    disk.append(&ops).unwrap();
    net.restart(0, disk);

    net.connect(1, 0, 1);
    while let Some((to, link, msg)) = net.wire.pop_front() {
        if let Msg::Ops(ops) = &msg {
            assert!(ops.len() <= MAX_OPS);
        }
        net.step(to, 0, Event::Msg(link, msg));
        let is_ops = |(_, _, msg): &&(_, _, Msg)| matches!(msg, Msg::Ops(_));
        assert!(net.wire.iter().filter(is_ops).count() <= WINDOW as usize);
        assert_eq!(net.state(1).held(), 0);
    }
    net.agree(&[0, 1]);
    assert_eq!(net.sent.len(), count);
}

/// Decision D13. A peer ends the stream if a message is too long.
#[test]
fn the_largest_ops_fit_in_a_message() {
    let mut net = Net::new(&writers(2), &[0]);
    let long = |n: usize, text: &str| text.repeat(n);
    let at = |i: usize| path(&format!("{i:04}{}", long(204, "/abcd")));
    let mut versions = Vec::new();
    for i in 0..2 * MAX_OPS {
        let node = net.nodes.get_mut(&0).unwrap();
        let kind = OpKind::Move {
            from: at(i),
            to: at(i + 1),
            content: content("1"),
        };
        let mut write = local_write(0, kind, std::mem::take(&mut versions));
        write.author = Author {
            person: long(Op::MAX_NAME, "p"),
            agent: long(Op::MAX_NAME, "a"),
            session: Some(long(Op::MAX_NAME, "s")),
            client: Some(long(Op::MAX_NAME, "c")),
        };
        write.why = Some(long(Op::MAX_WHY, "w"));
        write.reference = Some(long(Op::MAX_REFERENCE, "r"));
        let (_, effects) = node.engine.write(NOON, write).unwrap();
        versions = heads(node.state(), &delete(at(i + 1).as_str()));
        net.act(0, effects);
    }
    net.up(0, 0, 1, 1);
    let (mut count, mut longest) = (0, 0);
    while let Some((_, link, msg)) = net.wire.pop_front() {
        let len = postcard::to_stdvec(&msg).unwrap().len();
        assert!(len <= MAX_MSG, "{len}");
        longest = len.max(longest);
        if let Msg::Ops(ops) = msg {
            count += ops.len();
            net.step(0, 0, Event::Msg(link, Msg::Ack));
        }
    }
    assert_eq!(count, 2 * MAX_OPS);
    assert!(longest > MAX_MSG / 2, "{longest}");
}

/// One op names at most 16 versions. A write that saw more is made of several.
#[test]
fn a_write_over_many_versions_is_made_in_steps() {
    // How many versions, and the parents of each op that the write makes, the last one first. The
    // first op names 16 versions, and each one after it the version before it and 15 more.
    let cases: [(usize, &[usize]); 5] = [
        (16, &[16]),
        (17, &[2, 16]),
        (31, &[16, 16]),
        (32, &[2, 16, 16]),
        (40, &[10, 16, 16]),
    ];
    for (count, steps) in cases {
        let mut net = Net::new(&writers(1), &[0]);
        let node = net.nodes.get_mut(&0).unwrap();
        // Writes that did not see each other, with the same content or not.
        for i in 0..count {
            let write = local_write(0, put("a.md", &(i % 2).to_string()), Vec::new());
            node.engine.write(NOON, write).unwrap();
        }
        let seen = heads(node.state(), &put("a.md", ""));
        assert_eq!(seen.len(), count);
        // A version that the base names more than once counts once.
        let write = local_write(0, put("a.md", "x"), seen.repeat(25));
        let (id, _) = node.engine.write(NOON, write).unwrap();
        let state = node.engine.state();
        assert_eq!(heads(state, &put("a.md", "")), [state.made(&id)]);
        let history = state.history(&path("a.md"));
        let parents = history.iter().take(steps.len());
        let parents: Vec<_> = parents.map(|entry| entry.op.parents.len()).collect();
        assert_eq!(parents, steps, "{count}");
        assert_eq!(net.disk(0).ops.len(), count + steps.len(), "{count}");
    }
}

/// An op names the ops that made the versions that it replaces. Versions that one op made are one
/// parent, so they do not need more steps.
#[test]
fn versions_that_one_op_made_are_one_parent() {
    let mut net = Net::new(&writers(1), &[0]);
    net.write(0, put("a.md", "1"));
    let moved = net.write(0, rename("a.md", "b.md", "1"));
    let state = net.state(0);
    let [gone, there] = [path("a.md"), path("b.md")].map(|at| state.heads(&at)[0].id);
    assert_eq!(state.maker(state.version(&gone).unwrap()).0, moved);
    let node = net.nodes.get_mut(&0).unwrap();
    let write = local_write(0, put("b.md", "2"), [gone, there].repeat(10));
    let (id, _) = node.engine.write(NOON, write).unwrap();
    assert_eq!(node.state().op(&id).unwrap().parents, [moved]);
    assert_eq!(net.disk(0).ops.len(), 3);
}

/// The whole base is looked at before the first op is made, so a write in steps is made whole or
/// not at all.
#[test]
fn a_write_in_steps_is_made_whole_or_not_at_all() {
    let mut net = Net::new(&writers(1), &[0]);
    let elsewhere = net.write(0, put("b.md", "b"));
    let elsewhere = net.state(0).made(&elsewhere);
    let node = net.nodes.get_mut(&0).unwrap();
    for _ in 0..20 {
        let write = local_write(0, put("a.md", "a"), Vec::new());
        node.engine.write(NOON, write).unwrap();
    }
    let seen = heads(node.state(), &put("a.md", ""));
    let before = net.disk(0).ops.len();
    let unknown = VersionId(Hash([7; 32]));
    let wrong = [
        (unknown, DraftError::UnknownVersion(unknown)),
        // It made nothing at the path that the write changes.
        (elsewhere, DraftError::Op(OpError::BadParents)),
    ];
    for (version, error) in wrong {
        let mut base = seen.clone();
        base.insert(18, version);
        let node = net.nodes.get_mut(&0).unwrap();
        let refused = node
            .engine
            .write(NOON, local_write(0, put("a.md", "x"), base));
        assert!(
            matches!(refused, Err(WriteError::Draft(refused)) if refused == error),
            "{error:?}"
        );
        assert_eq!(net.disk(0).ops.len(), before, "{error:?}");
        assert_eq!(heads(net.state(0), &put("a.md", "")).len(), 20);
    }
}

#[test]
fn two_links_to_the_same_device_do_no_harm() {
    let mut net = Net::new(&writers(2), &[0, 1]);
    net.write(0, put("a.md", "1"));
    net.connect(1, 0, 1);
    net.connect(2, 1, 0);
    net.run();
    net.write(1, put("a.md", "2"));
    net.run();
    net.agree(&[0, 1]);
    net.step(0, 0, Event::Down(Link(1)));
    net.write(0, put("a.md", "3"));
    net.run();
    net.agree(&[0, 1]);
}

mod membership {
    use super::*;

    /// It gets no message at all, so it does not learn what is in the folder or who writes to it.
    #[test]
    fn a_stranger_gets_nothing() {
        let mut net = Net::new(&writers(2), &[0]);
        net.write(0, put("a.md", "1"));
        net.ends.insert(Link(1), [0, 7]);
        net.step(0, 0, Event::Up(Link(1), key(7).id()));
        net.step(0, 0, Event::Msg(Link(1), Msg::Have(BTreeMap::new())));
        net.write(0, put("a.md", "2"));
        assert!(net.wire.is_empty());
        assert_eq!(net.nodes[&0].closed, [Link(1)]);
    }

    #[test]
    fn a_device_that_is_removed_gets_nothing_more() {
        let mut net = Net::new(&writers(2), &[0, 1]);
        net.connect(1, 0, 1);
        net.run();
        let mut members = writers(2);
        members.remove(key(1).id(), None);
        net.step(0, 0, Event::Members(members));
        assert_eq!(net.nodes[&0].closed, [Link(1)]);
        net.write(0, put("a.md", "1"));
        assert!(net.wire.is_empty());
    }

    /// Decision D14: the binding can arrive after the ops.
    #[test]
    fn ops_by_a_new_member_wait_for_its_binding() {
        let mut net = Net::new(&writers(2), &[0, 1]);
        net.step(0, 0, Event::Members(writers(3)));
        let mut new = Device::new(2, &writers(3));
        let ops = [new.write(put("a.md", "1")), new.write(put("a.md", "2"))];
        net.connect(1, 0, 1);
        net.ends.insert(Link(2), [0, 2]);
        net.step(0, 0, Event::Up(Link(2), key(2).id()));
        net.wire.retain(|(to, ..)| *to != 2);
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(ops.to_vec())));
        net.wire.retain(|(to, ..)| *to != 2);
        net.run();
        assert_eq!(net.state(1).held(), 2);
        assert!(net.disk(1).ops.is_empty());

        net.step(1, 0, Event::Members(writers(3)));
        net.run();
        net.agree(&[0, 1]);
        assert_eq!(net.disk(1).ops, ops);
    }

    /// There was no room for all of them. When there is, the device asks for the rest.
    #[test]
    fn ops_that_had_to_be_dropped_come_again() {
        let mut net = Net::new(&writers(2), &[0, 1]);
        net.step(0, 0, Event::Members(writers(3)));
        let mut new = Device::new(2, &writers(3));
        let count = MAX_HELD_PER_PEER + 10;
        let ops: Vec<_> = (0..count)
            .map(|i| new.write(put("a.md", &i.to_string())))
            .collect();
        let mut disk = net.disk(0);
        disk.append(&ops).unwrap();
        net.restart(0, disk);

        net.connect(1, 0, 1);
        net.run();
        assert_eq!(net.state(1).held(), MAX_HELD_PER_PEER);
        net.step(1, 0, Event::Members(writers(3)));
        net.run();
        net.agree(&[0, 1]);
    }

    /// Anyone who may read could fill our disk otherwise.
    #[test]
    fn a_reader_cannot_add_ops_but_others_can_pass_them_on() {
        let mut reader = Device::new(1, &writers(3));
        let in_time = reader.write(put("a.md", "1"));
        let late = reader.write(put("a.md", "2"));
        let mut members = writers(3);
        members.bind(key(1).id(), member(1, Role::Reader(Some(tip(&in_time)))));

        let mut net = Net::new(&members, &[0]);
        for (link, n) in [(1, 1), (2, 2)] {
            net.ends.insert(Link(link), [0, n]);
            net.step(0, 0, Event::Up(Link(link), key(n).id()));
        }
        let ops = Msg::Ops(vec![in_time.clone(), late.clone()]);
        net.step(0, 0, Event::Msg(Link(1), ops.clone()));
        let ids = |net: &Net| net.disk(0).ops.iter().map(SignedOp::id).collect::<Vec<_>>();
        assert_eq!(ids(&net), [in_time.id()]);
        net.step(0, 0, Event::Msg(Link(2), ops));
        assert_eq!(ids(&net), [in_time.id(), late.id()]);
        assert!(net.nodes[&0].closed.is_empty());
    }

    /// Someone wrote on top of the reader's ops before it heard that they no longer count, and then
    /// went away. Their op does count, and the reader is the only one that can pass it on.
    #[test]
    fn a_reader_can_add_the_ops_that_others_build_on() {
        let mut reader = Device::new(1, &writers(3));
        let mut late = vec![
            reader.write(put("a.md", "1")),
            reader.write(put("a.md", "2")),
        ];
        let mut other = Device::new(2, &writers(3));
        other.take(&late);
        let op = other.write(put("a.md", "3"));
        reader.take([&op]);
        let unused = reader.write(put("b.md", "4"));

        let mut members = writers(3);
        members.bind(key(1).id(), member(1, Role::Reader(None)));
        let mut net = Net::new(&members, &[0, 1]);
        let mut disk = net.disk(1);
        late.push(op);
        disk.append(&late).unwrap();
        disk.append(&[unused]).unwrap();
        net.restart(1, disk);
        net.connect(1, 0, 1);
        net.run();
        assert_eq!(net.disk(0).ops, late);
        assert_eq!(net.state(0).held(), 1, "the one that nobody needs");
        assert_eq!(net.state(0).tree(), net.state(1).tree());
    }

    /// The same with more of them than one peer may have in the queue.
    #[test]
    fn a_reader_can_add_many_ops_that_others_build_on() {
        let share = MAX_HELD_PER_PEER;
        for (late, after) in [(share + 10, 2), (share + 100, share + 100)] {
            let mut reader = Device::new(1, &writers(3));
            let mut ops: Vec<_> = (0..late)
                .map(|i| reader.write(put("a.md", &i.to_string())))
                .collect();
            let mut other = Device::new(2, &writers(3));
            other.take(&ops);
            ops.extend((0..after).map(|i| other.write(put("a.md", &format!("{i} counts")))));
            let last = ops.last().unwrap().id();

            let mut members = writers(3);
            members.bind(key(1).id(), member(1, Role::Reader(None)));
            let mut net = Net::new(&members, &[0, 1]);
            let mut disk = net.disk(1);
            disk.append(&ops).unwrap();
            net.restart(1, disk);
            net.connect(1, 0, 1);
            net.run();
            assert!(net.disk(0).has(last));
            assert_eq!(net.state(0).held(), 0);
            net.agree(&[0, 1]);
            // It does not take a round for each of them.
            assert!(net.sent.len() < 6 * ops.len(), "{}", net.sent.len());
        }
    }
}

#[test]
fn a_peer_that_sends_a_bad_op_is_cut_off() {
    let mut net = Net::new(&writers(2), &[0]);
    let mut other = Device::new(1, &writers(2));
    let good = other.write(put("a.md", "1"));
    let mut bad = other.write(put("a.md", "2"));
    bad.sig[0] ^= 1;
    net.ends.insert(Link(1), [0, 1]);
    net.step(0, 0, Event::Up(Link(1), key(1).id()));
    net.step(0, 0, Event::Msg(Link(1), Msg::Ops(vec![good.clone(), bad])));
    assert_eq!(net.nodes[&0].closed, [Link(1)]);
    // What was fine is not lost.
    assert_eq!(net.disk(0).ops, [good]);
    net.agree(&[0]);
}

/// A device that joins with files of its own waits for the ops of the others before it looks at
/// them. When two devices connect at once, one of the links goes: the ops that a device told of on
/// it are still to come, also while the other link has not said yet what it has.
#[test]
fn a_device_is_caught_up_only_with_the_ops_that_it_was_told_of() {
    let mut net = Net::new(&writers(2), &[0, 1]);
    net.write(0, put(".myllaignore", "drafts/\n"));
    let is_caught_up = |net: &Net| net.nodes[&1].engine.is_caught_up();
    net.connect(1, 0, 1);
    let at = net.wire.iter().position(|(to, ..)| *to == 1).unwrap();
    let (_, link, have) = net.wire.remove(at).unwrap();
    net.step(1, 0, Event::Msg(link, have));
    assert!(!is_caught_up(&net));
    for n in [0, 1] {
        net.step(n, 0, Event::Down(link));
    }
    net.wire.clear();
    assert!(!is_caught_up(&net), "the link went down");
    net.connect(2, 0, 1);
    assert!(!is_caught_up(&net), "the new link has not said what it has");
    net.run();
    assert!(is_caught_up(&net));
    net.agree(&[0, 1]);
}

/// Decision D8.
mod a_restored_backup {
    use super::*;

    fn wrote_three_ops() -> (Net, Disk) {
        let mut net = Net::new(&writers(3), &[0, 1]);
        net.connect(1, 0, 1);
        net.write(0, put("a.md", "1"));
        let backup = net.disk(0);
        net.write(0, put("a.md", "2"));
        net.write(0, put("a.md", "3"));
        net.run();
        net.step(1, 0, Event::Down(Link(1)));
        (net, backup)
    }

    #[test]
    fn a_device_does_not_write_until_it_has_its_own_ops() {
        let (mut net, backup) = wrote_three_ops();
        net.restart(0, backup);
        assert!(!net.nodes[&0].engine.has_heard_from_all());
        net.connect(2, 0, 1);
        // It hears that its log is longer than what it has.
        let at = net.wire.iter().position(|(to, ..)| *to == 0).unwrap();
        let (_, link, msg) = net.wire.remove(at).unwrap();
        net.step(0, 0, Event::Msg(link, msg));
        let node = net.nodes.get_mut(&0).unwrap();
        // There is also device 2, which may know more.
        assert!(!node.engine.has_heard_from_all());
        let refused = node
            .engine
            .write(NOON, local_write(0, put("a.md", "4"), vec![]));
        assert!(matches!(
            refused,
            Err(WriteError::Draft(DraftError::Behind))
        ));

        net.run();
        net.write(0, put("a.md", "4"));
        net.run();
        net.agree(&[0, 1]);
        assert_eq!(net.state(1).frontier()[&key(0).id()][0].seq, 4);
    }

    /// Two devices that connect to each other at once have two connections, and end one of them.
    #[test]
    fn what_a_peer_said_is_not_forgotten_when_its_link_breaks() {
        let write = |net: &mut Net| {
            let write = local_write(0, put("b.md", "4"), vec![]);
            let node = net.nodes.get_mut(&0).unwrap();
            let (_, effects) = node.engine.write(NOON, write)?;
            net.act(0, effects);
            Ok::<_, WriteError<_>>(())
        };
        let behind = |result| matches!(result, Err(WriteError::Draft(DraftError::Behind)));
        let told = || {
            let (mut net, backup) = wrote_three_ops();
            net.restart(0, backup);
            net.connect(2, 0, 1);
            let at = net.wire.iter().position(|(to, ..)| *to == 0).unwrap();
            let (_, link, msg) = net.wire.remove(at).unwrap();
            net.step(0, 0, Event::Msg(link, msg));
            assert!(behind(write(&mut net)));
            net.wire.clear();
            for n in [0, 1] {
                net.step(n, 0, Event::Down(Link(2)));
            }
            net
        };

        // It comes back and brings the ops.
        let mut net = told();
        assert!(behind(write(&mut net)));
        net.connect(3, 0, 1);
        assert!(behind(write(&mut net)));
        net.run();
        write(&mut net).unwrap();
        net.run();
        net.agree(&[0, 1]);
        assert_eq!(net.state(1).frontier()[&key(0).id()].len(), 1);

        // It comes back without them, since it went back to a backup as well.
        let mut net = told();
        net.up(0, 0, 3, 1);
        write(&mut net).unwrap();

        // It was removed.
        let mut net = told();
        let mut members = writers(3);
        members.remove(key(1).id(), None);
        net.step(0, 0, Event::Members(members));
        write(&mut net).unwrap();

        // Nobody wants to wait any longer. But one that is there now has to be waited for.
        let mut net = told();
        net.nodes.get_mut(&0).unwrap().engine.stop_waiting();
        write(&mut net).unwrap();
        let mut net = told();
        net.connect(3, 0, 1);
        let at = net.wire.iter().position(|(to, ..)| *to == 0).unwrap();
        let (_, link, msg) = net.wire.remove(at).unwrap();
        net.step(0, 0, Event::Msg(link, msg));
        net.nodes.get_mut(&0).unwrap().engine.stop_waiting();
        assert!(behind(write(&mut net)));
    }

    fn write_b(net: &mut Net) -> Result<(), WriteError<<Disk as OpStore>::Error>> {
        let node = net.nodes.get_mut(&0).unwrap();
        let write = local_write(0, put("b.md", "3"), vec![]);
        node.engine.write(NOON, write).map(drop)
    }

    fn is_behind(net: &mut Net) -> bool {
        matches!(write_b(net), Err(WriteError::Draft(DraftError::Behind)))
    }

    fn stop_waiting(net: &mut Net) {
        net.nodes.get_mut(&0).unwrap().engine.stop_waiting();
    }

    /// A later op of ours that builds on one by device 2, which device 1 has not sent.
    fn ours_on_a_missing_op() -> (Device, SignedOp, SignedOp) {
        let mut other = Device::new(2, &writers(3));
        let missing = other.write(put("c.md", "1"));
        let mut backup = Device::new(0, &writers(3));
        backup.take([&missing]);
        let ours = backup.write(put("c.md", "2"));
        (other, missing, ours)
    }

    /// A later op of ours came, but it waits for an op that it builds on. The device that sent it
    /// has that one as well. If that device has gone, it may never send it, so a write that has
    /// waited long enough forks the log (decision D8), as it would for a peer that has gone.
    #[test]
    fn a_held_op_of_ours_is_waited_for_while_its_sender_is_here() {
        for comes in [true, false] {
            let mut net = Net::new(&writers(3), &[0]);
            net.up(0, 0, 1, 1);
            let (_, missing, ours) = ours_on_a_missing_op();
            net.step(0, 0, Event::Msg(Link(1), Msg::Ops(vec![ours])));
            assert_eq!(net.state(0).held(), 1);
            assert!(is_behind(&mut net));
            stop_waiting(&mut net);
            assert!(is_behind(&mut net));
            if comes {
                net.step(0, 0, Event::Msg(Link(1), Msg::Ops(vec![missing])));
                write_b(&mut net).unwrap();
                assert_eq!(net.state(0).frontier()[&key(0).id()].len(), 1);
            } else {
                net.step(0, 0, Event::Down(Link(1)));
                assert!(is_behind(&mut net));
                stop_waiting(&mut net);
                write_b(&mut net).unwrap();
            }
        }
    }

    /// The same for one that there was no room for. The device that sent it is asked again when
    /// there is.
    #[test]
    fn a_dropped_op_of_ours_is_waited_for_while_its_sender_is_here() {
        let mut net = Net::new(&writers(3), &[0]);
        net.up(0, 0, 1, 1);
        let (mut other, _, ours) = ours_on_a_missing_op();
        let fill = (0..MAX_HELD_PER_PEER).map(|i| other.write(put("c.md", &i.to_string())));
        net.step(0, 0, Event::Msg(Link(1), Msg::Ops(fill.collect())));
        assert_eq!(net.state(0).held(), MAX_HELD_PER_PEER);
        net.step(0, 0, Event::Msg(Link(1), Msg::Ops(vec![ours])));
        assert_eq!(net.state(0).held(), MAX_HELD_PER_PEER, "dropped");
        assert!(is_behind(&mut net));
        stop_waiting(&mut net);
        assert!(is_behind(&mut net));
        net.step(0, 0, Event::Down(Link(1)));
        assert!(is_behind(&mut net));
        stop_waiting(&mut net);
        write_b(&mut net).unwrap();
    }

    /// One that this program cannot read exists, and a newer program can read it. A write would
    /// fork the log for good, so it waits for the program to be updated.
    #[test]
    fn an_op_of_ours_in_a_newer_format_is_waited_for() {
        let mut net = Net::new(&writers(2), &[0]);
        net.up(0, 0, 1, 1);
        let mut backup = Device::new(0, &writers(2));
        let first = backup.write(put("a.md", "1"));
        let mut newer = backup.draft(put("a.md", "2"), &[]).unwrap();
        newer.v = Op::VERSION + 1;
        let newer = backup.key.sign(&newer);
        net.step(0, 0, Event::Msg(Link(1), Msg::Ops(vec![first, newer])));
        assert!(is_behind(&mut net));
        net.step(0, 0, Event::Down(Link(1)));
        stop_waiting(&mut net);
        assert!(is_behind(&mut net));
    }

    #[test]
    fn it_knows_when_all_others_have_said_what_they_have() {
        let mut members = writers(4);
        members.remove(key(3).id(), None);
        let mut net = Net::new(&members, &[0]);
        let heard = |net: &Net| net.nodes[&0].engine.has_heard_from_all();
        for n in [1, 2] {
            net.ends.insert(Link(n.into()), [0, n]);
            net.step(0, 0, Event::Up(Link(n.into()), key(n).id()));
            assert!(!heard(&net));
            net.step(0, 0, Event::Msg(Link(n.into()), Msg::Have(BTreeMap::new())));
        }
        assert!(heard(&net));
        assert!(
            Net::new(&writers(1), &[0]).nodes[&0]
                .engine
                .has_heard_from_all()
        );
    }

    /// It wrote before it met anyone. Whichever branch is longer, both end up everywhere.
    #[test]
    fn both_branches_of_a_forked_log_reach_everyone() {
        for more in [1, 2, 3] {
            let (mut net, backup) = wrote_three_ops();
            net.restart(0, backup);
            for i in 0..more {
                net.write(0, put("a.md", &format!("after {i}")));
            }
            net.connect(2, 0, 1);
            net.run();
            net.agree(&[0, 1]);
            assert_eq!(net.state(1).frontier()[&key(0).id()].len(), 2);
            assert_eq!(net.state(1).heads(&path("a.md")).len(), 2);
            let node = net.nodes.get_mut(&0).unwrap();
            let refused = node
                .engine
                .write(NOON, local_write(0, put("a.md", "4"), vec![]));
            assert!(matches!(
                refused,
                Err(WriteError::Draft(DraftError::Forked))
            ));
        }
    }

    /// The only copy of an op can be in the queue of a device that cannot read it yet.
    #[test]
    fn a_device_gets_back_what_waits_at_another_one() {
        let mut net = Net::new(&writers(2), &[0, 1]);
        let mut lost = Device::new(0, &writers(2));
        let ops = [lost.write(put("a.md", "1")), lost.write(put("a.md", "2"))];
        net.ends.insert(Link(1), [0, 1]);
        net.step(1, 0, Event::Up(Link(1), key(0).id()));
        net.step(1, 0, Event::Msg(Link(1), Msg::Ops(vec![ops[1].clone()])));
        net.step(1, 0, Event::Down(Link(1)));
        net.wire.clear();
        assert_eq!(net.state(1).held(), 1);

        net.connect(2, 0, 1);
        net.run();
        net.step(0, 0, Event::Down(Link(2)));
        net.step(1, 0, Event::Msg(Link(2), Msg::Ops(vec![ops[0].clone()])));
        assert_eq!(net.disk(1).ops, ops);
        net.run();
        // Both were news to the others, so device 1 has passed on both of them.
        net.step(1, 0, Event::Down(Link(2)));
        net.connect(3, 0, 1);
        net.run();
        net.agree(&[0, 1]);
    }
}

/// Every device keeps all branches, but a message has a limit.
#[test]
fn a_log_with_many_branches_still_fits_in_a_message() {
    let mut net = Net::new(&writers(2), &[0, 1]);
    let branches = 40;
    let ops = (0..branches).map(|i| Device::new(0, &writers(2)).write(put("a.md", &i.to_string())));
    let mut disk = net.disk(0);
    disk.append(&ops.collect::<Vec<_>>()).unwrap();
    net.restart(0, disk);
    for link in [1, 2] {
        net.connect(link, 0, 1);
        for (_, _, msg) in &net.wire {
            let Msg::Have(frontier) = msg else { continue };
            assert!(frontier.values().all(|tips| tips.len() <= 16));
        }
        net.run();
        net.agree(&[0, 1]);
        for n in [0, 1] {
            net.step(n, 0, Event::Down(Link(link)));
        }
    }
    assert_eq!(net.disk(1).ops.len(), branches);
}

/// Decision D8: nobody hears of an op that we could still lose.
#[test]
fn nothing_is_sent_if_the_op_cannot_be_stored() {
    struct Full;
    impl OpStore for Full {
        type Error = &'static str;
        fn add_members(&mut self, _: &MemberSet) -> Result<(), &'static str> {
            Ok(())
        }
        fn save(&mut self, _: &[SignedOp], _: &FilesChange) -> Result<(), &'static str> {
            Err("disk full")
        }
    }
    let engine = || {
        let mut engine = Engine::new(state(&writers(2)), Files::default(), Full, key(0));
        engine.step(0, Event::Up(Link(1), key(1).id())).unwrap();
        engine
            .step(0, Event::Msg(Link(1), Msg::Have(BTreeMap::new())))
            .unwrap();
        engine
    };
    let refused = engine().write(NOON, local_write(0, put("a.md", "1"), vec![]));
    assert!(matches!(refused, Err(WriteError::Store("disk full"))));
    let op = Device::new(1, &writers(2)).write(put("a.md", "1"));
    let refused = engine().step(0, Event::Msg(Link(1), Msg::Ops(vec![op])));
    assert_eq!(refused, Err("disk full"));
}

mod content {
    use super::*;

    /// Device 0 with links to the devices 1 and 2, and an op by 2 in which `a.md` is `text`.
    fn wrote(text: &str) -> (Net, Device, Op) {
        let mut net = Net::new(&writers(3), &[0]);
        for n in [1, 2] {
            net.up(0, 0, n.into(), n);
        }
        let mut writer = Device::new(2, &writers(3));
        let op = writer.write(put("a.md", text));
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(vec![op.clone()])));
        (net, writer, op.read().unwrap())
    }

    fn fetches(net: &mut Net) -> Vec<(Content, Vec<DeviceId>)> {
        std::mem::take(&mut net.nodes.get_mut(&0).unwrap().fetches)
    }

    #[test]
    fn what_an_op_brings_is_asked_for() {
        let (mut net, ..) = wrote("1");
        assert_eq!(fetches(&mut net), [(content("1"), vec![key(2).id()])]);
        let engine = |net: &Net| {
            (
                net.nodes[&0].engine.has(&content("1")),
                net.nodes[&0].engine.wanted(),
            )
        };
        assert_eq!(engine(&net), (false, 1));
        net.step(0, 5, Event::Fetched(content("1"), Fetched::All));
        assert_eq!(engine(&net), (true, 0));
        assert_eq!(net.nodes[&0].engine.wake_at(), None);
    }

    #[test]
    fn it_is_asked_for_again_until_it_is_here() {
        let (mut net, ..) = wrote("1");
        fetches(&mut net);
        let mut now = 1_000;
        let mut waits = Vec::new();
        for _ in 0..12 {
            net.step(0, now, Event::Fetched(content("1"), Fetched::Nothing));
            let at = net.nodes[&0].engine.wake_at().unwrap();
            waits.push(at - now);
            net.step(0, at - 1, Event::Tick);
            assert_eq!(fetches(&mut net), []);
            net.step(0, at, Event::Tick);
            assert_eq!(fetches(&mut net).len(), 1);
            now = at;
        }
        assert_eq!(waits[..4], [100, 200, 400, 800]);
        assert_eq!(waits[10..], [30_000, 30_000]);

        // Some of it came, so whoever we asked is getting it as well.
        net.step(0, now, Event::Fetched(content("1"), Fetched::Some));
        assert_eq!(net.nodes[&0].engine.wake_at(), Some(now + 100));
    }

    /// No peer can help, and each try would cost as much as the first.
    #[test]
    fn a_content_with_a_wrong_record_is_not_asked_for_again() {
        let (mut net, ..) = wrote("1");
        fetches(&mut net);
        let bad = Fetched::Bad(ContentError::BadTree);
        net.step(0, 1_000, Event::Fetched(content("1"), bad));
        let engine = &net.nodes[&0].engine;
        let seen = (engine.has(&content("1")), engine.wanted(), engine.wake_at());
        assert_eq!(seen, (false, 0, None));
        let bad = BTreeMap::from([(path("a.md"), ContentError::BadTree)]);
        assert_eq!(engine.bad(), bad);
        // Not even from a peer that comes later.
        net.up(0, 2_000, 3, 1);
        net.step(0, 100_000, Event::Tick);
        assert_eq!(fetches(&mut net), []);
        assert_eq!(net.nodes[&0].engine.bad(), bad);
    }

    /// There can be many of them, and some may be gone for good.
    #[test]
    fn an_old_version_is_asked_for_less_and_less_often() {
        let (mut net, mut writer, _) = wrote("1");
        let gone = writer.write(delete("a.md"));
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(vec![gone])));
        let (mut now, mut wait) = (0, 0);
        for _ in 0..20 {
            net.step(0, now, Event::Fetched(content("1"), Fetched::Nothing));
            let at = net.nodes[&0].engine.wake_at().unwrap();
            (now, wait) = (at, at - now);
            net.step(0, now, Event::Tick);
        }
        assert_eq!(wait, 3_600_000);
        assert_eq!(old_fetches(&mut net).len(), 20);
    }

    #[test]
    fn a_new_peer_is_asked_at_once() {
        let (mut net, ..) = wrote("1");
        fetches(&mut net);
        for link in [1, 2] {
            net.step(0, 0, Event::Down(Link(link)));
        }
        net.step(0, 0, Event::Fetched(content("1"), Fetched::Nothing));
        assert_eq!(
            net.nodes[&0].engine.wake_at(),
            None,
            "there is nobody to ask"
        );
        net.up(0, 0, 3, 1);
        assert_eq!(fetches(&mut net).len(), 1);
    }

    /// Device 1 stays, and device 2 comes back every minute `flaps` times. Then all is calm for 4
    /// hours, and every try brings nothing. Returns how often the content was asked for in the last
    /// `hours`.
    fn asks_after_flaps(old: bool, flaps: u64, hours: u64) -> usize {
        let (mut net, mut writer, _) = wrote("1");
        if old {
            let gone = writer.write(delete("a.md"));
            net.step(0, 0, Event::Msg(Link(2), Msg::Ops(vec![gone])));
        }
        let end = flaps * 60_000 + 4 * 3_600_000;
        let (mut now, mut link, mut flapped) = (0, 2, 0);
        // When the fetch that is running ends.
        let mut running = None;
        let mut asks = Vec::new();
        loop {
            let node = net.nodes.get_mut(&0).unwrap();
            for _ in node.fetches.drain(..).chain(node.old_fetches.drain(..)) {
                asks.push(now);
                running = Some(now);
            }
            let flap = (flapped < flaps).then_some((flapped + 1) * 60_000);
            let wake = net.nodes[&0].engine.wake_at();
            match [running, flap, wake].into_iter().flatten().min() {
                Some(next) if next <= end => now = next,
                _ => break,
            }
            if running == Some(now) {
                running = None;
                net.step(0, now, Event::Fetched(content("1"), Fetched::Nothing));
            } else if flap == Some(now) {
                net.step(0, now, Event::Down(Link(link)));
                link += 1;
                net.up(0, now, link, 2);
                flapped += 1;
            } else {
                net.step(0, now, Event::Tick);
            }
        }
        let since = end - hours * 3_600_000;
        asks.into_iter().filter(|at| *at > since).count()
    }

    /// Otherwise each new peer would add one more, and an idle daemon would do more and more.
    #[test]
    fn content_waits_for_one_retry_at_a_time() {
        for flaps in [0, 1, 10, 50] {
            let asks = asks_after_flaps(false, flaps, 1);
            assert_eq!(asks, 120, "every 30 s after {flaps} flaps");
            let asks = asks_after_flaps(true, flaps, 2);
            assert_eq!(asks, 2, "every hour after {flaps} flaps");
        }
    }

    /// It may not share the folder with us, and then it ends the stream.
    #[test]
    fn a_peer_is_asked_once_it_has_answered() {
        let (mut net, ..) = wrote("1");
        net.step(0, 0, Event::Fetched(content("1"), Fetched::Nothing));
        fetches(&mut net);
        net.ends.insert(Link(3), [0, 1]);
        net.step(0, 0, Event::Up(Link(3), key(1).id()));
        assert_eq!(fetches(&mut net), []);
        let ready = |net: &Net| net.nodes[&0].engine.ready().into_iter().collect::<Vec<_>>();
        let others = [1, 2].map(|n| (Link(n), key(n as u32).id()));
        assert_eq!(ready(&net), others);
        for link in [1, 2] {
            net.step(0, 0, Event::Down(Link(link)));
        }
        assert_eq!(ready(&net), []);
        // All of it may be here already.
        net.step(0, 100, Event::Tick);
        assert_eq!(fetches(&mut net).len(), 1);
        net.step(0, 100, Event::Fetched(content("1"), Fetched::Nothing));
        assert_eq!(net.nodes[&0].engine.wake_at(), None);
    }

    /// Files share chunks. While nobody is there to ask, those that a file lacked can come with
    /// another one, as with a write here, and then all of it is here. Only a look in the store
    /// shows that (seed 99 of the simulation).
    #[test]
    fn what_waits_for_a_peer_is_looked_for_again_when_other_content_comes() {
        let (mut net, ..) = wrote("1");
        fetches(&mut net);
        for link in [1, 2] {
            net.step(0, 0, Event::Down(Link(link)));
        }
        net.step(0, 0, Event::Fetched(content("1"), Fetched::Some));
        assert_eq!(net.nodes[&0].engine.wake_at(), None);
        net.write(0, put("b.md", "2"));
        assert_eq!(fetches(&mut net), [(content("1"), vec![key(2).id()])]);
        net.step(0, 0, Event::Fetched(content("1"), Fetched::All));
        assert!(net.nodes[&0].engine.has(&content("1")));

        // As well as when a fetch brings them.
        let (mut net, mut writer, _) = wrote("3");
        fetches(&mut net);
        let op = writer.write(put("b.md", "4"));
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(vec![op])));
        assert_eq!(fetches(&mut net).len(), 1);
        for link in [1, 2] {
            net.step(0, 0, Event::Down(Link(link)));
        }
        net.step(0, 0, Event::Fetched(content("3"), Fetched::Nothing));
        assert_eq!(fetches(&mut net), []);
        net.step(0, 0, Event::Fetched(content("4"), Fetched::All));
        assert_eq!(fetches(&mut net), [(content("3"), vec![key(2).id()])]);

        // Or only a part of another file, from a peer that has gone since.
        let (mut net, mut writer, _) = wrote("5");
        fetches(&mut net);
        let op = writer.write(put("b.md", "6"));
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(vec![op])));
        assert_eq!(fetches(&mut net).len(), 1);
        for link in [1, 2] {
            net.step(0, 0, Event::Down(Link(link)));
        }
        net.step(0, 0, Event::Fetched(content("5"), Fetched::Nothing));
        assert_eq!(fetches(&mut net), []);
        net.step(0, 0, Event::Fetched(content("6"), Fetched::Some));
        assert_eq!(fetches(&mut net), [(content("5"), vec![key(2).id()])]);
    }

    /// The new one may be about to get it.
    #[test]
    fn with_a_new_peer_the_wait_is_short_again() {
        let (mut net, ..) = wrote("1");
        for now in [0, 100, 300, 700] {
            net.step(0, now, Event::Tick);
            net.step(0, now, Event::Fetched(content("1"), Fetched::Nothing));
        }
        assert_eq!(net.nodes[&0].engine.wake_at(), Some(1_500));
        net.step(0, 1_500, Event::Tick);
        net.up(0, 1_600, 3, 1);
        net.step(0, 1_700, Event::Fetched(content("1"), Fetched::Nothing));
        assert_eq!(net.nodes[&0].engine.wake_at(), Some(1_800));
    }

    /// The store knows files by what is in them, and an agent can ask for one by its version.
    #[test]
    fn the_executable_bit_makes_no_difference() {
        let (mut net, mut writer, _) = wrote("1");
        net.step(0, 0, Event::Fetched(content("1"), Fetched::All));
        fetches(&mut net);
        let script = Content {
            exec: true,
            ..content("1")
        };
        let kind = OpKind::Put {
            path: path("a.sh"),
            content: script,
        };
        let op = writer.write(kind);
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(vec![op])));
        assert_eq!(fetches(&mut net), []);
        assert!(net.nodes[&0].engine.has(&script));
    }

    fn old_fetches(net: &mut Net) -> Vec<(Content, Vec<DeviceId>)> {
        std::mem::take(&mut net.nodes.get_mut(&0).unwrap().old_fetches)
    }

    /// Device 2 may be the only one that has it, and it can be gone tomorrow.
    #[test]
    fn what_was_replaced_is_asked_for_after_the_rest() {
        let (mut net, mut writer, _) = wrote("1");
        net.step(0, 0, Event::Fetched(content("1"), Fetched::Nothing));
        fetches(&mut net);
        // The first two of these are old when they arrive.
        let ops = ["2", "3", "4"].map(|text| writer.write(put("a.md", text)));
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(ops.to_vec())));
        let by = vec![key(2).id()];
        assert_eq!(fetches(&mut net)[0].0, content("4"));
        let older = ["2", "3"].map(|text| (content(text), by.clone()));
        assert_eq!(old_fetches(&mut net), older);
        // Nobody is getting this one now, and when its time comes, it can wait as well.
        net.step(0, 100, Event::Tick);
        assert_eq!(fetches(&mut net), []);
        assert_eq!(old_fetches(&mut net), [(content("1"), by)]);
        let counts = |net: &Net| {
            let engine = &net.nodes[&0].engine;
            (engine.wanted(), engine.wanted_for_history())
        };
        assert_eq!(counts(&net), (1, 3));
        for text in ["1", "2", "3", "4"] {
            net.step(0, 100, Event::Fetched(content(text), Fetched::All));
            assert!(net.nodes[&0].engine.has(&content(text)));
        }
        assert_eq!(counts(&net), (0, 0));
    }

    /// Someone has restored it, so it no longer waits behind all other old versions.
    #[test]
    fn an_old_version_that_is_needed_again_is_asked_for_at_once() {
        let (mut net, mut writer, _) = wrote("1");
        let ops = [writer.write(put("a.md", "2")), writer.write(delete("a.md"))];
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(ops.to_vec())));
        fetches(&mut net);
        assert_eq!(old_fetches(&mut net), [(content("2"), vec![key(2).id()])]);
        let again = writer.write(put("b.md", "2"));
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(vec![again])));
        // This takes the place of the first try.
        assert_eq!(fetches(&mut net).len(), 1);
        net.step(0, 5, Event::Fetched(content("2"), Fetched::All));
        assert!(net.nodes[&0].engine.has(&content("2")));
    }

    /// Otherwise a reader could fill our disk.
    #[test]
    fn what_does_not_count_is_not_asked_for() {
        let mut reader = Device::new(1, &writers(3));
        let ops = ["1", "2", "3"].map(|text| reader.write(put("a.md", text)));
        let mut net = Net::new(&writers(3), &[0]);
        net.up(0, 0, 2, 2);
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(ops[..2].to_vec())));
        assert_eq!(fetches(&mut net).len(), 1);
        assert_eq!(old_fetches(&mut net).len(), 1);
        for text in ["1", "2"] {
            net.step(0, 0, Event::Fetched(content(text), Fetched::Nothing));
        }

        // Only the first one was in time.
        let mut members = writers(3);
        members.bind(key(1).id(), member(1, Role::Reader(Some(tip(&ops[0])))));
        net.step(0, 0, Event::Members(members));
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(ops[2..].to_vec())));
        net.step(0, 100, Event::Tick);
        assert_eq!(fetches(&mut net), [(content("1"), vec![key(1).id()])]);
        assert_eq!(old_fetches(&mut net), []);
        let engine = &net.nodes[&0].engine;
        assert_eq!((engine.wanted(), engine.wanted_for_history()), (1, 0));
    }

    /// It is still needed for the other one.
    #[test]
    fn what_two_files_hold_comes_first_until_both_are_replaced() {
        let (mut net, mut writer, _) = wrote("1");
        net.step(0, 0, Event::Fetched(content("1"), Fetched::Nothing));
        fetches(&mut net);
        let ops = [writer.write(put("b.md", "1")), writer.write(delete("a.md"))];
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(ops.to_vec())));
        net.step(0, 100, Event::Tick);
        assert_eq!(fetches(&mut net).len(), 1);
        assert_eq!(old_fetches(&mut net), []);
    }

    #[test]
    fn our_own_writes_are_not_fetched() {
        let mut net = Net::new(&writers(2), &[0]);
        net.write(0, put("a.md", "1"));
        assert_eq!(fetches(&mut net), []);
        assert!(net.nodes[&0].engine.has(&content("1")));

        // After a crash, some of it can be gone, so the store has to look.
        net.write(0, put("a.md", "2"));
        let disk = net.disk(0);
        net.restart(0, disk);
        let at = net.nodes[&0].engine.wake_at().unwrap();
        net.step(0, at, Event::Tick);
        let by = vec![key(0).id()];
        assert_eq!(fetches(&mut net), [(content("2"), by.clone())]);
        assert_eq!(old_fetches(&mut net), [(content("1"), by)]);
    }

    /// Spec §4.2: small files, then files that someone waits for, then the rest. So a note never
    /// waits behind a large file that an agent asked for. Among the small files, one that someone
    /// waits for goes first, also as an older version.
    #[test]
    fn small_files_go_before_files_that_someone_waits_for() {
        let sized = |size| Content {
            size,
            ..content("a")
        };
        let (small, large) = (sized(SMALL), sized(SMALL + 1));
        assert_eq!(priority(&small, true, true), Priority::AskedSmall);
        assert_eq!(priority(&small, false, true), Priority::AskedSmall);
        assert_eq!(priority(&small, true, false), Priority::Small);
        assert_eq!(priority(&small, false, false), Priority::Old);
        assert_eq!(priority(&large, true, true), Priority::Asked);
        assert_eq!(priority(&large, false, true), Priority::Asked);
        assert_eq!(priority(&large, true, false), Priority::Large);
        assert_eq!(priority(&large, false, false), Priority::Old);
        let order = [
            Priority::Old,
            Priority::Large,
            Priority::Asked,
            Priority::Small,
            Priority::AskedSmall,
        ];
        assert!(order.is_sorted());
        assert_eq!(Priority::MOST, Priority::AskedSmall);
    }

    /// If a device does not send us its files, then those of the others must not wait for that.
    #[test]
    fn each_writer_has_turns_of_its_own() {
        let mut net = Net::new(&writers(3), &[0]);
        net.up(0, 0, 1, 1);
        let small = at_a_time(Priority::Small);
        let write = |n: u32| -> Vec<_> {
            let mut writer = Device::new(n, &writers(3));
            (0..small + 2)
                .map(|i| writer.write(put(&format!("{i}/{n}"), &format!("{i} by {n}"))))
                .collect()
        };
        net.step(0, 0, Event::Msg(Link(1), Msg::Ops(write(1))));
        assert_eq!(fetches(&mut net).len(), small);
        net.step(0, 0, Event::Msg(Link(1), Msg::Ops(write(2))));
        let by_other = fetches(&mut net);
        assert_eq!(by_other.len(), small);
        assert!(by_other.iter().all(|(_, by)| *by == [key(2).id()]));

        // When one has ended, however it went, it is the turn of the next one.
        for (i, result) in [Fetched::All, Fetched::Nothing].into_iter().enumerate() {
            let ended = by_other[i].0;
            net.step(0, 0, Event::Fetched(ended, result));
            let next = fetches(&mut net);
            assert_eq!(next.len(), 1);
            assert_eq!(next[0].1, [key(2).id()]);
            assert!(by_other.iter().all(|(content, _)| *content != next[0].0));
        }
        net.step(0, 0, Event::Fetched(by_other[2].0, Fetched::Some));
        assert_eq!(fetches(&mut net), []);
    }

    /// What a file is when its turn comes is not what it was when it was put in the queue.
    #[test]
    fn the_newest_version_does_not_wait_for_the_ones_it_replaced() {
        let mut net = Net::new(&writers(2), &[0]);
        net.up(0, 0, 1, 1);
        let mut writer = Device::new(1, &writers(2));
        let small = at_a_time(Priority::Small);
        let count = 3 * small;
        let text = |i: usize| format!("version {i}");
        for i in 0..count {
            let op = writer.write(put("a.md", &text(i)));
            net.step(0, 0, Event::Msg(Link(1), Msg::Ops(vec![op])));
        }
        assert_eq!(fetches(&mut net).len(), small);
        assert_eq!(old_fetches(&mut net), []);
        net.step(0, 0, Event::Fetched(content(&text(0)), Fetched::All));
        let next: Vec<_> = fetches(&mut net)
            .into_iter()
            .map(|(next, _)| next)
            .collect();
        assert_eq!(next, [content(&text(count - 1))]);
        let older: Vec<_> = (small..small + at_a_time(Priority::Old))
            .map(|i| content(&text(i)))
            .collect();
        let old: Vec<_> = old_fetches(&mut net)
            .into_iter()
            .map(|(old, _)| old)
            .collect();
        assert_eq!(old, older);
    }

    /// Otherwise, there would be fewer and fewer turns.
    #[test]
    fn a_turn_is_free_again_however_it_ends() {
        type End = fn(&mut Net, Content);
        let ends: [(&str, End); 4] = [
            ("all", |net, content| {
                net.step(0, 0, Event::Fetched(content, Fetched::All));
            }),
            ("some", |net, content| {
                net.step(0, 0, Event::Fetched(content, Fetched::Some));
            }),
            ("nothing", |net, content| {
                net.step(0, 0, Event::Fetched(content, Fetched::Nothing));
            }),
            // This device has the same file. The result does not matter any more.
            ("here", |net, content| {
                let path = path(&format!("ours/{}", content.root));
                net.write(0, OpKind::Put { path, content });
                net.step(0, 0, Event::Fetched(content, Fetched::Nothing));
            }),
        ];
        let small = at_a_time(Priority::Small);
        for (name, end) in ends {
            let mut net = Net::new(&writers(2), &[0]);
            net.up(0, 0, 1, 1);
            let mut writer = Device::new(1, &writers(2));
            let ops = (0..3 * small).map(|i| i.to_string());
            let ops = ops.map(|text| writer.write(put(&text, &text))).collect();
            net.step(0, 0, Event::Msg(Link(1), Msg::Ops(ops)));
            for _ in 0..2 {
                let running = fetches(&mut net);
                assert_eq!(running.len(), small, "{name}");
                for (content, _) in running {
                    end(&mut net, content);
                }
            }
            assert_eq!(fetches(&mut net).len(), small, "{name}");
        }
    }

    /// The old versions that are on their way are needed at once, so others can take their turns.
    #[test]
    fn what_becomes_urgent_no_longer_takes_the_turn_of_an_old_version() {
        let mut net = Net::new(&writers(2), &[0]);
        net.up(0, 0, 1, 1);
        let mut writer = Device::new(1, &writers(2));
        let old = at_a_time(Priority::Old);
        let mut ops: Vec<_> = (0..2 * old)
            .map(|i| writer.write(put("a.md", &i.to_string())))
            .collect();
        ops.push(writer.write(delete("a.md")));
        net.step(0, 0, Event::Msg(Link(1), Msg::Ops(ops)));
        let running = old_fetches(&mut net);
        assert_eq!(running.len(), old);
        for (i, (content, _)) in running.iter().enumerate() {
            let path = path(&format!("{i}.md"));
            let content = *content;
            let op = writer.write(OpKind::Put { path, content });
            net.step(0, 0, Event::Msg(Link(1), Msg::Ops(vec![op])));
        }
        assert_eq!(fetches(&mut net), running);
        let others = old_fetches(&mut net);
        assert_eq!(others.len(), old);
        for (content, _) in running.iter().chain(&others) {
            net.step(0, 0, Event::Fetched(*content, Fetched::All));
        }
        let engine = &net.nodes[&0].engine;
        assert_eq!((engine.wanted(), engine.wanted_for_history()), (0, 0));
    }
}

/// Content that a device does not keep is not fetched (spec §4.8).
mod retention {
    use super::*;

    const DAY: i64 = 24 * 3600 * 1000;

    fn write_at(net: &mut Net, n: u32, day: i64, kind: OpKind) -> OpId {
        let node = net.nodes.get_mut(&n).unwrap();
        let write = local_write(n, kind.clone(), heads(node.state(), &kind));
        let (id, effects) = node.engine.write(NOON + day * DAY, write).unwrap();
        net.act(n, effects);
        id
    }

    fn cutoff(net: &mut Net, n: u32, day: Option<i64>) {
        let node = net.nodes.get_mut(&n).unwrap();
        let effects = node.engine.set_cutoff(day.map(|day| NOON + day * DAY));
        net.act(n, effects);
    }

    fn fetched(net: &Net, n: u32) -> (Vec<Content>, Vec<Content>) {
        let node = &net.nodes[&n];
        let contents = |list: &[(Content, Vec<DeviceId>)]| list.iter().map(|(c, _)| *c).collect();
        (contents(&node.fetches), contents(&node.old_fetches))
    }

    #[test]
    fn old_versions_are_fetched_only_while_they_are_kept() {
        let mut net = Net::new(&writers(2), &[0, 1]);
        write_at(&mut net, 0, 0, put("a.md", "1"));
        write_at(&mut net, 0, 10, put("a.md", "2"));
        write_at(&mut net, 0, 100, put("a.md", "3"));
        cutoff(&mut net, 1, Some(50));
        net.connect(1, 0, 1);
        net.run();
        assert_eq!(fetched(&net, 1), (vec![content("3")], vec![content("2")]));
        let node = &net.nodes[&1];
        let versions = node.state().history(&path("a.md"));
        let kept = node.engine.kept();
        let collected: Vec<_> = versions
            .iter()
            .map(|entry| node.engine.is_collected(entry.version, &kept))
            .collect();
        assert_eq!(collected, [false, false, true]);

        // Kept for longer, it is fetched after all.
        cutoff(&mut net, 1, None);
        assert_eq!(fetched(&net, 1).1, [content("2"), content("1")]);
        assert_eq!(net.nodes[&1].engine.wanted_for_history(), 2);
        // Kept for less, neither is waited for any more, and nothing asks for them again.
        cutoff(&mut net, 1, Some(1000));
        assert_eq!(net.nodes[&1].engine.wanted_for_history(), 0);
        for text in ["1", "2"] {
            net.step(1, 0, Event::Fetched(content(text), Fetched::Nothing));
        }
        net.step(1, 100_000_000, Event::Tick);
        assert_eq!(fetched(&net, 1).1.len(), 2);
        assert_eq!(net.nodes[&1].engine.wake_at(), None);
    }

    /// Content goes, not versions: an old version whose content a head has again is not collected.
    #[test]
    fn a_version_is_collected_only_if_no_kept_version_has_its_content() {
        let mut net = Net::new(&writers(1), &[0]);
        for (day, text) in [(0, "1"), (10, "2"), (20, "1")] {
            write_at(&mut net, 0, day, put("a.md", text));
        }
        write_at(&mut net, 0, 30, put("b.md", "2"));
        write_at(&mut net, 0, 30, put("c.md", "3"));
        write_at(&mut net, 0, 40, put("c.md", "4"));
        cutoff(&mut net, 0, Some(1000));
        let node = &net.nodes[&0];
        let kept = node.engine.kept();
        let collected = |at: &str| -> Vec<_> {
            let history = node.state().history(&path(at));
            let entries = history.iter();
            entries
                .map(|entry| node.engine.is_collected(entry.version, &kept))
                .collect()
        };
        // The first version has what the file shows again, and the second what b.md shows.
        assert_eq!(collected("a.md"), [false, false, false]);
        assert_eq!(collected("c.md"), [false, true]);
    }

    /// A device that was away changes a file that it had from long ago. The version that it built
    /// on is kept again, as the base of the merge, and is asked for at once, not at the next
    /// collection.
    #[test]
    fn a_version_that_a_new_op_builds_on_is_fetched_again() {
        let mut net = Net::new(&writers(3), &[0, 1, 2]);
        net.connect(1, 0, 2);
        write_at(&mut net, 0, 0, put("a.md", "base"));
        net.run();
        write_at(&mut net, 0, 10, put("a.md", "ours"));
        // Device 2 is away.
        net.wire.retain(|(to, _, _)| *to != 2);
        cutoff(&mut net, 1, Some(50));
        net.connect(2, 0, 1);
        net.run();
        assert_eq!(fetched(&net, 1), (vec![content("ours")], vec![]));

        write_at(&mut net, 2, 200, put("a.md", "theirs"));
        net.run();
        assert_eq!(net.state(1).heads(&path("a.md")).len(), 2);
        assert!(fetched(&net, 1).1.contains(&content("base")));
    }

    /// A folder that opens with a cutoff asks for nothing that it does not keep, not even once.
    #[test]
    fn a_start_with_a_cutoff_fetches_only_what_is_kept() {
        let mut net = Net::new(&writers(2), &[0, 1]);
        for (day, text) in [(0, "1"), (10, "2"), (100, "3")] {
            write_at(&mut net, 0, day, put("a.md", text));
        }
        net.connect(1, 0, 1);
        net.run();
        assert_eq!(fetched(&net, 1).1.len(), 2);

        let mut net2 = Net::new(&writers(2), &[]);
        net2.restart(0, net.disk(0));
        let disk = net.disk(1);
        let mut node = Node::new(1, disk.clone());
        let engine = Engine::new(disk.load(), disk.files.clone(), disk, key(1));
        node.engine = engine.with_cutoff(Some(NOON + 50 * DAY));
        net2.nodes.insert(1, node);
        net2.connect(1, 0, 1);
        net2.run();
        net2.step(1, NOON as u64, Event::Tick);
        assert_eq!(fetched(&net2, 1), (vec![content("3")], vec![content("2")]));
    }

    #[test]
    fn purged_content_is_never_fetched_and_not_here() {
        let mut net = Net::new(&writers(2), &[0, 1]);
        let secret = net.write(0, put("a.md", "secret"));
        net.write(0, put("a.md", "clean"));
        net.connect(1, 0, 1);
        net.run();
        assert_eq!(fetched(&net, 1).1, [content("secret")]);
        net.step(1, 0, Event::Fetched(content("secret"), Fetched::All));
        assert!(net.nodes[&1].engine.has(&content("secret")));

        let purge = OpKind::Purge {
            path: path("a.md"),
            of: secret,
            content: content("secret"),
        };
        let node = net.nodes.get_mut(&0).unwrap();
        let (_, effects) = node
            .engine
            .write(NOON, local_write(0, purge, Vec::new()))
            .unwrap();
        net.act(0, effects);
        net.run();
        net.agree(&[0, 1]);
        let node = &net.nodes[&1];
        assert!(!node.engine.has(&content("secret")));
        // The tombstone is the latest change, with the version that it purged.
        let history = node.state().history(&path("a.md"));
        assert!(matches!(history[0].op.kind, OpKind::Purge { .. }));
        assert_eq!(history[0].version.id, history[2].version.id);
        let kept = node.engine.kept();
        assert!(node.engine.is_collected(history[2].version, &kept));
        assert!(!node.engine.is_collected(history[1].version, &kept));
        // Not after a start either, nor when it is kept for ever.
        let mut net2 = Net::new(&writers(2), &[]);
        net2.restart(1, net.disk(1));
        net2.ends.insert(Link(2), [1, 0]);
        net2.step(1, 0, Event::Up(Link(2), key(0).id()));
        net2.step(1, 0, Event::Msg(Link(2), Msg::Have(BTreeMap::new())));
        cutoff(&mut net2, 1, None);
        assert_eq!(fetched(&net2, 1), (vec![content("clean")], vec![]));
    }
}
