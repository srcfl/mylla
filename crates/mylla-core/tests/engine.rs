//! What the engine tells its caller to do. The simulation checks that it all works out in the end.

mod common;

use std::collections::{BTreeMap, VecDeque};

use common::*;
use mylla_core::{
    chunk::Content,
    engine::{Effect, Engine, Event, Fetched, Link, MAX_OPS, WINDOW, WriteError},
    id::{DeviceId, OpId},
    member::{MemberSet, Role},
    op::{Author, Op, OpKind, OpStore, SignedOp},
    proto::{MAX_MSG, Msg},
    state::{DraftError, FolderState, MAX_HELD_PER_PEER},
};

/// A device, with links to others that the tests give numbers.
struct Node {
    engine: Engine<Disk>,
    /// What the engine wants to be fetched, and from whom.
    fetches: Vec<(Content, Vec<DeviceId>)>,
    /// The same for older versions: what, and who wrote it.
    old_fetches: Vec<(Content, DeviceId)>,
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
            engine: Engine::new(disk.load(), disk, key(n)),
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
                    by,
                    is_old: true,
                    ..
                } => node.old_fetches.push((content, by)),
                Effect::Fetch { content, from, .. } => node.fetches.push((content, from)),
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
        fn append(&mut self, _: &[SignedOp]) -> Result<(), &'static str> {
            Err("disk full")
        }
    }
    let engine = || {
        let mut engine = Engine::new(state(&writers(2)), Full, key(0));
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
    fn the_writer_is_asked_first_and_then_the_others() {
        let (mut net, ..) = wrote("1");
        let from = vec![key(2).id(), key(1).id()];
        assert_eq!(fetches(&mut net), [(content("1"), from)]);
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
        assert_eq!(fetches(&mut net), [(content("1"), vec![key(1).id()])]);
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
        for link in [1, 2] {
            net.step(0, 0, Event::Down(Link(link)));
        }
        net.step(0, 100, Event::Tick);
        assert_eq!(fetches(&mut net), [(content("1"), vec![])]);
        net.step(0, 100, Event::Fetched(content("1"), Fetched::Nothing));
        assert_eq!(net.nodes[&0].engine.wake_at(), None);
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

    fn old_fetches(net: &mut Net) -> Vec<(Content, DeviceId)> {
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
        let by = key(2).id();
        assert_eq!(fetches(&mut net)[0].0, content("4"));
        assert_eq!(
            old_fetches(&mut net),
            [(content("2"), by), (content("3"), by)]
        );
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
        assert_eq!(old_fetches(&mut net), [(content("2"), key(2).id())]);
        let again = writer.write(put("b.md", "2"));
        net.step(0, 0, Event::Msg(Link(2), Msg::Ops(vec![again])));
        assert_eq!(fetches(&mut net).len(), 1);
        // Both tries end at some point. One that worked is enough.
        net.step(0, 5, Event::Fetched(content("2"), Fetched::All));
        net.step(0, 6, Event::Fetched(content("2"), Fetched::Nothing));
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
        assert_eq!(fetches(&mut net), [(content("1"), vec![key(2).id()])]);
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
        assert_eq!(fetches(&mut net), [(content("2"), vec![])]);
        assert_eq!(old_fetches(&mut net), [(content("1"), key(0).id())]);
    }
}
