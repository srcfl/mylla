//! Files on disk: what a change to them means, and how they come to show the folder.

mod common;

use std::collections::{BTreeMap, VecDeque};

use common::{
    dir::{Dir, temp},
    *,
};
use mylla_core::{
    chunk::Content,
    engine::{Effect, Engine, Event, Fetched, Link, SMALL},
    files::{FileSystem, Files, Room, Skip, Stamp, Step, Suspects, Swap},
    fork::How,
    member::{MemberSet, Role},
    merge::{MergeOutcome, merge3},
    op::{Op, OpKind, Precision},
    path::RelPath,
    state::DraftError,
};

const ROOM: Room = Room {
    small: usize::MAX,
    large: usize::MAX,
};

/// A device with a directory.
struct Machine {
    n: u32,
    engine: Engine<Disk>,
    dir: Dir,
    blobs: BTreeMap<Content, String>,
    now: i64,
    temps: u32,
}

fn blobs(content: &Content) -> Content {
    Content {
        exec: false,
        ..*content
    }
}

impl Machine {
    fn new(n: u32, members: &MemberSet) -> Self {
        let disk = Disk::new(members);
        Self {
            n,
            engine: Engine::new(disk.load(), Files::default(), disk, key(n)),
            dir: Dir::new(FileSystem::default()),
            blobs: BTreeMap::new(),
            now: NOON,
            temps: 0,
        }
    }

    /// Looks at all files and returns the ops that this made.
    fn look(&mut self) -> Vec<Op> {
        let (ops, refused) = self.try_look(&[""]);
        assert_eq!(refused, BTreeMap::new());
        ops
    }

    fn try_look(&mut self, places: &[&str]) -> (Vec<Op>, BTreeMap<RelPath, DraftError>) {
        let before = self.engine.store().ops.len();
        let found = self.dir.look(&self.engine, places);
        for file in found.values().flatten() {
            let text = self.dir.get(&file.spelling).unwrap().text.clone();
            self.blobs.insert(blobs(&file.content), text);
        }
        self.dir.wait();
        let Ok(outcome) = self.engine.found(self.now, true, found);
        (self.ops_since(before), outcome.refused)
    }

    fn ops_since(&self, before: usize) -> Vec<Op> {
        let ops = &self.engine.store().ops[before..];
        ops.iter().map(|op| op.read().unwrap()).collect()
    }

    fn plan(&mut self) -> Vec<Step> {
        let Ok(steps) = self.engine.plan(|_| None, ROOM);
        steps
    }

    fn write_temp(&mut self, step: Step) -> Swap {
        self.temps += 1;
        let temp = temp(&step.spelling, self.temps);
        if let Some((_, content)) = &step.after {
            let text = self.blobs[&blobs(content)].clone();
            assert!(self.dir.create(&temp, &text, content.exec));
        }
        step.swap(temp)
    }

    /// Step 3 of those in `src/files.rs`. An empty directory with the name of a new file goes, as
    /// in `mylla::fs`.
    fn swap(&mut self, swap: &Swap) {
        match (&swap.before, swap.after.is_empty()) {
            (Some(_), false) => self.dir.swap(&swap.temp, &swap.spelling),
            (Some(_), true) => assert!(self.dir.rename(&swap.spelling, &swap.temp)),
            (None, _) => {
                self.dir.clear_way(&swap.spelling);
                assert!(self.dir.rename(&swap.temp, &swap.spelling));
            }
        }
    }

    /// What a crash does to a swap in a directory that was not synced.
    fn unswap(&mut self, swap: &Swap) {
        match (&swap.before, swap.after.is_empty()) {
            (Some(_), false) => self.dir.swap(&swap.temp, &swap.spelling),
            (Some(_), true) => assert!(self.dir.rename(&swap.temp, &swap.spelling)),
            (None, _) => assert!(self.dir.rename(&swap.spelling, &swap.temp)),
        }
    }

    fn swapped(&mut self, swap: &Swap) {
        let file = self.dir.get(&swap.spelling).map(|file| file.stamp());
        let stamp = file.map(|stamp| (stamp, self.dir.now_ns));
        let Ok(()) = self.engine.swapped(vec![(swap.temp.clone(), stamp)]);
    }

    fn clean_up(&mut self, swap: &Swap) {
        if let Some(file) = self.dir.read(&swap.temp) {
            let text = self.dir.get(&swap.temp).unwrap().text.clone();
            self.blobs.insert(blobs(&file.content), text);
            let Ok(outcome) = self.engine.came_out(self.now, true, &swap.temp, &file);
            assert_eq!(outcome.refused, BTreeMap::new());
            self.dir.remove(&swap.temp);
        }
        if swap.after.is_empty() {
            self.dir.remove_empty_dirs(&swap.spelling);
        }
        let Ok(()) = self.engine.removed(std::slice::from_ref(&swap.temp));
    }

    fn apply(&mut self) {
        loop {
            let steps = self.plan();
            if steps.is_empty() {
                break;
            }
            for step in steps {
                let swap = self.write_temp(step);
                let Ok(swaps) = self.engine.will_swap(vec![swap.clone()]);
                assert_eq!(swaps.len(), 1);
                self.swap(&swap);
                self.swapped(&swap);
                self.clean_up(&swap);
            }
            self.dir.wait();
        }
        assert_eq!(self.dir.temps(), Vec::<String>::new());
        assert_eq!(self.engine.files().swaps, BTreeMap::new());
        self.check();
    }

    /// The files on disk are those of the folder, and nothing is seen as a change.
    fn check(&mut self) {
        let tree = self.engine.state().tree();
        let state = self.engine.state();
        let expected: Vec<_> = tree
            .iter()
            .map(|(name, versions)| {
                let content = state.version(&versions[0]).unwrap().content.unwrap();
                (name.as_str(), &*self.blobs[&blobs(&content)])
            })
            .collect();
        assert_eq!(self.dir.texts(), expected);
        assert_eq!(self.look(), []);
        assert_eq!(&self.engine.store().files, self.engine.files());
    }

    /// Merges all that can be merged.
    fn merge(&mut self) {
        while let Some(fork) = self.engine.next_merge() {
            let result = match &fork.how {
                How::Known(content) => Some(*content),
                How::Texts { base, ours, theirs } => {
                    let [base, ours, theirs] =
                        [base, ours, theirs].map(|it| self.blobs[&blobs(it)].as_bytes());
                    match merge3(&fork.path, base, ours, theirs) {
                        MergeOutcome::Clean(text) => {
                            let text = String::from_utf8(text).unwrap();
                            let content = content(&text);
                            self.blobs.insert(content, text);
                            Some(content)
                        }
                        MergeOutcome::Conflict => None,
                    }
                }
            };
            self.engine.merged(self.now, fork, result).unwrap();
        }
    }

    fn settle(&mut self) {
        self.merge();
        self.apply();
    }

    fn texts(&self) -> Vec<(&str, &str)> {
        self.dir.texts()
    }

    /// The process ends at any point and starts again.
    fn restart(&mut self) {
        let disk = self.engine.store().clone();
        self.engine = Engine::new(disk.load(), disk.files.clone(), disk, key(self.n));
        self.engine.mount(self.dir.file_system);
        for content in self.blobs.keys() {
            let Ok(_) = self.engine.step(0, Event::Tick);
            let Ok(_) = self.engine.step(0, Event::Fetched(*content, Fetched::All));
        }
        self.dir.wait();
        let swaps = self.engine.files().swaps.clone();
        for (name, swap) in &swaps {
            let temp = self.dir.read(name);
            if let Some(temp) = &temp {
                let text = self.dir.get(name).unwrap().text.clone();
                self.blobs.insert(blobs(&temp.content), text);
            }
            let is_there = self.dir.get(&swap.spelling).is_some();
            let Ok(outcome) = self
                .engine
                .recover(self.now, true, name, temp.as_ref(), is_there);
            assert_eq!(outcome.refused, BTreeMap::new());
            self.dir.remove(name);
            if swap.after.is_empty() {
                self.dir.remove_empty_dirs(&swap.spelling);
            }
        }
        let names: Vec<_> = swaps.into_keys().collect();
        let Ok(()) = self.engine.removed(&names);
        for temp in self.dir.temps() {
            assert!(self.engine.knows(&self.dir.get(&temp).unwrap().content()));
            self.dir.remove(&temp);
        }
    }
}

/// Gives two devices all that the other one has.
fn sync(a: &mut Machine, b: &mut Machine) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static LINKS: AtomicU64 = AtomicU64::new(0);
    let link = Link(LINKS.fetch_add(1, Ordering::Relaxed));
    let ids = [a, b].map(|it| (key(it.n).id(), it));
    let [(id_a, a), (id_b, b)] = ids;
    let mut events = VecDeque::from([(0, Event::Up(link, id_b)), (1, Event::Up(link, id_a))]);
    while let Some((at, event)) = events.pop_front() {
        let (me, other) = match at {
            0 => (&mut *a, &*b),
            _ => (&mut *b, &*a),
        };
        let Ok(effects) = me.engine.step(0, event);
        for effect in effects {
            match effect {
                Effect::Send(link, msg) => events.push_back((1 - at, Event::Msg(link, msg))),
                Effect::Fetch { content, .. } => {
                    let text = other.blobs.get(&content).cloned();
                    let result = match text {
                        Some(_) => Fetched::All,
                        None => Fetched::Nothing,
                    };
                    me.blobs.extend(text.map(|text| (content, text)));
                    events.push_back((at, Event::Fetched(content, result)));
                }
                Effect::Close(_) => panic!("closed"),
            }
        }
        if events.is_empty() && at < 2 {
            break;
        }
    }
    for machine in [a, b] {
        let Ok(_) = machine.engine.step(0, Event::Down(link));
    }
}

/// What a disk can do: one that keeps the executable bit, one that shows no file as executable, and
/// one that shows all of them so, as FAT does.
const DISKS: [(FileSystem, bool); 3] = [
    (
        FileSystem {
            ignores_case: false,
            keeps_exec: true,
        },
        false,
    ),
    (NO_EXEC, false),
    (NO_EXEC, true),
];

const NO_EXEC: FileSystem = FileSystem {
    ignores_case: false,
    keeps_exec: false,
};

impl Machine {
    /// Puts its files on another kind of disk.
    fn on(&mut self, (file_system, all_exec): (FileSystem, bool)) {
        self.dir.file_system = file_system;
        self.dir.all_exec = all_exec;
        self.engine.mount(file_system);
    }
}

/// Two devices with the same file.
fn two_with(name: &str, text: &str) -> [Machine; 2] {
    two_on(DISKS[0], name, text)
}

/// The same, where the first one has its files on this kind of disk.
fn two_on(disk: (FileSystem, bool), name: &str, text: &str) -> [Machine; 2] {
    let members = writers(2);
    let [mut a, mut b] = [0, 1].map(|n| Machine::new(n, &members));
    a.on(disk);
    a.dir.write(name, text);
    a.look();
    b.looked();
    a.looked();
    sync(&mut a, &mut b);
    b.apply();
    a.apply();
    [a, b]
}

impl Machine {
    fn looked(&mut self) {
        let Ok(()) = self.engine.looked_at_all(1);
    }
}

fn kinds(ops: &[Op]) -> Vec<&OpKind> {
    ops.iter().map(|op| &op.kind).collect()
}

mod changes {
    use super::*;

    #[test]
    fn become_ops_by_the_agent_of_the_device() {
        let mut a = Machine::new(0, &writers(1));
        a.looked();
        a.dir.write("a.md", "1");
        a.dir.write("b/c.md", "2");
        let ops = a.look();
        assert_eq!(kinds(&ops), [&put("a.md", "1"), &put("b/c.md", "2")]);
        let author = &ops[0].author;
        assert_eq!((&*author.person, &*author.agent), ("person0", "agent0"));
        assert_eq!(author.client.as_deref(), Some("watcher"));
        assert_eq!(ops[0].precision, Precision::BestEffort);
        assert_eq!(a.look(), []);

        a.dir.write("a.md", "one");
        a.dir.remove("b/c.md");
        let ops = a.look();
        assert_eq!(kinds(&ops), [&put("a.md", "one"), &delete("b/c.md")]);
        assert_eq!(a.engine.state().heads(&path("a.md")).len(), 1);
        a.check();

        // It goes on from the deletion.
        a.dir.write("b/c.md", "3");
        assert_eq!(kinds(&a.look()), [&put("b/c.md", "3")]);
        assert_eq!(a.engine.state().heads(&path("b/c.md")).len(), 1);
        a.restart();
        a.check();

        // The program says whom it runs as, which the binding then verifies or not.
        a.engine.write_as("person9".into(), "agent9".into());
        a.dir.write("a.md", "two");
        let ops = a.look();
        let author = &ops[0].author;
        assert_eq!((&*author.person, &*author.agent), ("person9", "agent9"));
    }

    #[test]
    fn no_op_if_only_the_time_has_changed() {
        let mut a = Machine::new(0, &writers(1));
        a.dir.write("a.md", "1");
        a.look();
        a.dir.wait();
        a.dir.write("a.md", "1");
        a.dir.wait();
        assert_eq!(a.dir.look(&a.engine, &[""]).len(), 1);
        assert_eq!(a.look(), []);
        // It is known again, so nobody has to read it.
        assert_eq!(a.dir.look(&a.engine, &[""]), BTreeMap::new());
    }

    #[test]
    fn of_the_executable_bit() {
        let [mut a, mut b] = two_with("run.sh", "echo");
        a.dir.set_exec("run.sh", true);
        let ops = a.look();
        assert!(matches!(&ops[..], [Op { kind: OpKind::Put { content, .. }, .. }] if content.exec));
        sync(&mut a, &mut b);
        b.apply();
        assert!(b.dir.get("run.sh").unwrap().exec);

        // Some file systems do not keep it. Then nobody has changed it there.
        b.dir.remove("run.sh");
        b.look();
        sync(&mut a, &mut b);
        a.apply();
        let no_exec = FileSystem {
            keeps_exec: false,
            ..FileSystem::default()
        };
        b.dir.file_system = no_exec;
        b.engine.mount(no_exec);
        a.dir.create("run.sh", "echo", true);
        a.look();
        sync(&mut a, &mut b);
        b.apply();
        b.dir.write("run.sh", "echo 2");
        b.look();
        sync(&mut a, &mut b);
        a.apply();
        assert_eq!(a.texts(), [("run.sh", "echo 2")]);
        assert!(a.dir.get("run.sh").unwrap().exec);
    }

    /// On a disk that keeps no executable bit, what a file shows of it means nothing. Many show all
    /// files as executable.
    #[test]
    fn of_the_executable_bit_where_there_is_none() {
        for disk @ (_, all_exec) in DISKS[1..].iter().copied() {
            // A new file is not executable.
            let [mut a, mut b] = two_on(disk, "notes.md", "text");
            assert!(!b.dir.get("notes.md").unwrap().exec, "{all_exec}");
            b.dir.create("run.sh", "echo", true);
            b.look();
            sync(&mut a, &mut b);
            a.apply();
            assert_eq!(a.look(), []);

            // One that is stays so, whether it is saved in place or as a new file.
            a.dir.write("run.sh", "echo 2");
            a.look();
            a.dir.replace("run.sh", "echo 3");
            a.look();
            a.dir.write("notes.md", "more text");
            a.look();
            sync(&mut a, &mut b);
            b.apply();
            assert_eq!(b.texts(), [("notes.md", "more text"), ("run.sh", "echo 3")]);
            let shown = |name| b.dir.get(name).unwrap().exec;
            assert!(shown("run.sh") && !shown("notes.md"), "{all_exec}");

            // One that someone made at the same time is as executable as the one that is there.
            b.dir.create("new.sh", "echo", true);
            b.look();
            sync(&mut a, &mut b);
            a.dir.create("new.sh", "echo 4", false);
            let ops = a.look();
            let is_exec =
                matches!(&ops[..], [Op { kind: OpKind::Put { content, .. }, .. }] if content.exec);
            assert!(is_exec, "{all_exec}: {ops:?}");
        }
    }

    #[test]
    fn a_move_is_one_op() {
        let [mut a, mut b] = two_with("a.md", "1");
        a.dir.write("same.md", "1");
        a.look();
        assert!(a.dir.rename("a.md", "b/c.md"));
        assert_eq!(kinds(&a.look()), [&rename("a.md", "b/c.md", "1")]);
        a.check();
        sync(&mut a, &mut b);
        // The new file is there before the old one goes (decision D7).
        let steps = b.plan();
        let names: Vec<_> = steps.iter().map(|step| step.path.as_str()).collect();
        assert_eq!(names, ["b/c.md", "same.md"]);
        b.apply();
        assert_eq!(b.texts(), [("b/c.md", "1"), ("same.md", "1")]);
        // Over a file with the same text, which is still what it was.
        b.dir.write("d.md", "2");
        b.look();
        assert!(b.dir.rename("b/c.md", "same.md"));
        assert_eq!(kinds(&b.look()), [&delete("b/c.md")]);
        // Over another file, and only in letter case.
        assert!(b.dir.rename("same.md", "d.md"));
        assert!(b.dir.rename("d.md", "same.md"));
        assert_eq!(kinds(&b.look()), [&delete("d.md")]);
        b.dir.write("d.md", "2");
        b.look();
        assert!(b.dir.rename("same.md", "d.md"));
        assert_eq!(kinds(&b.look()), [&rename("same.md", "d.md", "1")]);
        assert!(b.dir.rename("d.md", "D.md"));
        assert_eq!(kinds(&b.look()), [&rename("d.md", "D.md", "1")]);
        sync(&mut a, &mut b);
        a.apply();
        assert_eq!(a.texts(), [("D.md", "1")]);
    }

    #[test]
    fn a_file_that_was_moved_and_changed_is_a_new_one() {
        let [mut a, _] = two_with("a.md", "1");
        a.dir.rename("a.md", "b.md");
        a.dir.write("b.md", "2");
        assert_eq!(kinds(&a.look()), [&put("b.md", "2"), &delete("a.md")]);
        // A copy is not a move.
        a.dir.write("c.md", "2");
        assert_eq!(kinds(&a.look()), [&put("c.md", "2")]);
    }

    #[test]
    fn a_directory_that_was_moved() {
        let mut a = Machine::new(0, &writers(1));
        for name in ["x/1", "x/2", "x/y/3"] {
            a.dir.write(name, name);
        }
        a.look();
        for name in ["x/1", "x/2", "x/y/3"] {
            a.dir.rename(name, &name.replace('x', "z"));
        }
        // Only these two places were reported.
        let (ops, _) = a.try_look(&["x", "z"]);
        let expected = ["1", "2", "y/3"].map(|name| {
            let [from, to] = ["x", "z"].map(|dir| format!("{dir}/{name}"));
            rename(&from, &to, &from)
        });
        assert_eq!(kinds(&ops), expected.iter().collect::<Vec<_>>());
        a.check();
    }

    #[test]
    fn only_those_that_were_reported() {
        let mut a = Machine::new(0, &writers(1));
        for name in ["a", "b/1", "b/2", "b.md", "c"] {
            a.dir.write(name, name);
        }
        a.look();
        a.dir.files.clear();
        let (ops, _) = a.try_look(&["b"]);
        assert_eq!(kinds(&ops), [&delete("b/1"), &delete("b/2")]);
        let (ops, _) = a.try_look(&["c", "missing"]);
        assert_eq!(kinds(&ops), [&delete("c")]);
    }

    /// Nobody knows what the watcher of such a device has missed, so the files stay as they are.
    #[test]
    fn are_refused_if_the_device_cannot_write() {
        let mut members = writers(2);
        members.bind(key(1).id(), member(1, Role::Reader(None)));
        let mut a = Machine::new(0, &members);
        let mut b = Machine::new(1, &members);
        a.dir.write("a.md", "1");
        a.look();
        sync(&mut a, &mut b);
        b.apply();
        b.dir.write("a.md", "by a reader");
        b.dir.write("b.md", "by a reader");
        let (ops, refused) = b.try_look(&[""]);
        assert_eq!(ops, []);
        let names = ["a.md", "b.md"].map(|name| (path(name), DraftError::NotAWriter));
        assert_eq!(refused, names.clone().into());
        // And nobody writes over them, as long as they are there.
        a.dir.write("a.md", "2");
        a.dir.write("b.md", "2");
        a.look();
        sync(&mut a, &mut b);
        assert_eq!(b.plan(), []);
        assert_eq!(*b.engine.refused(), names.into());
        b.dir.remove("b.md");
        let (_, refused) = b.try_look(&["b.md"]);
        assert_eq!(refused, BTreeMap::new());
        assert_eq!(b.plan().len(), 1);
        b.dir.remove("a.md");
        let (_, refused) = b.try_look(&[""]);
        assert_eq!(refused.len(), 1);
        b.dir.write("a.md", "1");
        assert_eq!(b.look(), []);
        b.apply();
        assert_eq!(b.texts(), [("a.md", "2"), ("b.md", "2")]);

        // Not yet, as after the start.
        a.dir.write("c.md", "3");
        let found = a.dir.look(&a.engine, &[""]);
        let Ok(outcome) = a.engine.found(NOON, false, found);
        assert_eq!(outcome.refused, [(path("c.md"), DraftError::Behind)].into());
        assert_eq!(kinds(&a.look()), [&put("c.md", "3")]);
    }

    /// A refused change that someone takes back leaves a file as we know it, which no look reads. It
    /// is not refused any more, so it gets the folder's changes again. Found by the simulation.
    #[test]
    fn are_refused_no_more_when_they_are_taken_back() {
        let mut members = writers(2);
        members.bind(key(1).id(), member(1, Role::Reader(None)));
        let mut a = Machine::new(0, &members);
        let mut b = Machine::new(1, &members);
        a.dir.write("a.md", "1");
        a.look();
        sync(&mut a, &mut b);
        b.apply();
        assert!(b.dir.rename("a.md", "x.md"));
        let (_, refused) = b.try_look(&[""]);
        assert_eq!(refused.len(), 2);
        assert!(b.dir.rename("x.md", "a.md"));
        let (_, refused) = b.try_look(&[""]);
        assert_eq!(refused, BTreeMap::new());
        assert_eq!(*b.engine.refused(), BTreeMap::new());
        a.dir.write("a.md", "2");
        a.look();
        sync(&mut a, &mut b);
        b.apply();
        assert_eq!(b.texts(), [("a.md", "2")]);
    }

    /// The file can be in a newer version than the folder's: an old backup of the index, or a file
    /// that was copied from another device.
    #[test]
    fn of_files_that_were_there_before_the_folder() {
        let [mut a, mut b] = two_with("a.md", "1");
        a.dir.write("b.md", "b");
        a.dir.write("gone.md", "old");
        a.look();
        a.dir.write("a.md", "2");
        a.dir.remove("gone.md");
        a.look();
        sync(&mut a, &mut b);

        let mut members = writers(2);
        members.bind(key(2).id(), member(2, Role::Writer));
        for machine in [&mut a, &mut b] {
            let Ok(_) = machine.engine.step(0, Event::Members(members.clone()));
        }
        let mut c = Machine::new(2, &members);
        a.dir.create("run.sh", "echo", true);
        a.look();
        for (name, text) in [
            ("run.sh", "echo"),
            ("a.md", "1"),
            ("b.md", "b"),
            ("c.md", "new"),
            ("gone.md", "old"),
        ] {
            c.dir.write(name, text);
        }
        sync(&mut a, &mut c);
        assert_eq!(kinds(&c.look()), [&put("c.md", "new")]);
        c.looked();
        c.apply();
        let texts = [
            ("a.md", "2"),
            ("b.md", "b"),
            ("c.md", "new"),
            ("run.sh", "echo"),
        ];
        assert_eq!(c.texts(), texts);
        // If the copy has lost this, the others should not.
        assert!(c.dir.get("run.sh").unwrap().exec);

        // From now on, an old content is there because someone wants it.
        c.dir.write("gone.md", "old");
        assert_eq!(kinds(&c.look()), [&put("gone.md", "old")]);
        c.check();
    }
}

mod listings {
    use super::*;

    fn stamp(inode: u64) -> Stamp {
        Stamp {
            size: 1,
            mtime_ns: 1_000_000_007,
            inode,
            exec: false,
        }
    }

    fn files(names: &[(&str, u64)]) -> Files {
        let mut a = Machine::new(0, &writers(1));
        for (name, _) in names {
            a.dir.write(name, "1");
        }
        a.look();
        let mut files = a.engine.files().clone();
        for (name, inode) in names {
            let entry = files.entries.get_mut(&path(name)).unwrap();
            (entry.stamp, entry.read_ns) = (stamp(*inode), i64::MAX);
        }
        files
    }

    fn compare(
        files: &Files,
        places: &[&str],
        listing: &[(&str, Option<u64>)],
        ignores_case: bool,
    ) -> (Vec<(String, String)>, Vec<String>) {
        let places = places.iter().map(|place| place.to_string()).collect();
        let listing = listing
            .iter()
            .map(|(name, inode)| (name.to_string(), inode.map(stamp)));
        let disk = Disk::new(&writers(1));
        let mut engine = Engine::new(disk.load(), files.clone(), disk, key(0));
        engine.mount(FileSystem {
            ignores_case,
            ..FileSystem::default()
        });
        let Suspects { read, gone } = engine.compare(&places, &listing.collect());
        let read = read
            .into_iter()
            .map(|(path, spelling)| (path.as_str().to_owned(), spelling));
        let gone = gone.iter().map(|path| path.as_str().to_owned());
        (read.collect(), gone.collect())
    }

    fn names(names: &[&str]) -> Vec<(String, String)> {
        let names = names
            .iter()
            .map(|name| (name.to_string(), name.to_string()));
        names.collect()
    }

    #[test]
    fn what_cannot_be_read_is_not_gone() {
        let files = files(&[("a/1", 1), ("a/2", 2), ("a.md", 3), ("b", 4), ("c/d/1", 5)]);
        let all = [("a", None), ("b", None), ("c/d/1", Some(5))];
        let (read, gone) = compare(&files, &[""], &all, false);
        assert_eq!((read, gone), (vec![], vec!["a.md".to_owned()]));
        // Other names that cannot be in a folder are of no interest.
        let odd = [
            (".git/config", Some(9)),
            (".mylla~1", Some(8)),
            ("x\ny", Some(7)),
        ];
        let (read, gone) = compare(&files, &["a", ".git"], &odd, false);
        assert_eq!((read, gone), (vec![], vec!["a/1".to_owned(), "a/2".into()]));
        let (read, gone) = compare(&files, &[""], &[("", None)], false);
        assert_eq!((read, gone), (vec![], vec![]));
    }

    #[test]
    fn a_mac_can_use_other_letters() {
        let files = files(&[("Plan/a.md", 1), ("å.md", 2)]);
        let listing = [("plan/a.md", Some(1)), ("a\u{30a}.md", Some(2))];
        let (read, gone) = compare(&files, &[""], &listing, true);
        // Nobody has moved them, but their names have to be learned.
        let expected = [("Plan/a.md", "plan/a.md"), ("å.md", "a\u{30a}.md")];
        let expected = expected.map(|(path, spelling)| (path.to_owned(), spelling.to_owned()));
        assert_eq!((read, gone), (expected.to_vec(), vec![]));

        // Here, they are two directories.
        let (read, gone) = compare(&files, &["Plan", "plan"], &listing[..1], false);
        assert_eq!(
            (read, gone),
            (names(&["plan/a.md"]), vec!["Plan/a.md".to_owned()])
        );
        // This one was renamed.
        let listing = [("Plan/A.md", Some(1))];
        let (read, gone) = compare(&files, &["Plan"], &listing, true);
        assert_eq!(
            (read, gone),
            (names(&["Plan/A.md"]), vec!["Plan/a.md".to_owned()])
        );
    }

    #[test]
    fn a_new_file_goes_in_the_directory_that_is_there() {
        let mut files = files(&[("a/b\u{e5}/1", 1), ("a/c/2", 2)]);
        let entry = files.entries.get_mut(&path("a/b\u{e5}/1")).unwrap();
        entry.spelling = "a/ba\u{30a}/1".into();
        for (name, spelling) in [
            ("a/b\u{e5}/x/3", "a/ba\u{30a}/x/3"),
            ("a/b\u{e5}", "a/b\u{e5}"),
            ("a/c/3", "a/c/3"),
            ("d/e", "d/e"),
        ] {
            assert_eq!(files.spell(&path(name)), spelling);
        }
    }
}

mod steps {
    use super::*;

    #[test]
    fn show_what_others_wrote_and_make_no_ops() {
        let [mut a, mut b] = two_with("a.md", "1");
        b.dir.write("a.md", "2");
        b.dir.write("b/c.md", "3");
        b.look();
        sync(&mut a, &mut b);
        a.apply();
        assert_eq!(a.texts(), [("a.md", "2"), ("b/c.md", "3")]);
        b.dir.files.clear();
        b.look();
        sync(&mut a, &mut b);
        a.apply();
        assert_eq!(a.texts(), []);
        assert_eq!(a.engine.store().ops.len(), 5);
    }

    /// A change by a device that was removed before the others heard of it does not count, and it
    /// stays on their disks all the same, until someone there saves or deletes the file
    /// (OPEN-QUESTIONS Q21).
    #[test]
    fn a_change_that_stopped_counting_stays_on_disk() {
        let [mut a, mut b] = two_with("a.md", "1");
        b.dir.write("a.md", "2");
        b.dir.write("b.md", "late");
        b.dir.write("c.md", "late too");
        b.look();
        sync(&mut a, &mut b);
        a.apply();
        let mut members = writers(2);
        members.remove(key(1).id(), None);
        let Ok(_) = a.engine.step(0, Event::Members(members));
        assert_eq!(a.engine.held(), [path("a.md"), path("b.md"), path("c.md")]);
        assert_eq!(a.engine.state().tree().len(), 1);
        assert_eq!(a.plan(), []);
        assert_eq!(a.look(), []);
        let texts = [("a.md", "2"), ("b.md", "late"), ("c.md", "late too")];
        assert_eq!(a.texts(), texts);
        // Deleted, the folder's version comes back, or none: no op.
        a.dir.remove("a.md");
        a.dir.remove("b.md");
        assert_eq!(a.look(), []);
        // Saved, it is a change of this device.
        a.dir.write("c.md", "kept");
        assert_eq!(kinds(&a.look()), [&put("c.md", "kept")]);
        a.apply();
        assert_eq!(a.texts(), [("a.md", "1"), ("c.md", "kept")]);
        assert_eq!(a.engine.held(), []);
    }

    /// Large files have their own limit, so that the small ones do not wait for them.
    #[test]
    fn large_files_do_not_hold_up_small_ones() {
        let [mut a, mut b] = two_with("z.md", "1");
        let film = "x".repeat(SMALL as usize + 1);
        for name in ["1", "2", "3"] {
            b.dir.write(name, &(film.clone() + name));
        }
        b.dir.write("z.md", "2");
        b.look();
        sync(&mut a, &mut b);
        let Ok(steps) = a.engine.plan(|_| None, Room { small: 1, large: 1 });
        let names: Vec<_> = steps.iter().map(|step| step.path.as_str()).collect();
        assert_eq!(names, ["1", "z.md"]);
    }

    /// The file was looked at in the meantime, and it is no longer what the plan was made for.
    #[test]
    fn an_outdated_step_is_not_taken() {
        let [mut a, mut b] = two_with("a.md", "1\n2\n3\n");
        b.dir.write("a.md", "1\n2\nthree\n");
        b.look();
        sync(&mut a, &mut b);
        let step = a.plan().remove(0);
        a.dir.write("a.md", "one\n2\n3\n");
        a.look();
        assert_eq!(a.engine.will_swap(vec![step.swap("x".into())]), Ok(vec![]));
        a.settle();
        assert_eq!(a.texts(), [("a.md", "one\n2\nthree\n")]);
    }

    /// The folder is in another directory now, such as one from a backup.
    #[test]
    fn another_directory() {
        let [mut a, mut b] = two_with("a.md", "1");
        b.dir.write("b.md", "2");
        b.dir.write("a.md", "new");
        b.look();
        sync(&mut a, &mut b);
        a.apply();
        a.dir = Dir::new(FileSystem::default());
        a.dir.write("a.md", "1");
        let Ok(()) = a.engine.forget_all();
        assert_eq!(a.look(), []);
        a.looked();
        a.apply();
        assert_eq!(a.texts(), [("a.md", "new"), ("b.md", "2")]);
    }

    /// Someone saves the file when the new content is ready but has not taken its place.
    #[test]
    fn a_save_at_the_last_moment_is_kept() {
        for way in ["write", "replace", "remove"] {
            let [mut a, mut b] = two_with("a.md", "1\n2\n3\n");
            b.dir.write("a.md", "1\n2\nthree\n");
            b.look();
            sync(&mut a, &mut b);
            let step = a.plan().remove(0);
            let swap = a.write_temp(step);
            let Ok(_) = a.engine.will_swap(vec![swap.clone()]);
            match way {
                "write" => assert!(a.dir.write("a.md", "one\n2\n3\n")),
                "replace" => assert!(a.dir.replace("a.md", "one\n2\n3\n")),
                // The file that is to be removed was saved.
                _ => {
                    a.swap(&swap);
                    a.swapped(&swap);
                    a.clean_up(&swap);
                    b.dir.remove("a.md");
                    b.look();
                    sync(&mut a, &mut b);
                    let step = a.plan().remove(0);
                    let swap = a.write_temp(step);
                    let Ok(_) = a.engine.will_swap(vec![swap.clone()]);
                    a.dir.write("a.md", "not yet");
                    a.swap(&swap);
                    a.swapped(&swap);
                    a.clean_up(&swap);
                    a.settle();
                    assert_eq!(a.texts().len(), 1);
                    assert_eq!(a.texts()[0].1, "not yet");
                    continue;
                }
            }
            a.swap(&swap);
            a.swapped(&swap);
            assert_eq!(a.texts(), [("a.md", "1\n2\nthree\n")]);
            a.clean_up(&swap);
            a.settle();
            assert_eq!(a.texts(), [("a.md", "one\n2\nthree\n")], "{way}");
        }
    }

    /// The process can end between any two steps. Then nothing is lost, and nothing that Mylla wrote
    /// is taken for a change by someone.
    ///
    /// At the last point, the swap was noted, but the crash undid it: the directory had not been
    /// synced.
    #[test]
    fn a_crash_at_any_point() {
        // A new file, a changed one, one that goes, and one that becomes executable.
        let cases = ["new", "changed", "gone", "executable"].into_iter();
        let cases = cases.flat_map(|what| DISKS.map(|disk| (what, disk)));
        // Where there is no executable bit, nothing changes on disk.
        let cases = cases.filter(|(what, (disk, _))| disk.keeps_exec || *what != "executable");
        const UNDONE: usize = 5;
        for (what, disk) in cases {
            for point in 0..=UNDONE {
                for saves in [false, true] {
                    let [mut a, mut b] = two_on(disk, "a.md", "1\n2\n3\n");
                    match what {
                        "new" => drop(b.dir.write("b.md", "new")),
                        "changed" => drop(b.dir.write("a.md", "1\n2\nthree\n")),
                        "gone" => drop(b.dir.remove("a.md")),
                        _ => b.dir.set_exec("a.md", true),
                    }
                    b.look();
                    sync(&mut a, &mut b);
                    let ops = a.engine.store().ops.len();

                    let step = a.plan().remove(0);
                    let swap = a.write_temp(step);
                    if point > 0 {
                        let Ok(_) = a.engine.will_swap(vec![swap.clone()]);
                    }
                    let mut saved = 0;
                    if saves && what != "new" {
                        a.dir.write("a.md", "one\n2\n3\n");
                        saved = 1;
                    }
                    if point > 1 {
                        a.swap(&swap);
                    }
                    if point > 2 {
                        a.swapped(&swap);
                    }
                    if point == UNDONE {
                        a.unswap(&swap);
                    } else if point > 3 {
                        let file = a.dir.read(&swap.temp);
                        if let Some(file) = file {
                            let text = a.dir.get(&swap.temp).unwrap().text.clone();
                            a.blobs.insert(blobs(&file.content), text);
                            let Ok(_) = a.engine.came_out(NOON, true, &swap.temp, &file);
                        }
                    }
                    a.restart();
                    a.look();
                    let made = a.ops_since(ops);
                    assert_eq!(
                        made.len(),
                        saved,
                        "{what}, {point}, {saves}, {disk:?}: {made:?}"
                    );
                    a.settle();
                    let texts: BTreeMap<_, _> = a.texts().into_iter().collect();
                    let expected = match (what, saves) {
                        ("new", _) => "new",
                        ("changed", false) => "1\n2\nthree\n",
                        ("changed", true) => "one\n2\nthree\n",
                        (_, true) => "one\n2\n3\n",
                        ("gone", false) => {
                            assert_eq!(texts, BTreeMap::new());
                            continue;
                        }
                        (_, false) => "1\n2\n3\n",
                    };
                    let has_it = texts.values().any(|text| *text == expected);
                    assert!(has_it, "{what}, {point}, {saves}, {disk:?}: {texts:?}");
                }
            }
        }
    }

    /// Someone removes a file that Mylla has just written, and then the process ends before Mylla
    /// is done with it. The file stays removed.
    #[test]
    fn a_new_file_that_is_removed_at_once() {
        let [mut a, mut b] = two_with("a.md", "1");
        b.dir.write("b.md", "new");
        b.look();
        sync(&mut a, &mut b);
        let step = a.plan().remove(0);
        let swap = a.write_temp(step);
        let Ok(_) = a.engine.will_swap(vec![swap.clone()]);
        a.swap(&swap);
        a.swapped(&swap);
        assert!(a.dir.remove("b.md"));
        let ops = a.engine.store().ops.len();
        a.restart();
        let made = a.look();
        assert!(
            matches!(kinds(&made)[..], [OpKind::Delete { .. }]),
            "{made:?}"
        );
        a.settle();
        assert_eq!(a.texts(), [("a.md", "1")]);
        assert_eq!(a.ops_since(ops).len(), 1);
    }

    #[test]
    fn wait_for_the_content() {
        let [mut a, mut b] = two_with("a.md", "1");
        b.dir.write("a.md", "2");
        b.look();
        b.dir.rename("a.md", "b.md");
        b.look();
        let text = b.blobs.remove(&content("2")).unwrap();
        sync(&mut a, &mut b);
        assert_eq!(a.plan(), []);
        b.blobs.insert(content("2"), text);
        sync(&mut a, &mut b);
        a.apply();
        assert_eq!(a.texts(), [("b.md", "2")]);
    }

    #[test]
    fn leave_out_what_the_caller_wants() {
        let [mut a, mut b] = two_with("a.md", "1");
        for name in ["b.md", "c.md", "d.md", "e.md"] {
            b.dir.write(name, name);
        }
        b.dir.write("a.md", "2");
        b.look();
        sync(&mut a, &mut b);
        let skip = |path: &RelPath| match path.as_str() {
            "a.md" => Some(Skip::Later),
            "c.md" => Some(Skip::Ignored),
            _ => None,
        };
        let names = |steps: Vec<Step>| -> Vec<_> {
            steps
                .iter()
                .map(|step| step.path.as_str().to_owned())
                .collect()
        };
        let Ok(steps) = a.engine.plan(skip, ROOM);
        assert_eq!(names(steps), ["b.md", "d.md", "e.md"]);
        let room = Room { small: 2, large: 0 };
        let Ok(steps) = a.engine.plan(skip, room);
        assert_eq!(names(steps), ["b.md", "d.md"]);

        // The old name goes even if the new one is not wanted here.
        a.apply();
        b.dir.rename("b.md", "x.md");
        b.look();
        sync(&mut a, &mut b);
        let ignored = |path: &RelPath| (path.as_str() == "x.md").then_some(Skip::Ignored);
        let Ok(steps) = a.engine.plan(ignored, ROOM);
        assert_eq!(names(steps), ["b.md"]);
    }

    /// On a Mac, the two names cannot be there at the same time.
    #[test]
    fn a_name_that_is_in_the_way_goes_first() {
        for (from, to) in [
            ("Plan.md", "plan.md"),
            ("plan", "plan/a.md"),
            ("Plan/a", "plan"),
        ] {
            let [mut a, mut b] = two_with(from, "1");
            a.dir.file_system.ignores_case = true;
            a.engine.mount(a.dir.file_system);
            b.dir.remove(from);
            b.dir.write(to, "2");
            b.look();
            sync(&mut a, &mut b);
            a.apply();
            assert_eq!(a.texts(), [(to, "2")]);
            // With `rm` and `rmdir`: an empty directory would be in the way of the file.
            b.dir.remove(to);
            b.dir.remove_empty_dirs(to);
            b.look();
            b.dir.write(from, "2");
            b.look();
            b.dir.rename(from, "x");
            b.dir.rename("x", to);
            b.look();
            sync(&mut a, &mut b);
            a.apply();
            assert_eq!(a.texts(), [(to, "2")]);
        }
    }
}

mod forks {
    use super::*;

    /// Both write while they are apart.
    fn fork(name: &str, [base, a_text, b_text]: [&str; 3]) -> [Machine; 2] {
        let [mut a, mut b] = two_with(name, base);
        for (machine, text) in [(&mut a, a_text), (&mut b, b_text)] {
            machine.dir.write(name, text);
            machine.look();
        }
        sync(&mut a, &mut b);
        [a, b]
    }

    #[test]
    fn texts_are_merged() {
        let [mut a, mut b] = fork("a.md", ["1\n2\n3\n", "one\n2\n3\n", "1\n2\nthree\n"]);
        assert_eq!(a.engine.merging(), [(path("a.md"), true)].into());
        a.settle();
        assert_eq!(a.texts(), [("a.md", "one\n2\nthree\n")]);
        let op = a.engine.store().ops.last().unwrap().read().unwrap();
        assert_eq!(op.kind, merge("a.md", "one\n2\nthree\n"));
        assert_eq!(op.author.client.as_deref(), Some("merge"));
        assert_eq!(op.author.agent, "agent0");
        // The other one did not wait for it, and there is still only one version.
        b.settle();
        sync(&mut a, &mut b);
        for machine in [&mut a, &mut b] {
            assert_eq!(machine.engine.next_merge(), None);
            assert_eq!(machine.engine.merging(), BTreeMap::new());
            machine.apply();
            assert_eq!(machine.texts(), [("a.md", "one\n2\nthree\n")]);
            assert_eq!(machine.engine.state().heads(&path("a.md")).len(), 1);
        }
        assert_eq!(a.engine.state().digest(), b.engine.state().digest());
    }

    /// Two agents add to the same note.
    #[test]
    fn peers_put_additions_in_the_same_order() {
        let [mut a, mut b] = fork("log.md", ["# Log\n", "# Log\n- a\n", "# Log\n- b\n"]);
        let mut members = writers(2);
        members.bind(key(2).id(), member(2, Role::Writer));
        for machine in [&mut a, &mut b] {
            let Ok(_) = machine.engine.step(0, Event::Members(members.clone()));
            machine.settle();
        }
        // A third one adds to what was there before.
        let mut c = Machine::new(2, &members);
        c.looked();
        sync(&mut a, &mut c);
        c.settle();
        for (machine, text) in [(&mut a, "- 1\n"), (&mut b, "- 2\n"), (&mut c, "- 3\n")] {
            let text = machine.dir.get("log.md").unwrap().text.clone() + text;
            machine.dir.write("log.md", &text);
            machine.look();
        }
        // They learn of each other in different orders, and all merge what they can.
        sync(&mut a, &mut b);
        a.settle();
        b.settle();
        sync(&mut b, &mut c);
        b.settle();
        c.settle();
        for _ in 0..2 {
            sync(&mut a, &mut b);
            sync(&mut a, &mut c);
            for machine in [&mut a, &mut b, &mut c] {
                machine.settle();
            }
        }
        let text = a.dir.get("log.md").unwrap().text.clone();
        let mut lines: Vec<_> = text.lines().collect();
        lines.sort_unstable();
        assert_eq!(lines, ["# Log", "- 1", "- 2", "- 3", "- a", "- b"]);
        for machine in [&a, &b, &c] {
            assert_eq!(machine.texts(), [("log.md", &*text)]);
        }
    }

    #[test]
    fn what_cannot_be_merged_is_shown_twice() {
        let texts = ["1\n", "one\n", "eins\n"];
        let copy = "a.conflict-agent0-20261214T1200.rs";
        for name in ["a.rs", "a.bin"] {
            let [mut a, mut b] = fork(name, texts);
            for machine in [&mut a, &mut b] {
                machine.settle();
                assert_eq!(machine.engine.merging(), BTreeMap::new());
            }
            sync(&mut a, &mut b);
            assert_eq!(a.texts(), b.texts());
            assert_eq!(a.texts().len(), 2);
            // Shown, and not created (decision D4).
            assert_eq!(a.engine.store().ops.len(), 3);
        }

        // Saving a copy goes on from that version.
        let [mut a, mut b] = fork("a.rs", texts);
        a.now += 60_000;
        for machine in [&mut a, &mut b] {
            machine.settle();
        }
        let (other, names) = match a.dir.get(copy) {
            Some(_) => ("a.conflict-agent1-20261214T1201.rs", [copy, "a.rs"]),
            None => (copy, ["a.conflict-agent1-20261214T1200.rs", "a.rs"]),
        };
        assert!(a.dir.write(names[0], "one, and eins\n"), "{other}");
        assert_eq!(kinds(&a.look()), [&put("a.rs", "one, and eins\n")]);
        assert_eq!(a.engine.state().heads(&path("a.rs")).len(), 2);
        a.settle();
        assert_eq!(a.texts().len(), 2);
    }

    #[test]
    fn removing_a_copy_settles_it() {
        for way in ["remove", "move over", "keep the copy"] {
            let [mut a, mut b] = fork("a.rs", ["1\n", "one\n", "eins\n"]);
            a.settle();
            b.settle();
            let texts = a.texts();
            let [(copy, copy_text), (name, text)] = texts[..] else {
                panic!("{texts:?}");
            };
            let [copy, copy_text, text] = [copy, copy_text, text].map(str::to_owned);
            assert_eq!(name, "a.rs");
            let expected = match way {
                "remove" => {
                    a.dir.remove(&copy);
                    text
                }
                "move over" => {
                    a.dir.rename(&copy, "a.rs");
                    copy_text
                }
                _ => {
                    a.dir.remove("a.rs");
                    a.look();
                    // Who saves it later wants it at its name.
                    a.settle();
                    let name = a.texts()[0].0.to_owned();
                    a.dir.write(&name, &copy_text.repeat(2));
                    copy_text.repeat(2)
                }
            };
            assert_eq!(kinds(&a.look()), [&put("a.rs", &expected)], "{way}");
            sync(&mut a, &mut b);
            for machine in [&mut a, &mut b] {
                machine.settle();
                assert_eq!(machine.texts(), [("a.rs", &*expected)], "{way}");
            }
            if way != "keep the copy" {
                assert_eq!(a.engine.state().heads(&path("a.rs")).len(), 1);
            }
        }
    }

    /// The chosen file was not read for this, so it may be missing in the content store. The
    /// simulation found that.
    #[test]
    fn a_choice_does_not_bring_the_content() {
        let [mut a, mut b] = fork("a.rs", ["1\n", "one\n", "eins\n"]);
        a.settle();
        let [(copy, _), (_, text)] = a.texts()[..] else {
            panic!("{:?}", a.texts());
        };
        let (copy, chosen) = (copy.to_owned(), content(text));
        a.blobs.remove(&chosen);
        a.restart();
        a.dir.remove(&copy);
        a.look();
        assert!(!a.engine.has(&chosen));
        assert_eq!(a.engine.wanted(), 1);
        let Ok(_) = a.engine.step(0, Event::Fetched(chosen, Fetched::Nothing));
        sync(&mut a, &mut b);
        assert!(a.engine.has(&chosen));
        a.check();
    }

    /// Removing both at once is no choice.
    #[test]
    fn removing_all_of_them() {
        let [mut a, mut b] = fork("a.rs", ["1\n", "one\n", "eins\n"]);
        a.settle();
        b.settle();
        a.dir.files.clear();
        assert_eq!(kinds(&a.look()), [&delete("a.rs"), &delete("a.rs")]);
        sync(&mut a, &mut b);
        b.settle();
        assert_eq!(b.texts(), []);
    }

    /// Spec 4.4: the file that someone has changed stays, next to the deletion.
    #[test]
    fn a_change_and_a_deletion() {
        for a_removes in [true, false] {
            let [mut a, mut b] = two_with("a.md", "1\n");
            let (remover, writer) = match a_removes {
                true => (&mut a, &mut b),
                false => (&mut b, &mut a),
            };
            remover.dir.remove("a.md");
            remover.look();
            writer.dir.write("a.md", "2\n");
            writer.look();
            sync(&mut a, &mut b);
            for machine in [&mut a, &mut b] {
                machine.settle();
                let texts = machine.texts();
                assert_eq!(texts.len(), 1);
                assert!(texts[0].0.starts_with("a."));
                assert_eq!(texts[0].1, "2\n");
            }
            assert_eq!(a.texts(), b.texts());
        }
    }

    #[test]
    fn known_by_their_hashes() {
        // Both made the same change, and one of them also another one.
        let [mut a, mut b] = fork("a", ["1", "2", "2"]);
        assert_eq!(a.engine.next_merge(), None);
        a.settle();
        assert_eq!(a.texts(), [("a", "2")]);
        a.dir.set_exec("a", true);
        a.look();
        b.dir.write("a", "3");
        b.look();
        sync(&mut a, &mut b);
        let fork = a.engine.next_merge().unwrap();
        assert!(matches!(fork.how, How::Known(content) if content == super::content("3")));
        a.settle();
        assert_eq!(a.texts(), [("a", "3")]);
        assert!(a.dir.get("a").unwrap().exec);
    }

    /// A conflict copy that is gone in a second only confuses people.
    #[test]
    fn copies_wait_for_the_merge() {
        let [mut a, mut b] = two_with("a.md", "1\n2\n3\n");
        a.dir.write("a.md", "one\n2\n3\n");
        a.look();
        b.dir.write("a.md", "1\n2\nthree\n");
        b.look();
        let text = b.blobs.remove(&content("1\n2\nthree\n")).unwrap();
        sync(&mut a, &mut b);
        assert_eq!(a.engine.next_merge(), None);
        assert_eq!(a.engine.merging(), [(path("a.md"), false)].into());
        let merging = a.engine.merging();
        let skip = |path: &RelPath| merging.contains_key(path).then_some(Skip::Merging);
        assert_eq!(a.engine.plan(skip, ROOM), Ok(vec![]));

        b.blobs.insert(content(&text), text);
        sync(&mut a, &mut b);
        assert_eq!(a.engine.merging(), [(path("a.md"), true)].into());
        a.settle();
        assert_eq!(a.texts(), [("a.md", "one\n2\nthree\n")]);
    }

    /// Someone else was faster, or wrote more.
    #[test]
    fn a_merge_that_comes_too_late() {
        let [mut a, mut b] = fork("a.md", ["1\n2\n3\n", "one\n2\n3\n", "1\n2\nthree\n"]);
        let late = a.engine.next_merge().unwrap();
        b.settle();
        sync(&mut a, &mut b);
        let ops = a.engine.store().ops.len();
        let effects = a.engine.merged(NOON, late, Some(content("any")));
        assert_eq!(effects.unwrap(), []);
        assert_eq!(a.engine.store().ops.len(), ops);
    }

    /// The owner purged what a merge comes out as, and that cannot be written again. So both files
    /// are shown, as after a merge that does not work out, rather than a merge that is tried again
    /// and again (seed 468 of the simulation).
    #[test]
    fn a_merge_that_comes_out_as_purged_content_is_a_conflict() {
        let [mut a, mut b] = two_with("a.md", "1\n2\n3\n");
        a.dir.write("b.md", "one\n2\nthree\n");
        a.look();
        let of = a.engine.store().ops.last().unwrap().id();
        a.dir.write("b.md", "other\n");
        a.look();
        let purge = OpKind::Purge {
            path: path("b.md"),
            of,
            content: content("one\n2\nthree\n"),
        };
        a.engine
            .write(NOON, local_write(0, purge, Vec::new()))
            .unwrap();
        for (machine, text) in [(&mut a, "one\n2\n3\n"), (&mut b, "1\n2\nthree\n")] {
            machine.dir.write("a.md", text);
            machine.look();
        }
        sync(&mut a, &mut b);
        let ops = a.engine.store().ops.len();
        a.settle();
        assert_eq!(a.engine.store().ops.len(), ops);
        assert_eq!(a.engine.next_merge(), None);
        let texts = a.texts();
        let names: Vec<_> = texts
            .iter()
            .map(|(name, _)| name.split('.').next())
            .collect();
        assert_eq!(names, [Some("a"), Some("a"), Some("b")], "{texts:?}");
    }

    #[test]
    fn a_reader_does_not_merge() {
        let mut members = writers(3);
        members.bind(key(2).id(), member(2, Role::Reader(None)));
        let [mut a, _] = fork("a.md", ["1\n2\n3\n", "one\n2\n3\n", "1\n2\nthree\n"]);
        let Ok(_) = a.engine.step(0, Event::Members(members.clone()));
        let mut reader = Machine::new(2, &members);
        sync(&mut a, &mut reader);
        assert_eq!(reader.engine.next_merge(), None);
        assert_eq!(reader.engine.merging(), [(path("a.md"), false)].into());
        // It shows both, until a writer has merged them.
        reader.apply();
        assert_eq!(reader.texts().len(), 2);
        a.settle();
        sync(&mut a, &mut reader);
        reader.apply();
        assert_eq!(reader.texts(), [("a.md", "one\n2\nthree\n")]);
    }

    /// More versions than one op can replace.
    #[test]
    fn a_choice_between_many() {
        const COUNT: u32 = Op::MAX_PARENTS as u32 + 4;
        let members = writers(COUNT);
        let mut machines = (0..COUNT).map(|n| {
            let mut machine = Machine::new(n, &members);
            machine.dir.write("a.bin", &n.to_string());
            machine.look();
            machine
        });
        let mut a = machines.next().unwrap();
        machines.for_each(|mut other| sync(&mut a, &mut other));
        a.apply();
        let names: Vec<_> = a.texts().iter().map(|(name, _)| name.to_string()).collect();
        assert_eq!(names.len() as u32, COUNT);
        for name in names.iter().filter(|name| *name != "a.bin") {
            a.dir.remove(name);
        }
        assert_eq!(a.look().len(), 2);
        assert_eq!(a.engine.state().heads(&path("a.bin")).len(), 1);
        a.check();
    }
}
