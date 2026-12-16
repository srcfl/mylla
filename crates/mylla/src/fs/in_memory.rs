//! The simulation's directory in memory (`mylla-core/tests/common/dir.rs`) and a real one go through
//! the same random changes, by people and by the daemon, and have to agree after each: on what
//! worked, on the files with their text and executable bit, on the directories, on which file is
//! which (the inode) and on whether its time changed. So what the simulation finds holds on a real
//! disk too (docs/PLAN.md, section 7).
//!
//! `MYLLA_DIRS_SEED=<n>` runs one seed again, `MYLLA_DIRS_SEEDS=<n>` runs that many.

#[path = "../../../mylla-core/tests/common/mod.rs"]
mod common;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

use common::dir::{Dir as Memory, temp};
use mylla_core::{
    files::{DiskEntry, Swap},
    id::{Hash, VersionId},
    path::RelPath,
};
use rand::{RngExt, SeedableRng, rngs::StdRng, seq::IndexedRandom};

use super::{
    dir::{Dir, temp_name},
    ignore::Ignore,
};

const SEEDS: u64 = 40;
const STEPS: usize = 300;
/// Some are in each other's way, as files or as directories.
const NAMES: [&str; 9] = [
    "notes.md",
    "Notes.md",
    "plan",
    "plan/a.md",
    "Plan/A.md/b",
    "todo.md",
    "é/log.txt",
    "a/b/c",
    "a",
];

/// What is in a directory.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    /// The text and whether it is executable.
    files: BTreeMap<String, (String, bool)>,
    dirs: BTreeSet<String>,
    /// Which file each one was before the last change, if any, and whether its time has changed.
    was: BTreeMap<String, Option<(String, bool)>>,
}

/// Inode and time of each file.
type Stamps = BTreeMap<String, (u64, i64)>;

struct World {
    rng: StdRng,
    root: tempfile::TempDir,
    real: Dir,
    memory: Memory,
    /// The names of the real temporary files, and those of the same files in memory.
    temps: BTreeMap<String, String>,
    next_temp: u32,
    stamps: [Stamps; 2],
}

impl World {
    fn new(seed: u64) -> Self {
        let root = tempfile::tempdir().unwrap();
        let real = Dir::open(root.path()).unwrap();
        let mut world = Self {
            rng: StdRng::seed_from_u64(seed),
            memory: Memory::new(real.file_system()),
            root,
            real,
            temps: BTreeMap::new(),
            next_temp: 0,
            stamps: [Stamps::new(), Stamps::new()],
        };
        world.stamps = world.stamps();
        world
    }

    fn at(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn is_file(&self, name: &str) -> bool {
        fs::symlink_metadata(self.at(name)).is_ok_and(|meta| meta.is_file())
    }

    fn is_dir(&self, name: &str) -> bool {
        fs::symlink_metadata(self.at(name)).is_ok_and(|meta| meta.is_dir())
    }

    /// One random change, and what came of it in memory and for real.
    fn step(&mut self) -> (String, bool, bool) {
        self.memory.now_ns += 1_000_000;
        let name = *NAMES.choose(&mut self.rng).unwrap();
        let other = *NAMES.choose(&mut self.rng).unwrap();
        let text = format!("{}\n", self.rng.random_range(0..1000));
        let exec = self.rng.random_ratio(1, 4);
        let action = self.rng.random_range(0..10);
        let (memory, real) = match action {
            0 => (self.memory.write(name, &text), self.write(name, &text)),
            1 => (self.memory.replace(name, &text), self.replace(name, &text)),
            2 => (self.memory.remove(name), self.remove(name)),
            3 => (self.memory.rename(name, other), self.rename(name, other)),
            4 => (self.memory.make_dir(name), self.make_dir(name)),
            5 if self.memory.get(name).is_some() => {
                self.memory.set_exec(name, exec);
                (true, self.set_exec(name, exec))
            }
            5 | 6 => return self.daemon_writes(name, &text, exec),
            7 => return self.daemon_deletes(name),
            8 => {
                self.memory.remove_empty_dirs(name);
                self.real.remove_empty_dirs(name);
                (true, true)
            }
            _ => self.remove_temp(),
        };
        (format!("{action} {name} {other}"), memory, real)
    }

    fn write(&self, name: &str, text: &str) -> bool {
        match fs::symlink_metadata(self.at(name)) {
            Ok(meta) if meta.is_file() => fs::OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(self.at(name))
                .and_then(|mut file| file.write_all(text.as_bytes()))
                .is_ok(),
            Ok(_) => false,
            Err(_) => self.create(name, text),
        }
    }

    /// A new file, in new directories if need be.
    fn create(&self, name: &str, text: &str) -> bool {
        let path = self.at(name);
        let made = fs::create_dir_all(path.parent().unwrap()).is_ok();
        let file = fs::File::create_new(&path);
        made && file
            .and_then(|mut file| file.write_all(text.as_bytes()))
            .is_ok()
    }

    fn replace(&self, name: &str, text: &str) -> bool {
        let is_saved = self.create("other~", text) && self.rename("other~", name);
        let _ = fs::remove_file(self.at("other~"));
        is_saved
    }

    fn remove(&self, name: &str) -> bool {
        self.is_file(name) && fs::remove_file(self.at(name)).is_ok()
    }

    /// `mkdir -p` and `mv`.
    fn rename(&self, from: &str, to: &str) -> bool {
        if !self.is_file(from) || self.is_dir(to) {
            return false;
        }
        let made = fs::create_dir_all(self.at(to).parent().unwrap()).is_ok();
        made && fs::rename(self.at(from), self.at(to)).is_ok()
    }

    fn make_dir(&self, name: &str) -> bool {
        !self.is_file(name) && fs::create_dir_all(self.at(name)).is_ok()
    }

    fn set_exec(&self, name: &str, exec: bool) -> bool {
        let mode = fs::metadata(self.at(name)).unwrap().permissions().mode();
        let mode = match exec {
            true => mode | 0o100,
            false => mode & !0o111,
        };
        fs::set_permissions(self.at(name), fs::Permissions::from_mode(mode)).is_ok()
    }

    /// As the daemon writes a file: a temporary one, which swaps names with the file or takes the
    /// name. The file that it replaces, if any, goes now or later.
    fn daemon_writes(&mut self, name: &str, text: &str, exec: bool) -> (String, bool, bool) {
        self.next_temp += 1;
        let in_memory = temp(name, self.next_temp);
        let memory = self.memory.create(&in_memory, text, exec);
        let real = self.real.create(name, exec).and_then(|mut temp| {
            temp.file.write_all(text.as_bytes())?;
            temp.finish()
        });
        let what = format!("daemon writes {name}");
        let Ok((real_temp, _)) = real else {
            return (what, memory, false);
        };
        self.temps.insert(real_temp.clone(), in_memory.clone());
        if !memory {
            return (what, memory, true);
        }
        let swap = self.swap(&real_temp, name, true);
        let (memory, real) = match self.memory.get(name) {
            Some(_) => {
                self.memory.swap(&in_memory, name);
                (true, self.real.swap(&swap).is_ok())
            }
            None => {
                self.memory.clear_way(name);
                let is_free = self.memory.get(name).is_none();
                let memory = is_free && self.memory.rename(&in_memory, name);
                let real = self.real.swap(&swap).is_ok();
                if real {
                    // It has the name now.
                    self.temps.remove(&real_temp);
                }
                (memory, real)
            }
        };
        if memory && real && self.rng.random() {
            let removed = self.remove_temp();
            assert_eq!(removed.0, removed.1, "{what}, then a temporary file goes");
        }
        (what, memory, real)
    }

    /// The file takes a temporary name, which goes, and then the directories that are empty now.
    fn daemon_deletes(&mut self, name: &str) -> (String, bool, bool) {
        let what = format!("daemon deletes {name}");
        if self.memory.get(name).is_none() {
            return (what, false, self.is_file(name));
        }
        self.next_temp += 1;
        let in_memory = temp(name, self.next_temp);
        let real_temp = temp_name(name);
        let memory = self.memory.rename(name, &in_memory);
        let real = self.real.swap(&self.swap(&real_temp, name, false)).is_ok();
        self.temps.insert(real_temp, in_memory);
        if memory && real {
            let removed = self.remove_temp();
            assert_eq!(removed.0, removed.1, "{what}, then a temporary file goes");
            self.memory.remove_empty_dirs(name);
            self.real.remove_empty_dirs(name);
        }
        (what, memory, real)
    }

    fn swap(&self, temp: &str, name: &str, has_after: bool) -> Swap {
        let path = RelPath::parse(name).unwrap();
        let before = self.real.stamp(name).unwrap().map(|stamp| DiskEntry {
            path: path.clone(),
            spelling: name.into(),
            versions: Vec::new(),
            stamp,
            read_ns: i64::MAX,
        });
        let after = match has_after {
            true => vec![VersionId(Hash([1; 32]))],
            false => Vec::new(),
        };
        Swap {
            temp: temp.into(),
            path,
            spelling: name.into(),
            before,
            after,
        }
    }

    /// One of the temporary files goes.
    fn remove_temp(&mut self) -> (bool, bool) {
        let temps: Vec<_> = self.temps.keys().cloned().collect();
        let Some(real) = temps.choose(&mut self.rng) else {
            return (true, true);
        };
        let in_memory = self.temps.remove(real).unwrap();
        (
            self.memory.remove(&in_memory),
            self.real.remove(real).is_ok(),
        )
    }

    fn stamps(&self) -> [Stamps; 2] {
        let memory = self.memory.files.iter().map(|(name, file)| {
            let stamp = file.stamp();
            (name.clone(), (stamp.inode, stamp.mtime_ns))
        });
        let mut real = Stamps::new();
        self.walk("", &mut |name, _, meta| {
            let time = meta.mtime() * 1_000_000_000 + meta.mtime_nsec();
            real.insert(name, (meta.ino(), time));
        });
        [memory.collect(), real]
    }

    /// Calls `found` for every file, with its name as in memory and where it is.
    fn walk(&self, dir: &str, found: &mut impl FnMut(String, &Path, fs::Metadata)) {
        for entry in fs::read_dir(self.at(dir)).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            let name = match dir {
                "" => name,
                _ => format!("{dir}/{name}"),
            };
            let meta = entry.metadata().unwrap();
            match meta.is_dir() {
                true => self.walk(&name, found),
                false => {
                    let in_memory = self.temp_in_memory(&name);
                    found(in_memory.unwrap_or(name), &entry.path(), meta);
                }
            }
        }
    }

    /// The name in memory of a real temporary file. Where letter case does not count, as on a Mac,
    /// the name that the daemon and the test gave it can spell its directories otherwise than the
    /// disk does, and the directory in memory.
    fn temp_in_memory(&self, name: &str) -> Option<String> {
        let ignores_case = self.real.file_system().ignores_case;
        let fold = |name: &str| match ignores_case {
            true => name.to_lowercase(),
            false => name.to_owned(),
        };
        let mut temps = self.temps.iter();
        let (_, in_memory) = temps.find(|(real, _)| fold(real) == fold(name))?;
        Some(self.memory.spelling(in_memory).unwrap_or(in_memory.clone()))
    }

    fn dirs(&self, dir: &str, dirs: &mut BTreeSet<String>) {
        for entry in fs::read_dir(self.at(dir)).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                let name = entry.file_name().into_string().unwrap();
                let name = match dir {
                    "" => name,
                    _ => format!("{dir}/{name}"),
                };
                self.dirs(&name, dirs);
                dirs.insert(name);
            }
        }
    }

    /// What each directory has now, and how that came about.
    fn seen(&mut self) -> [Seen; 2] {
        let after = self.stamps();
        let before = std::mem::replace(&mut self.stamps, after);
        let was = |before: &Stamps, after: &Stamps| {
            let was = after.iter().map(|(name, (inode, time))| {
                let mut same = before.iter().filter(|(_, (other, _))| other == inode);
                let was = same
                    .next()
                    .map(|(was, (_, old))| (was.clone(), old != time));
                (name.clone(), was)
            });
            was.collect()
        };
        let memory = Seen {
            files: self
                .memory
                .files
                .iter()
                .map(|(name, file)| (name.clone(), (file.text.clone(), file.exec)))
                .collect(),
            dirs: self.memory.dirs.clone(),
            was: was(&before[0], &self.stamps[0]),
        };
        let mut files = BTreeMap::new();
        self.walk("", &mut |name, path, meta| {
            let text = fs::read_to_string(path).unwrap();
            files.insert(name, (text, meta.mode() & 0o100 != 0));
        });
        let mut dirs = BTreeSet::new();
        self.dirs("", &mut dirs);
        let mut real = Seen {
            files,
            dirs,
            was: was(&before[1], &self.stamps[1]),
        };
        // Some file systems, such as ext4, give the inode of a file that is gone to the next new one.
        for (name, was) in &mut real.was {
            let is_new = memory.was.get(name) == Some(&None);
            if is_new
                && was
                    .as_ref()
                    .is_some_and(|(was, _)| !real.files.contains_key(was))
            {
                *was = None;
            }
        }
        [memory, real]
    }

    /// The daemon's own listing has the same files.
    fn check_listing(&self) {
        let found = self.real.list([""], &Ignore::new(""));
        let listed: Vec<_> = found.listing.keys().cloned().collect();
        let mut temps: Vec<_> = found
            .temps
            .iter()
            .map(|temp| self.temp_in_memory(temp).unwrap())
            .collect();
        temps.sort();
        let names = self
            .memory
            .texts()
            .into_iter()
            .map(|(name, _)| name.to_owned());
        assert_eq!(listed, names.collect::<Vec<_>>());
        assert_eq!(temps, self.memory.temps());
    }
}

fn run(seed: u64) {
    let mut world = World::new(seed);
    for step in 0..STEPS {
        let (what, memory, real) = world.step();
        assert_eq!(memory, real, "seed {seed}, step {step}: {what}");
        let [memory, real] = world.seen();
        assert_eq!(memory, real, "seed {seed}, step {step}: {what}");
        world.check_listing();
    }
}

#[test]
fn the_directory_in_memory_does_what_a_real_one_does() {
    let number = |name| std::env::var(name).ok().map(|value| value.parse().unwrap());
    if let Some(seed) = number("MYLLA_DIRS_SEED") {
        return run(seed);
    }
    for seed in 0..number("MYLLA_DIRS_SEEDS").unwrap_or(SEEDS) {
        run(seed);
    }
}

/// So that the test does not pass because nothing happens.
#[test]
fn the_changes_do_not_all_fail() {
    let mut world = World::new(0);
    let results: Vec<_> = (0..STEPS).map(|_| world.step().1).collect();
    let worked = results.iter().filter(|worked| **worked).count();
    assert!(worked > STEPS / 3 && worked < STEPS, "{worked}");
}
