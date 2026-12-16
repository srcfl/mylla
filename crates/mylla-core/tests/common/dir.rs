//! A directory in memory, and the steps that the daemon takes with a real one. It has to do what a
//! real directory does: `crates/mylla/src/fs/in_memory.rs` puts both through the same changes.

use std::collections::{BTreeMap, BTreeSet};

use mylla_core::{
    chunk::Content,
    engine::Engine,
    files::{FileSystem, Found, Stamp},
    path::RelPath,
};

use super::{Disk, NOON, content};

/// What the names of temporary files start with.
pub const TEMP: &str = ".mylla~";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct File {
    pub text: String,
    pub exec: bool,
    inode: u64,
    mtime_ns: i64,
}

impl File {
    pub fn content(&self) -> Content {
        Content {
            exec: self.exec,
            ..content(&self.text)
        }
    }

    pub fn stamp(&self) -> Stamp {
        Stamp {
            size: self.text.len() as u64,
            mtime_ns: self.mtime_ns,
            inode: self.inode,
            exec: self.exec,
        }
    }
}

#[derive(Clone)]
pub struct Dir {
    pub files: BTreeMap<String, File>,
    /// Those that files are in, and empty ones. People leave them behind, and nothing syncs them.
    pub dirs: BTreeSet<String>,
    pub file_system: FileSystem,
    /// If files cannot be executable, whether all of them look as if they were, as on FAT.
    pub all_exec: bool,
    pub now_ns: i64,
    inodes: u64,
}

impl Dir {
    pub fn new(file_system: FileSystem) -> Self {
        Self {
            files: BTreeMap::new(),
            dirs: BTreeSet::new(),
            file_system,
            all_exec: false,
            now_ns: NOON * 1_000_000 + 1,
            inodes: 0,
        }
    }

    /// Whether a file that should be executable or not looks so.
    pub fn shown_exec(&self, exec: bool) -> bool {
        match self.file_system.keeps_exec {
            true => exec,
            false => self.all_exec,
        }
    }

    fn fold(&self, name: &str) -> String {
        match self.file_system.ignores_case {
            true => name.to_lowercase(),
            false => name.to_owned(),
        }
    }

    /// The name of a file as it is in the directory.
    pub fn spelling(&self, name: &str) -> Option<String> {
        let name = self.fold(name);
        let mut names = self.files.keys();
        names.find(|other| self.fold(other) == name).cloned()
    }

    pub fn get(&self, name: &str) -> Option<&File> {
        self.files.get(&self.spelling(name)?)
    }

    /// The name of a directory as it is in the directory above.
    fn dir_spelling(&self, name: &str) -> Option<String> {
        let name = self.fold(name);
        let mut dirs = self.dirs.iter();
        dirs.find(|other| self.fold(other) == name).cloned()
    }

    pub fn is_dir(&self, name: &str) -> bool {
        self.dir_spelling(name).is_some()
    }

    /// Where a file with this name would be, with the names of the directories that are there, if
    /// none of them is a file. Whether the name itself is free is for the caller to find out.
    fn place(&self, name: &str) -> Option<String> {
        let mut place = name.to_owned();
        for (at, _) in name.match_indices('/') {
            if self.spelling(&name[..at]).is_some() {
                return None;
            }
            if let Some(dir) = self.dir_spelling(&name[..at]) {
                place.replace_range(..at, &dir);
            }
        }
        Some(place)
    }

    /// Puts a file at a place, and makes the directories that it is in.
    fn put(&mut self, place: String, file: File) {
        let dirs = place
            .match_indices('/')
            .map(|(at, _)| place[..at].to_owned());
        self.dirs.extend(dirs.collect::<Vec<_>>());
        self.files.insert(place, file);
    }

    /// Saves a file in place, as most programs do. Returns whether it could be there.
    pub fn write(&mut self, name: &str, text: &str) -> bool {
        let spelling = self.spelling(name);
        match spelling {
            Some(spelling) => {
                let file = self.files.get_mut(&spelling).unwrap();
                file.text = text.to_owned();
                file.mtime_ns = self.now_ns;
                true
            }
            None => self.create(name, text, false),
        }
    }

    /// Makes a new file, and the directories that it is in. Fails if the name is taken.
    pub fn create(&mut self, name: &str, text: &str, exec: bool) -> bool {
        self.inodes += 1;
        let file = File {
            text: text.to_owned(),
            exec: self.shown_exec(exec),
            inode: self.inodes,
            mtime_ns: self.now_ns,
        };
        let is_taken = self.spelling(name).is_some() || self.is_dir(name);
        let Some(place) = self.place(name).filter(|_| !is_taken) else {
            return false;
        };
        self.put(place, file);
        true
    }

    /// Makes a directory, and those that it is in, as `mkdir -p` does.
    pub fn make_dir(&mut self, name: &str) -> bool {
        if self.spelling(name).is_some() {
            return false;
        }
        let Some(place) = self.place(name) else {
            return false;
        };
        let place = self.dir_spelling(name).unwrap_or(place);
        let dirs = place
            .match_indices('/')
            .map(|(at, _)| place[..at].to_owned());
        self.dirs.extend(dirs.collect::<Vec<_>>());
        self.dirs.insert(place);
        true
    }

    /// Saves to another file that takes the name, as careful programs do.
    pub fn replace(&mut self, name: &str, text: &str) -> bool {
        let is_saved = self.create("other~", text, false) && self.rename("other~", name);
        self.remove("other~");
        is_saved
    }

    pub fn remove(&mut self, name: &str) -> bool {
        let spelling = self.spelling(name);
        spelling.is_some_and(|name| self.files.remove(&name).is_some())
    }

    /// Gives a file another name, and replaces the file that has it, as `mv` does after `mkdir -p`
    /// of the directories that it goes to. Fails if a directory has the name, or if a file is
    /// where one of the directories should be. That can be the file itself. Where letter case does
    /// not count, the file keeps the spelling of the one that it replaces, as on APFS, and a file
    /// that is moved to just the name that it was asked by keeps its own.
    pub fn rename(&mut self, from: &str, to: &str) -> bool {
        let Some(spelling) = self.spelling(from) else {
            return false;
        };
        let Some(place) = self.place(to).filter(|_| !self.is_dir(to)) else {
            return false;
        };
        if from == to {
            return true;
        }
        let file = self.files.remove(&spelling).unwrap();
        let place = match self.spelling(to) {
            Some(before) => {
                self.files.remove(&before);
                before
            }
            None => place,
        };
        self.put(place, file);
        true
    }

    /// Removes the directories that a file was in, as far as they are empty now, as the daemon does
    /// after it has removed a file.
    pub fn remove_empty_dirs(&mut self, name: &str) {
        let mut name = name;
        while let Some((dir, _)) = name.rsplit_once('/') {
            let Some(spelling) = self.dir_spelling(dir) else {
                return;
            };
            if self.has_below(&spelling) {
                return;
            }
            self.dirs.remove(&spelling);
            name = dir;
        }
    }

    /// Whether anything is in a directory.
    fn has_below(&self, dir: &str) -> bool {
        let prefix = format!("{}/", self.fold(dir));
        let mut names = self.files.keys().chain(&self.dirs);
        names.any(|name| self.fold(name).starts_with(&prefix))
    }

    /// Removes a directory that has the name of a file that the daemon has to write, if there is no
    /// file in it, nor below it.
    pub fn clear_way(&mut self, name: &str) -> bool {
        let Some(spelling) = self.dir_spelling(name) else {
            return false;
        };
        let prefix = format!("{}/", self.fold(&spelling));
        let is_below = |name: &String| self.fold(name).starts_with(&prefix);
        if self.files.keys().any(is_below) {
            return false;
        }
        let below: Vec<_> = self
            .dirs
            .iter()
            .filter(|dir| is_below(dir))
            .cloned()
            .collect();
        for dir in below {
            self.dirs.remove(&dir);
        }
        self.dirs.remove(&spelling);
        true
    }

    /// Two files swap names.
    pub fn swap(&mut self, a: &str, b: &str) {
        let [a, b] = [a, b].map(|name| self.spelling(name).unwrap());
        let [file_a, file_b] = [&a, &b].map(|name| self.files[name].clone());
        self.files.extend([(a, file_b), (b, file_a)]);
    }

    pub fn set_exec(&mut self, name: &str, exec: bool) {
        let spelling = self.spelling(name).unwrap();
        let exec = self.shown_exec(exec);
        self.files.get_mut(&spelling).unwrap().exec = exec;
    }

    /// Makes a file as old as if the daemon had started much later.
    pub fn wait(&mut self) {
        self.now_ns += 60_000_000_007;
    }

    pub fn read(&self, spelling: &str) -> Option<Found> {
        let file = self.get(spelling)?;
        Some(Found {
            spelling: spelling.to_owned(),
            content: file.content(),
            stamp: file.stamp(),
            read_ns: self.now_ns,
        })
    }

    /// Reads the files at and below these places that may have changed.
    pub fn look(&self, engine: &Engine<Disk>, places: &[&str]) -> BTreeMap<RelPath, Option<Found>> {
        let files = self.files.iter().filter(|(name, _)| !name.contains(TEMP));
        let files = files.filter(|(name, _)| {
            let path = RelPath::parse(name).unwrap();
            places.iter().any(|place| path.is_under(place))
        });
        let listing = files.map(|(name, file)| (name.clone(), Some(file.stamp())));
        let places = places.iter().map(|place| place.to_string()).collect();
        let suspects = engine.compare(&places, &listing.collect());
        let gone = suspects.gone.into_iter().map(|path| (path, None));
        let read = suspects.read.into_iter();
        let read = read.map(|(path, spelling)| (path, self.read(&spelling)));
        read.chain(gone).collect()
    }

    /// The files, each with its text, without the temporary ones.
    pub fn texts(&self) -> Vec<(&str, &str)> {
        let files = self.files.iter().filter(|(name, _)| !name.contains(TEMP));
        files.map(|(name, file)| (&**name, &*file.text)).collect()
    }

    pub fn temps(&self) -> Vec<String> {
        let names = self.files.keys().filter(|name| name.contains(TEMP));
        names.cloned().collect()
    }
}

/// The name of a temporary file next to another one.
pub fn temp(spelling: &str, n: u32) -> String {
    let dir = spelling.rfind('/').map_or(0, |at| at + 1);
    format!("{}{TEMP}{n}", &spelling[..dir])
}
