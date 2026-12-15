//! A directory in memory, and the steps that the daemon takes with a real one.

use std::collections::BTreeMap;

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

    /// Where a new file with this name would be, with the names of directories that are there. `None`
    /// if one of them is a file, or if the name is taken.
    fn place(&self, name: &str) -> Option<String> {
        let mut place = name.to_owned();
        let same_dir = |a: &str, b: &str| self.fold(a) == self.fold(b);
        for (at, _) in name.match_indices('/').chain([(name.len(), "")]) {
            if self.spelling(&name[..at]).is_some() {
                return None;
            }
            let dirs = self.files.keys().filter_map(|file| {
                let is_below = file.get(at..)?.starts_with('/');
                is_below.then(|| &file[..at])
            });
            let dir = dirs.into_iter().find(|dir| same_dir(dir, &name[..at]));
            match dir {
                Some(_) if at == name.len() => return None,
                Some(dir) => place.replace_range(..at, dir),
                None => {}
            }
        }
        Some(place)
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

    /// Fails if the name is taken.
    pub fn create(&mut self, name: &str, text: &str, exec: bool) -> bool {
        self.inodes += 1;
        let file = File {
            text: text.to_owned(),
            exec: self.shown_exec(exec),
            inode: self.inodes,
            mtime_ns: self.now_ns,
        };
        let place = self.place(name);
        let is_free = place.is_some();
        self.files.extend(place.map(|place| (place, file)));
        is_free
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

    /// Replaces the file that has the name.
    pub fn rename(&mut self, from: &str, to: &str) -> bool {
        let Some(from) = self.spelling(from) else {
            return false;
        };
        let file = self.files.remove(&from).unwrap();
        let before = self.spelling(to).map(|name| {
            let before = self.files.remove(&name).unwrap();
            (name, before)
        });
        match self.place(to) {
            Some(place) => {
                self.files.insert(place, file);
                true
            }
            None => {
                self.files.insert(from, file);
                self.files.extend(before);
                false
            }
        }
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
