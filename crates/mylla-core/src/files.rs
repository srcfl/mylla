//! The files that this device has on disk: what they show, what a change to one of them means, and
//! what has to change so that they show the folder as it is now.
//!
//! The caller does the reading and writing. It tells the [`Engine`] what it found, asks for the
//! [`plan`](Engine::plan), and takes these steps for each file in it:
//!
//! 1. Write the new content to a temporary file next to the real one, and sync it.
//! 2. [`will_swap`](Engine::will_swap), so that a crash from here on can be sorted out later.
//! 3. Let the two files swap names, in one step, and sync the directory. A new file only gets its
//!    name, and a file that goes only gets the temporary name. If the names may have changed and
//!    this cannot be finished, stop there and leave the file alone: the next start sorts it out.
//! 4. [`swapped`](Engine::swapped).
//! 5. Look at the file that has the temporary name now. If it is not what we expected, then someone
//!    saved it at the last moment, and [`came_out`](Engine::came_out) makes a version of it.
//! 6. Remove it, and then [`removed`](Engine::removed). Call that also if there is no such file, as
//!    for a new one, but only once the swap survives a crash. Until then, a crash that undoes it
//!    is sorted out by [`recover`](Engine::recover).
//!
//! If step 3 does not work out, [`removed`](Engine::removed) comes first and then the temporary file
//! goes. Otherwise, a crash in between could look as if it had worked.
//!
//! So nothing is ever removed that is not in the folder's history (decision D3).

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
};

use serde::{Deserialize, Serialize};

use crate::{
    chunk::Content,
    engine::{Effect, Engine, SMALL, blobs, in_steps},
    id::{DeviceId, VersionId},
    op::{Author, OpKind, OpStore, Precision},
    path::RelPath,
    project::fold,
    state::{Changes, DraftError, LocalWrite, Version},
};

/// What tells us, without reading a file, that it has not changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamp {
    pub size: u64,
    pub mtime_ns: i64,
    pub inode: u64,
    /// Changing the mode of a file does not change its `mtime`.
    pub exec: bool,
}

/// What Mylla last saw in a file, or wrote to it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskEntry {
    /// The name in the folder. For a conflict copy, the name of the copy.
    pub path: RelPath,
    /// The name as it is on disk. A Mac may have it in another Unicode form.
    pub spelling: String,
    /// The versions that the file shows, as [`FolderState::tree`] gives them. Together, they are the
    /// base of the next write to it.
    ///
    /// [`FolderState::tree`]: crate::state::FolderState::tree
    pub versions: Vec<VersionId>,
    pub stamp: Stamp,
    /// When we started to read the file, or had written it, in nanoseconds since 1970.
    pub read_ns: i64,
}

impl DiskEntry {
    /// Whether a file with this stamp surely has the content that we know. If not, it has to be read.
    pub fn is_current(&self, stamp: Stamp) -> bool {
        // File systems keep time in steps. If the file was written just before we read it, it can
        // have been written again after that and still have the same time.
        let step = match self.stamp.mtime_ns % 1_000_000_000 {
            0 => 2_000_000_000,
            _ => 50_000_000,
        };
        stamp == self.stamp && self.read_ns.saturating_sub(self.stamp.mtime_ns) >= step
    }
}

/// How the file system differs from the usual one on Linux.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileSystem {
    /// Whether `notes.md` and `Notes.md` are the same file, as on most Macs.
    pub ignores_case: bool,
    /// Whether a file can be executable. If not, what a file shows of it means nothing: some file
    /// systems show every file as executable, as FAT does on Linux and macOS, and others none. The
    /// folder's files stay what they are, and a new file is as executable as the version at its
    /// path, if there is one.
    pub keeps_exec: bool,
}

impl Default for FileSystem {
    fn default() -> Self {
        Self {
            ignores_case: false,
            keeps_exec: true,
        }
    }
}

/// Two files that swap names, so that a file never shows half of its content. If there was no file
/// before, or there is none after, only one of them exists.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Swap {
    /// The name of the temporary file, as it is on disk.
    pub temp: String,
    pub path: RelPath,
    pub spelling: String,
    /// The file that has its name now, and then the temporary one.
    pub before: Option<DiskEntry>,
    /// What the temporary file shows, and then the one with the name.
    pub after: Vec<VersionId>,
}

/// What this device knows of the files on its disk.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Files {
    pub entries: BTreeMap<RelPath, DiskEntry>,
    /// By the name of the temporary file. Either step 3 may have been taken or not, or the temporary
    /// file has not been removed yet.
    pub swaps: BTreeMap<String, Swap>,
    /// What identifies the folder's directory, such as its inode, once all files in it have been
    /// looked at.
    pub root: Option<u64>,
}

/// What has changed in [`Files`]. `None` stands for something that is no longer there.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FilesChange {
    pub entries: BTreeMap<RelPath, Option<DiskEntry>>,
    pub swaps: BTreeMap<String, Option<Swap>>,
    pub root: Option<Option<u64>>,
}

impl FilesChange {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    fn entry(&mut self, files: &mut Files, entry: DiskEntry) {
        files.entries.insert(entry.path.clone(), entry.clone());
        self.entries.insert(entry.path.clone(), Some(entry));
    }

    fn forget(&mut self, files: &mut Files, path: &RelPath) {
        if files.entries.remove(path).is_some() {
            self.entries.insert(path.clone(), None);
        }
    }

    fn swap(&mut self, files: &mut Files, swap: Swap) {
        files.swaps.insert(swap.temp.clone(), swap.clone());
        self.swaps.insert(swap.temp.clone(), Some(swap));
    }

    fn forget_swap(&mut self, files: &mut Files, temp: &str) {
        if files.swaps.remove(temp).is_some() {
            self.swaps.insert(temp.to_owned(), None);
        }
    }
}

impl Files {
    /// Whether nothing is known of any file.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.swaps.is_empty()
    }

    pub fn apply(&mut self, change: FilesChange) {
        for (path, entry) in change.entries {
            match entry {
                Some(entry) => drop(self.entries.insert(path, entry)),
                None => drop(self.entries.remove(&path)),
            }
        }
        for (temp, swap) in change.swaps {
            match swap {
                Some(swap) => drop(self.swaps.insert(temp, swap)),
                None => drop(self.swaps.remove(&temp)),
            }
        }
        self.root = change.root.unwrap_or(self.root);
    }

    /// The files at and below a path. All of them, if it is empty.
    pub fn under(&self, path: &str) -> impl Iterator<Item = &DiskEntry> {
        let dir = match path {
            "" => String::new(),
            path => format!("{path}/"),
        };
        let from = (Bound::Included(&*dir), Bound::Unbounded);
        let below = self.entries.range::<str, _>(from);
        let below = below.take_while(move |(name, _)| name.as_str().starts_with(&dir));
        let at = self.entries.get(path);
        at.into_iter().chain(below.map(|(_, entry)| entry))
    }

    /// How to write the name of a new file. Its directory can be there already, with its name in
    /// another Unicode form.
    pub fn spell(&self, path: &RelPath) -> String {
        let path = path.as_str();
        let slashes: Vec<_> = path.match_indices('/').map(|(at, _)| at).collect();
        for (n, slash) in slashes.into_iter().enumerate().rev() {
            if let Some(entry) = self.under(&path[..slash]).next()
                && let Some((at, _)) = entry.spelling.match_indices('/').nth(n)
            {
                return format!("{}{}", &entry.spelling[..at], &path[slash..]);
            }
        }
        path.to_owned()
    }

    /// If letter case makes no difference, then `Plan/a.md` can end up in a directory that was there
    /// as `plan`. It is still the same file, and nobody has moved it.
    fn same_file(&self, path: &RelPath, stamp: &Stamp) -> Option<&DiskEntry> {
        let parts = |path: &RelPath| {
            let (dir, name) = path.as_str().rsplit_once('/')?;
            Some((fold(dir), name.to_owned()))
        };
        let parts_here = parts(path)?;
        let mut entries = self.entries.values();
        entries.find(|entry| {
            entry.stamp.inode == stamp.inode && parts(&entry.path).as_ref() == Some(&parts_here)
        })
    }
}

/// What is at some places on disk: the files there, by their names as they are on disk.
///
/// `None` stands for something that is there but cannot be read, such as a link, or a directory
/// without permission. Nobody knows what has become of the files at or below it.
pub type Listing = BTreeMap<String, Option<Stamp>>;

/// Which files to look at.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Suspects {
    /// They may have changed, or are new. With their names as they are on disk.
    pub read: BTreeMap<RelPath, String>,
    pub gone: BTreeSet<RelPath>,
}

/// A file that was read from disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub spelling: String,
    /// Executable if the file is.
    pub content: Content,
    pub stamp: Stamp,
    pub read_ns: i64,
}

impl Found {
    fn entry(&self, path: &RelPath, versions: Vec<VersionId>) -> DiskEntry {
        DiskEntry {
            path: path.clone(),
            spelling: self.spelling.clone(),
            versions,
            stamp: self.stamp,
            read_ns: self.read_ns,
        }
    }
}

/// What to do after the engine has been told about files.
#[derive(Debug, Default)]
pub struct Outcome {
    pub effects: Vec<Effect>,
    /// Files with changes that could not become versions. Tell the engine again later. Until then,
    /// they must not be touched.
    pub refused: BTreeMap<RelPath, DraftError>,
}

/// Why a file is left alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Skip {
    /// This device does not want the file.
    Ignored,
    /// Not now. Someone else may be using it.
    Later,
    /// Its versions may still become one, see [`Engine::merging`]. Until then, the conflict copies of
    /// a path wait as well.
    Merging,
}

/// How many files a plan may have. Large ones have their own limit, so that a note never waits for a
/// film.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Room {
    /// Files of up to [`SMALL`] bytes, and those that go.
    pub small: usize,
    pub large: usize,
}

impl Room {
    /// Takes the place for one file, if there is one.
    fn take(&mut self, size: u64) -> bool {
        let room = match size <= SMALL {
            true => &mut self.small,
            false => &mut self.large,
        };
        let has_room = *room > 0;
        *room = room.saturating_sub(1);
        has_room
    }
}

/// A file that has to change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub path: RelPath,
    pub spelling: String,
    /// What should be there now. If something else is there, then [`Engine::found`] comes first.
    pub before: Option<DiskEntry>,
    /// The versions to show, and their content. `None` if the file has to go.
    pub after: Option<(Vec<VersionId>, Content)>,
}

impl Step {
    pub fn swap(self, temp: String) -> Swap {
        Swap {
            temp,
            path: self.path,
            spelling: self.spelling,
            before: self.before,
            after: self.after.map(|(versions, _)| versions).unwrap_or_default(),
        }
    }
}

/// What happens to the folder in one go.
#[derive(Default)]
struct Work {
    wall_ms: i64,
    changes: Changes,
    files: FilesChange,
    refused: BTreeMap<RelPath, DraftError>,
}

/// A file that is new or has changed.
struct New {
    before: Option<DiskEntry>,
    file: Found,
}

impl<S: OpStore> Engine<S> {
    pub fn files(&self) -> &Files {
        &self.files
    }

    /// Says what kind of file system the files are on. Call this before anything else about files.
    pub fn mount(&mut self, file_system: FileSystem) {
        self.file_system = file_system;
    }

    /// Files with changes that could not become versions when [`found`](Self::found) was last told
    /// about them, such as those of a reader. Nothing else has them, so the plan leaves them alone.
    pub fn refused(&self) -> &BTreeMap<RelPath, DraftError> {
        &self.refused
    }

    /// Files that show a change that no longer counts, such as one by a device that was removed
    /// after this one had written it: see [`is_held`](Self::is_held).
    pub fn held(&self) -> Vec<RelPath> {
        let entries = self.files.entries.values();
        entries
            .filter(|entry| self.is_held(entry))
            .map(|entry| entry.path.clone())
            .collect()
    }

    /// The names in the folder that held files keep off the disk: one with the name of a held file
    /// in another case or form, or one that would need a directory where a held file is, or the
    /// other way round. Also those that a file keeps out which waits for a held one: one that was
    /// moved to the name of a held file stays where it was (decision D7). They come once the held
    /// file is saved or deleted.
    pub fn kept_out(&self) -> Vec<RelPath> {
        let tree = self.state.tree_ref();
        let stays: BTreeSet<_> = self
            .files
            .entries
            .values()
            .filter(|entry| tree.get(&entry.path) != Some(&entry.versions))
            .map(|entry| fold(entry.path.as_str()))
            .collect();
        if stays.is_empty() {
            return Vec::new();
        }
        let out = tree.keys();
        let out = out.filter(|name| !self.files.entries.contains_key(*name));
        out.filter(|name| in_the_way(&stays, name))
            .cloned()
            .collect()
    }

    /// Whether a file shows only versions that no longer count, and no version that counts builds
    /// on them. Then the plan neither writes over it nor removes it: a device that is removed, or
    /// made a reader, takes nothing off the disks of the others (OPEN-QUESTIONS Q21). Whoever saves
    /// the file makes it a change of this device, on top of what it showed (decision D2). Whoever
    /// deletes it lets the folder's version come back.
    fn is_held(&self, entry: &DiskEntry) -> bool {
        let state = &self.state;
        let is_void = |id: &VersionId| state.version(id).is_some() && !state.counts(id);
        if entry.versions.is_empty() || !entry.versions.iter().all(is_void) {
            return false;
        }
        let heads = state.heads(&self.path_of(entry));
        let builds_on = |head: &&Version| {
            let mut shown = entry.versions.iter();
            shown.any(|id| state.merge_base(&head.id, id) == Some(*id))
        };
        !heads.iter().any(builds_on)
    }

    /// Compares what is on disk at and below `places` with what we know. An empty place is the whole
    /// folder. Names that cannot be in a folder are left out.
    pub fn compare(&self, places: &BTreeSet<String>, listing: &Listing) -> Suspects {
        let parse = |spelling: &str| match spelling {
            "" => Some(String::new()),
            _ => Some(RelPath::parse(spelling).ok()?.as_str().to_owned()),
        };
        let mut missing = BTreeSet::new();
        for place in places.iter().filter_map(|place| parse(place)) {
            missing.extend(self.files.under(&place).map(|entry| &entry.path));
            let refused = self.refused.keys();
            missing.extend(refused.filter(|path| path.is_under(&place)));
        }
        let mut suspects = Suspects::default();
        for (spelling, stamp) in listing {
            let Some(stamp) = stamp else {
                if let Some(place) = parse(spelling) {
                    missing.retain(|path| !path.is_under(&place));
                }
                continue;
            };
            let Ok(path) = RelPath::parse(spelling) else {
                continue;
            };
            let entry = self.files.entries.get(&path);
            let entry = entry.or_else(|| match self.file_system.ignores_case {
                true => self.files.same_file(&path, stamp),
                false => None,
            });
            let is_known =
                entry.is_some_and(|it| it.is_current(*stamp) && it.spelling == *spelling);
            let path = entry.map_or(path, |entry| entry.path.clone());
            missing.remove(&path);
            // A refused change may have been taken back. Then only a read can tell.
            if !is_known || self.refused.contains_key(&path) {
                suspects.read.insert(path, spelling.clone());
            }
        }
        suspects.gone = missing.into_iter().cloned().collect();
        suspects
    }

    /// Tells the engine what is on disk at these names, and `None` if there is no file. What has
    /// changed becomes a version, by the agent that this device belongs to. The contents have to be
    /// in the content store already, here and wherever a [`Found`] goes.
    ///
    /// A file that was moved is one that is gone and one that is new, so both have to come in the
    /// same call. `may_write` is whether the device has waited for long enough to learn about its own
    /// later ops (decision D8).
    pub fn found(
        &mut self,
        wall_ms: i64,
        may_write: bool,
        found: BTreeMap<RelPath, Option<Found>>,
    ) -> Result<Outcome, S::Error> {
        let mut work = Work::at(wall_ms);
        let contents: Vec<_> = found.values().flatten().map(|file| file.content).collect();
        let (mut gone, mut new) = (BTreeMap::new(), BTreeMap::new());
        for (path, file) in found {
            self.refused.remove(&path);
            let before = self.files.entries.get(&path).cloned();
            let Some(file) = file else {
                gone.extend(before.map(|before| (path, before)));
                continue;
            };
            let versions = match &before {
                Some(before) if self.is_unchanged(before, &file) => Some(before.versions.clone()),
                Some(_) => None,
                None => self.recognize(&path, &file),
            };
            match versions {
                Some(versions) => {
                    let entry = file.entry(&path, versions);
                    work.files.entry(&mut self.files, entry);
                }
                None => drop(new.insert(path, New { before, file })),
            }
        }
        if !gone.is_empty() || !new.is_empty() {
            match self.may_write(may_write) {
                Ok(()) => self.write_found(&mut work, gone, new),
                Err(error) => {
                    let paths = gone.into_keys().chain(new.into_keys());
                    work.refused = paths.map(|path| (path, error)).collect();
                }
            }
        }
        self.refused.extend(work.refused.clone());
        contents.iter().for_each(|content| self.imported(content));
        self.finish_work(work)
    }

    fn may_write(&self, has_waited: bool) -> Result<(), DraftError> {
        match has_waited {
            true => self.can_write(),
            false => Err(DraftError::Behind),
        }
    }

    /// Which version a file is, if it was in the directory before this device joined the folder.
    /// Later on, a file with an old content is a new version: someone has put it there.
    fn recognize(&self, path: &RelPath, file: &Found) -> Option<Vec<VersionId>> {
        if self.files.root.is_some() {
            return None;
        }
        let is_same = |version: &Version| {
            let content = version.content.as_ref().map(blobs);
            version.path == *path && content == Some(blobs(&file.content))
        };
        let mut heads = self.state.heads(path);
        heads.retain(|head| is_same(head));
        let first = heads.first().map(|head| head.content);
        // Those that only differ in the executable bit are two files.
        heads.retain(|head| Some(head.content) == first);
        if heads.is_empty() {
            let history = self.state.history(path).into_iter();
            let mut known = history.filter(|entry| entry.counts && is_same(entry.version));
            heads.extend(known.next().map(|entry| entry.version));
        }
        let versions: Vec<_> = heads.iter().map(|version| version.id).collect();
        (!versions.is_empty()).then_some(versions)
    }

    /// The content of the file that shows these versions.
    pub(crate) fn content_of(&self, versions: &[VersionId]) -> Option<Content> {
        self.state.version(versions.first()?)?.content
    }

    /// The content of a file at `name` that was `before`. It is as executable as the folder says,
    /// unless someone has changed that since we looked.
    fn read_as(&self, name: &RelPath, before: Option<&DiskEntry>, file: &Found) -> Content {
        let keeps_exec = self.file_system.keeps_exec;
        let same = before.filter(|before| !keeps_exec || before.stamp.exec == file.stamp.exec);
        let known = same.and_then(|before| self.content_of(&before.versions));
        let exec = match known {
            Some(known) => known.exec,
            None if keeps_exec => file.stamp.exec,
            None => {
                let heads = self.state.heads(name);
                let last = heads.iter().find_map(|head| head.content);
                last.is_some_and(|content| content.exec)
            }
        };
        Content {
            exec,
            ..file.content
        }
    }

    fn is_unchanged(&self, before: &DiskEntry, file: &Found) -> bool {
        self.content_of(&before.versions) == Some(self.read_as(&before.path, Some(before), file))
    }

    /// Whether a file on disk has this content, as far as the file system can show it.
    fn shows(&self, file: Content, content: Content) -> bool {
        match self.file_system.keeps_exec {
            true => file == content,
            false => blobs(&file) == blobs(&content),
        }
    }

    /// The path in the folder that a file belongs to. For a conflict copy, that is not its name.
    fn path_of(&self, entry: &DiskEntry) -> RelPath {
        let version = entry.versions.first().and_then(|id| self.state.version(id));
        version.map_or_else(|| entry.path.clone(), |version| version.path.clone())
    }

    fn rank_of(&self, entry: &DiskEntry) -> Option<(u64, DeviceId, VersionId)> {
        let version = self.state.version(entry.versions.first()?)?;
        Some(self.state.rank(version))
    }

    /// What a write to a file replaces. If there was no file, that is its deletion.
    fn replaced_by(&self, path: &RelPath, before: Option<&DiskEntry>) -> Vec<VersionId> {
        match before {
            Some(before) => before.versions.clone(),
            None => {
                let heads = self.state.heads(path).into_iter();
                let deleted = heads.filter(|head| head.content.is_none());
                deleted.map(|head| head.id).collect()
            }
        }
    }

    /// Makes versions of what was found. A file that has another name now is there under the new one
    /// before the old one goes.
    fn write_found(
        &mut self,
        work: &mut Work,
        mut gone: BTreeMap<RelPath, DiskEntry>,
        mut new: BTreeMap<RelPath, New>,
    ) {
        // A held file that is gone was a change that does not count: it needs no op, and the
        // folder's version comes back.
        let held = gone.iter().filter(|(_, entry)| self.is_held(entry));
        for name in held.map(|(name, _)| name.clone()).collect::<Vec<_>>() {
            gone.remove(&name);
            work.files.forget(&mut self.files, &name);
        }
        // All names of the files that belong to another path than their name says.
        let mut copies = BTreeMap::<RelPath, Vec<RelPath>>::new();
        for entry in self.files.entries.values().filter(|_| !gone.is_empty()) {
            let path = self.path_of(entry);
            if path != entry.path {
                copies.entry(path).or_default().push(entry.path.clone());
            }
        }
        self.write_moves(work, &copies, &mut gone, &mut new);
        let mut settled = self.settle(&copies, &mut gone);

        for (name, New { before, file }) in new {
            let copies = settled.remove(&name).unwrap_or_default();
            let mut base = self.replaced_by(&name, before.as_ref());
            base.extend(copies.iter().flat_map(|copy| &copy.versions));
            let path = before.as_ref().map(|before| self.path_of(before));
            let kind = OpKind::Put {
                path: path.unwrap_or_else(|| name.clone()),
                content: self.read_as(&name, before.as_ref(), &file),
            };
            if let Some(id) = self.write_over(work, &name, &copies, kind, &base) {
                let entry = file.entry(&name, vec![id]);
                work.files.entry(&mut self.files, entry);
            }
        }
        for (name, copies) in settled {
            let mut entry = self.files.entries[&name].clone();
            let kind = OpKind::Put {
                path: self.path_of(&entry),
                content: self.content_of(&entry.versions).expect("it is a file"),
            };
            let mut base = entry.versions;
            base.extend(copies.iter().flat_map(|copy| &copy.versions));
            if let Some(id) = self.write_over(work, &name, &copies, kind, &base) {
                entry.versions = vec![id];
                work.files.entry(&mut self.files, entry);
            }
        }
        for (name, entry) in gone {
            let kind = OpKind::Delete {
                path: self.path_of(&entry),
            };
            let gone = [entry];
            self.write_over(work, &name, &gone, kind, &gone[0].versions);
        }
    }

    /// Finds the files that were gone and came back under another name.
    fn write_moves(
        &mut self,
        work: &mut Work,
        copies: &BTreeMap<RelPath, Vec<RelPath>>,
        gone: &mut BTreeMap<RelPath, DiskEntry>,
        new: &mut BTreeMap<RelPath, New>,
    ) {
        // The only file of its path, and at its name.
        let is_plain = |engine: &Self, entry: &DiskEntry| {
            engine.path_of(entry) == entry.path && !copies.contains_key(&entry.path)
        };
        let names: BTreeMap<_, _> = gone
            .values()
            .map(|entry| (entry.stamp.inode, entry.path.clone()))
            .collect();
        let moved = new.iter().filter_map(|(to, New { before, file })| {
            let from = names.get(&file.stamp.inode)?;
            let content = self.content_of(&gone[from].versions)?;
            let is_move = blobs(&content) == blobs(&file.content)
                && is_plain(self, &gone[from])
                && !copies.contains_key(to)
                && before.as_ref().is_none_or(|before| is_plain(self, before));
            is_move.then(|| (from.clone(), to.clone()))
        });
        for (from, to) in moved.collect::<Vec<_>>() {
            let (Some(entry), Some(New { before, file })) = (gone.get(&from), new.get(&to)) else {
                // Two files that were one, and now one of them has been taken care of.
                continue;
            };
            let mut base = entry.versions.clone();
            base.extend(self.replaced_by(&to, before.as_ref()));
            let kind = OpKind::Move {
                from: from.clone(),
                to: to.clone(),
                content: self.read_as(&to, Some(entry), file),
            };
            // If it replaces too many versions, then it is a new file and one that is gone.
            if let Ok(id) = self.write_one(work, kind, base) {
                let entry = file.entry(&to, vec![id]);
                work.files.entry(&mut self.files, entry);
                work.files.forget(&mut self.files, &from);
                gone.remove(&from);
                new.remove(&to);
            }
        }
    }

    /// Whoever removes a conflict copy has chosen the file that it was next to. So that file becomes
    /// a version that replaces both. Returns the copies that are gone, by the name of that file.
    fn settle(
        &self,
        copies: &BTreeMap<RelPath, Vec<RelPath>>,
        gone: &mut BTreeMap<RelPath, DiskEntry>,
    ) -> BTreeMap<RelPath, Vec<DiskEntry>> {
        let mut settled = BTreeMap::<RelPath, Vec<_>>::new();
        for (path, names) in copies {
            let names = names.iter().chain([path]);
            let files = names.filter_map(|name| self.files.entries.get(name));
            let files = files.filter(|file| self.path_of(file) == *path);
            let (removed, left): (Vec<_>, Vec<_>) =
                files.partition(|file| gone.contains_key(&file.path));
            let Some(best) = left.into_iter().max_by_key(|file| self.rank_of(file)) else {
                continue;
            };
            for copy in removed {
                // If the file itself was removed and a copy was not, the copy stays what it is.
                if self.rank_of(copy) < self.rank_of(best) {
                    let copies = settled.entry(best.path.clone()).or_default();
                    copies.extend(gone.remove(&copy.path));
                }
            }
        }
        settled
    }

    /// Writes one thing on top of any number of versions, for the file `name` and others that are
    /// gone. One op can only replace some, so there may have to be more than one ([`in_steps`]).
    fn write_over(
        &mut self,
        work: &mut Work,
        name: &RelPath,
        gone: &[DiskEntry],
        kind: OpKind,
        base: &[VersionId],
    ) -> Option<VersionId> {
        let written = self.state.base(&kind, base).and_then(|base| {
            in_steps(&base, |base| {
                let made = self.write_one(work, kind.clone(), base)?;
                Ok((made, made))
            })
        });
        let names = gone.iter().map(|entry| &entry.path);
        match written {
            Ok(id) => {
                names.for_each(|name| work.files.forget(&mut self.files, name));
                Some(id)
            }
            Err(error) => {
                let names = names.chain([name]).cloned();
                work.refused.extend(names.map(|name| (name, error)));
                None
            }
        }
    }

    /// Returns the version at the path that the op is about. For a move, that is the new one.
    fn write_one(
        &mut self,
        work: &mut Work,
        kind: OpKind,
        base: Vec<VersionId>,
    ) -> Result<VersionId, DraftError> {
        let write = LocalWrite {
            kind,
            base,
            author: self.author("watcher"),
            precision: Precision::BestEffort,
            why: None,
            reference: None,
        };
        let (id, mut changes) = self.sign(work.wall_ms, write)?;
        work.changes.ops.append(&mut changes.ops);
        work.changes.paths.append(&mut changes.paths);
        Ok(self.state.made(&id))
    }

    /// The agent that this device runs as, or else the one that it was bound to. Nobody else can be
    /// known to have changed a file.
    pub(crate) fn author(&self, client: &str) -> Author {
        let (person, agent) = match &self.writes_as {
            Some((person, agent)) => (person.clone(), agent.clone()),
            None => {
                let member = self.state.members().get(self.key.id());
                let names = member.map(|member| (member.person.clone(), member.agent.clone()));
                names.unwrap_or_default()
            }
        };
        Author {
            person,
            agent,
            session: None,
            client: Some(client.to_owned()),
        }
    }

    fn finish_work(&mut self, work: Work) -> Result<Outcome, S::Error> {
        self.applied(work.changes, work.files, None)?;
        Ok(Outcome {
            effects: self.finish(),
            refused: work.refused,
        })
    }

    /// Says that all files in the directory that this identifies have been looked at. Until then,
    /// they are compared with the history of the folder.
    pub fn looked_at_all(&mut self, root: u64) -> Result<(), S::Error> {
        self.files.root = Some(root);
        let change = FilesChange {
            root: Some(self.files.root),
            ..FilesChange::default()
        };
        self.store.save(&[], &change)
    }

    /// Forgets all files, because they are in another directory now. The ones there are compared with
    /// the history of the folder, as for a new device, and nothing that is missing counts as
    /// deleted.
    pub fn forget_all(&mut self) -> Result<(), S::Error> {
        let files = std::mem::take(&mut self.files);
        let change = FilesChange {
            entries: files.entries.into_keys().map(|path| (path, None)).collect(),
            swaps: files.swaps.into_keys().map(|temp| (temp, None)).collect(),
            root: Some(None),
        };
        self.store.save(&[], &change)
    }

    /// The files that have to change on disk, as many as there is room for, and only those whose
    /// content is here.
    ///
    /// `skip` tells which files to leave alone. It is asked about the name of each file and, for a
    /// conflict copy, also about the path that it belongs to.
    ///
    /// This goes through the whole folder, so ask only if something may have changed.
    pub fn plan(
        &mut self,
        skip: impl Fn(&RelPath) -> Option<Skip>,
        mut room: Room,
    ) -> Result<Vec<Step>, S::Error> {
        let tree = self.state.tree_ref();
        let refused = std::mem::take(&mut self.refused);
        let skip = |path: &RelPath| match refused.contains_key(path) {
            true => Some(Skip::Later),
            false => skip(path),
        };
        let skip_all = |path: &RelPath| matches!(skip(path), Some(Skip::Ignored | Skip::Merging));
        let entries = self.files.entries.values();
        let leaving = entries.filter(|entry| !tree.contains_key(&entry.path));
        let leaving: Vec<_> = leaving.cloned().collect();
        let old_names = leaving.iter().map(|entry| fold(entry.path.as_str()));
        let old_names: BTreeSet<_> = old_names.collect();

        let (mut change, mut steps) = (FilesChange::default(), Vec::new());
        for (name, versions) in tree {
            let before = self.files.entries.get(name);
            // When no room remains for new files and this path is not on disk yet, nothing can be
            // scheduled or updated in `change`, so skip ignore/content lookups completely.
            if before.is_none() && room.small == 0 && room.large == 0 {
                continue;
            }
            let version = self.state.version(&versions[0]).expect("it is in the tree");
            let content = version.content.expect("it is a file");
            // Fast path: the file on disk already matches both content and exact version list.
            let is_right = before.is_some_and(|before| {
                let is_exec = before.stamp.exec == content.exec || !self.file_system.keeps_exec;
                let known = self.content_of(&before.versions);
                is_exec && known.is_some_and(|known| self.shows(known, content))
            });
            if let Some(before) = before
                && is_right
                && before.versions == *versions
            {
                continue;
            }
            if skip(name).is_some() || skip_all(&version.path) {
                continue;
            }
            if before.is_some_and(|before| self.is_held(before)) {
                continue;
            }
            match before {
                Some(before) if is_right => {
                    let entry = DiskEntry {
                        versions: versions.clone(),
                        ..before.clone()
                    };
                    change.entry(&mut self.files, entry);
                }
                _ if !self.has(&content) => {}
                // The other file has to go first.
                None if !old_names.is_empty() && in_the_way(&old_names, name) => {}
                _ if !room.take(content.size) => {}
                _ => steps.push(Step {
                    path: name.clone(),
                    spelling: match before {
                        Some(before) => before.spelling.clone(),
                        None => self.files.spell(name),
                    },
                    before: before.cloned(),
                    after: Some((versions.clone(), content)),
                }),
            }
        }
        for entry in leaving {
            let path = self.path_of(&entry);
            if skip(&entry.path).is_some() || skip_all(&path) || self.is_held(&entry) {
                continue;
            }
            // A file that was moved is there under the new name before the old one goes (decision
            // D7).
            let mut moved = self
                .moved_to(&path)
                .filter(|to| skip(to) != Some(Skip::Ignored));
            let waits = moved.any(|to| match (tree.get(to), self.files.entries.get(to)) {
                (Some(new), Some(shown)) => shown.versions != *new,
                // If it has to wait itself until another name is free, then waiting for it could
                // take forever.
                (Some(new), None) => {
                    let is_here = self.content_of(new).is_some_and(|new| self.has(&new));
                    !is_here || !in_the_way(&old_names, to)
                }
                (None, _) => false,
            });
            if !waits && room.take(0) {
                steps.push(Step {
                    path: entry.path.clone(),
                    spelling: entry.spelling.clone(),
                    before: Some(entry),
                    after: None,
                });
            }
        }
        self.refused = refused;
        if !change.is_empty() {
            self.store.save(&[], &change)?;
        }
        Ok(steps)
    }

    /// Where a file that is gone was moved to.
    fn moved_to(&self, path: &RelPath) -> impl Iterator<Item = &RelPath> {
        let gone = self.state.heads(path).into_iter();
        let gone = gone.filter(|head| head.content.is_none());
        gone.filter_map(|head| match &self.state.maker(head).1.kind {
            OpKind::Move { to, .. } => Some(to),
            _ => None,
        })
    }

    /// Notes which files are about to swap names, and returns those. If a file is no longer what it
    /// was when the plan was made, it stays.
    pub fn will_swap(&mut self, mut swaps: Vec<Swap>) -> Result<Vec<Swap>, S::Error> {
        let mut change = FilesChange::default();
        swaps.retain(|swap| self.files.entries.get(&swap.path) == swap.before.as_ref());
        for swap in &swaps {
            change.swap(&mut self.files, swap.clone());
        }
        self.store.save(&[], &change)?;
        Ok(swaps)
    }

    /// Notes that files have swapped names. Each comes with the stamp of the file that has the real
    /// name now, and the time when that file had been written. For a file that had to go, there is
    /// none. The swaps are known until [`removed`](Self::removed).
    pub fn swapped(
        &mut self,
        swapped: Vec<(String, Option<(Stamp, i64)>)>,
    ) -> Result<(), S::Error> {
        let mut change = FilesChange::default();
        for (temp, stamp) in swapped {
            let Some(swap) = self.files.swaps.get(&temp).cloned() else {
                continue;
            };
            self.show(&mut change, &swap, stamp);
        }
        self.store.save(&[], &change)
    }

    /// Whether the disk table says that a swap has been taken.
    fn shows_after(&self, swap: &Swap) -> bool {
        match self.files.entries.get(&swap.path) {
            Some(entry) => !swap.after.is_empty() && entry.versions == swap.after,
            None => swap.after.is_empty(),
        }
    }

    fn show(&mut self, change: &mut FilesChange, swap: &Swap, stamp: Option<(Stamp, i64)>) {
        match stamp {
            Some((stamp, read_ns)) => {
                let entry = DiskEntry {
                    path: swap.path.clone(),
                    spelling: swap.spelling.clone(),
                    versions: swap.after.clone(),
                    stamp,
                    read_ns,
                };
                change.entry(&mut self.files, entry);
            }
            None => change.forget(&mut self.files, &swap.path),
        }
    }

    /// Tells the engine what is in a temporary file after the swap. If it is not what was there
    /// before, as far as we knew, it becomes a version. Unless the file is refused, it can be removed
    /// after this.
    pub fn came_out(
        &mut self,
        wall_ms: i64,
        may_write: bool,
        temp: &str,
        file: &Found,
    ) -> Result<Outcome, S::Error> {
        let mut work = Work::at(wall_ms);
        self.keep(&mut work, may_write, temp, file);
        self.finish_work(work)
    }

    fn keep(&mut self, work: &mut Work, may_write: bool, temp: &str, file: &Found) {
        let Some(swap) = self.files.swaps.get(temp).cloned() else {
            return;
        };
        let Some(before) = &swap.before else {
            return;
        };
        let versions = match self.is_unchanged(before, file) {
            true => Some(before.versions.clone()),
            false => match self.may_write(may_write) {
                Ok(()) => {
                    let kind = OpKind::Put {
                        path: self.path_of(before),
                        content: self.read_as(&swap.path, Some(before), file),
                    };
                    let id = self.write_over(work, &swap.path, &[], kind, &before.versions);
                    id.map(|id| vec![id])
                }
                Err(error) => {
                    work.refused.insert(swap.path.clone(), error);
                    None
                }
            },
        };
        self.imported(&file.content);
        if let Some(versions) = versions {
            let before = Some(file.entry(&swap.path, versions));
            work.files.swap(&mut self.files, Swap { before, ..swap });
        }
    }

    /// Works out how far a swap had come when the program ended. `temp` is the file with the
    /// temporary name, if there is one, and `is_there` is whether there is one with the real name.
    /// Unless it is refused, the temporary file can be removed after this.
    ///
    /// Call this for all swaps before looking at any other file.
    pub fn recover(
        &mut self,
        wall_ms: i64,
        may_write: bool,
        name: &str,
        temp: Option<&Found>,
        is_there: bool,
    ) -> Result<Outcome, S::Error> {
        let mut work = Work::at(wall_ms);
        let Some(swap) = self.files.swaps.get(name).cloned() else {
            return Ok(Outcome::default());
        };
        let after = self.content_of(&swap.after);
        let has_swapped = match temp {
            Some(temp) => !after.is_some_and(|after| self.shows(temp.content, after)),
            // It was given the real name. With another file there before, it would still exist.
            None => swap.before.is_none() && is_there,
        };
        // If we got as far as `swapped`, this is no news.
        if has_swapped && self.files.entries.get(&swap.path) == swap.before.as_ref() {
            // The stamp is not known, so the file will be read.
            let stamp = after.map(|content| Stamp {
                size: 0,
                mtime_ns: 0,
                inode: 0,
                exec: content.exec,
            });
            self.show(&mut work.files, &swap, stamp.map(|stamp| (stamp, 0)));
        }
        // The crash has undone a swap that was noted, since the directory had not been synced. The
        // file that was there before is back, and the write has to be done again. Without a
        // temporary file, someone may have removed the new one.
        let is_undone = match temp {
            Some(_) => !has_swapped,
            None => swap.after.is_empty() && is_there,
        };
        if is_undone && self.shows_after(&swap) {
            match swap.before.clone() {
                Some(before) => work.files.entry(&mut self.files, before),
                None => work.files.forget(&mut self.files, &swap.path),
            }
        }
        if let Some(temp) = temp {
            self.imported(&temp.content);
            if has_swapped {
                self.keep(&mut work, may_write, name, temp);
            }
        }
        self.finish_work(work)
    }

    /// Forgets swaps whose temporary file is gone.
    pub fn removed(&mut self, temps: &[String]) -> Result<(), S::Error> {
        let mut change = FilesChange::default();
        for temp in temps {
            change.forget_swap(&mut self.files, temp);
        }
        self.store.save(&[], &change)
    }
}

impl Work {
    fn at(wall_ms: i64) -> Self {
        Self {
            wall_ms,
            ..Self::default()
        }
    }
}

/// Whether a file cannot be given this name while one with another name is there: if they differ
/// only in letter case, or if one of them needs a directory where the other one is.
fn in_the_way(others: &BTreeSet<String>, name: &RelPath) -> bool {
    if others.is_empty() {
        return false;
    }
    let name = fold(name.as_str());
    let dir = format!("{name}/");
    let mut above = dir.match_indices('/').map(|(at, _)| &dir[..at]);
    let mut below = others.range(dir.clone()..);
    above.any(|name| others.contains(name)) || below.next().is_some_and(|it| it.starts_with(&dir))
}
