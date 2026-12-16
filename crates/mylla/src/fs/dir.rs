//! The directory of a folder. Every name in it is looked up one part at a time and no link is ever
//! followed, so nothing outside of it can be read or changed (decision D12).

use std::{
    ffi::{CStr, CString},
    fs::File,
    io::{self, ErrorKind},
    os::fd::{AsFd, OwnedFd},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use mylla_core::{
    chunk::ContentError,
    files::{FileSystem, Listing, Stamp, Swap},
    id::Hash,
    path::RelPath,
    state::DraftError,
};
use rustix::{
    fs::{
        AtFlags, FileType, Mode, OFlags, RawMode, RenameFlags, Stat, fchmod, fstat, linkat,
        mkdirat, open, openat, renameat, renameat_with, stat, statat, unlinkat,
    },
    io::Errno,
};
use tracing::warn;

use super::ignore::Ignore;
use crate::store::{Disk, NoRoom};

/// What the names of all temporary files start with. No file in a folder can have such a name.
const TEMP: &str = RelPath::TEMP_PREFIX;
/// One that has not been written to its end. If it is still there after a crash, it is worth nothing.
const UNFINISHED: &str = ".mylla~new-";
/// What the name of a file has at its end while it is between two names, see [`Dir::exchange`].
const OUT: &str = "-out";

/// How much older than it is a file that we wrote is made to look. Then a later change always gives
/// it another time, also on a file system whose clock has steps.
const AGE: Duration = Duration::from_millis(100);

/// Why something in the directory is not in the folder, or the other way around.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Problem {
    #[error("is a link")]
    Link,
    #[error("is not a file")]
    Special,
    #[error("has a name that a folder cannot have")]
    Name,
    /// Only the one in the usual form (NFC) counts.
    #[error("has the name of another file, in another Unicode form")]
    OtherForm,
    #[error("something else has its name")]
    InTheWay,
    /// It is tried again later, and nothing is written until it fits.
    #[error(transparent)]
    NoRoom(#[from] NoRoom),
    /// The record of its version is wrong, so that version can never be written. It is tried again
    /// after a start.
    #[error("its version can never be put together: {0}")]
    Bad(ContentError),
    #[error("may be all that is left of a change that someone made")]
    LeftOver,
    /// Its name may have changed or not, so it is left alone until the next start.
    #[error("is left alone until the next start: {0}")]
    Unsure(String),
    /// Nobody else has it, so it stays.
    #[error("{0}")]
    Refused(DraftError),
    #[error("{0}")]
    Io(String),
}

impl From<io::Error> for Problem {
    fn from(error: io::Error) -> Self {
        Self::Io(error.to_string())
    }
}

/// Why two files have not swapped names, or not for sure.
#[derive(Debug, thiserror::Error)]
pub enum SwapError {
    /// The names are as they were.
    #[error(transparent)]
    NotDone(io::Error),
    /// They have changed, but a crash may undo that, or a file is not where it should be. The next
    /// start sorts that out, with [`Dir::finish_exchange`] and [`Engine::recover`].
    ///
    /// [`Engine::recover`]: mylla_core::engine::Engine::recover
    #[error(transparent)]
    Unsure(io::Error),
}

impl SwapError {
    fn into_unsure(self) -> Self {
        match self {
            Self::NotDone(error) | Self::Unsure(error) => Self::Unsure(error),
        }
    }
}

/// What is at some places of the directory.
#[derive(Debug, Default)]
pub struct Found {
    pub listing: Listing,
    /// The temporary files.
    pub temps: Vec<String>,
    pub skipped: Vec<(String, Problem)>,
}

/// A temporary file that is being written. When it is dropped before it is finished, it is removed.
pub struct Temp {
    pub file: File,
    dir: OwnedFd,
    unfinished: String,
    last: String,
    /// The directory, with a slash.
    place: String,
    is_finished: bool,
}

impl Temp {
    /// Call this when all has been written. Returns the name of the file, and the stamp that it has
    /// from now on.
    pub fn finish(mut self) -> io::Result<(String, Stamp)> {
        self.file.set_modified(SystemTime::now() - AGE)?;
        self.file.sync_all()?;
        let stamp = stamp_of(&fstat(&self.file)?);
        rename_new(&self.dir, &self.unfinished, &self.last)?;
        self.is_finished = true;
        Ok((format!("{}{}", self.place, self.last), stamp))
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        if !self.is_finished {
            let _ = unlinkat(&self.dir, &self.unfinished, AtFlags::empty());
        }
    }
}

/// A new name for a temporary file next to this one.
pub fn temp_name(name: &str) -> String {
    let dir = name.rfind('/').map_or(0, |at| at + 1);
    format!("{}{TEMP}{:016x}", &name[..dir], rand::random::<u64>())
}

/// The name of a temporary file that another one has for a moment, see [`Dir::exchange`].
pub fn without_out(temp: &str) -> &str {
    temp.strip_suffix(OUT).unwrap_or(temp)
}

/// Whether a crash has cut off the writing of this temporary file.
pub fn is_unfinished(temp: &str) -> bool {
    let name = temp.rsplit_once('/').map_or(temp, |(_, name)| name);
    name.starts_with(UNFINISHED)
}

pub struct Dir {
    fd: OwnedFd,
    path: PathBuf,
    id: u64,
    file_system: FileSystem,
    can_swap: bool,
}

enum Kind {
    File(Stamp),
    Dir,
    Other(Problem),
}

impl Dir {
    pub fn open(path: &Path) -> io::Result<Self> {
        let path = path.canonicalize()?;
        let fd = open(&path, DIR, Mode::empty())?;
        let id = identify(&fd)?;
        let mut dir = Self {
            fd,
            path,
            id,
            file_system: FileSystem::default(),
            can_swap: true,
        };
        dir.probe()?;
        Ok(dir)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// What tells this directory apart from others that its path may lead to another time.
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn file_system(&self) -> FileSystem {
        self.file_system
    }

    /// Whether two files can swap names in one step. If not, a name is gone for a moment while its
    /// file is replaced.
    pub fn can_swap(&self) -> bool {
        self.can_swap
    }

    /// The room on the disk that the directory is on.
    pub fn disk(&self) -> io::Result<Disk> {
        Disk::of(&self.fd)
    }

    /// Whether the path still leads here. If not, all files would look as if someone had deleted
    /// them, for example when a disk has been removed.
    pub fn is_there(&self) -> bool {
        let here = fstat(&self.fd).map(|it| (it.st_dev, it.st_ino));
        let there = stat(&self.path).map(|it| (it.st_dev, it.st_ino));
        here.is_ok() && here.ok() == there.ok()
    }

    /// Whether there is nothing in the directory but temporary files and what no rule can let in.
    /// Rules can let in what is ignored by default, such as `target/`.
    pub fn is_empty(&self) -> io::Result<bool> {
        let ignore = Ignore::always();
        for entry in rustix::fs::Dir::read_from(&self.fd)? {
            let entry = entry?;
            let name = entry.file_name();
            let bytes = name.to_bytes();
            if matches!(bytes, b"." | b"..") || bytes.starts_with(TEMP.as_bytes()) {
                continue;
            }
            let is_dir = matches!(Self::kind(&self.fd, name), Ok(Kind::Dir));
            let is_ignored = name
                .to_str()
                .is_ok_and(|name| ignore.is_ignored(name, is_dir));
            if !is_ignored {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Finds out what the file system can do.
    fn probe(&mut self) -> io::Result<()> {
        let names = ["a", "b"].map(|name| format!("{TEMP}probe-{name}"));
        let result = names.iter().try_for_each(|name| {
            let _ = unlinkat(&self.fd, name, AtFlags::empty());
            let flags = OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::CLOEXEC;
            let file = openat(&self.fd, name, flags, Mode::RUSR | Mode::WUSR)?;
            // With the mode set by hand: the mask of the process does not count, nor the default
            // permissions of a directory.
            let can_be = |mode: Mode, is_exec| {
                let has_set = fchmod(&file, mode).is_ok();
                io::Result::Ok(has_set && (fstat(&file)?.st_mode & 0o100 != 0) == is_exec)
            };
            self.file_system.keeps_exec =
                can_be(Mode::RWXU, true)? && can_be(Mode::RUSR | Mode::WUSR, false)?;
            Ok(())
        });
        let other_case = names[0].to_uppercase();
        self.file_system.ignores_case =
            statat(&self.fd, &other_case, AtFlags::SYMLINK_NOFOLLOW).is_ok();
        let [a, b] = &names;
        self.can_swap = renameat_with(&self.fd, a, &self.fd, b, RenameFlags::EXCHANGE).is_ok();
        for name in &names {
            let _ = unlinkat(&self.fd, name, AtFlags::empty());
        }
        result
    }

    /// Opens the directory that a name is in, and returns the last part of the name.
    fn parent<'a>(&self, name: &'a str, create: bool) -> io::Result<(OwnedFd, &'a str)> {
        let (dir, name) = name.rsplit_once('/').unwrap_or(("", name));
        if !is_part(name) {
            return Err(ErrorKind::InvalidFilename.into());
        }
        let dir = self.open_dir(dir, create).map_err(|(_, error)| error)?;
        Ok((dir, name))
    }

    /// If that does not work, it returns how long the part of the name is that it got to.
    fn open_dir(&self, name: &str, create: bool) -> Result<OwnedFd, (usize, io::Error)> {
        let mut dir = self.fd.try_clone().map_err(|error| (0, error))?;
        let mut end = 0;
        for part in name.split('/').filter(|_| !name.is_empty()) {
            end += part.len();
            if !is_part(part) {
                return Err((end, ErrorKind::InvalidFilename.into()));
            }
            let mut next = openat(&dir, part, DIR, Mode::empty());
            if create && matches!(next, Err(Errno::NOENT)) {
                next = match mkdirat(&dir, part, Mode::from_raw_mode(0o777)) {
                    Ok(()) | Err(Errno::EXIST) => openat(&dir, part, DIR, Mode::empty()),
                    Err(error) => Err(error),
                };
                let _ = File::from(dir).sync_all();
            }
            dir = next.map_err(|error| (end, error.into()))?;
            end += 1;
        }
        Ok(dir)
    }

    fn kind(dir: impl AsFd, name: &CStr) -> Result<Kind, Errno> {
        let stat = statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
        Ok(match FileType::from_raw_mode(stat.st_mode) {
            FileType::RegularFile => Kind::File(stamp_of(&stat)),
            FileType::Directory => Kind::Dir,
            FileType::Symlink => Kind::Other(Problem::Link),
            _ => Kind::Other(Problem::Special),
        })
    }

    /// The stamp of a file, if there is one with this name.
    pub fn stamp(&self, name: &str) -> io::Result<Option<Stamp>> {
        let stat = self
            .parent(name, false)
            .and_then(|(dir, name)| Ok(statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)?));
        match stat {
            Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile => {
                Ok(Some(stamp_of(&stat)))
            }
            Err(error) if !is_absent(&error) => Err(error),
            _ => Ok(None),
        }
    }

    /// Whether there surely is no such file. A listing can miss one that is replaced at that moment.
    pub fn is_gone(&self, name: &str) -> bool {
        let (dir, name) = name.rsplit_once('/').unwrap_or(("", name));
        let dir = match self.open_dir(dir, false) {
            Ok(dir) => dir,
            Err((_, error)) if error.kind() == ErrorKind::NotFound => return true,
            Err((end, _)) => return matches!(self.stamp(&dir[..end]), Ok(Some(_))),
        };
        let Ok(c_name) = CString::new(name) else {
            return true;
        };
        match Self::kind(&dir, &c_name) {
            Ok(Kind::Dir) | Err(Errno::NOENT) => true,
            _ => !self.has_name(&dir, name),
        }
    }

    /// Opens a file to read it, and returns how it is now.
    pub fn read(&self, name: &str) -> io::Result<(File, Stamp)> {
        let (dir, name) = self.parent(name, false)?;
        // Nobody writes to a pipe that has taken the name just now.
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let file = openat(dir, name, flags, Mode::empty())?;
        let stat = fstat(&file)?;
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::RegularFile => Ok((file.into(), stamp_of(&stat))),
            _ => Err(ErrorKind::InvalidInput.into()),
        }
    }

    /// Lists what is at and below these places, apart from what is ignored. The empty one is the
    /// whole directory.
    pub fn list<'a>(&self, places: impl IntoIterator<Item = &'a str>, ignore: &Ignore) -> Found {
        let mut found = Found::default();
        for place in places {
            self.list_place(place, ignore, &mut found);
        }
        self.leave_out_other_forms(&mut found);
        found
    }

    /// On Linux, two files can have names that differ only in their Unicode form, which are one
    /// name in a folder. Then the one in the usual form counts. Otherwise each look would take the
    /// other one for a change. On a Mac, both forms lead to the same file.
    fn leave_out_other_forms(&self, found: &mut Found) {
        let other = found.listing.iter().filter_map(|(name, stamp)| {
            let path = RelPath::parse(name)
                .ok()
                .filter(|path| path.as_str() != name)?;
            let stamp = (*stamp)?;
            let usual = self.stamp(path.as_str()).ok().flatten()?;
            (usual.inode != stamp.inode).then(|| name.clone())
        });
        for name in other.collect::<Vec<_>>() {
            found.listing.remove(&name);
            found.skipped.push((name, Problem::OtherForm));
        }
    }

    fn list_place(&self, place: &str, ignore: &Ignore, found: &mut Found) {
        let (dir, name) = place.rsplit_once('/').unwrap_or(("", place));
        let dir = match self.open_dir(dir, false) {
            Ok(dir) => dir,
            Err((_, error)) if error.kind() == ErrorKind::NotFound => return,
            Err((end, error)) => {
                // With a file there, all that was below it is gone. But nobody knows what is behind
                // a link, or where we have no permission.
                let blocked = &place[..end];
                if !matches!(self.stamp(blocked), Ok(Some(_))) {
                    found.listing.insert(blocked.to_owned(), None);
                    found.skipped.push((blocked.to_owned(), error.into()));
                }
                return;
            }
        };
        let mut dirs = Vec::new();
        if place.is_empty() {
            dirs.push(String::new());
        } else if let Ok(c_name) = CString::new(name)
            && self.has_name(&dir, name)
        {
            list_one(&dir, &c_name, place.to_owned(), ignore, found, &mut dirs);
        }
        while let Some(prefix) = dirs.pop() {
            if let Err(error) = self.list_dir(&prefix, ignore, found, &mut dirs)
                && error.kind() != ErrorKind::NotFound
            {
                found.listing.insert(prefix.clone(), None);
                found.skipped.push((prefix, error.into()));
            }
        }
    }

    fn list_dir(
        &self,
        prefix: &str,
        ignore: &Ignore,
        found: &mut Found,
        dirs: &mut Vec<String>,
    ) -> io::Result<()> {
        let dir = self.open_dir(prefix, false).map_err(|(_, error)| error)?;
        for entry in rustix::fs::Dir::read_from(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            let slash = if prefix.is_empty() { "" } else { "/" };
            let path = format!("{prefix}{slash}{}", name.to_string_lossy());
            match name.to_str() {
                Ok(_) => list_one(&dir, name, path, ignore, found, dirs),
                Err(_) => found.skipped.push((path, Problem::Name)),
            }
        }
        Ok(())
    }

    /// Whether a file has just this name. If the file system ignores letter case, it also finds one
    /// that has another name by now.
    fn has_name(&self, dir: &OwnedFd, name: &str) -> bool {
        if !self.file_system.ignores_case {
            return true;
        }
        let Ok(mut names) = rustix::fs::Dir::read_from(dir) else {
            return true;
        };
        names.any(|entry| entry.is_ok_and(|entry| entry.file_name().to_bytes() == name.as_bytes()))
    }

    /// Makes a temporary file that is going to have this name. If there is a file with the name, then
    /// also its permissions.
    pub fn create(&self, name: &str, exec: bool) -> io::Result<Temp> {
        let (dir, last) = self.parent(name, true)?;
        let (place, name) = (&name[..name.len() - last.len()], last);
        let id = format!("{:016x}", rand::random::<u64>());
        let unfinished = format!("{UNFINISHED}{id}");
        let before = statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW).ok();
        let before = before
            .filter(|stat| FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile)
            .map(|stat| stat.st_mode & 0o777);
        let keeps_exec = self.file_system.keeps_exec;
        let mode = match before {
            // Then it is set below.
            Some(_) if keeps_exec => 0o600,
            Some(mode) => mode & 0o666,
            // The process's mask takes away what others may not have.
            None => 0o666,
        };
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW;
        let file = openat(
            &dir,
            &unfinished,
            flags | OFlags::CLOEXEC,
            Mode::from_raw_mode(mode),
        )?;
        let temp = Temp {
            file: file.into(),
            dir,
            unfinished,
            last: format!("{TEMP}{id}"),
            place: place.to_owned(),
            is_finished: false,
        };
        // Elsewhere, the file system may refuse it, and it would mean nothing.
        if keeps_exec {
            let mode = match before {
                Some(mode) => mode,
                None => fstat(&temp.file)?.st_mode & 0o777,
            };
            fchmod(&temp.file, Mode::from_raw_mode(with_exec(mode, exec)))?;
        }
        Ok(temp)
    }

    /// Gives two files each other's names, or takes or gives one if there is only one file. Fails
    /// with [`NotDone`](SwapError::NotDone) if the names are as they were, which is
    /// [`AlreadyExists`](ErrorKind::AlreadyExists) if something else is there now.
    ///
    /// Once the names have changed, a crash must not undo that, so the directory is synced. If that
    /// does not work, or a file is not where it should be, it is [`Unsure`](SwapError::Unsure).
    pub fn swap(&self, swap: &Swap) -> Result<(), SwapError> {
        use SwapError::{NotDone, Unsure};
        let (dir, name) = self.parent(&swap.spelling, false).map_err(NotDone)?;
        let (_, temp) = swap.temp.rsplit_once('/').unwrap_or(("", &swap.temp));
        if let Some(before) = &swap.before
            && !self
                .stamp(&swap.spelling)
                .map_err(NotDone)?
                .is_some_and(|stamp| before.is_current(stamp))
        {
            return Err(NotDone(ErrorKind::AlreadyExists.into()));
        }
        // What if a directory took the name a moment ago? If we cannot tell, it has not.
        let is_taken = || matches!(self.stamp(&swap.temp), Ok(None));
        match (&swap.before, swap.after.is_empty()) {
            (Some(_), false) => {
                self.exchange(&dir, temp, name)?;
                if is_taken() {
                    // Back again. Then nothing has changed, unless that does not work.
                    let undo = self.exchange(&dir, temp, name);
                    undo.map_err(SwapError::into_unsure)?;
                    return Err(NotDone(ErrorKind::AlreadyExists.into()));
                }
            }
            (Some(_), true) => {
                rename_new(&dir, name, temp).map_err(NotDone)?;
                if is_taken() {
                    rename_new(&dir, temp, name).map_err(Unsure)?;
                    return Err(NotDone(ErrorKind::AlreadyExists.into()));
                }
            }
            (None, _) => {
                if let Err(error) = rename_new(&dir, temp, name) {
                    // Nothing syncs empty directories, and people leave them behind. One that has
                    // the name of a new file goes.
                    if error.kind() != ErrorKind::AlreadyExists || !remove_empty(&dir, name) {
                        return Err(NotDone(error));
                    }
                    rename_new(&dir, temp, name).map_err(NotDone)?;
                }
            }
        }
        sync_dir(dir).map_err(Unsure)
    }

    /// Swaps the names of two files in the same directory. Where the file system cannot do that in
    /// one step, it takes three, and the name is free for a moment. After a crash in between,
    /// [`finish_exchange`](Self::finish_exchange) puts things in order.
    fn exchange(&self, dir: &OwnedFd, a: &str, b: &str) -> Result<(), SwapError> {
        use SwapError::{NotDone, Unsure};
        if self.can_swap {
            let exchange = renameat_with(dir, a, dir, b, RenameFlags::EXCHANGE);
            return exchange.map_err(|error| NotDone(error.into()));
        }
        let out = format!("{a}{OUT}");
        rename_new(dir, b, &out).map_err(NotDone)?;
        if let Err(error) = rename_new(dir, a, b) {
            // Unless someone has taken the name, it is as it was. Otherwise, the next start puts
            // the file back.
            return match rename_new(dir, &out, b) {
                Ok(()) => Err(NotDone(error)),
                Err(_) => Err(Unsure(error)),
            };
        }
        rename_new(dir, &out, a).map_err(Unsure)
    }

    /// Finishes a swap of names in three steps that a crash has cut off, or undoes it. Afterwards,
    /// the files are where they were before the swap or after it.
    pub fn finish_exchange(&self, swap: &Swap) -> io::Result<()> {
        let (dir, name) = self.parent(&swap.spelling, false)?;
        let (_, temp) = swap.temp.rsplit_once('/').unwrap_or(("", &swap.temp));
        let out = format!("{temp}{OUT}");
        if let Err(Errno::NOENT) = statat(&dir, &out, AtFlags::SYMLINK_NOFOLLOW) {
            return Ok(());
        }
        // After the first step, the old file goes back. After the second, it takes the temporary
        // name.
        match rename_new(&dir, &out, name) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => rename_new(&dir, &out, temp)?,
            result => result?,
        }
        sync_dir(dir)
    }

    /// Removes a temporary file.
    pub fn remove(&self, temp: &str) -> io::Result<()> {
        let (dir, name) = self.parent(temp, false)?;
        if !name.starts_with(TEMP) {
            return Err(ErrorKind::InvalidFilename.into());
        }
        match unlinkat(dir, name, AtFlags::empty()) {
            Err(error) if error != Errno::NOENT => Err(error.into()),
            _ => Ok(()),
        }
    }

    /// Removes the directories that a file was in, as far as they are empty now.
    pub fn remove_empty_dirs(&self, name: &str) {
        let mut name = name;
        while let Some((dir, _)) = name.rsplit_once('/') {
            let Ok((parent, last)) = self.parent(dir, false) else {
                return;
            };
            if unlinkat(parent, last, AtFlags::REMOVEDIR).is_err() {
                return;
            }
            name = dir;
        }
    }
}

const DIR: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

/// What tells a directory apart from others that its path may lead to another time, such as another
/// disk that is mounted there: its inode, and when it was made. Many file systems give out inodes in
/// a fixed order, so a directory on another disk that was filled the same way can have the same one.
/// When it was made stays the same when the system gives the disk another number.
///
/// If the file system does not know when, the inode alone counts. But at the top of a file system,
/// where every disk of a kind has the same inode, the number of the disk counts as well.
#[allow(
    clippy::unnecessary_cast,
    reason = "the types are not the same on every system"
)]
fn identify(fd: &OwnedFd) -> io::Result<u64> {
    let here = fstat(fd)?;
    let parent = statat(fd, "..", AtFlags::empty())?;
    let is_top = parent.st_dev != here.st_dev || parent.st_ino == here.st_ino;
    let born = born(fd).ok().filter(|born| *born != 0);
    let disk = is_top.then_some(u128::from(here.st_dev as u64));
    Ok(identity(here.st_ino as u64, born.or(disk)))
}

/// When a file or directory was made, in nanoseconds since 1970.
fn born(fd: &OwnedFd) -> io::Result<u128> {
    let created = File::from(fd.try_clone()?).metadata()?.created()?;
    let since = created
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?;
    Ok(since.as_nanos())
}

/// The inode alone, or together with something else that tells directories apart.
fn identity(inode: u64, other: Option<u128>) -> u64 {
    let Some(other) = other else {
        return inode;
    };
    let hash = Hash::of(&[&inode.to_le_bytes()[..], &other.to_le_bytes()].concat());
    u64::from_le_bytes(hash.0[..8].try_into().expect("a hash is longer"))
}

/// Permissions with or without the executable bit. Whoever can read the file can also run it, and
/// its owner always can. The mask of the process does not take that away, or a file would not be
/// what its version says. A mode has 16 bits on macOS, 32 on Linux.
fn with_exec(mode: RawMode, exec: bool) -> RawMode {
    match exec {
        true => mode | 0o100 | (mode & 0o044) >> 2,
        false => mode & !0o111,
    }
}

/// How many directories deep [`remove_empty`] looks.
const MAX_EMPTY_DEPTH: usize = 16;

/// Removes a directory that has nothing in it but empty directories, and returns whether it is gone.
/// Anything else stops it before anything goes, also a link. A file that someone puts in at that
/// moment stops it as well, and then only some of the empty directories have gone.
fn remove_empty(dir: &OwnedFd, name: &str) -> bool {
    has_only_dirs(dir, name, 0) && remove_dirs(dir, name, 0)
}

fn has_only_dirs(dir: &OwnedFd, name: impl rustix::path::Arg + Copy, depth: usize) -> bool {
    let inner = |inner: &OwnedFd, part: &CStr| has_only_dirs(inner, part, depth + 1);
    depth <= MAX_EMPTY_DEPTH && each_in(dir, name, inner)
}

fn remove_dirs(dir: &OwnedFd, name: impl rustix::path::Arg + Copy, depth: usize) -> bool {
    let inner = |inner: &OwnedFd, part: &CStr| remove_dirs(inner, part, depth + 1);
    depth <= MAX_EMPTY_DEPTH
        && each_in(dir, name, inner)
        && unlinkat(dir, name, AtFlags::REMOVEDIR).is_ok()
}

/// Whether `name` is a directory, and `then` is true for everything in it.
fn each_in(
    dir: &OwnedFd,
    name: impl rustix::path::Arg + Copy,
    mut then: impl FnMut(&OwnedFd, &CStr) -> bool,
) -> bool {
    let Ok(inner) = openat(dir, name, DIR, Mode::empty()) else {
        return false;
    };
    let Ok(entries) = rustix::fs::Dir::read_from(&inner) else {
        return false;
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let part = entry.file_name();
        if !matches!(part.to_bytes(), b"." | b"..") && !then(&inner, part) {
            return false;
        }
    }
    true
}

/// Whether this is one part of a path, and leads nowhere else.
fn is_part(name: &str) -> bool {
    !matches!(name, "" | "." | "..") && !name.contains(['/', '\0'])
}

/// Makes what has changed in a directory survive a crash. Some file systems cannot do that at all,
/// and then there is nothing better to do.
fn sync_dir(dir: OwnedFd) -> io::Result<()> {
    let cannot = [Errno::INVAL, Errno::NOTSUP, Errno::OPNOTSUPP, Errno::NOSYS];
    match File::from(dir).sync_all() {
        Err(error) if is_one_of(&error, &cannot) => {
            warn!(%error, "cannot sync a directory, so a crash may undo a change of names");
            Ok(())
        }
        result => result,
    }
}

fn is_one_of(error: &io::Error, codes: &[Errno]) -> bool {
    let code = error.raw_os_error().map(Errno::from_raw_os_error);
    code.is_some_and(|code| codes.contains(&code))
}

/// Whether there is no such file, also if one of its directories is something else.
pub fn is_absent(error: &io::Error) -> bool {
    is_one_of(error, &[Errno::NOENT, Errno::NOTDIR, Errno::LOOP])
}

/// Notes one thing in a directory.
fn list_one(
    dir: &OwnedFd,
    name: &CStr,
    path: String,
    ignore: &Ignore,
    found: &mut Found,
    dirs: &mut Vec<String>,
) {
    let kind = Dir::kind(dir, name);
    if matches!(kind, Err(Errno::NOENT)) {
        return;
    }
    if name.to_bytes().starts_with(TEMP.as_bytes()) {
        return found.temps.push(path);
    }
    if ignore.is_ignored(&path, matches!(kind, Ok(Kind::Dir))) {
        return;
    }
    if RelPath::parse(&path).is_err() {
        return found.skipped.push((path, Problem::Name));
    }
    let problem = match kind {
        Ok(Kind::Dir) => return dirs.push(path),
        Ok(Kind::File(stamp)) => {
            found.listing.insert(path, Some(stamp));
            return;
        }
        Ok(Kind::Other(problem)) => problem,
        Err(error) => io::Error::from(error).into(),
    };
    found.listing.insert(path.clone(), None);
    found.skipped.push((path, problem));
}

/// Gives a file a name that no other file has.
fn rename_new(dir: &OwnedFd, from: &str, to: &str) -> io::Result<()> {
    match renameat_with(dir, from, dir, to, RenameFlags::NOREPLACE) {
        // Some file systems do not know this.
        Err(Errno::INVAL | Errno::NOSYS | Errno::NOTSUP) => {}
        result => return Ok(result?),
    }
    match linkat(dir, from, dir, to, AtFlags::empty()) {
        Ok(()) => return Ok(unlinkat(dir, from, AtFlags::empty())?),
        Err(Errno::EXIST) => return Err(Errno::EXIST.into()),
        // Nor links, or it is a directory.
        Err(_) => {}
    }
    match statat(dir, to, AtFlags::SYMLINK_NOFOLLOW) {
        Err(Errno::NOENT) => Ok(renameat(dir, from, dir, to)?),
        _ => Err(Errno::EXIST.into()),
    }
}

#[allow(
    clippy::unnecessary_cast,
    clippy::useless_conversion,
    reason = "the types are not the same on every system"
)]
fn stamp_of(stat: &Stat) -> Stamp {
    let seconds = i64::from(stat.st_mtime).saturating_mul(1_000_000_000);
    Stamp {
        size: stat.st_size as u64,
        mtime_ns: seconds.saturating_add(stat.st_mtime_nsec as i64),
        inode: stat.st_ino as u64,
        exec: stat.st_mode & 0o100 != 0,
    }
}

/// Nanoseconds since 1970, on the clock that file systems use.
pub fn now_ns() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_nanos().try_into().unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        io::Write,
        os::unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, PermissionsExt, symlink},
        },
    };

    use mylla_core::files::DiskEntry;
    use tempfile::TempDir;

    use super::*;

    fn open() -> (TempDir, Dir) {
        let root = tempfile::tempdir().unwrap();
        let dir = Dir::open(root.path()).unwrap();
        (root, dir)
    }

    fn write(dir: &Dir, name: &str, text: &str, exec: bool) -> (String, Stamp) {
        let mut temp = dir.create(name, exec).unwrap();
        temp.file.write_all(text.as_bytes()).unwrap();
        temp.finish().unwrap()
    }

    fn swap(temp: &str, name: &str, before: Option<Stamp>, has_after: bool) -> Swap {
        let path = RelPath::parse(name).unwrap();
        Swap {
            temp: temp.into(),
            path: path.clone(),
            spelling: name.into(),
            before: before.map(|stamp| DiskEntry {
                path,
                spelling: name.into(),
                versions: Vec::new(),
                stamp,
                read_ns: now_ns(),
            }),
            after: match has_after {
                true => vec![mylla_core::id::VersionId(mylla_core::id::Hash([1; 32]))],
                false => Vec::new(),
            },
        }
    }

    fn mode(path: &Path) -> u32 {
        fs::symlink_metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn a_file_is_replaced_in_one_step_and_keeps_its_permissions() {
        let (root, dir) = open();
        assert!(dir.is_there());
        let (temp, stamp) = write(&dir, "a/b.md", "one", false);
        assert!(temp.starts_with("a/.mylla~"));
        assert_eq!(dir.stamp(&temp).unwrap(), Some(stamp));
        // A new file and its directory.
        dir.swap(&swap(&temp, "a/b.md", None, true)).unwrap();
        let file = root.path().join("a/b.md");
        assert_eq!(fs::read_to_string(&file).unwrap(), "one");
        assert_eq!(dir.stamp(&temp).unwrap(), None);
        assert!(dir.is_gone(&temp));
        // It is current at once.
        let entry = swap(&temp, "a/b.md", Some(stamp), true).before.unwrap();
        assert!(entry.is_current(dir.stamp("a/b.md").unwrap().unwrap()));

        fs::set_permissions(&file, fs::Permissions::from_mode(0o640)).unwrap();
        let before = dir.stamp("a/b.md").unwrap();
        let (temp, _) = write(&dir, "a/b.md", "two", true);
        dir.swap(&swap(&temp, "a/b.md", before, true)).unwrap();
        assert_eq!(fs::read_to_string(&file).unwrap(), "two");
        assert_eq!(mode(&file), 0o750);
        // The old file has the temporary name now.
        assert_eq!(fs::read_to_string(root.path().join(&temp)).unwrap(), "one");
        dir.remove(&temp).unwrap();
        assert!(dir.remove("a/b.md").is_err(), "only temporary files go");

        // A file that goes.
        let before = dir.stamp("a/b.md").unwrap();
        let temp = temp_name("a/b.md");
        dir.swap(&swap(&temp, "a/b.md", before, false)).unwrap();
        assert!(dir.is_gone("a/b.md"));
        dir.remove(&temp).unwrap();
        dir.remove_empty_dirs("a/b.md");
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn the_executable_bit() {
        assert_eq!(with_exec(0o644, true), 0o755);
        assert_eq!(with_exec(0o640, true), 0o750);
        assert_eq!(with_exec(0o600, true), 0o700);
        // Not even the owner could read it.
        assert_eq!(with_exec(0o200, true), 0o300);
        assert_eq!(with_exec(0o755, false), 0o644);
        let (root, dir) = open();
        let (temp, _) = write(&dir, "run.sh", "echo", true);
        assert_eq!(mode(&root.path().join(temp)) & 0o100, 0o100);
    }

    #[test]
    fn without_a_swap_of_names_it_takes_three_steps() {
        let (root, mut dir) = open();
        dir.can_swap = false;
        let (temp, _) = write(&dir, "b.md", "one", false);
        dir.swap(&swap(&temp, "b.md", None, true)).unwrap();
        let before = dir.stamp("b.md").unwrap();
        let (temp, _) = write(&dir, "b.md", "two", false);
        dir.swap(&swap(&temp, "b.md", before, true)).unwrap();
        assert_eq!(fs::read_to_string(root.path().join("b.md")).unwrap(), "two");
        assert_eq!(fs::read_to_string(root.path().join(&temp)).unwrap(), "one");
    }

    /// The process ends between two of the three steps.
    #[test]
    fn three_steps_that_a_crash_cut_off_are_put_in_order() {
        for steps in 0..4 {
            let (root, mut dir) = open();
            dir.can_swap = false;
            let at = |name: &str| root.path().join(name);
            let (temp, _) = write(&dir, "a/b.md", "old", false);
            dir.swap(&swap(&temp, "a/b.md", None, true)).unwrap();
            let before = dir.stamp("a/b.md").unwrap();
            let (temp, _) = write(&dir, "a/b.md", "new", false);
            let swap = swap(&temp, "a/b.md", before, true);
            let out = format!("{temp}{OUT}");
            let renames = [("a/b.md", &*out), (&*temp, "a/b.md"), (&*out, &*temp)];
            for (from, to) in &renames[..steps] {
                fs::rename(at(from), at(to)).unwrap();
            }
            dir.finish_exchange(&swap).unwrap();
            let expected = match steps {
                0 | 1 => ["old", "new"],
                _ => ["new", "old"],
            };
            let found = ["a/b.md", &*temp].map(|name| fs::read_to_string(at(name)).unwrap());
            assert_eq!(found, expected, "{steps}");
            assert!(!at(&out).exists());
        }
    }

    #[test]
    fn a_directory_is_told_apart_from_others() {
        let (root, dir) = open();
        let inode = fs::metadata(root.path()).unwrap().ino();
        assert_eq!(Dir::open(root.path()).unwrap().id(), dir.id());
        // Another disk can have a directory with the same inode, which was made at another time.
        match born(&dir.fd) {
            Ok(born) => assert_eq!(dir.id(), identity(inode, Some(born))),
            Err(_) => assert_eq!(dir.id(), inode),
        }
        assert_ne!(identity(inode, Some(1)), identity(inode, Some(2)));
        // The top of a file system has the same inode as the top of any other one of its kind.
        let top = open_top("/");
        assert_eq!(identify(&top).unwrap(), identify(&top).unwrap());
        assert_ne!(identify(&top).unwrap(), fs::metadata("/").unwrap().ino());
    }

    fn open_top(path: &str) -> OwnedFd {
        rustix::fs::open(path, DIR, Mode::empty()).unwrap()
    }

    #[test]
    fn an_empty_directory_may_have_what_no_rule_lets_in() {
        let (root, dir) = open();
        assert!(dir.is_empty().unwrap());
        fs::write(root.path().join(".env"), "").unwrap();
        fs::write(root.path().join("a.pem"), "").unwrap();
        fs::create_dir(root.path().join(".git")).unwrap();
        fs::write(root.path().join(".mylla~1"), "").unwrap();
        assert!(dir.is_empty().unwrap());
        // The folder's rules may say `!target/`.
        for name in ["target", "node_modules", ".DS_Store"] {
            let (root, dir) = open();
            fs::create_dir(root.path().join(name)).unwrap();
            assert!(!dir.is_empty().unwrap(), "{name}");
        }
        fs::create_dir(root.path().join("notes")).unwrap();
        assert!(!dir.is_empty().unwrap());
    }

    fn is_in_the_way(error: &SwapError) -> bool {
        matches!(error, SwapError::NotDone(error) if error.kind() == ErrorKind::AlreadyExists)
    }

    /// Someone has saved it, or put something else there, since we looked.
    #[test]
    fn what_has_changed_is_not_replaced() {
        let (root, dir) = open();
        let file = root.path().join("b.md");
        fs::write(&file, "mine").unwrap();
        let (temp, _) = write(&dir, "b.md", "theirs", false);
        let error = dir.swap(&swap(&temp, "b.md", None, true)).unwrap_err();
        assert!(is_in_the_way(&error), "{error:?}");

        let old = Stamp {
            size: 4,
            ..dir.stamp("b.md").unwrap().unwrap()
        };
        fs::write(&file, "mine, saved again").unwrap();
        let error = dir.swap(&swap(&temp, "b.md", Some(old), true)).unwrap_err();
        assert!(is_in_the_way(&error), "{error:?}");
        assert_eq!(fs::read_to_string(&file).unwrap(), "mine, saved again");

        fs::remove_file(&file).unwrap();
        fs::create_dir(&file).unwrap();
        let before = Some(old);
        let error = dir.swap(&swap(&temp, "b.md", before, true)).unwrap_err();
        assert!(matches!(error, SwapError::NotDone(_)), "{error:?}");
        assert!(file.is_dir());
        assert_eq!(dir.stamp(&temp).unwrap().unwrap().size, 6);
    }

    /// Nothing syncs empty directories, and people leave them behind: `rm plan/a.md` keeps `plan`.
    /// One with the name of a new file goes, also with empty ones in it. Found by the simulation,
    /// once its directory in memory kept empty directories as a real one does.
    #[test]
    fn an_empty_directory_with_the_name_of_a_new_file_goes() {
        let (root, dir) = open();
        let at = |name: &str| root.path().join(name);
        fs::create_dir_all(at("plan/a/b")).unwrap();
        fs::create_dir(at("plan/c")).unwrap();
        let (temp, _) = write(&dir, "plan", "new", false);
        dir.swap(&swap(&temp, "plan", None, true)).unwrap();
        assert_eq!(fs::read_to_string(at("plan")).unwrap(), "new");

        // One with a file in it stays, and so do links, and what is behind them.
        let outside = tempfile::tempdir().unwrap();
        fs::create_dir_all(at("notes/deep")).unwrap();
        fs::write(at("notes/deep/x.md"), "x").unwrap();
        symlink(outside.path(), at("todo")).unwrap();
        fs::create_dir(at("log")).unwrap();
        symlink(outside.path(), at("log/link")).unwrap();
        for name in ["notes", "todo", "log"] {
            let (temp, _) = write(&dir, name, "new", false);
            let error = dir.swap(&swap(&temp, name, None, true)).unwrap_err();
            assert!(is_in_the_way(&error), "{name}: {error:?}");
            dir.remove(&temp).unwrap();
        }
        assert_eq!(fs::read_to_string(at("notes/deep/x.md")).unwrap(), "x");
        assert!(at("todo").is_symlink() && at("log/link").is_symlink());
        assert!(outside.path().is_dir());
    }

    #[test]
    fn no_link_is_followed() {
        let (root, dir) = open();
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("secret"), "secret").unwrap();
        symlink(outside.path(), root.path().join("a")).unwrap();
        symlink(outside.path().join("secret"), root.path().join("b")).unwrap();

        assert!(dir.read("a/secret").is_err());
        assert!(dir.read("b").is_err());
        assert!(dir.create("a/new", false).is_err());
        assert_eq!(dir.stamp("b").unwrap(), None);
        assert!(!dir.is_gone("a/secret"), "nobody knows what is there");
        let (temp, _) = write(&dir, "c", "c", false);
        assert!(dir.swap(&swap(&temp, "a/secret", None, true)).is_err());
        assert!(dir.swap(&swap(&temp, "b", None, true)).is_err());
        for bad in ["../x", "a/../../x", "/etc/passwd", "", ".", "a//b"] {
            assert!(dir.create(bad, false).is_err(), "{bad}");
            assert!(dir.read(bad).is_err(), "{bad}");
        }
        let names: Vec<_> = fs::read_dir(outside.path()).unwrap().collect();
        assert_eq!(names.len(), 1);
        assert_eq!(fs::read_to_string(root.path().join("b")).unwrap(), "secret");
    }

    #[test]
    fn a_listing_has_files_and_says_what_it_left_out() {
        let (root, dir) = open();
        let at = |name: &str| root.path().join(name);
        for name in [
            "a.md",
            "b/c.md",
            "b/d/e.md",
            ".env",
            "x.pem",
            "node_modules/y",
        ] {
            fs::create_dir_all(at(name).parent().unwrap()).unwrap();
            fs::write(at(name), name).unwrap();
        }
        fs::create_dir_all(at("empty")).unwrap();
        fs::create_dir_all(at(".git/objects")).unwrap();
        fs::write(at(".git/HEAD"), "").unwrap();
        fs::write(at(".mylla~1"), "").unwrap();
        symlink("/", at("link")).unwrap();
        // Neither a file, a directory nor a link.
        let _socket = std::os::unix::net::UnixListener::bind(at("socket")).unwrap();
        // APFS refuses a name that is not UTF-8.
        let bad = std::ffi::OsStr::from_bytes(b"bad\xff");
        let has_bad = fs::write(at("b").join(bad), "").is_ok();
        fs::write(at("tab\there"), "").unwrap();

        let ignore = Ignore::new("");
        let found = dir.list([""], &ignore);
        let names: Vec<_> = found
            .listing
            .iter()
            .map(|(name, stamp)| (name.as_str(), stamp.is_some()))
            .collect();
        let expected = [
            ("a.md", true),
            ("b/c.md", true),
            ("b/d/e.md", true),
            ("link", false),
            ("socket", false),
        ];
        assert_eq!(names, expected);
        assert_eq!(found.temps, [".mylla~1"]);
        let skipped: Vec<_> = found
            .skipped
            .iter()
            .map(|(name, problem)| (name.as_str(), problem.clone()))
            .collect();
        let bad = has_bad.then_some(("b/bad\u{fffd}", Problem::Name));
        let others = [
            ("link", Problem::Link),
            ("socket", Problem::Special),
            ("tab\there", Problem::Name),
        ];
        let expected: Vec<_> = bad.into_iter().chain(others).collect();
        let mut skipped = skipped;
        skipped.sort_by(|a, b| a.0.cmp(b.0));
        assert_eq!(skipped, expected);

        let found = dir.list(["b/d", "a.md", "missing", "link/x"], &ignore);
        let names: Vec<_> = found.listing.keys().map(String::as_str).collect();
        assert_eq!(names, ["a.md", "b/d/e.md", "link"]);
        assert_eq!(found.listing["link"], None);

        // What is gone, and what is only out of sight.
        assert!(dir.is_gone("missing"));
        assert!(dir.is_gone("missing/a"));
        assert!(dir.is_gone("empty"));
        assert!(dir.is_gone("a.md/b"));
        assert!(!dir.is_gone("a.md"));
        assert!(!dir.is_gone("socket"));
    }

    #[test]
    fn a_file_that_is_not_finished_goes() {
        let (root, dir) = open();
        let mut temp = dir.create("a.md", false).unwrap();
        temp.file.write_all(b"half").unwrap();
        let unfinished = fs::read_dir(root.path()).unwrap().next().unwrap().unwrap();
        let name = unfinished.file_name();
        assert!(is_unfinished(name.to_str().unwrap()));
        drop(temp);
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn the_file_system_is_probed() {
        let (root, dir) = open();
        // Usually not on Linux, usually so on a Mac.
        let upper = root.path().join("CASE");
        fs::write(&upper, "").unwrap();
        let ignores_case = root.path().join("case").exists();
        fs::remove_file(upper).unwrap();
        assert_eq!(dir.file_system().ignores_case, ignores_case);
        assert!(dir.file_system().keeps_exec);
        assert!(dir.can_swap());
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_directory_that_was_moved_away_is_not_there() {
        let (root, dir) = open();
        let other = root.path().with_extension("moved");
        fs::rename(root.path(), &other).unwrap();
        fs::create_dir(root.path()).unwrap();
        assert!(!dir.is_there());
        fs::remove_dir(root.path()).unwrap();
        fs::rename(&other, root.path()).unwrap();
        assert!(dir.is_there());
    }
}
