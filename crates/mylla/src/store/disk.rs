//! Room on a disk. A file has no size limit, so one that does not fit is neither read into the store,
//! fetched nor written (Q11). Otherwise, a file that is larger than the free space, such as a sparse
//! disk image, would fill the disk of every peer again and again.

use std::{io, os::fd::AsFd, path::Path};

use mylla_core::chunk::MIN_CHUNK;

#[cfg(target_vendor = "apple")]
use rustix::fs::{fstatfs as fstat_disk, statfs as stat_disk};
#[cfg(not(target_vendor = "apple"))]
use rustix::fs::{fstatvfs as fstat_disk, statvfs as stat_disk};

/// How much of a disk stays free: one part in this many, as in Syncthing (`minDiskFree`). Other
/// programs, and the folder's own index, need room as well.
const SPARE: u64 = 100;
/// A version that does not fit on the disk is not fetched, but it may be here all the same, as
/// after a start. To find that out, a fetch, a write of it or `mylla git export` looks up at most
/// this many blobs for each 16 KiB of the disk. A file whose chunks are on the disk has no more: at most a chunk for each 16 KiB, and a node
/// for every four entries. So a record that claims any size costs no more than one of about the
/// size of the disk (Q11).
const LOOKUPS: u64 = 2;

/// The room on the file system of a file or directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Disk {
    /// The bytes that we may still write.
    pub free: u64,
    /// The bytes of the whole file system.
    pub size: u64,
}

/// Why something is not fetched or written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("needs {needs} bytes of the disk and {spare} to spare, but {free} are free")]
pub struct NoRoom {
    pub needs: u64,
    pub spare: u64,
    pub free: u64,
}

impl Disk {
    pub fn of(fd: impl AsFd) -> io::Result<Self> {
        Ok(Self::from(fstat_disk(fd)?))
    }

    pub fn at(path: &Path) -> io::Result<Self> {
        Ok(Self::from(stat_disk(path)?))
    }

    /// Whether `bytes` more leave a part of the disk free. A file system that does not say how large
    /// it is, as some do through FUSE, has room for anything.
    pub fn fits(self, bytes: u64) -> Result<(), NoRoom> {
        match self.size == 0 || bytes <= self.room() {
            true => Ok(()),
            false => Err(NoRoom {
                needs: bytes,
                spare: self.spare(),
                free: self.free,
            }),
        }
    }

    /// The most blobs to look up to find out whether all of a file is here, whatever size its record
    /// claims: as many as a file whose blobs are on this disk can have.
    pub fn most_lookups(self) -> u64 {
        self.size / MIN_CHUNK as u64 * LOOKUPS
    }

    /// How many bytes fit.
    pub fn room(self) -> u64 {
        self.free.saturating_sub(self.spare())
    }

    fn spare(self) -> u64 {
        self.size / SPARE
    }
}

#[cfg(not(target_vendor = "apple"))]
impl From<rustix::fs::StatVfs> for Disk {
    fn from(stat: rustix::fs::StatVfs) -> Self {
        Self {
            free: stat.f_bavail.saturating_mul(stat.f_frsize),
            size: stat.f_blocks.saturating_mul(stat.f_frsize),
        }
    }
}

/// On Apple systems, `statvfs` counts blocks in 32 bits, too few for a disk of more than 16 TiB.
/// `statfs` counts them in 64, in blocks of `f_bsize`.
#[cfg(target_vendor = "apple")]
impl From<rustix::fs::StatFs> for Disk {
    fn from(stat: rustix::fs::StatFs) -> Self {
        let block = u64::from(stat.f_bsize);
        Self {
            free: stat.f_bavail.saturating_mul(block),
            size: stat.f_blocks.saturating_mul(block),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_of_the_disk_stays_free() {
        let disk = Disk {
            free: 1_000,
            size: 10_000,
        };
        assert_eq!(disk.fits(900), Ok(()));
        assert_eq!(disk.room(), 900);
        let no_room = NoRoom {
            needs: 901,
            spare: 100,
            free: 1_000,
        };
        assert_eq!(disk.fits(901), Err(no_room));
        assert!(disk.fits(u64::MAX).is_err());
        let unknown = Disk { free: 0, size: 0 };
        assert_eq!(unknown.fits(u64::MAX), Ok(()));
        let full = Disk {
            free: 99,
            size: 10_000,
        };
        assert_eq!(full.room(), 0);
        let text = "needs 901 bytes of the disk and 100 to spare, but 1000 are free";
        assert_eq!(no_room.to_string(), text);
    }

    #[test]
    fn this_disk_has_room_for_a_small_file_and_not_for_an_exbibyte() {
        let disk = Disk::at(Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap();
        assert!(disk.free > 0 && disk.free <= disk.size, "{disk:?}");
        assert_eq!(disk.fits(1), Ok(()));
        assert!(disk.fits(1 << 60).is_err());
    }
}
