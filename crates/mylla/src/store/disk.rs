//! Room on a disk. A file has no size limit, so a version that does not fit is neither fetched nor
//! written (Q11). Otherwise, a file that is larger than the free space, such as a sparse disk image,
//! would fill the disk of every peer again and again.

use std::{io, os::fd::AsFd, path::Path};

/// How much of a disk stays free: one part in this many, as in Syncthing (`minDiskFree`). Other
/// programs, and the folder's own index, need room as well.
const SPARE: u64 = 100;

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
        Ok(Self::from(rustix::fs::fstatvfs(fd)?))
    }

    pub fn at(path: &Path) -> io::Result<Self> {
        Ok(Self::from(rustix::fs::statvfs(path)?))
    }

    /// Whether `bytes` more leave a part of the disk free. A file system that does not say how large
    /// it is, as some do through FUSE, has room for anything.
    pub fn fits(self, bytes: u64) -> Result<(), NoRoom> {
        let spare = self.size / SPARE;
        match self.size == 0 || bytes.saturating_add(spare) <= self.free {
            true => Ok(()),
            false => Err(NoRoom {
                needs: bytes,
                spare,
                free: self.free,
            }),
        }
    }
}

impl From<rustix::fs::StatVfs> for Disk {
    fn from(stat: rustix::fs::StatVfs) -> Self {
        Self {
            free: stat.f_bavail.saturating_mul(stat.f_frsize),
            size: stat.f_blocks.saturating_mul(stat.f_frsize),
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
        let no_room = NoRoom {
            needs: 901,
            spare: 100,
            free: 1_000,
        };
        assert_eq!(disk.fits(901), Err(no_room));
        assert!(disk.fits(u64::MAX).is_err());
        let unknown = Disk { free: 0, size: 0 };
        assert_eq!(unknown.fits(u64::MAX), Ok(()));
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
