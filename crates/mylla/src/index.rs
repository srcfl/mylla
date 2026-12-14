//! What a device remembers about a folder: its members, its ops, and which version each file on
//! disk holds. One SQLite database per folder.

use std::{
    fs::{Metadata, symlink_metadata},
    os::unix::fs::MetadataExt,
    path::Path,
    time::Duration,
};

use mylla_core::{
    id::{DeviceId, OpId, VersionId},
    member::MemberSet,
    op::{Genesis, GenesisError, OpError, OpStore, SignedOp},
    path::RelPath,
    state::{Admit, FolderState},
};
use rusqlite::{Connection, ErrorCode, OpenFlags, Row, params};
use serde::{Serialize, de::DeserializeOwned};

/// The version of the tables, in SQLite's `user_version`.
const FORMAT: i64 = 1;

const TABLES: &str = "
    CREATE TABLE folder (
        genesis BLOB NOT NULL,
        members BLOB NOT NULL
    ) STRICT;
    -- `n` is the order of admission: an op comes after the ones that it builds on.
    CREATE TABLE ops (
        n INTEGER PRIMARY KEY,
        id BLOB NOT NULL UNIQUE,
        writer BLOB NOT NULL,
        seq INTEGER NOT NULL,
        body BLOB NOT NULL,
        sig BLOB NOT NULL
    ) STRICT;
    CREATE INDEX ops_by_writer ON ops (writer, seq);
    CREATE TABLE disk (
        path TEXT PRIMARY KEY,
        spelling TEXT NOT NULL,
        versions BLOB NOT NULL,
        size INTEGER NOT NULL,
        mtime_ns INTEGER NOT NULL,
        inode INTEGER NOT NULL,
        exec INTEGER NOT NULL,
        read_ns INTEGER NOT NULL
    ) STRICT, WITHOUT ROWID;
";

pub type Result<T> = std::result::Result<T, IndexError>;

#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    #[error("another process uses this folder's index")]
    InUse,
    #[error("there already is an index")]
    Exists,
    #[error("the index has format {0}, and this program knows format {FORMAT}")]
    OtherFormat(i64),
    /// We do not go on without the op. If it is our own, we would write another one with the same
    /// number, and our log would fork (decision D8).
    #[error("op {0} in the index does not fit the ones before it")]
    BadOp(OpId),
    #[error("op {op} builds on {missing}, which is not in the index")]
    Hole { op: OpId, missing: OpId },
    #[error("the index is damaged: {0}")]
    Damaged(&'static str),
    #[error(transparent)]
    Genesis(#[from] GenesisError),
    #[error(transparent)]
    Op(#[from] OpError),
    #[error("the index failed: {0}")]
    Sql(rusqlite::Error),
}

impl From<rusqlite::Error> for IndexError {
    fn from(error: rusqlite::Error) -> Self {
        match error.sqlite_error_code() {
            Some(ErrorCode::DatabaseBusy) => Self::InUse,
            _ => Self::Sql(error),
        }
    }
}

/// Only one process at a time can have it open. Two would both continue this device's log.
pub struct Index(Connection);

/// What Mylla last saw in a file, or wrote to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiskEntry {
    /// The name in the folder. For a conflict copy, the name of the copy.
    pub path: RelPath,
    /// The name as it is on disk. A Mac may have it in another Unicode form or letter case.
    pub spelling: String,
    /// The versions that the file shows, as [`FolderState::tree`] gives them. Together, they are the
    /// base of the next write to it.
    pub versions: Vec<VersionId>,
    pub stamp: Stamp,
    /// When we started to read or write the file, in nanoseconds since 1970.
    pub read_ns: i64,
}

/// What tells us, without reading a file, that it has not changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    pub size: u64,
    pub mtime_ns: i64,
    pub inode: u64,
    /// Changing the mode of a file does not change its `mtime`.
    pub exec: bool,
}

impl Stamp {
    pub fn of(metadata: &Metadata) -> Self {
        let seconds = metadata.mtime().saturating_mul(1_000_000_000);
        Self {
            size: metadata.len(),
            mtime_ns: seconds.saturating_add(metadata.mtime_nsec()),
            inode: metadata.ino(),
            exec: metadata.mode() & 0o100 != 0,
        }
    }
}

impl DiskEntry {
    /// Whether the file may differ from what we remember, so that it has to be read again. Also if
    /// it is gone, or is no longer a regular file.
    fn may_have_changed(&self, root: &Path) -> bool {
        let metadata = symlink_metadata(root.join(&self.spelling));
        let stamp = metadata.ok().filter(Metadata::is_file);
        if stamp.map(|metadata| Stamp::of(&metadata)) != Some(self.stamp) {
            return true;
        }
        // File systems keep time in steps. If the file was written just before we read it, it can
        // have been written again after that and still have the same time.
        let step = match self.stamp.mtime_ns % 1_000_000_000 {
            0 => 2_000_000_000,
            _ => 50_000_000,
        };
        self.read_ns.saturating_sub(self.stamp.mtime_ns) < step
    }
}

impl Index {
    /// Makes the index of a new folder.
    pub fn create(path: &Path, genesis: &Genesis) -> Result<Self> {
        genesis.check()?;
        let mut db = connect(path, OpenFlags::SQLITE_OPEN_CREATE)?;
        // All or nothing, so that we can try again after a crash.
        let tx = db.transaction()?;
        if format(&tx)? != 0 {
            return Err(IndexError::Exists);
        }
        tx.execute_batch(TABLES)?;
        tx.pragma_update(None, "user_version", FORMAT)?;
        tx.execute(
            "INSERT INTO folder VALUES (?, ?)",
            params![encode(genesis), encode(&MemberSet::new(genesis))],
        )?;
        tx.commit()?;
        Ok(Self(db))
    }

    pub fn open(path: &Path) -> Result<Self> {
        let db = connect(path, OpenFlags::empty())?;
        match format(&db)? {
            FORMAT => Ok(Self(db)),
            other => Err(IndexError::OtherFormat(other)),
        }
    }

    /// The folder as it was when the last op was added.
    pub fn load(&self) -> Result<FolderState> {
        let folder = |row: &Row| Ok((row.get(0)?, row.get(1)?));
        let (genesis, members): (Vec<u8>, Vec<u8>) =
            self.0
                .query_row("SELECT genesis, members FROM folder", [], folder)?;
        let genesis: Genesis = decode(&genesis, "genesis")?;
        genesis.check()?;
        let mut state = FolderState::new(genesis);
        state.add_members(decode(&members, "members")?);
        for op in self.all()? {
            let id = op.id();
            if !matches!(state.admit(op), Admit::Applied(_)) {
                return Err(IndexError::BadOp(id));
            }
        }
        Ok(state)
    }

    /// Adds what `members` knows to what is stored. Call this before adding ops that were accepted
    /// because of these members.
    pub fn add_members(&mut self, members: &MemberSet) -> Result<()> {
        let tx = self.0.transaction()?;
        let sql = "SELECT members FROM folder";
        let stored: Vec<u8> = tx.query_row(sql, [], |row| row.get(0))?;
        let mut all: MemberSet = decode(&stored, "members")?;
        all.merge(members.clone());
        tx.execute("UPDATE folder SET members = ?", [encode(&all)])?;
        Ok(tx.commit()?)
    }

    /// The files that Mylla knows on disk.
    pub fn disk(&self) -> Result<Vec<DiskEntry>> {
        let sql = "SELECT path, spelling, versions, size, mtime_ns, inode, exec, read_ns
                   FROM disk ORDER BY path";
        let mut query = self.0.prepare_cached(sql)?;
        let entries = query.query_and_then([], |row| {
            let path: String = row.get(0)?;
            Ok(DiskEntry {
                path: RelPath::parse(&path).map_err(|_| IndexError::Damaged("path"))?,
                spelling: row.get(1)?,
                versions: decode(&row.get::<_, Vec<u8>>(2)?, "versions")?,
                stamp: Stamp {
                    size: row.get::<_, i64>(3)?.cast_unsigned(),
                    mtime_ns: row.get(4)?,
                    inode: row.get::<_, i64>(5)?.cast_unsigned(),
                    exec: row.get(6)?,
                },
                read_ns: row.get(7)?,
            })
        })?;
        entries.collect()
    }

    /// Remembers what some files hold.
    pub fn set_disk(&mut self, entries: &[DiskEntry]) -> Result<()> {
        let tx = self.0.transaction()?;
        let sql = "INSERT OR REPLACE INTO disk VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
        let mut insert = tx.prepare_cached(sql)?;
        for entry in entries {
            insert.execute(params![
                entry.path.as_str(),
                entry.spelling,
                encode(&entry.versions),
                entry.stamp.size.cast_signed(),
                entry.stamp.mtime_ns,
                entry.stamp.inode.cast_signed(),
                entry.stamp.exec,
                entry.read_ns,
            ])?;
        }
        drop(insert);
        Ok(tx.commit()?)
    }

    /// Forgets a file, after it was removed from disk.
    pub fn forget_disk(&mut self, path: &RelPath) -> Result<()> {
        let sql = "DELETE FROM disk WHERE path = ?";
        self.0.execute(sql, [path.as_str()])?;
        Ok(())
    }

    /// The known files that may have changed while Mylla was not looking. They have to be read
    /// again, and all others do not. New files are not among them, since only a scan finds those.
    pub fn may_have_changed(&self, root: &Path) -> Result<Vec<DiskEntry>> {
        let mut entries = self.disk()?;
        entries.retain(|entry| entry.may_have_changed(root));
        Ok(entries)
    }
}

impl OpStore for Index {
    type Error = IndexError;

    fn append(&mut self, ops: &[SignedOp]) -> Result<()> {
        let tx = self.0.transaction()?;
        let sql = "INSERT INTO ops (id, writer, seq, body, sig) VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT (id) DO NOTHING";
        let mut insert = tx.prepare_cached(sql)?;
        let mut find = tx.prepare_cached("SELECT 1 FROM ops WHERE id = ?")?;
        for signed in ops {
            let (id, op) = (signed.id(), signed.read()?);
            for missing in op.names() {
                if !find.exists([missing.as_ref()])? {
                    return Err(IndexError::Hole { op: id, missing });
                }
            }
            insert.execute(params![
                id.as_ref(),
                op.writer.as_ref(),
                op.seq.cast_signed(),
                &signed.body[..],
                signed.sig,
            ])?;
        }
        drop((insert, find));
        Ok(tx.commit()?)
    }

    fn all(&self) -> Result<Vec<SignedOp>> {
        let mut query = self
            .0
            .prepare_cached("SELECT body, sig FROM ops ORDER BY n")?;
        query.query_and_then([], signed_op)?.collect()
    }

    fn range(&self, writer: DeviceId, after: u64, limit: usize) -> Result<Vec<SignedOp>> {
        // Ends with all ops of the last number, so that the next call misses none.
        let sql = "SELECT body, sig FROM ops WHERE writer = ?1 AND seq > ?2 AND seq <= (
                       SELECT max(seq) FROM (
                           SELECT seq FROM ops WHERE writer = ?1 AND seq > ?2
                           ORDER BY seq LIMIT ?3
                       )
                   ) ORDER BY seq, n";
        let mut query = self.0.prepare_cached(sql)?;
        let after = i64::try_from(after).unwrap_or(i64::MAX);
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let ops = query.query_and_then(params![writer.as_ref(), after, limit], signed_op)?;
        ops.collect()
    }
}

fn connect(path: &Path, flags: OpenFlags) -> Result<Connection> {
    let flags = flags | OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let db = Connection::open_with_flags(path, flags)?;
    db.busy_timeout(Duration::from_secs(1))?;
    db.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
    db.pragma_update(None, "journal_mode", "WAL")?;
    // A commit returns when it is on disk (decision D8). On a Mac, that takes more than `fsync`.
    db.pragma_update(None, "synchronous", "FULL")?;
    db.pragma_update(None, "fullfsync", true)?;
    Ok(db)
}

/// 0 for a database without tables.
fn format(db: &Connection) -> Result<i64> {
    Ok(db.pragma_query_value(None, "user_version", |row| row.get(0))?)
}

fn signed_op(row: &Row) -> Result<SignedOp> {
    Ok(SignedOp {
        body: row.get::<_, Vec<u8>>(0)?.into(),
        sig: row.get(1)?,
    })
}

fn encode(record: &impl Serialize) -> Vec<u8> {
    postcard::to_stdvec(record).expect("writing to memory, and no record has a type that fails")
}

fn decode<T: DeserializeOwned>(record: &[u8], name: &'static str) -> Result<T> {
    postcard::from_bytes(record).map_err(|_| IndexError::Damaged(name))
}

#[cfg(test)]
mod tests {
    use mylla_core::op::DeviceKey;

    use super::*;

    /// An op must be on disk when `append` returns. Without these settings, all other tests pass.
    #[test]
    fn a_commit_waits_for_the_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.db");
        let genesis = Genesis {
            v: 1,
            owner: DeviceKey::from_bytes(&[0; 32]).id(),
            name: "notes".into(),
            nonce: [0; 16],
        };
        let check = |index: Index| {
            let get = |name| {
                index
                    .0
                    .pragma_query_value(None, name, |row| row.get::<_, i64>(0))
            };
            assert_eq!(get("synchronous").unwrap(), 2, "FULL");
            assert_eq!(get("fullfsync").unwrap(), 1);
        };
        check(Index::create(&path, &genesis).unwrap());
        check(Index::open(&path).unwrap());
    }
}
