//! What a device remembers about a folder: its members, its ops, and which version each file on
//! disk holds. One SQLite database per folder.

use std::{path::Path, time::Duration};

use mylla_core::{
    files::{DiskEntry, Files, FilesChange, Stamp},
    id::OpId,
    member::MemberSet,
    op::{Genesis, GenesisError, OpError, OpStore, SignedOp},
    path::RelPath,
    state::{Admit, FolderState},
};
use rusqlite::{Connection, ErrorCode, OpenFlags, Row, Transaction, params};
use serde::{Serialize, de::DeserializeOwned};

/// The version of the tables and of what they hold, in SQLite's `user_version`. Since 3, the record
/// of a file names a chunk tree; since 4, the members know which devices were bound in the channel,
/// and which are known only from invitations that do not count. Nothing from before the first
/// release is moved over.
const FORMAT: i64 = 4;

const TABLES: &str = "
    CREATE TABLE folder (
        genesis BLOB NOT NULL,
        members BLOB NOT NULL,
        -- The inode of the directory with the files.
        root INTEGER
    ) STRICT;
    -- `n` is the order of admission: an op comes after the ones that it builds on.
    CREATE TABLE ops (
        n INTEGER PRIMARY KEY,
        id BLOB NOT NULL UNIQUE,
        body BLOB NOT NULL,
        sig BLOB NOT NULL
    ) STRICT;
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
    -- Files that swap names with a temporary file.
    CREATE TABLE swaps (
        temp TEXT PRIMARY KEY,
        swap BLOB NOT NULL
    ) STRICT, WITHOUT ROWID;
";

pub type Result<T> = std::result::Result<T, IndexError>;

#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    #[error("another process uses this folder's index")]
    InUse,
    #[error("there already is an index")]
    Exists,
    #[error(
        "the index has format {0}, and this version of Mylla knows only format {FORMAT}: share or \
         join the folder again"
    )]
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
            "INSERT INTO folder VALUES (?, ?, NULL)",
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

    /// All ops, in the order they were added.
    pub fn all(&self) -> Result<Vec<SignedOp>> {
        let mut query = self
            .0
            .prepare_cached("SELECT body, sig FROM ops ORDER BY n")?;
        query.query_and_then([], signed_op)?.collect()
    }

    /// What is known of the files on disk.
    pub fn files(&self) -> Result<Files> {
        let root = |row: &Row| row.get::<_, Option<i64>>(0);
        let root = self.0.query_row("SELECT root FROM folder", [], root)?;
        let sql = "SELECT path, spelling, versions, size, mtime_ns, inode, exec, read_ns FROM disk";
        let mut query = self.0.prepare_cached(sql)?;
        let entries = query.query_and_then([], |row| {
            let path: String = row.get(0)?;
            let path = RelPath::parse(&path).map_err(|_| IndexError::Damaged("path"))?;
            let entry = DiskEntry {
                path: path.clone(),
                spelling: row.get(1)?,
                versions: decode(&row.get::<_, Vec<u8>>(2)?, "versions")?,
                stamp: Stamp {
                    size: row.get::<_, i64>(3)?.cast_unsigned(),
                    mtime_ns: row.get(4)?,
                    inode: row.get::<_, i64>(5)?.cast_unsigned(),
                    exec: row.get(6)?,
                },
                read_ns: row.get(7)?,
            };
            Ok((path, entry))
        })?;
        let entries = entries.collect::<Result<_>>()?;
        let mut query = self.0.prepare_cached("SELECT temp, swap FROM swaps")?;
        let swaps = query.query_and_then([], |row| {
            let swap = decode(&row.get::<_, Vec<u8>>(1)?, "swap")?;
            Ok((row.get(0)?, swap))
        })?;
        Ok(Files {
            entries,
            swaps: swaps.collect::<Result<_>>()?,
            root: root.map(i64::cast_unsigned),
        })
    }
}

fn save_ops(tx: &Transaction, ops: &[SignedOp]) -> Result<()> {
    let sql = "INSERT INTO ops (id, body, sig) VALUES (?, ?, ?) ON CONFLICT (id) DO NOTHING";
    let mut insert = tx.prepare_cached(sql)?;
    let mut find = tx.prepare_cached("SELECT 1 FROM ops WHERE id = ?")?;
    for signed in ops {
        let id = signed.id();
        for missing in signed.read()?.names() {
            if !find.exists([missing.as_ref()])? {
                return Err(IndexError::Hole { op: id, missing });
            }
        }
        insert.execute(params![id.as_ref(), &signed.body[..], signed.sig])?;
    }
    Ok(())
}

fn save_files(tx: &Transaction, change: &FilesChange) -> Result<()> {
    let sql = "INSERT OR REPLACE INTO disk VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
    let mut insert = tx.prepare_cached(sql)?;
    let mut delete = tx.prepare_cached("DELETE FROM disk WHERE path = ?")?;
    for (path, entry) in &change.entries {
        let path = path.as_str();
        match entry {
            Some(entry) => insert.execute(params![
                path,
                entry.spelling,
                encode(&entry.versions),
                entry.stamp.size.cast_signed(),
                entry.stamp.mtime_ns,
                entry.stamp.inode.cast_signed(),
                entry.stamp.exec,
                entry.read_ns,
            ])?,
            None => delete.execute([path])?,
        };
    }
    let mut insert = tx.prepare_cached("INSERT OR REPLACE INTO swaps VALUES (?, ?)")?;
    let mut delete = tx.prepare_cached("DELETE FROM swaps WHERE temp = ?")?;
    for (temp, swap) in &change.swaps {
        match swap {
            Some(swap) => insert.execute(params![temp, encode(swap)])?,
            None => delete.execute([temp])?,
        };
    }
    if let Some(root) = change.root {
        let root = root.map(u64::cast_signed);
        tx.execute("UPDATE folder SET root = ?", [root])?;
    }
    Ok(())
}

impl OpStore for Index {
    type Error = IndexError;

    fn add_members(&mut self, members: &MemberSet) -> Result<()> {
        let tx = self.0.transaction()?;
        let sql = "SELECT members FROM folder";
        let stored: Vec<u8> = tx.query_row(sql, [], |row| row.get(0))?;
        let mut all: MemberSet = decode(&stored, "members")?;
        all.merge(members.clone());
        tx.execute("UPDATE folder SET members = ?", [encode(&all)])?;
        Ok(tx.commit()?)
    }

    fn save(&mut self, ops: &[SignedOp], files: &FilesChange) -> Result<()> {
        if ops.is_empty() && files.is_empty() {
            return Ok(());
        }
        let tx = self.0.transaction()?;
        save_ops(&tx, ops)?;
        save_files(&tx, files)?;
        Ok(tx.commit()?)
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
