//! A folder after a restart, and what the index knows about the files on disk.

use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::Duration,
};

use mylla::index::{Index, IndexError};
use mylla_core::{
    chunk::Content,
    files::{DiskEntry, Files, FilesChange, Stamp, Swap},
    id::{Hash, VersionId},
    member::{Member, Role},
    op::{Author, DeviceKey, Genesis, OpKind, OpStore, Precision, SignedOp},
    path::RelPath,
    state::{Admit, FolderState, LocalWrite},
};
use tempfile::TempDir;

fn key(n: u8) -> DeviceKey {
    DeviceKey::from_bytes(&[n; 32])
}

fn genesis() -> Genesis {
    Genesis {
        v: 1,
        owner: key(0).id(),
        name: "notes".into(),
        nonce: [0; 16],
    }
}

fn path(path: &str) -> RelPath {
    RelPath::parse(path).unwrap()
}

fn member(person: &str) -> Member {
    Member {
        role: Role::Writer,
        person: person.into(),
        agent: format!("{person}-codex"),
    }
}

/// Writes on top of what `state` has, and returns the op.
fn write(state: &mut FolderState, key: &DeviceKey, at: &str, text: &str) -> SignedOp {
    let path = path(at);
    let write = LocalWrite {
        base: state.heads(&path).iter().map(|head| head.id).collect(),
        kind: OpKind::Put {
            path,
            content: Content {
                size: text.len() as u64,
                exec: false,
                tree: Hash::of(Hash::of(text.as_bytes()).as_ref()),
                root: Hash::of(text.as_bytes()),
            },
        },
        author: Author {
            person: "alice".into(),
            agent: "alice-claude".into(),
            session: Some("s1".into()),
            client: Some("mcp".into()),
        },
        precision: Precision::BestEffort,
        why: Some("räksmörgås".into()),
        reference: Some("412".into()),
    };
    let op = key.sign(&state.draft(key.id(), 1_797_249_600_000, write).unwrap());
    assert!(matches!(state.admit(op.clone()), Admit::Applied(_)));
    op
}

fn create() -> (TempDir, PathBuf, Index) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("index.db");
    let index = Index::create(&path, &genesis()).unwrap();
    (dir, path, index)
}

#[test]
fn a_folder_is_the_same_after_a_restart() {
    let (_dir, path, mut index) = create();
    let mut state = index.load().unwrap();
    assert_eq!(state.digest(), FolderState::new(genesis()).digest());

    // Another device, which is removed later.
    let mut members = state.members().clone();
    members.bind(key(1).id(), member("bob"));
    state.add_members(members.clone());
    index.add_members(&members).unwrap();

    let mut ops = Vec::new();
    for (device, at) in [
        (0, "a.md"),
        (1, "a.md"),
        (1, "b/c.md"),
        (0, "a.md"),
        (1, "a.md"),
    ] {
        ops.push(write(&mut state, &key(device), at, &ops.len().to_string()));
    }
    index.append(&ops[..2]).unwrap();
    index.append(&ops[2..]).unwrap();
    let seq_1 = state.frontier()[&key(1).id()][0];
    members.remove(key(1).id(), Some(seq_1));
    state.add_members(members.clone());
    index.add_members(&members).unwrap();
    drop(index);

    let index = Index::open(&path).unwrap();
    let after = index.load().unwrap();
    assert_eq!(after.digest(), state.digest());
    assert_eq!(after.genesis(), &genesis());
    assert_eq!(
        after.history(&self::path("a.md")),
        state.history(&self::path("a.md"))
    );
    assert_eq!(index.all().unwrap(), ops);
}

#[test]
fn ops_survive_a_crash_right_after_they_were_added() {
    let (dir, path, mut index) = create();
    let mut state = index.load().unwrap();
    let op = write(&mut state, &key(0), "a.md", "1");
    index.append(std::slice::from_ref(&op)).unwrap();

    // What is on disk now, while the index is still open.
    let copy = dir.path().join("copy.db");
    for end in ["", "-wal"] {
        let name = |path: &Path| PathBuf::from(format!("{}{end}", path.display()));
        fs::copy(name(&path), name(&copy)).unwrap();
    }
    let copy = Index::open(&copy).unwrap();
    assert_eq!(copy.load().unwrap().digest(), state.digest());
}

#[test]
fn adding_an_op_twice_changes_nothing() {
    let (_dir, _, mut index) = create();
    let mut state = index.load().unwrap();
    let ops = ["1", "2"].map(|text| write(&mut state, &key(0), "a.md", text));
    index.append(&ops).unwrap();
    index.append(&ops).unwrap();
    assert_eq!(index.all().unwrap(), ops);
}

/// After a write that failed, for example on a full disk, the state has an op that the index has not.
/// What builds on it must not get in, or the folder could never be loaded again.
#[test]
fn an_op_without_the_ones_before_it_is_refused() {
    let (_dir, _, mut index) = create();
    let mut state = index.load().unwrap();
    let mut members = state.members().clone();
    members.bind(key(1).id(), member("bob"));
    state.add_members(members.clone());
    index.add_members(&members).unwrap();
    let ops = [
        write(&mut state, &key(0), "a.md", "1"),
        // Builds on the first one as a parent, and then as the one before it in the log.
        write(&mut state, &key(1), "a.md", "2"),
        write(&mut state, &key(0), "b.md", "3"),
    ];
    for op in &ops[1..] {
        let error = index.append(std::slice::from_ref(op)).unwrap_err();
        let expected = (op.id(), ops[0].id());
        assert!(
            matches!(error, IndexError::Hole { op, missing } if (op, missing) == expected),
            "{error}"
        );
    }
    // All or nothing.
    let other = write(&mut index.load().unwrap(), &key(0), "c.md", "4");
    assert!(index.append(&[other, ops[1].clone()]).is_err());
    assert_eq!(index.all().unwrap(), []);

    index.append(&ops).unwrap();
    assert_eq!(index.load().unwrap().digest(), state.digest());
}

/// Without the missing op, this device would write another op number 1.
#[test]
fn a_hole_in_the_log_is_an_error() {
    let (_dir, path, mut index) = create();
    let mut state = index.load().unwrap();
    let ops = ["1", "2"].map(|text| write(&mut state, &key(0), "a.md", text));
    index.append(&ops).unwrap();
    drop(index);
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute("DELETE FROM ops WHERE n = 1", []).unwrap();
    drop(db);
    let error = Index::open(&path).unwrap().load().err().unwrap();
    assert!(
        matches!(error, IndexError::BadOp(id) if id == ops[1].id()),
        "{error}"
    );
}

/// Otherwise, a removed device would be back after a restart.
#[test]
fn an_old_set_of_members_does_not_replace_a_newer_one() {
    let (_dir, path, mut index) = create();
    let mut old = index.load().unwrap().members().clone();
    old.bind(key(1).id(), member("bob"));
    let mut new = old.clone();
    new.remove(key(1).id(), None);
    index.add_members(&new).unwrap();
    index.add_members(&old).unwrap();
    drop(index);
    let state = Index::open(&path).unwrap().load().unwrap();
    assert_eq!(state.members(), &new);
}

#[test]
fn a_folder_with_a_bad_name_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("index.db");
    let bad = Genesis {
        name: "../notes".into(),
        ..genesis()
    };
    let error = Index::create(&path, &bad).err().unwrap();
    assert!(matches!(error, IndexError::Genesis(_)), "{error}");
    assert!(!path.exists());
}

#[test]
fn a_changed_op_is_an_error() {
    let (_dir, _, mut index) = create();
    let mut state = index.load().unwrap();
    let mut op = write(&mut state, &key(0), "a.md", "1");
    op.sig[5] ^= 1;
    index.append(std::slice::from_ref(&op)).unwrap();
    assert!(matches!(index.load(), Err(IndexError::BadOp(_))));
}

/// After a restored backup. Both branches stay (decision D8).
#[test]
fn a_forked_log_is_kept() {
    let (_dir, _, mut index) = create();
    let mut state = index.load().unwrap();
    let mut restored = index.load().unwrap();
    let ops = ["1", "2"].map(|text| write(&mut state, &key(0), "a.md", text));
    let fork = write(&mut restored, &key(0), "a.md", "fork");
    index.append(&ops).unwrap();
    index.append(std::slice::from_ref(&fork)).unwrap();

    state.admit(fork);
    let after = index.load().unwrap();
    assert_eq!(after.frontier()[&key(0).id()].len(), 2);
    assert_eq!(after.digest(), state.digest());
}

#[test]
fn only_one_process_has_the_index() {
    let (_dir, path, index) = create();
    assert!(matches!(Index::open(&path), Err(IndexError::InUse)));
    drop(index);
    assert!(Index::open(&path).is_ok());
}

#[test]
fn an_index_is_made_once_and_not_by_mistake() {
    let (dir, path, index) = create();
    drop(index);
    let again = Index::create(&path, &genesis());
    assert!(matches!(again, Err(IndexError::Exists)));
    assert!(Index::open(&path).is_ok());

    let missing = dir.path().join("missing.db");
    assert!(Index::open(&missing).is_err());
    assert!(!missing.exists());

    // A crash before the first commit leaves an empty file.
    let empty = dir.path().join("empty.db");
    File::create(&empty).unwrap();
    assert!(matches!(
        Index::open(&empty),
        Err(IndexError::OtherFormat(0))
    ));
    assert!(Index::create(&empty, &genesis()).is_ok());
}

/// Before the first release, the record of a file named a flat list of chunks (2), and the members
/// were encoded otherwise (3). Nothing of that is moved over, and the error says what to do.
#[test]
fn an_index_from_before_the_first_release_is_refused() {
    for format in [2, 3] {
        let (_dir, path, index) = create();
        drop(index);
        let db = rusqlite::Connection::open(&path).unwrap();
        db.pragma_update(None, "user_version", format).unwrap();
        drop(db);
        let refused = Index::open(&path).err().unwrap();
        assert!(
            matches!(refused, IndexError::OtherFormat(f) if f == format),
            "{refused:?}"
        );
        assert!(refused.to_string().contains("join the folder again"));
    }
}

fn entry(at: &str) -> DiskEntry {
    DiskEntry {
        path: path(at),
        spelling: at.into(),
        versions: vec![VersionId(Hash::of(at.as_bytes()))],
        stamp: Stamp {
            size: 1,
            mtime_ns: 2,
            inode: 3,
            exec: false,
        },
        read_ns: 4,
    }
}

fn change(entries: &[DiskEntry]) -> FilesChange {
    let entries = entries.iter().cloned();
    FilesChange {
        entries: entries.map(|it| (it.path.clone(), Some(it))).collect(),
        ..FilesChange::default()
    }
}

#[test]
fn what_is_known_of_the_files_survives_a_restart() {
    let (_dir, db, mut index) = create();
    assert_eq!(index.files().unwrap(), Files::default());
    let unusual = DiskEntry {
        // As on a Mac that keeps names in decomposed form.
        spelling: "a\u{30a}.md".into(),
        // Two devices wrote the same.
        versions: [0xff, 0].map(|byte| VersionId(Hash([byte; 32]))).into(),
        stamp: Stamp {
            size: u64::MAX,
            mtime_ns: i64::MIN,
            inode: u64::MAX - 1,
            exec: true,
        },
        read_ns: i64::MAX,
        ..entry("\u{e5}.md")
    };
    let swap = |temp: &str, before| Swap {
        temp: temp.into(),
        path: path("b.md"),
        spelling: "b.md".into(),
        before,
        after: vec![VersionId(Hash([7; 32]))],
    };
    let swaps = [
        swap(".mylla~1", Some(entry("b.md"))),
        swap("b/.mylla~2", None),
    ];
    let first = FilesChange {
        swaps: swaps
            .iter()
            .map(|swap| (swap.temp.clone(), Some(swap.clone())))
            .collect(),
        root: Some(Some(u64::MAX)),
        ..change(&[unusual.clone(), entry("b.md"), entry("gone.md")])
    };
    let second = FilesChange {
        entries: [(path("gone.md"), None)].into(),
        swaps: [(".mylla~1".to_owned(), None)].into(),
        root: None,
    };
    index.save(&[], &first).unwrap();
    index.save(&[], &second).unwrap();
    let mut expected = Files::default();
    expected.apply(first);
    expected.apply(second);
    assert_eq!(expected.entries.len(), 2);
    assert_eq!(index.files().unwrap(), expected);
    drop(index);
    assert_eq!(Index::open(&db).unwrap().files().unwrap(), expected);
}

/// Otherwise, after a crash, a change could be in the folder and not in what we know of the file, and
/// it would be made a second time.
#[test]
fn an_op_and_its_file_are_saved_together() {
    let (_dir, _, mut index) = create();
    let mut state = index.load().unwrap();
    let ops = ["1", "2"].map(|text| write(&mut state, &key(0), "a.md", text));
    let files = change(&[entry("a.md")]);
    // The op before it is missing.
    assert!(index.save(&ops[1..], &files).is_err());
    assert_eq!(index.files().unwrap(), Files::default());
    index.save(&ops, &files).unwrap();
    assert_eq!(index.all().unwrap(), ops);
    assert_eq!(index.files().unwrap().entries.len(), 1);
}

/// What the index adds to a restart, for target T6 in docs/PLAN.md.
///
/// `cargo test -p mylla --test index -- --ignored --nocapture`
#[test]
#[ignore = "a measurement"]
fn a_folder_with_10_000_files() {
    const FILES: usize = 10_000;
    let (_dir, db, mut index) = create();
    let mut state = index.load().unwrap();
    let (mut ops, mut entries) = (Vec::new(), Vec::new());
    for i in 0..FILES {
        let name = format!("{}/{i}.md", i % 100);
        ops.push(write(&mut state, &key(0), &name, &name));
        let versions = vec![state.heads(&path(&name))[0].id];
        entries.push(DiskEntry {
            versions,
            ..entry(&name)
        });
    }
    let time = |what: &str, run: &mut dyn FnMut()| {
        let start = std::time::Instant::now();
        run();
        println!("{what}: {:?}", start.elapsed());
        start.elapsed()
    };
    let files = change(&entries);
    time("save all ops and files", &mut || {
        index.save(&ops, &files).unwrap()
    });
    let one = write(&mut state, &key(0), "one.md", "1");
    time("add one op", &mut || {
        index.append(std::slice::from_ref(&one)).unwrap()
    });
    time("work out the tree", &mut || {
        assert_eq!(state.tree().len(), FILES + 1)
    });
    drop(index);

    let warm = time("open", &mut || {
        let index = Index::open(&db).unwrap();
        assert_eq!(index.load().unwrap().op_count(), FILES + 1);
        assert_eq!(index.files().unwrap().entries.len(), FILES);
    });
    assert!(warm < Duration::from_secs(5));
}
