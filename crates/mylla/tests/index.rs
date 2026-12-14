//! A folder after a restart, and what the index knows about the files on disk.

use std::{
    collections::BTreeSet,
    fs::{self, File},
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use mylla::index::{DiskEntry, Index, IndexError, Stamp};
use mylla_core::{
    chunk::Content,
    id::{Hash, OpId, VersionId},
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
                chunks: Hash::of(Hash::of(text.as_bytes()).as_ref()),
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
    db.execute("DELETE FROM ops WHERE seq = 1", []).unwrap();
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

#[test]
fn a_range_of_a_log() {
    let (_dir, _, mut index) = create();
    let mut state = index.load().unwrap();
    let mut ops: Vec<_> = (0..5)
        .map(|i| write(&mut state, &key(0), "a.md", &i.to_string()))
        .collect();
    // A second op number 3, after a restored backup.
    let mut restored = FolderState::new(genesis());
    for op in &ops[..2] {
        restored.admit(op.clone());
    }
    let fork = write(&mut restored, &key(0), "a.md", "fork");
    index.append(&ops).unwrap();
    index.append(std::slice::from_ref(&fork)).unwrap();
    ops.insert(3, fork);

    let range = |after, limit| index.range(key(0).id(), after, limit).unwrap();
    assert_eq!(range(0, 100), ops);
    assert_eq!(range(1, 1), ops[1..2]);
    assert_eq!(range(2, 1), ops[2..4], "both ops number 3");
    assert_eq!(range(3, 2), ops[4..]);
    assert_eq!(range(5, 10), []);
    assert_eq!(range(u64::MAX, usize::MAX), []);
    assert_eq!(index.range(key(1).id(), 0, 10).unwrap(), []);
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

fn now_ns() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_nanos().try_into().unwrap()
}

/// A file that was written a minute ago, and what the index knows about it.
fn tracked(root: &Path, spelling: &str) -> DiskEntry {
    let file = root.join(spelling);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, spelling).unwrap();
    set_age(&file, Duration::from_millis(60_123));
    DiskEntry {
        path: path(spelling),
        spelling: spelling.into(),
        versions: vec![VersionId(Hash::of(spelling.as_bytes()))],
        stamp: Stamp::of(&fs::metadata(&file).unwrap()),
        read_ns: now_ns(),
    }
}

fn set_age(file: &Path, age: Duration) {
    let file = File::options().write(true).open(file).unwrap();
    file.set_modified(SystemTime::now() - age).unwrap();
}

#[test]
fn only_files_that_may_have_changed_are_read_again() {
    let (dir, db, mut index) = create();
    let root = dir.path().join("folder");
    let names = [
        "same",
        "sub/same",
        "longer",
        "same size",
        "other file, same size and time",
        "executable",
        "gone",
        "now a directory",
        "now a link",
    ];
    let mut entries: Vec<_> = names.iter().map(|name| tracked(&root, name)).collect();
    // As on a Mac that keeps names in decomposed form.
    entries.push(tracked(&root, "a\u{30a}.md"));
    index.set_disk(&entries).unwrap();
    drop(index);

    let at = |name: &str| root.join(name);
    fs::write(at("longer"), "longer than before").unwrap();
    fs::write(at("same size"), "SAME SIZE").unwrap();
    let other = at("other file, same size and time");
    let modified = fs::metadata(&other).unwrap().modified().unwrap();
    fs::write(at("new"), fs::read(&other).unwrap()).unwrap();
    File::options()
        .write(true)
        .open(at("new"))
        .unwrap()
        .set_modified(modified)
        .unwrap();
    fs::rename(at("new"), &other).unwrap();
    fs::set_permissions(at("executable"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::remove_file(at("gone")).unwrap();
    fs::remove_file(at("now a directory")).unwrap();
    fs::create_dir(at("now a directory")).unwrap();
    fs::rename(at("now a link"), dir.path().join("elsewhere")).unwrap();
    symlink(dir.path().join("elsewhere"), at("now a link")).unwrap();

    let mut index = Index::open(&db).unwrap();
    let changed = |index: &Index| -> BTreeSet<_> {
        let entries = index.may_have_changed(&root).unwrap().into_iter();
        entries
            .map(|entry| entry.path.as_str().to_owned())
            .collect()
    };
    let expected = names[2..].iter().map(|name| name.to_string()).collect();
    assert_eq!(changed(&index), expected);

    // Once they have been read again, they are known.
    let longer = DiskEntry {
        stamp: Stamp::of(&fs::metadata(at("longer")).unwrap()),
        read_ns: now_ns() + 1_000_000_000,
        ..entries[2].clone()
    };
    index.set_disk(std::slice::from_ref(&longer)).unwrap();
    index.forget_disk(&path("gone")).unwrap();
    let left = names[3..].iter().filter(|name| **name != "gone");
    assert_eq!(changed(&index), left.map(|name| name.to_string()).collect());

    entries[2] = longer;
    entries.retain(|entry| entry.spelling != "gone");
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    assert_eq!(index.disk().unwrap(), entries);
}

/// A second write in the same tick of the file system's clock leaves the same time and size.
#[test]
fn a_file_read_right_after_it_was_written_is_read_again() {
    let (dir, _, mut index) = create();
    let mut entry = tracked(dir.path(), "a.md");
    let mut check = |written_ns, read_ns| {
        let file = File::options()
            .write(true)
            .open(dir.path().join("a.md"))
            .unwrap();
        file.set_modified(UNIX_EPOCH + Duration::from_nanos(written_ns))
            .unwrap();
        entry.stamp = Stamp::of(&file.metadata().unwrap());
        entry.read_ns = read_ns;
        index.set_disk(std::slice::from_ref(&entry)).unwrap();
        !index.may_have_changed(dir.path()).unwrap().is_empty()
    };
    const SECOND: u64 = 1_000_000_000;
    let written = 1_797_249_600 * SECOND + 123_456_789;
    let at = |ns: u64| i64::try_from(ns).unwrap();
    assert!(check(written, at(written)));
    assert!(check(written, at(written + SECOND / 100)));
    assert!(!check(written, at(written + SECOND / 10)));
    // Read before it was written, as when the clock was set back.
    assert!(check(written, at(written - SECOND)));
    // Some file systems keep only whole seconds.
    let written = 1_797_249_600 * SECOND;
    assert!(check(written, at(written + SECOND)));
    assert!(!check(written, at(written + 3 * SECOND)));
}

#[test]
fn unusual_numbers_survive() {
    let (_dir, _, mut index) = create();
    let entry = DiskEntry {
        path: path("a.md"),
        spelling: "a.md".into(),
        // Two devices wrote the same.
        versions: [0xff, 0].map(|byte| VersionId(Hash([byte; 32]))).into(),
        stamp: Stamp {
            size: u64::MAX,
            mtime_ns: i64::MIN,
            inode: u64::MAX - 1,
            exec: true,
        },
        read_ns: i64::MAX,
    };
    index.set_disk(std::slice::from_ref(&entry)).unwrap();
    assert_eq!(index.disk().unwrap(), [entry]);
    let missing = OpId(Hash([0; 32]));
    assert!(index.load().unwrap().op(&missing).is_none());
}

/// Target T6 in docs/PLAN.md, as far as the index goes: what a restart costs when nothing changed.
///
/// `cargo test -p mylla --test index -- --ignored --nocapture`
#[test]
#[ignore = "a measurement"]
fn warm_start_with_10_000_files() {
    const FILES: usize = 10_000;
    let (dir, db, mut index) = create();
    let root = dir.path().join("folder");
    let mut state = index.load().unwrap();
    let (mut ops, mut entries) = (Vec::new(), Vec::new());
    for i in 0..FILES {
        let name = format!("{}/{i}.md", i % 100);
        ops.push(write(&mut state, &key(0), &name, &name));
        let versions = vec![state.heads(&path(&name))[0].id];
        entries.push(DiskEntry {
            versions,
            ..tracked(&root, &name)
        });
    }
    let time = |what: &str, run: &mut dyn FnMut()| {
        let start = std::time::Instant::now();
        run();
        println!("{what}: {:?}", start.elapsed());
        start.elapsed()
    };
    time("add all ops", &mut || index.append(&ops).unwrap());
    time("remember all files", &mut || {
        index.set_disk(&entries).unwrap()
    });
    let one = write(&mut state, &key(0), "one.md", "1");
    time("add one op", &mut || {
        index.append(std::slice::from_ref(&one)).unwrap()
    });
    time("work out the tree", &mut || {
        assert_eq!(state.tree().len(), FILES + 1)
    });
    drop(index);

    let warm = time("warm start", &mut || {
        let index = Index::open(&db).unwrap();
        assert_eq!(index.load().unwrap().tree(), state.tree());
        assert_eq!(index.may_have_changed(&root).unwrap(), []);
    });
    assert!(warm < Duration::from_secs(5));
}
