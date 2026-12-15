//! Folders in real directories, on devices that share them over this machine only.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::Write,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use mylla::{
    config::Config,
    fs::{MAX_RULES, Mount, MountError, Options, Problem, Status},
    index::{Index, IndexError},
    store::{ContentStore, IrohStore},
    sync::{Folder, Node},
};
use mylla_core::{
    chunk::MAX_FILE,
    id::Hash,
    member::{Member, MemberSet, Role},
    op::{DeviceKey, Genesis, Op, OpKind, Precision},
};
use tempfile::TempDir;
use tokio::time::sleep;

fn key(n: u8) -> DeviceKey {
    DeviceKey::from_bytes(&Hash::of(&[n]).0)
}

fn genesis() -> Genesis {
    Genesis {
        v: 1,
        owner: key(0).id(),
        name: "notes".into(),
        nonce: [0; 16],
    }
}

fn members(devices: &[u8]) -> MemberSet {
    let mut members = MemberSet::new(&genesis());
    for n in devices {
        let member = Member {
            role: Role::Writer,
            person: format!("person{n}"),
            agent: format!("agent{n}"),
        };
        members.bind(key(*n).id(), member);
    }
    members
}

/// On a real disk. In many places, `/tmp` is in memory and small.
fn tempdir() -> TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

/// Waits until something is true.
#[track_caller]
fn until<F: Future<Output = bool>>(
    what: &str,
    mut check: impl FnMut() -> F,
) -> impl Future<Output = ()> {
    let caller = std::panic::Location::caller();
    async move {
        let start = Instant::now();
        while !check().await {
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "{caller}: never {what}"
            );
            sleep(Duration::from_millis(5)).await;
        }
    }
}

struct Device {
    dir: TempDir,
    node: Node,
    folder: Folder,
    store: Arc<IrohStore>,
    mount: Option<Mount>,
}

impl Device {
    /// A device that is a member of the folder "notes" with these others, and has none of its files
    /// yet.
    async fn new(n: u8, others: &[u8]) -> Self {
        let dir = tempdir();
        drop(Index::create(&dir.path().join("index.db"), &genesis()).unwrap());
        fs::create_dir(dir.path().join("files")).unwrap();
        let device = Self::open(n, dir).await;
        device.folder.add_members(members(others)).await.unwrap();
        device
    }

    async fn open(n: u8, dir: TempDir) -> Self {
        let node = Node::start(key(n), &Config::local()).await.unwrap();
        let start = Instant::now();
        let index = loop {
            match Index::open(&dir.path().join("index.db")) {
                Err(IndexError::InUse) if start.elapsed() < Duration::from_secs(10) => {
                    sleep(Duration::from_millis(10)).await;
                }
                index => break index.unwrap(),
            }
        };
        let store = Arc::new(IrohStore::open(&dir.path().join("blobs")).await.unwrap());
        let folder = node.open_folder(index, store.clone()).await.unwrap();
        Self {
            dir,
            node,
            folder,
            store,
            mount: None,
        }
    }

    /// Two devices that know each other, with their files in directories.
    async fn pair() -> (Self, Self) {
        let (mut a, mut b) = (Self::new(0, &[0, 1]).await, Self::new(1, &[0, 1]).await);
        a.knows(&b);
        b.knows(&a);
        a.mount().await;
        b.mount().await;
        (a, b)
    }

    fn knows(&self, other: &Self) {
        self.node.add_address(other.node.address());
    }

    fn files(&self) -> PathBuf {
        self.dir.path().join("files")
    }

    fn at(&self, name: &str) -> PathBuf {
        self.files().join(name)
    }

    async fn mount(&mut self) {
        let files = self.files();
        let mount = Mount::open(&self.folder, &files, Options::default());
        self.mount = Some(mount.await.unwrap());
        until("ready", async || self.status().is_ready).await;
    }

    async fn unmount(&mut self) {
        self.mount.take().unwrap().close().await;
    }

    fn status(&self) -> Status {
        self.mount.as_ref().unwrap().status().borrow().clone()
    }

    fn write(&self, name: &str, text: &str) {
        let path = self.at(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    fn read(&self, name: &str) -> Option<String> {
        fs::read_to_string(self.at(name)).ok()
    }

    /// All files on disk, temporary ones as well.
    fn contents(&self) -> BTreeMap<String, String> {
        fn walk(root: &Path, dir: &Path, all: &mut BTreeMap<String, String>) {
            for entry in fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(root, &path, all);
                } else {
                    let name = path.strip_prefix(root).unwrap().to_str().unwrap();
                    all.insert(name.into(), fs::read_to_string(&path).unwrap_or_default());
                }
            }
        }
        let mut all = BTreeMap::new();
        walk(&self.files(), &self.files(), &mut all);
        all
    }

    async fn ops(&self) -> Vec<Op> {
        let ops = self.folder.view(|engine| engine.store().all().unwrap());
        let ops = ops.await.unwrap().into_iter();
        ops.map(|op| op.read().unwrap()).collect()
    }

    async fn close(mut self) -> TempDir {
        if self.mount.is_some() {
            self.unmount().await;
        }
        self.node.close().await;
        self.store.close().await.unwrap();
        self.dir
    }
}

/// Waits until both have the same files, and nothing temporary.
async fn same(a: &Device, b: &Device) -> BTreeMap<String, String> {
    until("the same", async || {
        let (one, other) = (a.contents(), b.contents());
        let is_temp = |name: &String| name.contains(".mylla~");
        one == other && !one.keys().any(is_temp)
    })
    .await;
    a.contents()
}

fn paths(op: &Op) -> Vec<String> {
    match &op.kind {
        OpKind::Put { path, .. } | OpKind::Delete { path } | OpKind::Merge { path, .. } => {
            vec![path.as_str().into()]
        }
        OpKind::Move { from, to, .. } => vec![from.as_str().into(), to.as_str().into()],
        _ => Vec::new(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_file_shows_up_on_the_other_device_and_comes_back_as_nothing() {
    let (a, b) = Device::pair().await;
    a.write("notes/today.md", "milk\n");
    until("there", async || b.read("notes/today.md").is_some()).await;
    assert_eq!(b.read("notes/today.md").unwrap(), "milk\n");
    let ops = a.ops().await;
    assert_eq!(ops.len(), 1);
    let op = &ops[0];
    assert_eq!(op.writer, key(0).id());
    assert_eq!(op.author.agent, "agent0");
    assert_eq!(op.author.client.as_deref(), Some("watcher"));
    assert_eq!(op.precision, Precision::BestEffort);

    // Nothing that was written for another device becomes a version again.
    b.write("notes/today.md", "milk\neggs\n");
    until("back", async || {
        a.read("notes/today.md").unwrap() == "milk\neggs\n"
    })
    .await;
    same(&a, &b).await;
    sleep(Duration::from_secs(2)).await;
    assert_eq!(a.ops().await.len(), 2);
    assert_eq!(b.ops().await.len(), 2);
    a.close().await;
    b.close().await;
}

/// The main case of section 4.4 in docs/SPEC.md: two devices are offline, both change the same files,
/// and then they meet again.
#[tokio::test(flavor = "multi_thread")]
async fn both_change_files_while_offline_and_then_meet() {
    let (a, b) = Device::pair().await;
    let text = |first: &str, last: &str| format!("{first}\ntwo\nthree\nfour\n{last}\n");
    a.write("notes.md", &text("one", "five"));
    a.write("same line.md", "hello\n");
    a.write("deleted.md", "old\n");
    let synced = same(&a, &b).await;
    assert_eq!(synced.len(), 3);
    let (a_dir, b_dir) = (a.close().await, b.close().await);

    let files = |dir: &TempDir, name: &str| dir.path().join("files").join(name);
    let write = |dir: &TempDir, name: &str, text: &str| fs::write(files(dir, name), text).unwrap();
    write(&a_dir, "notes.md", &text("ONE", "five"));
    write(&b_dir, "notes.md", &text("one", "FIVE"));
    write(&a_dir, "same line.md", "hello from a\n");
    write(&b_dir, "same line.md", "hello from b\n");
    fs::remove_file(files(&a_dir, "deleted.md")).unwrap();
    write(&b_dir, "deleted.md", "old, and then edited\n");

    let (mut a, mut b) = (Device::open(0, a_dir).await, Device::open(1, b_dir).await);
    a.mount().await;
    b.mount().await;
    // Each makes its versions on its own.
    until("written", async || a.ops().await.len() == 6).await;
    until("written", async || b.ops().await.len() == 6).await;
    a.knows(&b);
    b.knows(&a);

    let files = same(&a, &b).await;
    let names: Vec<_> = files.keys().map(String::as_str).collect();
    assert_eq!(names.len(), 4, "{files:?}");
    // The changes do not touch the same lines.
    assert_eq!(files["notes.md"], text("ONE", "FIVE"));
    // A delete cannot be merged with an edit either. Whichever wins, the edit stays.
    let edited = files
        .iter()
        .find(|(_, text)| *text == "old, and then edited\n");
    let (edited, _) = edited.expect("the edit is kept");
    assert!(edited == "deleted.md" || edited.starts_with("deleted.conflict-agent1-"));
    // Both stay, and the copy has the name of the agent that wrote it.
    let copy = names
        .iter()
        .find(|name| name.starts_with("same line.conflict-agent"));
    let copy = copy.expect("a conflict copy");
    assert!(copy.ends_with(".md"));
    let texts: BTreeSet<&str> = [&*files["same line.md"], &*files[*copy]].into();
    assert_eq!(
        texts,
        ["hello from a\n", "hello from b\n"]
            .iter()
            .copied()
            .collect()
    );
    // Both may merge at the same moment. Then they make the same version.
    let merges = a.ops().await.into_iter().filter_map(|op| match op.kind {
        OpKind::Merge { path, content } => Some((path, content)),
        _ => None,
    });
    let merges: Vec<_> = merges.collect();
    assert!(!merges.is_empty(), "one of them merged");
    assert!(merges.iter().all(|merge| *merge == merges[0]), "{merges:?}");

    // Someone settles a conflict by deleting the copy.
    fs::remove_file(b.at(copy)).unwrap();
    until("settled", async || !a.at(copy).exists()).await;
    assert_eq!(same(&a, &b).await.len(), 3);
    a.close().await;
    b.close().await;
}

/// Two agents that note what they did in the same file, at the same moment.
#[tokio::test(flavor = "multi_thread")]
async fn two_agents_add_to_one_note() {
    let (a, b) = Device::pair().await;
    a.write("log.md", "# Log\n");
    until("there", async || b.read("log.md").is_some()).await;
    a.write("log.md", "# Log\n- a did this\n");
    b.write("log.md", "# Log\n- b did that\n");
    let files = same(&a, &b).await;
    let log = &files["log.md"];
    assert!(
        log.contains("- a did this\n") && log.contains("- b did that\n"),
        "{log}"
    );
    assert_eq!(files.len(), 1);
    a.close().await;
    b.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_saved_while_it_is_replaced_is_kept() {
    let (a, b) = Device::pair().await;
    a.write("notes.md", "one\ntwo\nthree\n");
    until("there", async || b.read("notes.md").is_some()).await;
    // An editor that has the file open, and saves it into the same file.
    let mut open = File::options().append(true).open(b.at("notes.md")).unwrap();
    a.write("notes.md", "ONE\ntwo\nthree\n");
    until("replaced", async || {
        b.read("notes.md").unwrap().starts_with("ONE")
    })
    .await;
    open.write_all(b"saved too late\n").unwrap();
    drop(open);
    let files = same(&a, &b).await;
    assert_eq!(files["notes.md"], "ONE\ntwo\nthree\nsaved too late\n");
    a.close().await;
    b.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_directory_that_is_moved_moves() {
    let (a, b) = Device::pair().await;
    a.write("old/1.md", "1");
    a.write("old/sub/2.md", "2");
    same(&a, &b).await;
    fs::rename(a.at("old"), a.at("new")).unwrap();
    until("moved", async || b.read("new/sub/2.md").is_some()).await;
    let files = same(&a, &b).await;
    let names: Vec<_> = files.keys().map(String::as_str).collect();
    assert_eq!(names, ["new/1.md", "new/sub/2.md"]);
    // After the files.
    until("empty directories gone", async || !b.at("old").exists()).await;
    let ops = a.ops().await;
    let moves = ops
        .iter()
        .filter(|op| matches!(op.kind, OpKind::Move { .. }));
    assert_eq!(moves.count(), 2);
    assert_eq!(ops.len(), 4);
    a.close().await;
    b.close().await;
}

/// It is read on its own, when it has been left alone for a moment.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_file_that_is_moved_is_one_move() {
    let (a, b) = Device::pair().await;
    let large: String = (0..300_000).map(|i| format!("{i:09}\n")).collect();
    a.write("large.txt", &large);
    until("there", async || b.read("large.txt").is_some()).await;
    fs::rename(a.at("large.txt"), a.at("moved.txt")).unwrap();
    until("moved", async || b.read("moved.txt").is_some()).await;
    let files = same(&a, &b).await;
    assert_eq!(files.keys().collect::<Vec<_>>(), ["moved.txt"]);
    assert_eq!(files["moved.txt"], large);
    let ops = a.ops().await;
    assert_eq!(ops.len(), 2);
    assert!(matches!(ops[1].kind, OpKind::Move { .. }));
    a.close().await;
    b.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn permissions_stay() {
    let (a, b) = Device::pair().await;
    a.write("run.sh", "echo hi\n");
    a.write("private.md", "mine\n");
    fs::set_permissions(a.at("run.sh"), fs::Permissions::from_mode(0o755)).unwrap();
    same(&a, &b).await;
    let mode = |path: PathBuf| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    until("executable", async || mode(b.at("run.sh")) & 0o100 != 0).await;

    fs::set_permissions(b.at("private.md"), fs::Permissions::from_mode(0o600)).unwrap();
    a.write("private.md", "still mine\n");
    until("changed", async || {
        b.read("private.md").unwrap() == "still mine\n"
    })
    .await;
    assert_eq!(mode(b.at("private.md")), 0o600);
    a.close().await;
    b.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn secrets_and_what_the_rules_say_stay_here() {
    let mut a = Device::new(0, &[0, 1]).await;
    a.mount().await;
    a.write(".myllaignore", "drafts/\n");
    for name in [
        ".env",
        "keys/server.pem",
        "node_modules/x.js",
        "target/a",
        ".DS_Store",
    ] {
        a.write(name, "secret");
    }
    a.write("drafts/a.md", "not yet");
    a.write("notes.md", "for everyone");
    until("written", async || a.ops().await.len() == 2).await;

    // A device that has drafts of its own when it joins.
    let mut b = Device::new(1, &[0, 1]).await;
    b.write("drafts/b.md", "not yet either");
    b.write(".env.local", "secret");
    a.knows(&b);
    b.knows(&a);
    b.mount().await;
    until("there", async || b.read("notes.md").is_some()).await;
    sleep(Duration::from_secs(1)).await;
    let names: BTreeSet<_> = b.ops().await.iter().flat_map(paths).collect();
    assert_eq!(names, [".myllaignore", "notes.md"].map(String::from).into());
    assert!(a.read("drafts/b.md").is_none());
    assert!(b.read("drafts/a.md").is_none());
    a.close().await;
    b.close().await;
}

/// Rules that would ignore everything but notes, `.myllaignore` with it. The rules still go to the
/// other device, and keep its private files there too.
#[tokio::test(flavor = "multi_thread")]
async fn rules_that_ignore_everything_still_sync_themselves() {
    let mut a = Device::new(0, &[0, 1]).await;
    a.mount().await;
    a.write("notes.md", "for everyone");
    until("written", async || a.ops().await.len() == 1).await;
    a.write(".myllaignore", "*\n!*.md\n");
    until("written", async || a.ops().await.len() == 2).await;
    a.write("private.txt", "mine");
    a.write(".myllaignore", "*\n!*.md\n# changed\n");
    until("written", async || a.ops().await.len() == 3).await;

    let mut b = Device::new(1, &[0, 1]).await;
    b.write("b-private.txt", "mine too");
    a.knows(&b);
    b.knows(&a);
    b.mount().await;
    until("there", async || b.read(".myllaignore").is_some()).await;
    until("there", async || b.read("notes.md").is_some()).await;
    sleep(Duration::from_secs(1)).await;
    for device in [&a, &b] {
        let names: BTreeSet<_> = device.ops().await.iter().flat_map(paths).collect();
        assert_eq!(names, [".myllaignore", "notes.md"].map(String::from).into());
    }
    assert!(a.read("b-private.txt").is_none());
    assert!(b.read("private.txt").is_none());
    a.close().await;
    b.close().await;
}

/// Only the first 64 KiB of the rules count, also for a device that has them from others. A line that
/// is cut off there does not count either: `later.md.bak` is not `later.md`.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_start_of_the_rules_counts() {
    let mut a = Device::new(0, &[0, 1]).await;
    a.mount().await;
    let comment = format!("#{}\n", "-".repeat(MAX_RULES as usize - 18));
    let rules = format!("drafts/\n{comment}later.md.bak\nnotes.md\n");
    assert!(rules[..MAX_RULES as usize].ends_with("\nlater.md"));
    a.write(".myllaignore", &rules);
    a.write("drafts/a.md", "not yet");
    a.write("notes.md", "for everyone");
    until("written", async || a.ops().await.len() == 2).await;

    let mut b = Device::new(1, &[0, 1]).await;
    b.write("drafts/b.md", "not yet either");
    a.knows(&b);
    b.knows(&a);
    b.mount().await;
    until("there", async || b.read("notes.md").is_some()).await;
    assert_eq!(b.status().bad_rules, Vec::<String>::new());
    b.write("later.md", "later");
    until("there", async || a.read("later.md").is_some()).await;
    a.write("later.md", "from a");
    until("there", async || b.read("later.md").unwrap() == "from a").await;
    let names: BTreeSet<_> = b.ops().await.iter().flat_map(paths).collect();
    let expected = [".myllaignore", "later.md", "notes.md"];
    assert_eq!(names, expected.map(String::from).into());
    a.close().await;
    b.close().await;
}

/// The rules are gone for a moment, as when a program saves them by moving the old file away first.
/// That is a deletion, and it reaches the other device as well. Meanwhile, the version before it
/// still counts on both.
#[tokio::test(flavor = "multi_thread")]
async fn rules_that_are_gone_for_a_moment_still_count() {
    let (a, b) = Device::pair().await;
    a.write(".myllaignore", "drafts/\n");
    until("there", async || b.read(".myllaignore").is_some()).await;
    a.write("drafts/a.md", "not yet");
    b.write("drafts/b.md", "not yet");
    sleep(Duration::from_millis(500)).await;
    fs::rename(a.at(".myllaignore"), a.at("rules.bak")).unwrap();
    until("gone", async || b.read(".myllaignore").is_none()).await;
    until("explained", async || b.status().bad_rules.len() == 1).await;
    sleep(Duration::from_millis(500)).await;
    fs::rename(a.at("rules.bak"), a.at(".myllaignore")).unwrap();
    until("back", async || b.read(".myllaignore").is_some()).await;
    until("explained", async || b.status().bad_rules.is_empty()).await;
    a.write("notes.md", "for everyone");
    until("there", async || b.read("notes.md").is_some()).await;
    sleep(Duration::from_millis(500)).await;
    for device in [&a, &b] {
        let names: BTreeSet<_> = device.ops().await.iter().flat_map(paths).collect();
        let expected = [".myllaignore", "notes.md", "rules.bak"];
        assert_eq!(names, expected.map(String::from).into());
    }
    a.close().await;
    b.close().await;
}

/// On Linux, two files can have names that differ only in their Unicode form, which are one name in
/// a folder. Only the one in the usual form (NFC) counts. Otherwise each look would take the other
/// one for a change.
#[tokio::test(flavor = "multi_thread")]
async fn names_in_two_unicode_forms() {
    let (nfc, nfd) = ("caf\u{e9}.md", "cafe\u{301}.md");
    let (a, b) = Device::pair().await;
    a.write(nfd, "decomposed");
    until("there", async || b.read(nfc).is_some()).await;
    a.write(nfc, "composed");
    until("written", async || b.read(nfc).unwrap() == "composed").await;
    // Saved again.
    a.write(nfd, "decomposed, again");
    until("skipped", async || a.status().skipped.contains_key(nfd)).await;
    a.write("other.md", "other");
    until("there", async || b.read("other.md").is_some()).await;
    sleep(Duration::from_millis(500)).await;
    assert_eq!(b.read(nfc).unwrap(), "composed");
    assert_eq!(a.ops().await.len(), 3);
    a.close().await;
    b.close().await;
}

/// Two names of one large file are both read in one look.
#[tokio::test(flavor = "multi_thread")]
async fn large_files_with_two_names() {
    let mut a = Device::new(0, &[0]).await;
    let large: String = (0..200_000).map(|i| format!("{i:09}\n")).collect();
    a.write("large.txt", &large);
    let old = std::time::SystemTime::now() - Duration::from_secs(10);
    File::options()
        .write(true)
        .open(a.at("large.txt"))
        .unwrap()
        .set_modified(old)
        .unwrap();
    fs::hard_link(a.at("large.txt"), a.at("link.txt")).unwrap();
    a.mount().await;
    let start = Instant::now();
    until("written", async || a.ops().await.len() == 2).await;
    assert!(start.elapsed() < Duration::from_secs(10));
    a.close().await;
}

/// Two devices add a rule each at the same time. Such changes are not merged, and only one of them
/// is shown as the rules. All of them count until someone settles it, or a device would publish what
/// its own rule kept out.
#[tokio::test(flavor = "multi_thread")]
async fn rules_that_were_changed_at_the_same_time_all_count() {
    let (a, b) = Device::pair().await;
    a.write(".myllaignore", "# rules\n");
    until("there", async || b.read(".myllaignore").is_some()).await;
    let (a_dir, b_dir) = (a.close().await, b.close().await);

    let (mut a, mut b) = (Device::open(0, a_dir).await, Device::open(1, b_dir).await);
    a.mount().await;
    b.mount().await;
    for (device, name) in [(&a, "mine-a"), (&b, "mine-b")] {
        device.write(".myllaignore", &format!("# rules\n{name}/\n"));
        until("written", async || device.ops().await.len() == 2).await;
        device.write(&format!("{name}/secret.md"), "mine");
    }
    a.knows(&b);
    b.knows(&a);
    for device in [&a, &b] {
        until("shown", async || {
            let names = device.contents().into_keys();
            names
                .filter(|name| name.starts_with(".myllaignore"))
                .count()
                == 2
        })
        .await;
    }
    sleep(Duration::from_secs(2)).await;
    for device in [&a, &b] {
        let names: BTreeSet<_> = device.ops().await.iter().flat_map(paths).collect();
        assert_eq!(names, [".myllaignore"].map(String::from).into());
    }
    assert!(a.read("mine-b/secret.md").is_none());
    assert!(b.read("mine-a/secret.md").is_none());
    a.close().await;
    b.close().await;
}

/// Someone has made a directory with the name of the rules. Then there are none.
#[tokio::test(flavor = "multi_thread")]
async fn rules_that_are_not_a_file() {
    let (a, b) = Device::pair().await;
    a.write(".myllaignore/a.md", "a");
    a.write("notes.md", "notes");
    until("there", async || b.read(".myllaignore/a.md").is_some()).await;
    until("there", async || b.read("notes.md").is_some()).await;
    b.write("later.md", "later");
    until("there", async || a.read("later.md").is_some()).await;
    for device in [&a, &b] {
        let problem = ".myllaignore is not a file";
        until("shown", async || device.status().bad_rules == [problem]).await;
    }
    a.close().await;
    b.close().await;
}

/// A device that joins with files of its own waits for the folder's rules, also while nobody is there
/// to give them.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_joins_alone_waits_for_the_rules() {
    let mut a = Device::new(0, &[0, 1]).await;
    a.mount().await;
    a.write(".myllaignore", "drafts/\n");
    a.write("notes.md", "for everyone");
    until("written", async || a.ops().await.len() == 2).await;

    let mut b = Device::new(1, &[0, 1]).await;
    b.write("drafts/b.md", "not yet");
    b.write("mine.md", "mine");
    let mount = Mount::open(&b.folder, &b.files(), Options::default()).await;
    b.mount = Some(mount.unwrap());
    // Longer than a first write waits for others here.
    sleep(Duration::from_secs(4)).await;
    let status = b.status();
    assert!(status.is_waiting && !status.is_ready, "{status:?}");
    assert_eq!(b.ops().await.len(), 0);

    a.knows(&b);
    b.knows(&a);
    until("ready", async || b.status().is_ready).await;
    until("there", async || a.read("mine.md").is_some()).await;
    assert!(!b.status().is_waiting);
    let names: BTreeSet<_> = b.ops().await.iter().flat_map(paths).collect();
    let expected = [".myllaignore", "mine.md", "notes.md"];
    assert_eq!(names, expected.map(String::from).into());
    assert!(a.read("drafts/b.md").is_none());
    a.close().await;
    b.close().await;
}

/// Nothing outside of the folder's directory is read or written (decision D12).
#[tokio::test(flavor = "multi_thread")]
async fn a_link_leads_nowhere() {
    let (a, b) = Device::pair().await;
    let outside = tempdir();
    fs::write(outside.path().join("secret"), "secret").unwrap();
    symlink(outside.path(), b.at("linked")).unwrap();
    symlink(outside.path().join("secret"), b.at("secret")).unwrap();
    a.write("linked/new.md", "from a");
    a.write("other.md", "from a");
    until("there", async || b.read("other.md").is_some()).await;
    until("blocked", async || {
        b.status().blocked.contains_key("linked/new.md")
    })
    .await;
    let status = b.status();
    assert_eq!(status.skipped.get("linked"), Some(&Problem::Link));
    assert_eq!(status.skipped.get("secret"), Some(&Problem::Link));
    let outside: Vec<_> = fs::read_dir(outside.path()).unwrap().collect();
    assert_eq!(outside.len(), 1);
    let names: BTreeSet<_> = a.ops().await.iter().flat_map(paths).collect();
    assert_eq!(
        names,
        ["linked/new.md", "other.md"].map(String::from).into()
    );
    a.close().await;
    b.close().await;
}

/// All files would look as if someone had deleted them.
#[tokio::test(flavor = "multi_thread")]
async fn another_directory_is_not_taken_for_the_old_one() {
    let mut a = Device::new(0, &[0]).await;
    a.mount().await;
    a.write("a.md", "a");
    until("written", async || a.ops().await.len() == 1).await;
    let other = Mount::open(&a.folder, &a.files(), Options::default()).await;
    assert!(matches!(other, Err(MountError::InUse)));
    a.unmount().await;

    let moved = a.dir.path().join("moved");
    fs::create_dir(&moved).unwrap();
    let mount = Mount::open(&a.folder, &moved, Options::default()).await;
    assert!(matches!(mount, Err(MountError::OtherDirectory)));
    let options = Options { has_moved: true };
    let mount = Mount::open(&a.folder, &moved, options).await.unwrap();
    until("back", async || moved.join("a.md").exists()).await;
    mount.close().await;
    assert_eq!(a.ops().await.len(), 1);
    a.close().await;
}

/// What a crash leaves behind goes, unless it may be all that is left of someone's change
/// (decision D3).
#[tokio::test(flavor = "multi_thread")]
async fn temporary_files_go_if_nothing_is_lost() {
    let mut a = Device::new(0, &[0]).await;
    a.mount().await;
    a.write("a.md", "known");
    until("written", async || a.ops().await.len() == 1).await;
    a.unmount().await;
    a.write(".mylla~1", "known");
    a.write("sub/.mylla~2", "nobody knows this");
    a.write(".mylla~new-3", "half of someth");
    a.mount().await;
    let names: Vec<_> = a.contents().into_keys().collect();
    assert_eq!(names, ["a.md", "sub/.mylla~2"]);
    let left_over = a.status().left_over;
    assert_eq!(left_over.get("sub/.mylla~2"), Some(&Problem::LeftOver));
    assert_eq!(a.ops().await.len(), 1);
    a.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_too_large_stays_here() {
    let mut a = Device::new(0, &[0]).await;
    // It takes no room on most file systems.
    File::create(a.at("huge.bin"))
        .unwrap()
        .set_len(MAX_FILE + 1)
        .unwrap();
    a.write("small.md", "small");
    a.mount().await;
    until("written", async || a.ops().await.len() == 1).await;
    let skipped = a.status().skipped;
    assert_eq!(skipped.get("huge.bin"), Some(&Problem::TooLarge(MAX_FILE)));
    // Before anything of it was stored.
    assert!(a.store.size().await.unwrap() < 1024 * 1024);
    a.close().await;
}

/// Target T1 in docs/PLAN.md.
///
/// `cargo test -p mylla --test fs -- --ignored --nocapture one_hundred`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn one_hundred_saves_of_4_kib() {
    let (a, b) = Device::pair().await;
    let mut times = Vec::new();
    for i in 0..100 {
        let name = format!("{}/{i}.md", i % 10);
        let text = format!("{i:04096}");
        let start = Instant::now();
        a.write(&name, &text);
        until("there", async || b.read(&name).is_some_and(|it| it == text)).await;
        times.push(start.elapsed());
    }
    times.sort();
    let (p50, p95) = (times[49], times[94]);
    println!("p50 {p50:?}, p95 {p95:?}, most {:?}", times[99]);
    assert!(p50 < Duration::from_secs(1));
    a.close().await;
    b.close().await;
}

/// Target T6 in docs/PLAN.md.
///
/// `cargo test -p mylla --test fs -- --ignored --nocapture warm_start`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn warm_start_with_10_000_files() {
    let mut a = Device::new(0, &[0]).await;
    for i in 0..10_000 {
        a.write(&format!("{}/{i}.md", i % 100), &i.to_string());
    }
    let start = Instant::now();
    a.mount().await;
    until("written", async || a.ops().await.len() == 10_000).await;
    println!("first start: {:?}", start.elapsed());
    let dir = a.close().await;

    let start = Instant::now();
    let mut a = Device::open(0, dir).await;
    a.mount().await;
    let warm = start.elapsed();
    println!("warm start: {warm:?}");
    assert_eq!(a.ops().await.len(), 10_000);
    assert!(warm < Duration::from_secs(5));
    a.close().await;
}
