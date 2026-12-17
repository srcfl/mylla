//! The agent API over its socket, with daemons in this process and channels in a directory.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use mylla::{
    api::{
        self, Client,
        types::{
            BlameRequest, Caller, DiffRequest, GitExportReply, GitExportRequest, JoinRequest,
            LeaseRequest, Outcome, PurgeRequest, ReadRequest, ReleaseRequest, RestoreRequest,
            ShareRequest, Target, WriteRequest,
        },
    },
    daemon::{Daemon, Options, SOCKET, StartError},
    identity,
    myllra::{Identity, Local, Message, Myllra, MyllraError, record::Record},
};
use mylla_core::{
    id::{DeviceId, OpId},
    member::Role,
    op::Tip,
};
use tempfile::TempDir;
use tokio::{task::JoinHandle, time::sleep};
use tokio_util::sync::CancellationToken;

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
            sleep(Duration::from_millis(20)).await;
        }
    }
}

struct Device {
    dir: TempDir,
    daemon: Daemon,
    client: Client,
    stop: CancellationToken,
    served: JoinHandle<()>,
    files: PathBuf,
}

/// Starts a daemon in a home that another one may have just left. A program that another test
/// starts meanwhile has a copy of the home's lock until it runs.
async fn start_again(home: &Path, options: Options) -> Result<Daemon, StartError> {
    let mut tries = 0..100;
    loop {
        match Daemon::start(home, options.clone()).await {
            Err(StartError::Running(_)) if tries.next().is_some() => {
                sleep(Duration::from_millis(50)).await;
            }
            started => return started,
        }
    }
}

impl Device {
    /// A daemon whose channels are in `channels`, or that has no Myllra.
    async fn start(name: &str, channels: Option<&Path>) -> Self {
        let myllra = channels.map(|channels| Arc::new(local(channels, name)) as Arc<dyn Myllra>);
        let options = Options {
            myllra,
            ..Options::default()
        };
        Self::start_with(options).await
    }

    async fn start_with(options: Options) -> Self {
        Self::start_with_config(options, "").await
    }

    /// With more lines in the config.
    async fn start_with_config(options: Options, more: &str) -> Self {
        let dir = tempdir();
        let home = dir.path().join("home");
        fs::create_dir(&home).unwrap();
        let config = format!(
            "relay = \"off\"\nlookup = \"off\"\nlisten = \"127.0.0.1:0\"\n\
             poll_secs = 1\nsummary_secs = 1\nmyllra = \"off\"\n{more}"
        );
        fs::write(home.join("config.toml"), config).unwrap();
        fs::create_dir(dir.path().join("files")).unwrap();
        Self::start_in(dir, options).await
    }

    /// In a home that is there already.
    async fn start_in(dir: TempDir, options: Options) -> Self {
        let home = dir.path().join("home");
        let daemon = start_again(&home, options).await.unwrap();
        let stop = CancellationToken::new();
        let socket = home.join(SOCKET);
        let served = tokio::spawn({
            let (daemon, socket, stop) = (daemon.clone(), socket.clone(), stop.clone());
            async move { api::serve(daemon, &socket, stop).await.unwrap() }
        });
        let client = Client::new(&socket).unwrap();
        until("answers", || async { client.status().await.is_ok() }).await;
        let files = dir.path().join("files").canonicalize().unwrap();
        Self {
            dir,
            daemon,
            client,
            stop,
            served,
            files,
        }
    }

    fn home(&self) -> PathBuf {
        self.dir.path().join("home")
    }

    /// How far this device has read the channel of a folder.
    fn cursor(&self, folder: &str) -> Option<i64> {
        let meta = self.home().join("folders").join(folder).join("folder.toml");
        let meta = fs::read_to_string(meta).ok()?;
        let line = meta.lines().find_map(|line| line.strip_prefix("cursor = "));
        line?.parse().ok()
    }

    /// Waits until this device has read the channel of a folder up to message `id`.
    async fn has_read(&self, folder: &str, id: i64) {
        until("the channel is read", || async {
            self.cursor(folder).is_some_and(|cursor| cursor >= id)
        })
        .await;
    }

    async fn status_of_folder(&self) -> mylla::api::types::FolderStatus {
        let mut status = self.client.status().await.unwrap();
        status.folders.remove(0)
    }

    async fn share(&self, channel: Option<&str>) -> String {
        let request = ShareRequest {
            path: self.files.display().to_string(),
            channel: channel.map(Into::into),
        };
        self.client.share(&request).await.unwrap().ticket
    }

    /// Stops the daemon, and starts another one in the same home.
    async fn restart(self, options: Options) -> Self {
        self.stop.cancel();
        self.daemon.close().await;
        self.served.await.unwrap();
        // It holds the home until it goes.
        drop(self.daemon);
        Self::start_in(self.dir, options).await
    }

    async fn stop(self) {
        self.stop.cancel();
        self.daemon.close().await;
        drop(self.dir);
    }
}

/// The id of the last message in a channel.
fn last_message(channels: &Path, channel: &str) -> i64 {
    let posts = fs::read_to_string(channels.join(format!("{channel}.jsonl"))).unwrap_or_default();
    posts.lines().count() as i64
}

/// Channels in a directory, posting as `name`.
fn local(channels: &Path, name: &str) -> Local {
    let me = Identity {
        agent: format!("{name}-claude"),
        person: name.into(),
    };
    Local::new(channels, me).unwrap()
}

/// A Myllra that cannot say who we are the first few times.
struct Unsure {
    local: Local,
    failures: Mutex<usize>,
}

#[async_trait::async_trait]
impl Myllra for Unsure {
    async fn me(&self) -> Result<Identity, MyllraError> {
        let failed = {
            let mut left = self.failures.lock().unwrap();
            let failed = *left > 0;
            *left = left.saturating_sub(1);
            failed
        };
        match failed {
            true => Err(MyllraError::Network("down for now".into())),
            false => self.local.me().await,
        }
    }

    async fn post(&self, channel: &str, text: &str, client_id: &str) -> Result<i64, MyllraError> {
        self.local.post(channel, text, client_id).await
    }

    async fn read(&self, channel: &str, after: Option<i64>) -> Result<Vec<Message>, MyllraError> {
        self.local.read(channel, after).await
    }
}

/// A Myllra that refuses summaries for as long as `refuse` is set, as it does text that looks
/// like a secret to it.
struct Picky {
    local: Local,
    refuse: Mutex<bool>,
}

#[async_trait::async_trait]
impl Myllra for Picky {
    async fn me(&self) -> Result<Identity, MyllraError> {
        self.local.me().await
    }

    async fn post(&self, channel: &str, text: &str, client_id: &str) -> Result<i64, MyllraError> {
        if *self.refuse.lock().unwrap() && client_id.starts_with("mylla-summary-") {
            return Err(MyllraError::SecretInText("a shape".into()));
        }
        self.local.post(channel, text, client_id).await
    }

    async fn read(&self, channel: &str, after: Option<i64>) -> Result<Vec<Message>, MyllraError> {
        self.local.read(channel, after).await
    }
}

fn target(path: &str) -> Target {
    Target {
        folder: None,
        path: path.into(),
    }
}

fn caller(session: &str) -> Caller {
    Caller {
        session: Some(session.into()),
        client: Some("test".into()),
    }
}

fn write(path: &str, content: &str, session: &str) -> WriteRequest {
    WriteRequest {
        target: target(path),
        caller: caller(session),
        content: Some(content.into()),
        encoding: Default::default(),
        why: None,
        reference: None,
        base: None,
        force: false,
    }
}

fn read(path: &str, session: &str) -> ReadRequest {
    ReadRequest {
        target: target(path),
        caller: caller(session),
    }
}

async fn content(client: &Client, path: &str) -> Option<String> {
    client
        .read(&read(path, "look"))
        .await
        .ok()
        .map(|r| r.content)
}

/// Spec story S1 and S2: one device shares a folder in a channel, another joins with the ticket,
/// and what an agent writes on one is on the other, on disk too, with who wrote it and why.
#[tokio::test(flavor = "multi_thread")]
async fn two_daemons_share_a_folder_through_a_channel() {
    let channels = tempdir();
    let a = Device::start("alice", Some(channels.path())).await;
    let b = Device::start("bob", Some(channels.path())).await;

    let request = ShareRequest {
        path: a.files.display().to_string(),
        channel: Some("team".into()),
    };
    let shared = a.client.share(&request).await.unwrap();
    assert!(shared.posted);
    let posts = fs::read_to_string(channels.path().join("team.jsonl")).unwrap();
    assert!(posts.contains(&shared.ticket));
    // Sharing again gives the ticket again.
    let again = a.client.share(&request).await.unwrap();
    assert_eq!(again.folder, shared.folder);

    let join = JoinRequest {
        ticket: shared.ticket.clone(),
        path: Some(b.files.display().to_string()),
        existing: false,
    };
    let joined = b.client.join(&join).await.unwrap();
    assert_eq!(joined.folder, shared.folder);
    let error = b.client.join(&join).await.unwrap_err();
    assert_eq!(error.code(), "conflict");

    // Both read the bindings in the channel, and connect.
    until("bob is a member at alice's", || async {
        let status = a.client.status().await.unwrap();
        let members = &status.folders[0].members;
        members
            .iter()
            .any(|m| m.agent == "bob-claude" && m.connected)
    })
    .await;
    let status = b.client.status().await.unwrap();
    let alice = status.folders[0]
        .members
        .iter()
        .find(|m| m.agent == "alice-claude");
    assert_eq!(alice.unwrap().person, "alice");

    let mut first = write("notes.md", "hello\n", "s1");
    first.why = Some("start the notes".into());
    first.reference = Some("412".into());
    let written = a.client.write(&first).await.unwrap();
    assert_eq!(written.outcome, Outcome::Written);

    until("the note is on bob's device", || async {
        content(&b.client, "notes.md").await.as_deref() == Some("hello\n")
    })
    .await;
    until("the note is on bob's disk", || async {
        fs::read_to_string(b.files.join("notes.md")).ok().as_deref() == Some("hello\n")
    })
    .await;
    let entry = b.client.why(&target("notes.md")).await.unwrap();
    assert_eq!(
        (entry.agent.as_str(), entry.person.as_str()),
        ("alice-claude", "alice")
    );
    assert_eq!(entry.session.as_deref(), Some("s1"));
    assert_eq!(entry.why.as_deref(), Some("start the notes"));
    assert_eq!(entry.reference.as_deref(), Some("412"));
    assert_eq!(entry.precision, "exact");
    assert!(entry.verified && entry.counts);

    // A file saved on bob's disk comes back to alice, as bob's.
    fs::write(b.files.join("from-bob.md"), "saved by hand\n").unwrap();
    until("bob's file is at alice's", || async {
        content(&a.client, "from-bob.md").await.as_deref() == Some("saved by hand\n")
    })
    .await;
    let entry = a.client.why(&target("from-bob.md")).await.unwrap();
    assert_eq!(entry.agent, "bob-claude");
    assert_eq!(entry.precision, "best effort");
    assert!(entry.verified);

    // Bob watches, alice writes until he has seen one, since the watch may start after a write.
    let watch = {
        let client = b.client.clone();
        tokio::spawn(async move { client.watch(None, Duration::from_secs(60)).await })
    };
    for i in 0.. {
        if watch.is_finished() {
            break;
        }
        assert!(i < 100, "the watch saw nothing");
        let ping = write(&format!("@all-{i}-ä.md"), "ping\n", "s1");
        a.client.write(&ping).await.unwrap();
        sleep(Duration::from_millis(300)).await;
    }
    let events = watch.await.unwrap().unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.path.starts_with("@all-") && e.agent == "alice-claude"),
        "{events:?}"
    );

    // Alice's daemon tells the channel what she changed, without mentioning anyone.
    until("a summary is posted", || async {
        let posts = fs::read_to_string(channels.path().join("team.jsonl")).unwrap();
        posts.contains("mylla: files: alice-claude")
    })
    .await;
    let posts = fs::read_to_string(channels.path().join("team.jsonl")).unwrap();
    for line in posts.lines().filter(|line| line.contains("mylla: files:")) {
        assert!(!line.contains("@all"), "{line}");
    }

    // Their devices are bound to their names, so an export names them as they are.
    let exports = tempdir();
    let repo = exports.path().join("files.git");
    b.export(&repo, GitExportRequest::default()).await;
    let format = "--format=%an <%ae>|%s";
    let log = git(&repo, &["log", format, "mylla/files"]);
    let lines: Vec<_> = log.lines().collect();
    for line in [
        "alice-claude <alice-claude@mylla>|put notes.md: start the notes",
        "bob-claude <bob-claude@mylla>|put from-bob.md",
    ] {
        assert!(lines.contains(&line), "{log}");
    }
    let messages = git(&repo, &["log", "--format=%B", "mylla/files"]);
    assert!(!messages.contains("Mylla-Unverified"), "{messages}");

    a.stop().await;
    b.stop().await;
}

/// Decision D2: an agent that read an older version and writes later builds on what it read. Its
/// change and the one that came in between are merged, not overwritten.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_on_a_stale_read_is_merged() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    let base = "# Notes\n\nfirst\n\nend\n";
    a.client
        .write(&write("notes.md", base, "slow"))
        .await
        .unwrap();
    a.client.read(&read("notes.md", "slow")).await.unwrap();
    // Another session changes the file in the meantime.
    a.client.read(&read("notes.md", "fast")).await.unwrap();
    let fast = "# Notes\n\nfirst\n\nend\nfrom fast\n";
    let reply = a
        .client
        .write(&write("notes.md", fast, "fast"))
        .await
        .unwrap();
    assert_eq!(reply.outcome, Outcome::Written);
    // The slow one writes what it made of the old version.
    let slow = "# Notes\nfrom slow\n\nfirst\n\nend\n";
    let reply = a
        .client
        .write(&write("notes.md", slow, "slow"))
        .await
        .unwrap();
    assert_eq!(reply.outcome, Outcome::Merged, "{reply:?}");
    // The session builds on its own version next, so a later write is merged with the rest again.
    assert_eq!(reply.base, std::slice::from_ref(&reply.version));
    let merged = content(&a.client, "notes.md").await.unwrap();
    assert_eq!(merged, "# Notes\nfrom slow\n\nfirst\n\nend\nfrom fast\n");
    until("the merge is on disk", || async {
        fs::read_to_string(a.files.join("notes.md")).ok().as_deref() == Some(merged.as_str())
    })
    .await;
    a.stop().await;
}

/// A session that never read a file does not overwrite it: both are kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_blind_write_keeps_both_files() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    a.client
        .write(&write("plan.md", "one\n", "first"))
        .await
        .unwrap();
    let reply = a
        .client
        .write(&write("plan.md", "two\n", "second"))
        .await
        .unwrap();
    assert_eq!(reply.outcome, Outcome::Conflict, "{reply:?}");
    assert_eq!(reply.conflict_copies.len(), 1, "{reply:?}");
    let list = a.client.list(None, "").await.unwrap();
    let copy = list.files.iter().find(|f| f.conflict_of.is_some()).unwrap();
    assert_eq!(copy.conflict_of.as_deref(), Some("plan.md"));
    let mut both = [
        content(&a.client, "plan.md").await.unwrap(),
        content(&a.client, &copy.path).await.unwrap(),
    ];
    both.sort();
    assert_eq!(both, ["one\n", "two\n"]);

    // Writing the conflict copy after reading it settles nothing by itself, but it is a write
    // to the file that it is a copy of.
    a.client.read(&read(&copy.path, "second")).await.unwrap();
    let mut fix = write(&copy.path, "three\n", "second");
    fix.base = Some(copy.base.clone());
    let reply = a.client.write(&fix).await.unwrap();
    assert_eq!(reply.path, "plan.md");
    a.stop().await;
}

/// Every file in the list, with its content.
async fn files(client: &Client) -> std::collections::BTreeMap<String, String> {
    let mut files = std::collections::BTreeMap::new();
    for file in client.list(None, "").await.unwrap().files {
        let text = content(client, &file.path).await.unwrap();
        files.insert(file.path, text);
    }
    files
}

/// A session that finds a file deleted has seen the deletion, and not a change that is shown only
/// as a conflict copy under another name: its next write keeps that change (decision D2).
#[tokio::test(flavor = "multi_thread")]
async fn a_write_after_a_deletion_keeps_a_change_that_nobody_saw() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    a.client
        .write(&write("d.md", "base\n", "s0"))
        .await
        .unwrap();
    a.client.read(&read("d.md", "s1")).await.unwrap();
    a.client.read(&read("d.md", "s2")).await.unwrap();
    let edit = write("d.md", "base\nedit by s2\n", "s2");
    a.client.write(&edit).await.unwrap();
    let mut delete = write("d.md", "", "s1");
    delete.content = None;
    a.client.write(&delete).await.unwrap();
    let before = files(&a.client).await;
    assert_eq!(before.len(), 1, "{before:?}");
    assert!(!before.contains_key("d.md"), "{before:?}");

    let error = a.client.read(&read("d.md", "s3")).await.unwrap_err();
    assert_eq!(error.code(), "not_found", "{error}");
    let reply = a
        .client
        .write(&write("d.md", "new by s3\n", "s3"))
        .await
        .unwrap();
    assert_ne!(reply.outcome, Outcome::Written, "{reply:?}");
    let after = files(&a.client).await;
    assert!(
        after.values().any(|text| text.contains("edit by s2")),
        "{after:?}"
    );
    assert!(after["d.md"].contains("new by s3"), "{after:?}");
    a.stop().await;
}

/// Deleting a conflict copy through the API settles the conflict: the file next to it stays where
/// it is (decision D4), as when the copy is deleted on disk.
#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_conflict_copy_keeps_the_file() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    a.client
        .write(&write("p.md", "one\n", "first"))
        .await
        .unwrap();
    a.client
        .write(&write("p.md", "two\n", "second"))
        .await
        .unwrap();
    let before = files(&a.client).await;
    assert_eq!(before.len(), 2, "{before:?}");
    let copy = before.keys().find(|name| *name != "p.md").unwrap().clone();
    let kept = before["p.md"].clone();

    a.client.read(&read(&copy, "fixer")).await.unwrap();
    let mut delete = write(&copy, "", "fixer");
    delete.content = None;
    let reply = a.client.write(&delete).await.unwrap();
    assert_eq!(reply.outcome, Outcome::Written, "{reply:?}");
    assert_eq!(reply.path, "p.md");
    assert!(reply.conflict_copies.is_empty(), "{reply:?}");
    let after = files(&a.client).await;
    assert_eq!(after, [("p.md".to_owned(), kept.clone())].into());
    until("the copy is gone from disk", || async {
        let names: Vec<_> = fs::read_dir(&a.files).unwrap().flatten().collect();
        names.len() == 1 && fs::read_to_string(a.files.join("p.md")).ok() == Some(kept.clone())
    })
    .await;

    // A deletion with nothing to settle is one.
    a.client.read(&read("p.md", "fixer")).await.unwrap();
    let mut delete = write("p.md", "", "fixer");
    delete.content = None;
    let reply = a.client.write(&delete).await.unwrap();
    assert_eq!(reply.outcome, Outcome::Written, "{reply:?}");
    assert!(files(&a.client).await.is_empty());
    a.stop().await;
}

/// A restore without `base` replaces what the file shows, and not a version that is shown only as
/// a conflict copy (OPEN-QUESTIONS Q30). `log` gives the same as its `base`.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_keeps_a_conflict_copy() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    a.client.write(&write("r.md", "v1\n", "s")).await.unwrap();
    a.client.write(&write("r.md", "v2\n", "s")).await.unwrap();
    a.client
        .write(&write("r.md", "bob's work\n", "bob"))
        .await
        .unwrap();
    let before = files(&a.client).await;
    assert_eq!(before.len(), 2, "{before:?}");
    assert_eq!(before["r.md"], "bob's work\n");
    let log = a.client.log(&target("r.md")).await.unwrap();
    let shown = a.client.list(None, "").await.unwrap().files;
    let shown = shown.into_iter().find(|f| f.path == "r.md").unwrap();
    assert_eq!(log.base, shown.base);

    let restore = RestoreRequest {
        target: target("r.md"),
        caller: caller("s"),
        version: "v1".into(),
        why: None,
        base: None,
        force: false,
    };
    let reply = a.client.restore(&restore).await.unwrap();
    assert_eq!(reply.outcome, Outcome::Conflict, "{reply:?}");
    let after = files(&a.client).await;
    assert_eq!(after.len(), 2, "{after:?}");
    assert_eq!(after["r.md"], "v1\n");
    assert!(after.values().any(|text| text == "v2\n"), "{after:?}");
    a.stop().await;
}

/// Spec §4.7: secret-shaped text is refused unless forced, and the error never shows it.
#[tokio::test(flavor = "multi_thread")]
async fn secrets_are_refused_unless_forced() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    let secret = "token = ghp_abcdefghijklmnopqrstuvwxyz0123\n";
    let error = a
        .client
        .write(&write("env.md", secret, "s"))
        .await
        .unwrap_err();
    assert_eq!(error.code(), "secret_in_text");
    assert!(!error.to_string().contains("abcdefghij"), "{error}");
    let mut why = write("ok.md", "fine\n", "s");
    why.why = Some("rotated sk-ant-abcdefghijklmnopqrstuvwxyz".into());
    assert_eq!(
        a.client.write(&why).await.unwrap_err().code(),
        "secret_in_text"
    );
    assert!(content(&a.client, "env.md").await.is_none());

    let mut forced = write("env.md", secret, "s");
    forced.force = true;
    a.client.write(&forced).await.unwrap();
    assert_eq!(content(&a.client, "env.md").await.as_deref(), Some(secret));

    // The reason for a restore is kept in the history for good as well.
    a.client
        .write(&write("ok.md", "fine\n", "s"))
        .await
        .unwrap();
    a.client.write(&write("ok.md", "two\n", "s")).await.unwrap();
    let mut restore = RestoreRequest {
        target: target("ok.md"),
        caller: caller("s"),
        version: "v1".into(),
        why: Some("undo, token ghp_abcdefghijklmnopqrstuvwxyz0123".into()),
        base: None,
        force: false,
    };
    let error = a.client.restore(&restore).await.unwrap_err();
    assert_eq!(error.code(), "secret_in_text");
    assert!(!error.to_string().contains("abcdefghij"), "{error}");
    let log = a.client.log(&target("ok.md")).await.unwrap();
    assert_eq!(log.entries.len(), 2);
    restore.force = true;
    a.client.restore(&restore).await.unwrap();
    assert_eq!(content(&a.client, "ok.md").await.as_deref(), Some("fine\n"));
    a.stop().await;
}

/// Decision D2: callers that name no session could be anyone, so what one of them read is never
/// the base of another's write. A write without a base from them keeps both versions.
#[tokio::test(flavor = "multi_thread")]
async fn callers_without_a_session_do_not_build_on_each_others_reads() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    let anonymous = |path: &str| ReadRequest {
        target: target(path),
        caller: Caller::default(),
    };
    a.client
        .write(&write("m.md", "l1\nl2\nl3\n", "w"))
        .await
        .unwrap();
    a.client.read(&anonymous("m.md")).await.unwrap();
    a.client.read(&read("m.md", "w")).await.unwrap();
    a.client
        .write(&write("m.md", "l1\nCHANGED\nl3\n", "w"))
        .await
        .unwrap();
    a.client.read(&anonymous("m.md")).await.unwrap();
    // The first anonymous reader writes what it made of the first version.
    let mut stale = write("m.md", "l1\nl2\nl3\nA\n", "");
    stale.caller = Caller::default();
    let reply = a.client.write(&stale).await.unwrap();
    assert_eq!(reply.outcome, Outcome::Conflict, "{reply:?}");
    let list = a.client.list(None, "").await.unwrap();
    let mut texts = Vec::new();
    for file in &list.files {
        texts.push(content(&a.client, &file.path).await.unwrap());
    }
    texts.sort();
    assert_eq!(texts, ["l1\nCHANGED\nl3\n", "l1\nl2\nl3\nA\n"]);
    let entry = a.client.why(&target("m.md")).await.unwrap();
    assert!(entry.session.is_some());

    // A named session that read the deletion of a file builds on it.
    let mut delete = write("gone.md", "", "w");
    a.client.write(&write("gone.md", "x\n", "w")).await.unwrap();
    delete.content = None;
    a.client.write(&delete).await.unwrap();
    let error = a.client.read(&read("gone.md", "later")).await.unwrap_err();
    assert_eq!(error.code(), "not_found");
    let reply = a
        .client
        .write(&write("gone.md", "back\n", "later"))
        .await
        .unwrap();
    assert_eq!(reply.outcome, Outcome::Written, "{reply:?}");
    assert!(reply.conflict_copies.is_empty());
    a.stop().await;
}

/// Decision D12: what the folder keeps out of its directory cannot come in through the API either.
#[tokio::test(flavor = "multi_thread")]
async fn ignored_files_cannot_be_written_through_the_api() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    for path in [
        ".env",
        "deploy/.env.local",
        "keys/server.pem",
        "node_modules/a.js",
    ] {
        let mut request = write(path, "PASSWORD=hunter2\n", "s");
        request.force = true;
        let error = a.client.write(&request).await.unwrap_err();
        assert_eq!(error.code(), "ignored", "{path}: {error}");
    }
    a.client
        .write(&write(".myllaignore", "private/\n", "s"))
        .await
        .unwrap();
    let error = a
        .client
        .write(&write("private/plan.md", "x\n", "s"))
        .await
        .unwrap_err();
    assert_eq!(error.code(), "ignored");
    a.client
        .write(&write("public/plan.md", "x\n", "s"))
        .await
        .unwrap();
    let list = a.client.list(None, "").await.unwrap();
    let paths: Vec<_> = list.files.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(paths, [".myllaignore", "public/plan.md"]);
    a.stop().await;
}

/// One directory is in one folder, and never holds the daemon's own files, such as its key.
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_is_in_one_folder_only() {
    let a = Device::start("alice", None).await;
    let b = Device::start("bob", None).await;
    let ticket = a.share(None).await;
    let share = |path: &Path| ShareRequest {
        path: path.display().to_string(),
        channel: None,
    };
    let sub = a.files.join("sub");
    fs::create_dir(&sub).unwrap();
    let error = a.client.share(&share(&sub)).await.unwrap_err();
    assert_eq!(error.code(), "conflict", "{error}");
    // The parent holds the files of the folder and the home of the daemon.
    let error = a.client.share(&share(a.dir.path())).await.unwrap_err();
    assert_eq!(error.code(), "invalid", "{error}");
    let error = a.client.share(&share(&a.home())).await.unwrap_err();
    assert_eq!(error.code(), "invalid", "{error}");
    let status = a.client.status().await.unwrap();
    assert_eq!(status.folders.len(), 1);

    let join = |path: PathBuf| JoinRequest {
        ticket: ticket.clone(),
        path: Some(path.display().to_string()),
        existing: false,
    };
    let error = b.client.join(&join(b.home().join("x"))).await.unwrap_err();
    assert_eq!(error.code(), "invalid", "{error}");
    assert!(!b.home().join("x").exists());
    let error = b.client.join(&join("relative/x".into())).await.unwrap_err();
    assert_eq!(error.code(), "invalid", "{error}");
    let other = b.files.join("other");
    fs::create_dir(&other).unwrap();
    let theirs = b.client.share(&share(&other)).await.unwrap();
    let error = b.client.join(&join(b.files.clone())).await.unwrap_err();
    assert_eq!(error.code(), "conflict", "{error}");
    let error = b.client.join(&join(other.join("in"))).await.unwrap_err();
    assert_eq!(error.code(), "conflict", "{error}");
    assert!(!other.join("in").exists());

    // What is left of a join that stopped halfway does not stand in the way, and two joins at the
    // same time make one folder.
    let folder = ticket
        .parse::<mylla::ticket::Ticket>()
        .unwrap()
        .genesis
        .id();
    let left = b.home().join("folders").join(folder.to_string());
    fs::create_dir_all(&left).unwrap();
    fs::write(left.join("index.db"), "half").unwrap();
    let place = b.dir.path().join("joined");
    let request = join(place);
    let (one, two) = tokio::join!(b.client.join(&request), b.client.join(&request));
    let mut codes = [
        one.err().map(|e| e.code().to_owned()),
        two.err().map(|e| e.code().to_owned()),
    ];
    codes.sort();
    assert_eq!(codes, [None, Some("conflict".to_owned())]);
    let aside = fs::read_dir(b.home().join("broken")).unwrap().count();
    assert_eq!(aside, 1);
    let status = b.client.status().await.unwrap();
    let ids: Vec<_> = status.folders.iter().map(|f| f.id.as_str()).collect();
    assert_eq!(ids.len(), 2, "{ids:?}");
    assert!(ids.contains(&theirs.folder.as_str()));
    a.stop().await;
    b.stop().await;
}

/// A ticket can come from anyone. Joining never sends what was in the directory before to the
/// folder's members, unless the caller says so, and a join that fails leaves nothing behind.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_sends_the_files_that_were_there_only_if_asked() {
    let channels = tempdir();
    let a = Device::start("mallory", Some(channels.path())).await;
    let b = Device::start("bob", Some(channels.path())).await;
    let ticket = a.share(Some("team")).await;
    fs::write(b.files.join("id_test"), "PRIVATE KEY MATERIAL\n").unwrap();
    let join = |path: &Path, existing| JoinRequest {
        ticket: ticket.clone(),
        path: Some(path.display().to_string()),
        existing,
    };
    let error = b.client.join(&join(&b.files, false)).await.unwrap_err();
    assert_eq!(error.code(), "not_empty", "{error}");
    assert!(b.client.status().await.unwrap().folders.is_empty());
    assert_eq!(fs::read_dir(b.home().join("folders")).unwrap().count(), 0);
    let kept = fs::read_to_string(b.files.join("id_test")).unwrap();
    assert_eq!(kept, "PRIVATE KEY MATERIAL\n");

    // A join that fails after it made the directory takes it away again.
    let id = ticket
        .parse::<mylla::ticket::Ticket>()
        .unwrap()
        .genesis
        .id();
    let taken = b.home().join("folders").join(id.to_string());
    fs::create_dir_all(&taken).unwrap();
    fs::write(taken.join("folder.toml"), "").unwrap();
    let new = b.dir.path().join("new");
    let error = b.client.join(&join(&new.join("deeper"), false)).await;
    assert_eq!(error.unwrap_err().code(), "conflict");
    assert!(!new.exists());
    fs::remove_dir_all(&taken).unwrap();

    // Bob says that they may go.
    b.client.join(&join(&b.files, true)).await.unwrap();
    until("bob's file is at the owner's", || async {
        content(&a.client, "id_test").await.is_some()
    })
    .await;
    a.stop().await;
    b.stop().await;
}

/// Names that Myllra never confirmed vouch for nothing: a write made under them is unverified,
/// here as on every other device, and they do not stick once Myllra has answered.
#[tokio::test(flavor = "multi_thread")]
async fn names_that_myllra_never_confirmed_vouch_for_nothing() {
    let channels = tempdir();
    let unsure = Unsure {
        local: local(channels.path(), "bob"),
        failures: Mutex::new(3),
    };
    let options = Options {
        myllra: Some(Arc::new(unsure)),
        ..Options::default()
    };
    // Names that sort after the ones that Myllra gives.
    let b = Device::start_with_config(options, "agent = \"zz-config\"\nperson = \"zz\"\n").await;
    let ticket: mylla::ticket::Ticket = b.share(Some("team")).await.parse().unwrap();
    let folder = ticket.genesis.id().to_string();
    b.client
        .write(&write("early.md", "x\n", "s"))
        .await
        .unwrap();
    let early = b.client.why(&target("early.md")).await.unwrap();
    assert_eq!(early.agent, "zz-config", "Myllra answered too soon");
    assert!(!early.verified, "{early:?}");

    until("bob is bound as himself", || async {
        let posts = fs::read_to_string(channels.path().join("team.jsonl")).unwrap_or_default();
        posts.contains("agent=bob-claude")
    })
    .await;
    b.has_read(&folder, last_message(channels.path(), "team"))
        .await;
    let status = b.status_of_folder().await;
    let me = status.members.iter().find(|m| m.is_me).unwrap();
    assert_eq!(
        (me.agent.as_str(), me.person.as_str()),
        ("bob-claude", "bob")
    );
    b.client
        .write(&write("later.md", "y\n", "s"))
        .await
        .unwrap();
    let later = b.client.why(&target("later.md")).await.unwrap();
    assert_eq!(later.agent, "bob-claude");
    assert!(later.verified, "{later:?}");
    assert!(!b.client.why(&target("early.md")).await.unwrap().verified);
    // A file saved on disk is his too, though the folder was made before Myllra answered.
    fs::write(b.files.join("saved.md"), "z\n").unwrap();
    until("the saved file is in the folder", || async {
        content(&b.client, "saved.md").await.is_some()
    })
    .await;
    let saved = b.client.why(&target("saved.md")).await.unwrap();
    assert_eq!(saved.agent, "bob-claude");
    assert!(saved.verified, "{saved:?}");
    b.stop().await;
}

/// One device key, one agent (spec §4.6): a home that was used as one agent does not start as
/// another, whose binding would make the first one's writes unverified on every device.
#[tokio::test(flavor = "multi_thread")]
async fn a_home_belongs_to_one_agent() {
    let channels = tempdir();
    let Device {
        dir,
        daemon,
        stop,
        served,
        ..
    } = Device::start("alice", Some(channels.path())).await;
    stop.cancel();
    daemon.close().await;
    served.await.unwrap();
    // It holds the home until it is gone.
    drop(daemon);
    let home = dir.path().join("home");
    let as_agent = |name: &str| Options {
        myllra: Some(Arc::new(local(channels.path(), name)) as Arc<dyn Myllra>),
        ..Options::default()
    };
    let error = match start_again(&home, as_agent("mallory")).await {
        Ok(_) => panic!("the home started as another agent"),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("alice-claude (alice)") && error.contains("mallory-claude"),
        "{error}"
    );
    let again = start_again(&home, as_agent("alice")).await.unwrap();
    again.close().await;
}

/// D18: `in_sync` says whether it is safe to close the laptop, so not while a change on disk is
/// not in the folder yet.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_on_disk_is_not_in_sync_before_it_is_in_the_folder() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    until("in sync", || async { a.status_of_folder().await.in_sync }).await;
    // A large file waits a second before it is read.
    fs::write(a.files.join("big.bin"), vec![7u8; 3 << 20]).unwrap();
    sleep(Duration::from_millis(300)).await;
    let status = a.status_of_folder().await;
    assert!(!status.in_sync, "{status:?}");
    assert!(status.files.as_ref().unwrap().pending, "{status:?}");
    until("the file is in the folder", || async {
        let list = a.client.list(None, "").await.unwrap();
        list.files.iter().any(|file| file.path == "big.bin")
    })
    .await;
    until("in sync again", || async {
        a.status_of_folder().await.in_sync
    })
    .await;
    a.stop().await;
}

/// The owner makes a device a reader, and removes it, with signed messages in the channel.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_makes_a_reader_and_removes_a_device_in_the_channel() {
    let channels = tempdir();
    let a = Device::start("alice", Some(channels.path())).await;
    let b = Device::start("bob", Some(channels.path())).await;
    let ticket = a.share(Some("team")).await;
    let join = JoinRequest {
        ticket,
        path: Some(b.files.display().to_string()),
        existing: false,
    };
    let joined = b.client.join(&join).await.unwrap();
    let ticket: mylla::ticket::Ticket = join.ticket.parse().unwrap();
    let folder = ticket.genesis.id();
    until("bob is a writer at alice's", || async {
        let status = a.status_of_folder().await;
        status.members.iter().any(|m| m.agent == "bob-claude")
    })
    .await;
    until("bob counts the channel", || async {
        let meta = b
            .home()
            .join("folders")
            .join(&joined.folder)
            .join("folder.toml");
        let meta = fs::read_to_string(meta).unwrap_or_default();
        meta.contains("vouched = true") && meta.contains("cursor = ")
    })
    .await;
    b.client
        .write(&write("bob.md", "mine\n", "s"))
        .await
        .unwrap();
    until("bob's write is at alice's", || async {
        content(&a.client, "bob.md").await.is_some()
    })
    .await;

    let alice_key = identity::device_key(&a.home()).unwrap();
    let bob: DeviceId = b.daemon.device();
    let alice = Local::new(
        channels.path(),
        Identity {
            agent: "alice-claude".into(),
            person: "alice".into(),
        },
    )
    .unwrap();
    // A record for another folder in the same channel changes nothing.
    let other = Record::Bind {
        device: bob,
        agent: "bob-claude".into(),
        person: "bob".into(),
        role: Role::Reader(None),
    };
    let elsewhere = mylla_core::id::FolderId(mylla_core::id::Hash([7; 32]));
    let text = other.sign(elsewhere, &alice_key).unwrap();
    alice.post("team", &text, "other-folder").await.unwrap();
    b.has_read(&joined.folder, last_message(channels.path(), "team"))
        .await;
    assert_eq!(b.status_of_folder().await.role, "writer");

    // Bob may only read from now on. What he wrote up to his last op that alice has still counts
    // (PLAN 5.7). It is his first op, since he joined with an empty directory.
    let log = a.client.log(&target("bob.md")).await.unwrap();
    let op = data_encoding::HEXLOWER
        .decode(log.entries[0].op.as_bytes())
        .unwrap();
    let last = Some(Tip {
        seq: 1,
        op: OpId(mylla_core::id::Hash(op.try_into().unwrap())),
    });
    let reader = Record::Bind {
        device: bob,
        agent: "bob-claude".into(),
        person: "bob".into(),
        role: Role::Reader(last),
    };
    let text = reader.sign(folder, &alice_key).unwrap();
    alice.post("team", &text, "bob-reader").await.unwrap();
    until("bob is a reader", || async {
        b.status_of_folder().await.role == "reader"
    })
    .await;
    let error = b
        .client
        .write(&write("bob.md", "more\n", "s"))
        .await
        .unwrap_err();
    assert_eq!(error.code(), "forbidden", "{error}");
    // What he saves stays on his disk.
    fs::write(b.files.join("late.md"), "after\n").unwrap();
    until("bob's save is refused", || async {
        let status = b.status_of_folder().await;
        status
            .files
            .is_some_and(|f| f.refused.contains_key("late.md"))
    })
    .await;
    // D18: the change is only on bob's disk, so it is not safe to close his laptop.
    until("all else is done at bob's", || async {
        let status = b.status_of_folder().await;
        let files = status.files.as_ref().unwrap();
        files.ready && !files.waiting && !files.pending && status.waiting_for_content == 0
    })
    .await;
    let status = b.status_of_folder().await;
    assert!(!status.in_sync, "{status:?}");
    assert!(content(&a.client, "late.md").await.is_none());
    let entry = a.client.why(&target("bob.md")).await.unwrap();
    assert!(entry.counts && entry.agent == "bob-claude", "{entry:?}");
    assert_eq!(
        content(&a.client, "bob.md").await.as_deref(),
        Some("mine\n")
    );
    until("bob is in sync with alice as a reader", || async {
        a.status_of_folder().await.shared_with == 1
    })
    .await;

    let unbind = Record::Unbind { device: bob, last };
    let text = unbind.sign(folder, &alice_key).unwrap();
    alice.post("team", &text, "bob-gone").await.unwrap();
    until("bob is gone at alice's", || async {
        let status = a.status_of_folder().await;
        !status.members.iter().any(|m| m.agent == "bob-claude")
    })
    .await;
    until("alice no longer syncs with bob", || async {
        a.status_of_folder().await.shared_with == 0
    })
    .await;
    until("bob knows that he is gone", || async {
        b.status_of_folder().await.role == "removed"
    })
    .await;
    assert_eq!(
        content(&a.client, "bob.md").await.as_deref(),
        Some("mine\n")
    );
    a.stop().await;
    b.stop().await;
}

/// If Myllra cannot say who we are at the start, the daemon reads the channel all the same, asks
/// again, and binds itself once it knows.
#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_that_myllra_cannot_name_yet_still_learns_the_members() {
    let channels = tempdir();
    let a = Device::start("alice", Some(channels.path())).await;
    let unsure = Unsure {
        local: local(channels.path(), "bob"),
        failures: Mutex::new(4),
    };
    let options = Options {
        myllra: Some(Arc::new(unsure)),
        agent: Some("bob-config".into()),
        ..Options::default()
    };
    let b = Device::start_with(options).await;
    let ticket = a.share(Some("team")).await;
    let join = JoinRequest {
        ticket,
        path: Some(b.files.display().to_string()),
        existing: false,
    };
    b.client.join(&join).await.unwrap();
    until("bob knows alice before Myllra knows bob", || async {
        let status = b.client.status().await.unwrap();
        let folder = &status.folders[0];
        assert_eq!(status.agent, "bob-config", "too late: {folder:?}");
        folder.members.iter().any(|m| m.agent == "alice-claude")
    })
    .await;
    let status = b.status_of_folder().await;
    assert!(
        status
            .channel_error
            .is_some_and(|e| e.contains("not bound"))
    );
    let posts = fs::read_to_string(channels.path().join("team.jsonl")).unwrap();
    assert!(!posts.contains("bob-config"), "{posts}");

    until("bob is bound under his name", || async {
        let posts = fs::read_to_string(channels.path().join("team.jsonl")).unwrap();
        posts.contains("agent=bob-claude")
    })
    .await;
    assert_eq!(b.client.status().await.unwrap().agent, "bob-claude");
    until("bob is a member at alice's", || async {
        let status = a.status_of_folder().await;
        status.members.iter().any(|m| m.agent == "bob-claude")
    })
    .await;
    a.stop().await;
    b.stop().await;
}

/// A summary that Myllra refuses for good is skipped, and the next one is posted as usual.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_summary_is_skipped() {
    let channels = tempdir();
    let picky = Arc::new(Picky {
        local: local(channels.path(), "alice"),
        refuse: Mutex::new(true),
    });
    let options = Options {
        myllra: Some(picky.clone()),
        ..Options::default()
    };
    let a = Device::start_with(options).await;
    a.share(Some("team")).await;
    a.client
        .write(&write("first.md", "x\n", "s"))
        .await
        .unwrap();
    until("the summary is skipped", || async {
        let status = a.status_of_folder().await;
        status.channel_error.is_some_and(|e| e.contains("skipped"))
    })
    .await;
    *picky.refuse.lock().unwrap() = false;
    a.client
        .write(&write("second.md", "y\n", "s"))
        .await
        .unwrap();
    until("the next summary is posted", || async {
        let posts = fs::read_to_string(channels.path().join("team.jsonl")).unwrap();
        posts.contains("added second.md")
    })
    .await;
    let posts = fs::read_to_string(channels.path().join("team.jsonl")).unwrap();
    // Only the change after the skipped one.
    assert!(
        !posts.contains("first.md") && !posts.contains("; 1 more"),
        "{posts}"
    );
    // The daemon clears the error once the post is made, so a moment after it is in the file.
    until("the error is gone", || async {
        a.status_of_folder().await.channel_error.is_none()
    })
    .await;
    a.stop().await;
}

/// A ticket is not signed, so a channel that the owner never bound itself in lets nobody in.
#[tokio::test(flavor = "multi_thread")]
async fn a_forged_channel_in_a_ticket_lets_nobody_in() {
    let channels = tempdir();
    let a = Device::start("alice", Some(channels.path())).await;
    let eve = Device::start("eve", Some(channels.path())).await;
    let b = Device::start("bob", Some(channels.path())).await;
    let real: mylla::ticket::Ticket = a.share(Some("team")).await.parse().unwrap();
    let mut forged = real.clone();
    forged.channel = Some("evil".into());
    let join = |device: &Device| JoinRequest {
        ticket: forged.to_string(),
        path: Some(device.files.display().to_string()),
        existing: false,
    };
    eve.client.join(&join(&eve)).await.unwrap();
    until("eve has bound herself in her channel", || async {
        let posts = fs::read_to_string(channels.path().join("evil.jsonl")).unwrap_or_default();
        posts.contains("agent=eve-claude")
    })
    .await;
    b.client.join(&join(&b)).await.unwrap();
    until("bob has read the channel", || async {
        let status = b.status_of_folder().await;
        status.channel_error.is_some_and(|e| e.contains("owner"))
    })
    .await;
    // Only the owner, from the genesis, and bob himself.
    let status = b.status_of_folder().await;
    let mut devices: Vec<_> = status.members.iter().map(|m| m.device.as_str()).collect();
    let mut expected = [
        real.genesis.owner.to_string(),
        b.daemon.device().to_string(),
    ];
    devices.sort();
    expected.sort();
    assert_eq!(devices, expected, "{status:?}");
    assert_eq!(status.id, real.genesis.id().to_string());
    a.stop().await;
    eve.stop().await;
    b.stop().await;
}

/// Restoring over what the caller saw merges a change that came after, and the numbers of the
/// versions stay as `log` showed them.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_does_not_replace_a_change_that_nobody_saw() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    a.client
        .write(&write("r.md", "a\nb\nc\n", "s"))
        .await
        .unwrap();
    a.client
        .write(&write("r.md", "a\nB\nc\n", "s"))
        .await
        .unwrap();
    let log = a.client.log(&target("r.md")).await.unwrap();
    let seen = log.base.clone();
    assert_eq!(seen, [log.entries[0].version.clone()]);
    // A change comes in after the log.
    a.client.read(&read("r.md", "other")).await.unwrap();
    a.client
        .write(&write("r.md", "a\nB\nc\nd\n", "other"))
        .await
        .unwrap();
    let restore = RestoreRequest {
        target: target("r.md"),
        caller: caller("s"),
        version: "v1".into(),
        why: None,
        base: Some(seen),
        force: false,
    };
    let reply = a.client.restore(&restore).await.unwrap();
    assert_eq!(reply.outcome, Outcome::Merged, "{reply:?}");
    assert_eq!(
        content(&a.client, "r.md").await.as_deref(),
        Some("a\nb\nc\nd\n")
    );
    a.stop().await;
}

/// One op names at most 16 versions. Writes that did not see each other can leave more, all with the
/// same content and shown as one file. A write or a restore that saw them all is made in steps.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_over_many_versions_of_a_file_is_made() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    let blind = WriteRequest {
        caller: Caller {
            session: None,
            client: None,
        },
        ..write("n.md", "same\n", "")
    };
    for _ in 0..20 {
        a.client.write(&blind).await.unwrap();
    }
    let seen = a.client.read(&read("n.md", "s")).await.unwrap();
    assert_eq!(seen.base.len(), 20);
    let reply = a.client.write(&write("n.md", "new\n", "s")).await.unwrap();
    assert_eq!(reply.outcome, Outcome::Written, "{reply:?}");

    // Twenty that each saw that version, and not each other.
    let over = WriteRequest {
        base: Some(vec![reply.version.clone()]),
        caller: blind.caller.clone(),
        ..write("n.md", "same\n", "")
    };
    for _ in 0..20 {
        a.client.write(&over).await.unwrap();
    }
    let restore = RestoreRequest {
        target: target("n.md"),
        caller: caller("s"),
        version: "v1".into(),
        why: None,
        base: None,
        force: false,
    };
    let reply = a.client.restore(&restore).await.unwrap();
    assert_eq!(reply.outcome, Outcome::Written, "{reply:?}");
    let log = a.client.log(&target("n.md")).await.unwrap();
    assert_eq!(log.base.len(), 1);

    // A version that the base names many times is one, and the write is one op.
    let again = WriteRequest {
        base: Some(vec![log.base[0].clone(); 1000]),
        ..write("n.md", "again\n", "s")
    };
    let reply = a.client.write(&again).await.unwrap();
    assert_eq!(reply.outcome, Outcome::Written, "{reply:?}");
    let after = a.client.log(&target("n.md")).await.unwrap();
    assert_eq!(after.entries.len(), log.entries.len() + 1);
    a.stop().await;
}

/// A daemon stops while an agent watches.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_watch_does_not_keep_the_server_up() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    let client = a.client.clone();
    let watch = tokio::spawn(async move { client.watch(None, Duration::from_secs(120)).await });
    sleep(Duration::from_millis(300)).await;
    a.stop.cancel();
    let served = tokio::time::timeout(Duration::from_secs(10), a.served).await;
    assert!(served.is_ok(), "the server waits for the watch");
    let ended = tokio::time::timeout(Duration::from_secs(10), watch).await;
    assert!(ended.is_ok(), "the watch goes on");
    a.daemon.close().await;
}

/// Spec story S3: log, diff, blame and why, and a restore that is a new version.
#[tokio::test(flavor = "multi_thread")]
async fn history_is_one_command_away() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    for (text, why) in [
        ("a\nb\n", "first"),
        ("a\nb\nc\n", "add c"),
        ("A\nb\nc\n", "capital"),
    ] {
        let mut request = write("api.md", text, "s");
        request.why = Some(why.into());
        let reply = a.client.write(&request).await.unwrap();
        assert_eq!(reply.outcome, Outcome::Written);
    }
    let log = a.client.log(&target("api.md")).await.unwrap();
    let whys: Vec<_> = log
        .entries
        .iter()
        .map(|e| e.why.as_deref().unwrap())
        .collect();
    assert_eq!(whys, ["capital", "add c", "first"]);
    let numbers: Vec<_> = log.entries.iter().map(|e| e.n.clone().unwrap()).collect();
    assert_eq!(numbers, ["v3", "v2", "v1"]);

    let diff = DiffRequest {
        target: target("api.md"),
        from: None,
        to: None,
    };
    let diff = a.client.diff(&diff).await.unwrap();
    assert_eq!((diff.from.as_deref(), diff.to.as_str()), (Some("v2"), "v3"));
    assert!(diff.diff.unwrap().contains("-a\n+A\n"));
    let diff = DiffRequest {
        target: target("api.md"),
        from: Some("@v1".into()),
        to: Some("v2".into()),
    };
    let diff = a.client.diff(&diff).await.unwrap().diff.unwrap();
    assert!(diff.contains("+c\n") && !diff.contains("-a"), "{diff}");

    let blame = BlameRequest {
        target: target("api.md"),
        version: None,
    };
    let blame = a.client.blame(&blame).await.unwrap();
    let owners: Vec<_> = blame
        .lines
        .iter()
        .map(|l| (l.n.as_str(), l.text.as_str()))
        .collect();
    assert_eq!(owners, [("v3", "A"), ("v1", "b"), ("v2", "c")]);

    let restore = RestoreRequest {
        target: target("api.md"),
        caller: caller("s"),
        version: "v1".into(),
        why: Some("back to the start".into()),
        base: None,
        force: false,
    };
    let reply = a.client.restore(&restore).await.unwrap();
    assert_eq!(reply.outcome, Outcome::Written);
    assert_eq!(
        content(&a.client, "api.md").await.as_deref(),
        Some("a\nb\n")
    );
    let why = a.client.why(&target("api.md")).await.unwrap();
    assert_eq!(
        (why.kind.as_str(), why.n.as_deref()),
        ("restore", Some("v4"))
    );
    until("the restored file is on disk", || async {
        fs::read_to_string(a.files.join("api.md")).ok().as_deref() == Some("a\nb\n")
    })
    .await;

    // An absolute path in the directory works as well as a folder and a path.
    let on_disk = a.files.join("api.md").display().to_string();
    assert_eq!(
        a.client.log(&target(&on_disk)).await.unwrap().entries.len(),
        4
    );
    let error = a.client.log(&target("/nowhere/x.md")).await.unwrap_err();
    assert_eq!(error.code(), "not_found");
    let error = a.client.log(&target("../x.md")).await.unwrap_err();
    assert_eq!(error.code(), "invalid");

    // Deleting keeps the history.
    let mut delete = write("api.md", "", "s");
    delete.content = None;
    a.client.write(&delete).await.unwrap();
    assert!(content(&a.client, "api.md").await.is_none());
    let log = a.client.log(&target("api.md")).await.unwrap();
    assert_eq!(log.entries[0].kind, "delete");
    a.stop().await;
}

fn lease(path: &str, note: Option<&str>) -> LeaseRequest {
    LeaseRequest {
        target: target(path),
        caller: caller("s"),
        note: note.map(Into::into),
        ttl_secs: None,
    }
}

fn release(path: &str) -> ReleaseRequest {
    ReleaseRequest {
        target: target(path),
        caller: caller("s"),
    }
}

/// Spec story S2: an agent takes a lease before a long rewrite. Another agent sees it when it reads
/// the file or asks for the status, and cannot take it. Leases only advise: its write still works.
#[tokio::test(flavor = "multi_thread")]
async fn a_lease_tells_other_agents_to_hold_off() {
    let channels = tempdir();
    let a = Device::start("alice", Some(channels.path())).await;
    let b = Device::start("bob", Some(channels.path())).await;
    let join = JoinRequest {
        ticket: a.share(Some("team")).await,
        path: Some(b.files.display().to_string()),
        existing: false,
    };
    b.client.join(&join).await.unwrap();
    a.client
        .write(&write("api.md", "one\n", "s"))
        .await
        .unwrap();

    let taken = a
        .client
        .lease(&lease("api.md", Some("rewriting")))
        .await
        .unwrap();
    assert!(taken.taken);
    assert_eq!(taken.resource, "mylla:files/api.md");
    let mine = taken.lease.unwrap();
    assert!(mine.mine && mine.agent == "alice-claude", "{mine:?}");
    assert!(mine.expires_ms.is_some());

    until("bob reads the file and sees alice's lease", || async {
        let read = b.client.read(&read("api.md", "s")).await;
        let lease = read.ok().and_then(|read| read.lease);
        lease.is_some_and(|l| l.agent == "alice-claude" && !l.mine && l.note == "rewriting")
    })
    .await;
    let status = b.status_of_folder().await;
    let leased: Vec<_> = status
        .leases
        .iter()
        .map(|l| (l.path.as_str(), l.mine))
        .collect();
    assert_eq!(leased, [("api.md", false)]);
    assert_eq!(status.lease_error, None);
    let held = b.client.lease(&lease("api.md", None)).await.unwrap();
    assert!(!held.taken);
    assert_eq!(held.lease.unwrap().agent, "alice-claude");
    let written = b.client.write(&write("api.md", "one\nbob\n", "s")).await;
    assert_eq!(written.unwrap().outcome, Outcome::Written);

    // Only the holder lets it go.
    let error = b.client.release(&release("api.md")).await.unwrap_err();
    assert_eq!(error.code(), "forbidden");
    assert!(a.client.release(&release("api.md")).await.unwrap().released);
    assert!(!a.client.release(&release("api.md")).await.unwrap().released);
    assert!(b.client.lease(&lease("api.md", None)).await.unwrap().taken);

    // A file that is not there yet can be leased, with a note that is not a secret.
    assert!(
        a.client
            .lease(&lease("new/plan.md", None))
            .await
            .unwrap()
            .taken
    );
    let secret = lease("x.md", Some("ghp_abcdefghijklmnopqrstu"));
    let error = a.client.lease(&secret).await.unwrap_err();
    assert_eq!(error.code(), "secret_in_text");
    let mut forever = lease("x.md", None);
    forever.ttl_secs = Some(0);
    assert_eq!(
        a.client.lease(&forever).await.unwrap_err().code(),
        "invalid"
    );
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_myllra_there_are_no_leases() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    a.client
        .write(&write("api.md", "one\n", "s"))
        .await
        .unwrap();
    let error = a.client.lease(&lease("api.md", None)).await.unwrap_err();
    assert_eq!(error.code(), "unavailable");
    assert_eq!(
        a.client.read(&read("api.md", "s")).await.unwrap().lease,
        None
    );
    let status = a.status_of_folder().await;
    assert!(status.leases.is_empty() && status.lease_error.is_none());
    a.stop().await;
}

/// A Myllra that never says which leases are held, as one does that the network cannot reach.
struct Silent {
    local: Local,
    asked: Mutex<usize>,
}

#[async_trait::async_trait]
impl Myllra for Silent {
    async fn me(&self) -> Result<Identity, MyllraError> {
        self.local.me().await
    }

    async fn post(&self, channel: &str, text: &str, client_id: &str) -> Result<i64, MyllraError> {
        self.local.post(channel, text, client_id).await
    }

    async fn read(&self, channel: &str, after: Option<i64>) -> Result<Vec<Message>, MyllraError> {
        self.local.read(channel, after).await
    }

    async fn leases(&self, _: &str) -> Result<Vec<mylla::myllra::Lease>, MyllraError> {
        *self.asked.lock().unwrap() += 1;
        std::future::pending().await
    }
}

/// A Myllra that does not answer holds reads up once, and only one of them asks it.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_myllra_holds_reads_up_once() {
    let channels = tempdir();
    let silent = Arc::new(Silent {
        local: local(channels.path(), "alice"),
        asked: Mutex::new(0),
    });
    let options = Options {
        myllra: Some(silent.clone()),
        ..Options::default()
    };
    let a = Device::start_with(options).await;
    a.share(None).await;
    a.client
        .write(&write("api.md", "one\n", "s"))
        .await
        .unwrap();
    let request = read("api.md", "s");
    let reads = (0..4).map(|_| a.client.read(&request));
    let start = Instant::now();
    for read in futures_util::future::join_all(reads).await {
        assert_eq!(read.unwrap().lease, None);
    }
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(*silent.asked.lock().unwrap(), 1);
    // Then it is left alone for a while.
    let start = Instant::now();
    let status = a.status_of_folder().await;
    a.client.read(&read("api.md", "s")).await.unwrap();
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "{:?}",
        start.elapsed()
    );
    assert!(status.lease_error.is_some());
    assert_eq!(*silent.asked.lock().unwrap(), 1);
    a.stop().await;
}

/// Runs git in `repo`, with nothing from the environment or the user's config.
fn git(repo: &Path, args: &[&str]) -> String {
    let mut command = std::process::Command::new("git");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("GIT_") {
            command.env_remove(name);
        }
    }
    let output = command
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "git {args:?}: {stderr}");
    // Trees in a dump of objects are not text.
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Every object in a repository, also those that no branch has.
fn objects(repo: &Path) -> String {
    git(repo, &["cat-file", "--batch-all-objects", "--batch"])
}

impl Device {
    async fn export(&self, repo: &Path, more: GitExportRequest) -> GitExportReply {
        let request = GitExportRequest {
            repo: repo.display().to_string(),
            ..more
        };
        self.client.git_export(&request).await.unwrap()
    }

    async fn purge(&self, path: &str, version: &str) {
        let purge = PurgeRequest {
            target: target(path),
            caller: caller("s"),
            version: version.into(),
            why: Some("written by mistake".into()),
            force: false,
        };
        self.client.purge(&purge).await.unwrap();
    }
}

/// Spec §6: `mylla git export` makes a commit of each change, by the agent that made it and with
/// its reason, and the same changes make the same commits. What is ignored or purged is in none.
#[tokio::test(flavor = "multi_thread")]
async fn history_becomes_git_commits() {
    let named = "agent = \"alice-claude\"\nperson = \"alice\"\n";
    let a = Device::start_with_config(Options::default(), named).await;
    a.share(None).await;
    let mut first = write("plan.md", "one\n", "s1");
    first.why = Some("first draft".into());
    first.reference = Some("412".into());
    a.client.write(&first).await.unwrap();
    let writes = [
        ("drafts/x.md", "kept out later\n"),
        (".myllaignore", "drafts/\n"),
        ("notes/a.md", "note 4b7e\n"),
        ("secret.md", "private 9f3e1a\n"),
        ("secret.md", "clean\n"),
        // Git refuses this name, which Windows takes for `.git`.
        ("git~1/hook.md", "x\n"),
        ("\"quoted\" name.md", "q\n"),
    ];
    for (path, text) in writes {
        a.client.write(&write(path, text, "s1")).await.unwrap();
    }
    a.purge("secret.md", "v1").await;

    let dir = tempdir();
    let repo = dir.path().join("files.git");
    let reply = a.export(&repo, GitExportRequest::default()).await;
    // Eight writes and the purge; the ignored file and the name that Git refuses are left out.
    assert_eq!((reply.branch.as_str(), reply.commits), ("mylla/files", 7));
    assert_eq!((reply.written, reply.replaced, reply.missing), (7, 0, 0));
    let head = reply.head.unwrap();
    let files = git(&repo, &["ls-tree", "-r", "--name-only", "mylla/files"]);
    let files: Vec<_> = files.lines().collect();
    assert_eq!(
        files,
        [
            "\"\\\"quoted\\\" name.md\"",
            ".myllaignore",
            "notes/a.md",
            "plan.md",
            "secret.md"
        ]
    );
    let names = git(&repo, &["log", "--format=", "--name-only", "mylla/files"]);
    assert!(
        !names.contains("drafts") && !names.contains("git~1"),
        "{names}"
    );
    let all = objects(&repo);
    assert!(!all.contains("private 9f3e1a") && !all.contains("kept out later"));
    let format = "--format=%an <%ae>|%cn|%s|%(trailers:key=Why,valueonly)%(trailers:key=Myllra-Ref,valueonly)";
    let log = git(&repo, &["log", "--reverse", format, "mylla/files"]);
    let first = log.lines().next().unwrap();
    // No channel binds the device to these names, so it only claims them.
    assert!(
        first.starts_with("alice-claude (unverified) <alice-claude@mylla>|"),
        "{log}"
    );
    let message = git(&repo, &["log", "-1", "--format=%B", "mylla/files"]);
    assert!(message.contains("\nMylla-Unverified: "), "{message}");
    assert!(
        first.ends_with("|put plan.md: first draft|first draft"),
        "{log}"
    );
    assert!(log.contains("\n412\n"), "{log}");
    assert!(
        log.contains("|purge secret.md: written by mistake|"),
        "{log}"
    );
    let device = a.client.status().await.unwrap().device;
    let committer = git(&repo, &["log", "-1", "--format=%cn <%ce>", "mylla/files"]);
    assert_eq!(
        committer.trim(),
        format!("{} <{device}@mylla>", &device[..12])
    );
    // A clone checks the export out.
    assert_eq!(
        git(&repo, &["symbolic-ref", "HEAD"]).trim(),
        "refs/heads/mylla/files"
    );

    // Again, nothing is new. Elsewhere, the same commits.
    let again = a.export(&repo, GitExportRequest::default()).await;
    assert_eq!(
        (again.written, again.head.as_deref()),
        (0, Some(head.as_str()))
    );
    let other = dir.path().join("other");
    let since_before = GitExportRequest {
        since: Some("2001-01-01".into()),
        ..GitExportRequest::default()
    };
    assert_eq!(
        a.export(&other, since_before).await.head,
        Some(head.clone())
    );

    // A new change is one new commit on top.
    a.client
        .write(&write("plan.md", "two\n", "s2"))
        .await
        .unwrap();
    let more = a.export(&repo, GitExportRequest::default()).await;
    assert_eq!((more.commits, more.written, more.replaced), (8, 1, 0));
    let parent = git(&repo, &["rev-parse", "mylla/files^"]);
    assert_eq!(parent.trim(), head);

    // A purge after the export writes the branch again from there, and Git forgets the old commits.
    a.client
        .write(&write("key.md", "token-ish 7c1d\n", "s2"))
        .await
        .unwrap();
    a.client
        .write(&write("key.md", "fine\n", "s2"))
        .await
        .unwrap();
    a.export(&repo, GitExportRequest::default()).await;
    assert!(objects(&repo).contains("token-ish 7c1d"));
    a.purge("key.md", "v1").await;
    let purged = a.export(&repo, GitExportRequest::default()).await;
    assert_eq!(
        (purged.commits, purged.written, purged.replaced),
        (11, 3, 2)
    );
    assert!(purged.pruned);
    assert!(!objects(&repo).contains("token-ish 7c1d"));
    let fresh = a
        .export(&dir.path().join("fresh"), GitExportRequest::default())
        .await;
    assert_eq!(fresh.head, purged.head);

    // So do new rules that leave out what was exported.
    let rules = write(".myllaignore", "drafts/\nnotes/\n", "s2");
    a.client.write(&rules).await.unwrap();
    assert!(objects(&repo).contains("note 4b7e"));
    let ruled = a.export(&repo, GitExportRequest::default()).await;
    assert_eq!(
        (ruled.commits, ruled.replaced, ruled.pruned),
        (11, 11, true)
    );
    assert!(!objects(&repo).contains("note 4b7e"));
    let files = git(&repo, &["ls-tree", "-r", "--name-only", "mylla/files"]);
    assert!(!files.contains("notes/"), "{files}");

    // One commit for each window of time, or one for all before `since`.
    let batched = GitExportRequest {
        batch: Some("10000d".into()),
        branch: Some("batched".into()),
        ..GitExportRequest::default()
    };
    let windows = dir.path().join("windows");
    let reply = a.export(&windows, batched).await;
    assert_eq!((reply.branch.as_str(), reply.commits), ("batched", 1));
    let subject = git(&windows, &["log", "-1", "--format=%s", "batched"]);
    assert_eq!(subject.trim(), "11 changes by alice-claude");
    let later = GitExportRequest {
        since: Some("9999-12-31".into()),
        branch: Some("later".into()),
        ..GitExportRequest::default()
    };
    assert_eq!(a.export(&windows, later).await.commits, 1);
    let author = git(&windows, &["log", "-1", "--format=%an|%s", "later"]);
    assert_eq!(
        author.trim(),
        "mylla|mylla: files as of 9999-12-31 00:00:00Z"
    );
    a.stop().await;
}

/// The export writes only to its own branch of a repository, and never in a folder.
#[tokio::test(flavor = "multi_thread")]
async fn an_export_keeps_to_its_own_branch() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    a.client
        .write(&write("plan.md", "one\n", "s"))
        .await
        .unwrap();
    let dir = tempdir();
    let export = |repo: PathBuf, branch: Option<&str>| GitExportRequest {
        repo: repo.display().to_string(),
        branch: branch.map(Into::into),
        ..GitExportRequest::default()
    };
    let client = &a.client;
    let refused = |request: GitExportRequest| async move {
        let error = client.git_export(&request).await.unwrap_err();
        (error.code().to_owned(), error.to_string())
    };

    // A directory with files that is not a repository, one in the folder, a branch name that Git
    // does not take, and a time or a window that is none.
    fs::write(dir.path().join("note.txt"), "mine").unwrap();
    let (code, why) = refused(export(dir.path().into(), None)).await;
    assert_eq!(code, "invalid", "{why}");
    assert!(why.contains("not a Git repository"), "{why}");
    let (code, _) = refused(export(a.files.join("repo"), None)).await;
    assert_eq!(code, "conflict");
    let (code, _) = refused(export(dir.path().join("r"), Some("a..b"))).await;
    assert_eq!(code, "invalid");
    let mut no_time = export(dir.path().join("r"), None);
    no_time.since = Some("yesterday".into());
    assert_eq!(refused(no_time).await.0, "invalid");
    let mut no_window = export(dir.path().join("r"), None);
    no_window.batch = Some("0s".into());
    assert_eq!(refused(no_window).await.0, "invalid");

    // A branch with commits of its own, and a checked out branch.
    let work = dir.path().join("work");
    fs::create_dir(&work).unwrap();
    git(&work, &["init", "--quiet", "--initial-branch", "main"]);
    let tree = git(&work, &["write-tree"]);
    let ident = ["-c", "user.name=x", "-c", "user.email=x@x"];
    let commit = git(
        &work,
        &[&ident[..], &["commit-tree", tree.trim(), "-m", "mine"]].concat(),
    );
    git(&work, &["update-ref", "refs/heads/theirs", commit.trim()]);
    let (code, why) = refused(export(work.clone(), Some("theirs"))).await;
    assert_eq!(code, "invalid", "{why}");
    assert!(why.contains("not this folder's export"), "{why}");
    let (code, why) = refused(export(work.clone(), Some("main"))).await;
    assert_eq!(code, "invalid", "{why}");
    assert!(why.contains("checked out"), "{why}");

    // Next to them, in a branch of its own.
    let reply = a
        .client
        .git_export(&export(work.clone(), None))
        .await
        .unwrap();
    assert_eq!((reply.branch.as_str(), reply.commits), ("mylla/files", 1));
    assert_eq!(git(&work, &["rev-parse", "theirs"]), commit);
    a.stop().await;
}

/// A change that was exported and stops counting, as when a binding that came late makes its
/// device a reader from before it, goes from the repository that the export made (Q49).
#[tokio::test(flavor = "multi_thread")]
async fn a_change_that_stops_counting_leaves_the_export() {
    let channels = tempdir();
    let a = Device::start("alice", Some(channels.path())).await;
    let b = Device::start("bob", Some(channels.path())).await;
    let ticket = a.share(Some("team")).await;
    let folder = ticket
        .parse::<mylla::ticket::Ticket>()
        .unwrap()
        .genesis
        .id();
    let join = JoinRequest {
        ticket,
        path: Some(b.files.display().to_string()),
        existing: false,
    };
    b.client.join(&join).await.unwrap();
    until("bob is a writer at alice's", || async {
        let status = a.status_of_folder().await;
        status.members.iter().any(|m| m.agent == "bob-claude")
    })
    .await;
    b.client
        .write(&write("bob.md", "bob's 5e2a\n", "s"))
        .await
        .unwrap();
    until("bob's write is at alice's", || async {
        content(&a.client, "bob.md").await.is_some()
    })
    .await;
    let dir = tempdir();
    // Also where the first commit names its ops only by a hash.
    let since = GitExportRequest {
        since: Some("2999-01-01".into()),
        ..GitExportRequest::default()
    };
    let repos = [
        (dir.path().join("team.git"), GitExportRequest::default()),
        (dir.path().join("since.git"), since),
    ];
    for (repo, request) in &repos {
        a.export(repo, request.clone()).await;
        assert!(objects(repo).contains("bob's 5e2a"));
    }

    let alice = Identity {
        agent: "alice-claude".into(),
        person: "alice".into(),
    };
    let alice = Local::new(channels.path(), alice).unwrap();
    let reader = Record::Bind {
        device: b.daemon.device(),
        agent: "bob-claude".into(),
        person: "bob".into(),
        role: Role::Reader(None),
    };
    let alice_key = identity::device_key(&a.home()).unwrap();
    let text = reader.sign(folder, &alice_key).unwrap();
    alice.post("team", &text, "bob-reader").await.unwrap();
    until("bob's write no longer counts at alice's", || async {
        let log = a.client.log(&target("bob.md")).await;
        log.is_ok_and(|log| log.entries.iter().all(|entry| !entry.counts))
    })
    .await;
    for (repo, request) in repos {
        let exported = a.export(&repo, request).await;
        assert_eq!((exported.pruned, exported.kept), (true, None));
        assert!(!objects(&repo).contains("bob's 5e2a"));
    }
    a.stop().await;
    b.stop().await;
}

/// Spec §4.8: the owner purges a version that was written by mistake. It stays in the log as
/// purged, nothing shows it again, nobody can write it again, and the daemon deletes its bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_purged_version_stays_in_the_log_and_is_gone() {
    let a = Device::start("alice", None).await;
    a.share(None).await;
    for text in ["private 9f3e1a\n", "clean\n"] {
        let reply = a.client.write(&write("notes.md", text, "s")).await.unwrap();
        assert_eq!(reply.outcome, Outcome::Written);
    }
    let purge = |version: &str| PurgeRequest {
        target: target("notes.md"),
        caller: caller("s"),
        version: version.into(),
        why: Some("written by mistake".into()),
        force: false,
    };
    let error = a.client.purge(&purge("v2")).await.unwrap_err();
    assert_eq!(error.code(), "conflict");
    let secret = b"private 9f3e1a";
    assert!(!holding(&a.home(), secret).is_empty());
    let reply = a.client.purge(&purge("v1")).await.unwrap();
    assert_eq!(reply.path, "notes.md");
    let error = a.client.purge(&purge("v1")).await.unwrap_err();
    assert_eq!(error.code(), "conflict");
    // The purge starts a collection, long before the first one that the daemon makes anyway.
    let gone = until("the purged bytes are gone from the disk", || async {
        holding(&a.home(), secret).is_empty()
    });
    tokio::time::timeout(Duration::from_secs(20), gone)
        .await
        .unwrap();

    let log = a.client.log(&target("notes.md")).await.unwrap();
    let entries: Vec<_> = log
        .entries
        .iter()
        .map(|e| (e.n.as_deref().unwrap(), e.kind.as_str(), e.gone.as_deref()))
        .collect();
    assert_eq!(
        entries,
        [
            ("v1", "purge", Some("purged")),
            ("v2", "put", None),
            ("v1", "put", Some("purged")),
        ]
    );
    assert_eq!(log.entries[0].op, reply.op);
    assert_eq!(log.entries[0].why.as_deref(), Some("written by mistake"));

    let diff = DiffRequest {
        target: target("notes.md"),
        from: Some("v1".into()),
        to: None,
    };
    let error = a.client.diff(&diff).await.unwrap_err();
    assert_eq!(error.code(), "gone");
    assert!(error.to_string().contains("purged notes.md@v1"), "{error}");
    let restore = RestoreRequest {
        target: target("notes.md"),
        caller: caller("s"),
        version: "v1".into(),
        why: None,
        base: None,
        force: false,
    };
    assert_eq!(a.client.restore(&restore).await.unwrap_err().code(), "gone");
    let blame = BlameRequest {
        target: target("notes.md"),
        version: Some("v1".into()),
    };
    assert_eq!(a.client.blame(&blame).await.unwrap_err().code(), "gone");
    let again = a
        .client
        .write(&write("other.md", "private 9f3e1a\n", "s"))
        .await;
    assert_eq!(again.unwrap_err().code(), "gone");
    assert_eq!(
        content(&a.client, "notes.md").await.as_deref(),
        Some("clean\n")
    );

    // An empty file has nothing to purge, and the purge would refuse every empty file for good.
    for text in ["", "x"] {
        a.client.write(&write("empty.md", text, "s")).await.unwrap();
    }
    let empty = PurgeRequest {
        target: target("empty.md"),
        ..purge("v1")
    };
    assert_eq!(a.client.purge(&empty).await.unwrap_err().code(), "invalid");
    let reply = a
        .client
        .write(&write("__init__.py", "", "s"))
        .await
        .unwrap();
    assert_eq!(reply.outcome, Outcome::Written);
    a.stop().await;
}

/// Spec §4.8: a device keeps old content for `retention_days`. Bob keeps it for 30 days and
/// decides as if it were 31 days later, so he keeps only what the files show. `log` calls the rest
/// `collected`, but not a version whose content a file shows again. `restore` and `diff` fetch it
/// from Alice, who keeps it, and say `gone` once no device has it. `folder.toml` comes before the
/// config.
#[tokio::test(flavor = "multi_thread")]
async fn old_content_goes_after_retention_days() {
    let channels = tempdir();
    let a = Device::start("alice", Some(channels.path())).await;
    let later = || Options {
        myllra: Some(Arc::new(local(channels.path(), "bob"))),
        ahead: Duration::from_secs(31 * 24 * 3600),
        ..Options::default()
    };
    let b = Device::start_with_config(later(), "retention_days = 30\n").await;
    let join = JoinRequest {
        ticket: a.share(Some("team")).await,
        path: Some(b.files.display().to_string()),
        existing: false,
    };
    let folder = b.client.join(&join).await.unwrap().folder;
    let files: [(&str, &[&str]); 3] = [
        ("notes.md", &["one 51c2\n", "two 51c2\n", "one 51c2\n"]),
        ("old.md", &["old 7d0e\n", "new 7d0e\n"]),
        ("gone.md", &["gone 0c4f\n", "after 0c4f\n"]),
    ];
    for (path, texts) in files {
        for text in texts {
            a.client.write(&write(path, text, "s")).await.unwrap();
        }
    }
    until("bob has the files", || async {
        let mut shown = Vec::new();
        for (path, _) in files {
            shown.push(content(&b.client, path).await);
        }
        shown.iter().map(Option::as_deref).collect::<Vec<_>>()
            == [Some("one 51c2\n"), Some("new 7d0e\n"), Some("after 0c4f\n")]
    })
    .await;
    let gone = async |device: &Device, path: &str| -> Vec<Option<String>> {
        let log = device.client.log(&target(path)).await.unwrap();
        log.entries.into_iter().map(|entry| entry.gone).collect()
    };
    let collected = Some("collected".to_owned());
    assert_eq!(gone(&b, "notes.md").await, [None, collected.clone(), None]);
    assert_eq!(gone(&b, "old.md").await, [None, collected.clone()]);
    assert_eq!(gone(&a, "old.md").await, [None, None]);

    let restore = |path: &str| RestoreRequest {
        target: target(path),
        caller: caller("s"),
        version: "v1".into(),
        why: None,
        base: None,
        force: false,
    };
    b.client.restore(&restore("old.md")).await.unwrap();
    let restored = content(&b.client, "old.md").await;
    assert_eq!(restored.as_deref(), Some("old 7d0e\n"));
    let diff = |path: &str| DiffRequest {
        target: target(path),
        from: Some("v1".into()),
        to: Some("v2".into()),
    };
    let shown = b
        .client
        .diff(&diff("notes.md"))
        .await
        .unwrap()
        .diff
        .unwrap();
    assert!(shown.contains("+two 51c2"), "{shown}");

    a.stop().await;
    let error = b.client.restore(&restore("gone.md")).await.unwrap_err();
    assert_eq!(error.code(), "gone");
    assert!(
        error.to_string().contains("more than 30 days ago"),
        "{error}"
    );
    let error = b.client.diff(&diff("gone.md")).await.unwrap_err();
    assert_eq!(error.code(), "gone");

    let meta = b.home().join("folders").join(folder).join("folder.toml");
    let before = fs::read_to_string(&meta).unwrap();
    fs::write(&meta, format!("retention_days = 0\n{before}")).unwrap();
    let b = b.restart(later()).await;
    assert_eq!(gone(&b, "gone.md").await, [None, None]);
    b.stop().await;
}

/// The files under `dir` that have these bytes in them.
fn holding(dir: &Path, bytes: &[u8]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        match entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            true => found.extend(holding(&path, bytes)),
            false => {
                // A file that goes meanwhile holds nothing.
                let data = fs::read(&path).unwrap_or_default();
                if data.windows(bytes.len()).any(|window| window == bytes) {
                    found.push(path);
                }
            }
        }
    }
    found
}
