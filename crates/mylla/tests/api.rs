//! The agent API over its socket, with daemons in this process and channels in a directory.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use mylla::{
    api::{
        self, Client,
        types::{
            BlameRequest, Caller, DiffRequest, JoinRequest, Outcome, ReadRequest, RestoreRequest,
            ShareRequest, Target, WriteRequest,
        },
    },
    daemon::{Daemon, Options, SOCKET},
    myllra::{Identity, Local, Myllra},
};
use tempfile::TempDir;
use tokio::time::sleep;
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
    files: PathBuf,
}

impl Device {
    /// A daemon whose channels are in `channels`, or that has no Myllra.
    async fn start(name: &str, channels: Option<&Path>) -> Self {
        let dir = tempdir();
        let home = dir.path().join("home");
        fs::create_dir(&home).unwrap();
        let config = "relay = \"off\"\nlookup = \"off\"\nlisten = \"127.0.0.1:0\"\n\
                      poll_secs = 1\nsummary_secs = 1\nmyllra = \"off\"\n";
        fs::write(home.join("config.toml"), config).unwrap();
        let myllra = channels.map(|channels| {
            let me = Identity {
                agent: format!("{name}-claude"),
                person: name.into(),
            };
            Arc::new(Local::new(channels, me).unwrap()) as Arc<dyn Myllra>
        });
        let options = Options {
            myllra,
            ..Options::default()
        };
        let daemon = Daemon::start(&home, options).await.unwrap();
        let stop = CancellationToken::new();
        let socket = home.join(SOCKET);
        tokio::spawn({
            let (daemon, socket, stop) = (daemon.clone(), socket.clone(), stop.clone());
            async move { api::serve(daemon, &socket, stop).await.unwrap() }
        });
        let client = Client::new(&socket).unwrap();
        until("answers", || async { client.status().await.is_ok() }).await;
        let files = dir.path().join("files");
        fs::create_dir(&files).unwrap();
        let files = files.canonicalize().unwrap();
        Self {
            dir,
            daemon,
            client,
            stop,
            files,
        }
    }

    async fn share(&self, channel: Option<&str>) -> String {
        let request = ShareRequest {
            path: self.files.display().to_string(),
            channel: channel.map(Into::into),
        };
        self.client.share(&request).await.unwrap().ticket
    }

    async fn stop(self) {
        self.stop.cancel();
        self.daemon.close().await;
        drop(self.dir);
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

    // Bob watches, alice writes.
    let watch = {
        let client = b.client.clone();
        tokio::spawn(async move { client.watch(None, Duration::from_secs(30)).await })
    };
    sleep(Duration::from_millis(500)).await;
    a.client
        .write(&write("@all.md", "ping\n", "s1"))
        .await
        .unwrap();
    let events = watch.await.unwrap().unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.path == "@all.md" && e.agent == "alice-claude"),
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
    a.stop().await;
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
