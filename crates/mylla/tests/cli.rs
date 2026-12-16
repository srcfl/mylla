//! The `mylla` command, as in the demo in the README: two daemons on one machine, channels in a
//! directory instead of a Myllra server.

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

use tempfile::TempDir;

/// On a real disk. In many places, `/tmp` is in memory and small.
fn tempdir() -> TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

#[track_caller]
fn until(what: &str, mut check: impl FnMut() -> bool) {
    let start = Instant::now();
    while !check() {
        assert!(start.elapsed() < Duration::from_secs(60), "never {what}");
        sleep(Duration::from_millis(50));
    }
}

struct Daemon {
    home: PathBuf,
    files: PathBuf,
    /// Nothing from the environment of the test may lead to a real Myllra.
    env: PathBuf,
    child: Child,
}

impl Daemon {
    fn start(dir: &Path, name: &str, channels: &Path) -> Self {
        Self::start_with(dir, name, channels, "")
    }

    /// With more lines in the config.
    fn start_with(dir: &Path, name: &str, channels: &Path, more: &str) -> Self {
        let home = dir.join(format!("{name}-home"));
        let files = dir.join(format!("{name}-files"));
        let env = dir.join(format!("{name}-env"));
        for dir in [&home, &env] {
            fs::create_dir_all(dir).unwrap();
        }
        let config = format!(
            "agent = \"{name}-claude\"\nperson = \"{name}\"\nrelay = \"off\"\nlookup = \"off\"\n\
             listen = \"127.0.0.1:0\"\nmyllra = \"file://{}\"\npoll_secs = 1\nsummary_secs = 1\n{more}",
            channels.display()
        );
        fs::write(home.join("config.toml"), config).unwrap();
        let log = fs::File::create(dir.join(format!("{name}.log"))).unwrap();
        let child = command(&home, &env)
            .arg("daemon")
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap();
        let daemon = Self {
            home,
            files,
            env,
            child,
        };
        until("the daemon answers", || {
            daemon.run(&["status"]).status.success()
        });
        daemon
    }

    fn run(&self, args: &[&str]) -> Output {
        command(&self.home, &self.env).args(args).output().unwrap()
    }

    #[track_caller]
    fn ok(&self, args: &[&str]) -> String {
        let output = self.run(args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{args:?}: {stderr}");
        String::from_utf8(output.stdout).unwrap()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let pid = self.child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        let start = Instant::now();
        while self.child.try_wait().ok().flatten().is_none() {
            if start.elapsed() > Duration::from_secs(20) {
                let _ = self.child.kill();
                break;
            }
            sleep(Duration::from_millis(50));
        }
    }
}

fn command(home: &Path, env: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mylla"));
    command
        .arg("--home")
        .arg(home)
        .env_remove("MYLLA_HOME")
        .env_remove("MYLLRA_URL")
        .env_remove("MYLLRA_TOKEN")
        .env_remove("MYLLRA_KEY")
        .env_remove("MYLLRA_AGENT")
        .env("HOME", env)
        .env("XDG_CONFIG_HOME", env)
        .env("XDG_DATA_HOME", env);
    command
}

#[test]
fn two_daemons_and_the_commands_of_the_readme() {
    let dir = tempdir();
    let channels = dir.path().join("channels");
    let alice = Daemon::start(dir.path(), "alice", &channels);
    let bob = Daemon::start(dir.path(), "bob", &channels);

    // Nothing is running for a home without a daemon.
    let none = command(&dir.path().join("nobody"), &alice.env)
        .arg("status")
        .output()
        .unwrap();
    assert!(!none.status.success());
    assert!(String::from_utf8_lossy(&none.stderr).contains("mylla daemon"));

    fs::create_dir(&alice.files).unwrap();
    fs::write(alice.files.join("notes.md"), "first line\n").unwrap();
    let files = alice.files.to_str().unwrap();
    let shared = alice.ok(&["share", files, "--channel", "demo"]);
    let ticket = shared
        .split_whitespace()
        .find(|word| word.starts_with("mylla:"))
        .unwrap_or_else(|| panic!("no ticket in {shared}"));
    assert!(shared.contains("posted in the channel"), "{shared}");

    let joined = bob.ok(&["join", ticket, bob.files.to_str().unwrap()]);
    assert!(joined.contains("Joined alice-files"), "{joined}");
    let on_bob = bob.files.join("notes.md");
    until("the note is on bob's disk", || {
        fs::read_to_string(&on_bob).ok().as_deref() == Some("first line\n")
    });

    // Bob edits the file in his directory. Alice gets it, as his.
    fs::write(&on_bob, "first line\nsecond line\n").unwrap();
    let on_alice = alice.files.join("notes.md");
    until("bob's edit is on alice's disk", || {
        fs::read_to_string(&on_alice).ok().as_deref() == Some("first line\nsecond line\n")
    });
    let log = alice.ok(&["log", on_alice.to_str().unwrap()]);
    let lines: Vec<_> = log.lines().collect();
    assert_eq!(lines.len(), 2, "{log}");
    assert!(
        lines[0].contains("v2") && lines[0].contains("bob-claude (bob)"),
        "{log}"
    );
    assert!(
        lines[1].contains("v1") && lines[1].contains("alice-claude (alice)"),
        "{log}"
    );
    assert!(log.contains("best effort"), "{log}");
    let why = alice.ok(&["why", on_alice.to_str().unwrap()]);
    assert!(why.contains("bob-claude"), "{why}");
    let blame = alice.ok(&["blame", on_alice.to_str().unwrap()]);
    assert!(blame.contains("v1 alice-claude | first line"), "{blame}");
    assert!(blame.contains("v2 bob-claude   | second line"), "{blame}");
    let diff = alice.ok(&["diff", on_alice.to_str().unwrap()]);
    assert!(diff.contains("+second line"), "{diff}");

    // A restore is a new version, and reaches the other device.
    let restore = format!("{}@v1", on_alice.display());
    let restored = alice.ok(&["restore", &restore, "--why", "too early"]);
    assert!(restored.contains("the current version"), "{restored}");
    until("the restore is on bob's disk", || {
        fs::read_to_string(&on_bob).ok().as_deref() == Some("first line\n")
    });
    let log = bob.ok(&["--json", "log", "notes.md", "--folder", "alice-files"]);
    let log: serde_json::Value = serde_json::from_str(&log).unwrap();
    assert_eq!(log["entries"][0]["kind"], "restore");
    assert_eq!(log["entries"][0]["why"], "too early");

    // A file name cannot drive the terminal of someone who looks at it. One with a control
    // character is not synced at all, and its name is escaped where it is listed.
    fs::write(alice.files.join("evil\x1b[2J.md"), "x\n").unwrap();
    until("the file is skipped", || {
        alice.ok(&["status"]).contains("skipped: evil")
    });
    let status = alice.ok(&["status"]);
    assert!(
        !status.contains('\x1b') && status.contains("evil\\u{1b}[2J.md"),
        "{status}"
    );
    fs::write(alice.files.join("evil\u{202e}dm.md"), "x\n").unwrap();
    until("the file is on bob's disk", || {
        bob.files.join("evil\u{202e}dm.md").exists()
    });
    let list = bob.ok(&["list"]);
    assert!(
        !list.contains('\u{202e}') && list.contains("evil\\u{202e}dm.md"),
        "{list}"
    );

    let status = bob.ok(&["status"]);
    assert!(status.contains("alice-claude (alice) writer"), "{status}");
    assert!(status.contains("connected"), "{status}");
    let status = bob.ok(&["--json", "status"]);
    let status: serde_json::Value = serde_json::from_str(&status).unwrap();
    assert_eq!(status["folders"][0]["role"], "writer");
    assert_eq!(status["folders"][0]["channel"], "demo");

    // The channel has the bindings, the ticket and summaries, and nothing that pings.
    let posts = fs::read_to_string(channels.join("demo.jsonl")).unwrap();
    assert_eq!(posts.matches("mylla:bind v=1").count(), 2, "{posts}");
    until("bob's change is summarized", || {
        let posts = fs::read_to_string(channels.join("demo.jsonl")).unwrap();
        posts.contains("mylla: alice-files: bob-claude changed notes.md")
    });

    // Alice's agent takes a lease before a long rewrite. Bob's sees it, and cannot take it.
    let notes = on_alice.to_str().unwrap();
    let leased = alice.ok(&["lease", notes, "--note", "rewriting", "--ttl", "5m"]);
    assert!(leased.starts_with("Leased notes.md until "), "{leased}");
    assert!(leased.ends_with(": \"rewriting\".\n"), "{leased}");
    let held = bob.run(&["lease", "notes.md", "--folder", "alice-files"]);
    let why = String::from_utf8_lossy(&held.stderr);
    assert!(
        !held.status.success() && why.contains("alice-claude (alice) holds a lease on notes.md"),
        "{why}"
    );
    let status = bob.ok(&["status"]);
    assert!(
        status.contains("leased by alice-claude (alice): notes.md until"),
        "{status}"
    );
    let released = alice.ok(&["lease", notes, "--release"]);
    assert_eq!(released, "Released the lease on notes.md.\n");

    // The history becomes Git commits, on a branch of their own; a second run writes nothing.
    let repo = dir.path().join("export.git");
    let repo = repo.to_str().unwrap();
    let exported = alice.ok(&["git", "export", "alice-files", repo]);
    assert!(exported.starts_with("Wrote "), "{exported}");
    assert!(
        exported.contains(" commits of mylla/alice-files in "),
        "{exported}"
    );
    let again = alice.ok(&["git", "export", files, repo]);
    assert!(
        again.contains("mylla/alice-files in ") && again.contains(" commits already"),
        "{again}"
    );
}

/// `mylla mcp` speaks MCP on stdio and passes each call to the daemon.
#[test]
fn mcp_tools_reach_the_daemon() {
    use std::io::{BufRead, BufReader, Write};

    let dir = tempdir();
    let channels = dir.path().join("channels");
    let alice = Daemon::start(dir.path(), "alice", &channels);
    fs::create_dir(&alice.files).unwrap();
    alice.ok(&["share", alice.files.to_str().unwrap()]);

    let mut mcp = command(&alice.home, &alice.env)
        .args(["mcp", "--session", "chat-1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut to = mcp.stdin.take().unwrap();
    let mut from = BufReader::new(mcp.stdout.take().unwrap());
    let mut call = |id: u64, method: &str, params: serde_json::Value| {
        let request =
            serde_json::json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        writeln!(to, "{request}").unwrap();
        if method == "initialize" {
            writeln!(
                to,
                r#"{{"jsonrpc":"2.0","method":"notifications/initialized"}}"#
            )
            .unwrap();
        }
        let mut line = String::new();
        from.read_line(&mut line).unwrap();
        let reply: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(reply["id"], id, "{reply}");
        reply["result"].clone()
    };
    let info = call(
        1,
        "initialize",
        serde_json::json!({"protocolVersion": "2025-06-18", "capabilities": {},
                           "clientInfo": {"name": "test", "version": "1"}}),
    );
    assert_eq!(info["serverInfo"]["name"], "mylla");
    let tools = call(2, "tools/list", serde_json::json!({}));
    let names: Vec<_> = tools["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect();
    assert!(names.contains(&"write".to_owned()) && names.contains(&"blame".to_owned()));

    let text =
        |result: &serde_json::Value| result["content"][0]["text"].as_str().unwrap().to_owned();
    let written = call(
        3,
        "tools/call",
        serde_json::json!({"name": "write", "arguments":
            {"path": "memory.md", "content": "from mcp\n", "why": "remember this"}}),
    );
    assert_ne!(written["isError"], true, "{written}");
    assert!(
        text(&written).contains("\"outcome\": \"written\""),
        "{written}"
    );
    let read = call(
        4,
        "tools/call",
        serde_json::json!({"name": "read", "arguments": {"path": "memory.md"}}),
    );
    assert!(text(&read).contains("from mcp"), "{read}");
    let refused = call(
        5,
        "tools/call",
        serde_json::json!({"name": "write", "arguments":
            {"path": "k.md", "content": "sk-ant-abcdefghijklmnopqrstuvwxyz"}}),
    );
    assert_eq!(refused["isError"], true, "{refused}");
    assert!(text(&refused).starts_with("secret_in_text"), "{refused}");

    drop(to);
    mcp.wait().unwrap();
    let why = alice.ok(&["why", alice.files.join("memory.md").to_str().unwrap()]);
    assert!(
        why.contains("session chat-1") && why.contains("remember this"),
        "{why}"
    );
    assert!(why.contains("exact"), "{why}");
}

/// A ticket names its folder, and anyone can make one. Without a directory, `mylla join` makes a
/// new one with that name here, and never takes one that is there already, such as `.ssh`.
#[test]
fn join_without_a_directory_makes_a_new_one() {
    use mylla::ticket::{Inviter, Ticket};
    use mylla_core::op::{DeviceKey, Genesis};

    let dir = tempdir();
    let bob = Daemon::start(dir.path(), "bob", &dir.path().join("channels"));
    let owner = DeviceKey::from_bytes(&[1; 32]).id();
    let ticket = |name: &str| {
        let ticket = Ticket {
            genesis: Genesis {
                v: Genesis::VERSION,
                owner,
                name: name.into(),
                nonce: [7; 16],
            },
            inviters: vec![Inviter {
                device: owner,
                addrs: Vec::new(),
                relay: None,
            }],
            channel: None,
        };
        ticket.to_string()
    };
    let here = dir.path().join("here");
    fs::create_dir_all(here.join(".ssh")).unwrap();
    fs::write(here.join(".ssh/id_test"), "PRIVATE KEY MATERIAL\n").unwrap();
    fs::create_dir(here.join("notes")).unwrap();
    let join = |ticket: &str| {
        let output = command(&bob.home, &bob.env)
            .current_dir(&here)
            .args(["join", ticket])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        (output.status.success(), stderr)
    };
    let (ok, stderr) = join(&ticket(".ssh"));
    assert!(!ok && stderr.contains("starts with a dot"), "{stderr}");
    let (ok, stderr) = join(&ticket("notes"));
    assert!(!ok && stderr.contains("here already"), "{stderr}");
    assert!(bob.ok(&["status"]).contains("No folders yet"));

    fs::remove_dir(here.join("notes")).unwrap();
    let (ok, stderr) = join(&ticket("notes"));
    assert!(ok, "{stderr}");
    assert!(here.join("notes").is_dir());
}

#[test]
fn the_version_names_the_commit() {
    let output = Command::new(env!("CARGO_BIN_EXE_mylla"))
        .arg("--version")
        .output()
        .unwrap();
    assert!(output.status.success());
    let commit = env!("MYLLA_COMMIT");
    let expected = format!("mylla {} ({commit})\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
    // Built in a checkout, without a commit given: the one that Git has checked out.
    let head = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output();
    if let Ok(head) = head
        && head.status.success()
        && std::env::var_os("MYLLA_COMMIT").is_none()
    {
        let head = String::from_utf8(head.stdout).unwrap();
        assert!(
            commit.len() == 12 && head.starts_with(commit),
            "{commit}, {head}"
        );
    }
}

/// A unix socket has room for a path of about 100 bytes, fewer on macOS than on Linux. A home that
/// is deeper than that is refused with the reason, and before the daemon starts.
#[test]
fn a_home_too_deep_for_its_socket_says_so() {
    let dir = tempdir();
    let home = dir.path().join("h".repeat(120));
    let env = dir.path().join("env");
    for args in [&["status"][..], &["daemon"]] {
        let output = command(&home, &env).args(args).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{args:?}");
        assert!(
            stderr.contains("too long for a unix socket"),
            "{args:?}: {stderr}"
        );
    }
    assert!(!home.exists(), "the daemon started");
}

/// A command that runs on, and the lines of its standard error as they come.
fn spawn(daemon: &Daemon, args: &[&str]) -> (Child, std::sync::mpsc::Receiver<String>) {
    use std::io::BufRead;

    let mut child = command(&daemon.home, &daemon.env)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let (lines, read) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stderr).lines() {
            let Ok(line) = line else { return };
            if lines.send(line).is_err() {
                return;
            }
        }
    });
    (child, read)
}

/// The first line of standard error that `find` finds something in.
#[track_caller]
fn wait_for(
    lines: &std::sync::mpsc::Receiver<String>,
    find: impl Fn(&str) -> Option<String>,
) -> String {
    loop {
        let line = lines
            .recv_timeout(Duration::from_secs(60))
            .expect("the command printed what it should");
        if let Some(found) = find(&line) {
            return found;
        }
    }
}

#[track_caller]
fn finished(child: Child) -> String {
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(output.status.success(), "{stdout}");
    stdout
}

/// Uses a link of the passkey page as a browser on this machine would, with a software passkey.
fn use_link(url: &str, soft: &mut webauthn_authenticator_rs::softpasskey::SoftPasskey) {
    use webauthn_authenticator_rs::WebauthnAuthenticator;
    use webauthn_rs::prelude::Url;

    mylla::install_crypto();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let origin = url.split("/c/").next().unwrap().to_owned();
        let ask: serde_json::Value = http
            .get(format!("{url}/ask"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let at = Url::parse(&origin).unwrap();
        let options = ask["options"].clone();
        let reply = match ask["kind"].as_str().unwrap() {
            "register" => serde_json::to_value(
                soft.do_registration(at, serde_json::from_value(options).unwrap())
                    .unwrap(),
            ),
            _ => serde_json::to_value(
                soft.do_authentication(at, serde_json::from_value(options).unwrap())
                    .unwrap(),
            ),
        };
        let sent = http
            .post(url)
            .header("origin", origin)
            .json(&reply.unwrap())
            .send()
            .await
            .unwrap();
        assert!(sent.status().is_success());
    });
}

#[test]
fn passkeys_and_pairing_from_the_command_line() {
    let dir = tempdir();
    let channels = dir.path().join("channels");
    let more = "passkey_port = 0\npair_channel = \"pairing\"\n";
    let alice = Daemon::start_with(dir.path(), "alice", &channels, more);
    let bob = Daemon::start_with(dir.path(), "bob", &channels, more);
    assert!(alice.ok(&["passkey", "list"]).contains("No passkeys yet"));

    // Pairing needs the person.
    fs::create_dir(&alice.files).unwrap();
    fs::write(alice.files.join("notes.md"), "first line\n").unwrap();
    alice.ok(&["share", alice.files.to_str().unwrap()]);
    let output = alice.run(&["pair", "--yes"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && stderr.contains("mylla passkey login"),
        "{stderr}"
    );

    let mut soft = webauthn_authenticator_rs::softpasskey::SoftPasskey::new(true);
    let (child, lines) = spawn(&alice, &["passkey", "register", "--label", "laptop"]);
    let link = |line: &str| {
        let url = line.trim();
        url.starts_with("http://localhost:").then(|| url.to_owned())
    };
    use_link(&wait_for(&lines, link), &mut soft);
    let registered = finished(child);
    assert!(registered.contains("registered passkey"), "{registered}");
    assert!(registered.contains("mylla passkey login"), "{registered}");
    let (child, lines) = spawn(&alice, &["passkey", "login"]);
    use_link(&wait_for(&lines, link), &mut soft);
    let signed_in = finished(child);
    assert!(signed_in.contains("may invite devices"), "{signed_in}");
    let listed = alice.ok(&["passkey", "list"]);
    assert!(
        listed.contains("laptop") && listed.contains("http://localhost:"),
        "{listed}"
    );
    let removed = alice.run(&["passkey", "remove", "laptop"]);
    let stderr = String::from_utf8_lossy(&removed.stderr);
    assert!(
        !removed.status.success() && stderr.contains("last passkey"),
        "{stderr}"
    );

    // The member shows a code; bob types it. Bob is another person, so no passkey vouches.
    let (member, lines) = spawn(&alice, &["pair", "--yes"]);
    let code = wait_for(&lines, |line| {
        let code = line.trim().strip_prefix("mylla pair ")?;
        Some(code.to_owned())
    });
    // Without a directory, as `join`: a new one with the folder's name, here.
    let here = dir.path().join("bob-place");
    fs::create_dir(&here).unwrap();
    let output = command(&bob.home, &bob.env)
        .args(["pair", &code])
        .current_dir(&here)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let joined = String::from_utf8(output.stdout).unwrap();
    assert!(joined.contains("Joined alice-files in "), "{joined}");
    assert!(finished(member).contains("Paired"));
    let bob_files = here.join("alice-files");
    until("the files come to bob", || {
        fs::read_to_string(bob_files.join("notes.md")).is_ok_and(|text| text == "first line\n")
    });
    let status = alice.ok(&["status"]);
    assert!(status.contains("bob-claude (bob) writer"), "{status}");
    assert!(status.contains("Signed in with a passkey"), "{status}");
}
