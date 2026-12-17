//! T4 (docs/PLAN.md): no write is lost when a daemon is killed with `kill -9`. Two daemons share a
//! folder. In each round, people save files on both disks and agents write through the API of both,
//! while each daemon writes what the other sends. One of them is killed at a random moment, the
//! saves go on, and it is started again. Then both must have every file as it was saved last, every
//! write that the API took must be in the history on both, and nothing else may be there: no
//! temporary files, no conflict copies.
//!
//! `MYLLA_CRASH_ROUNDS=50` runs the 50 rounds of T4, `MYLLA_CRASH_SEED=<n>` picks other moments.
//! `MYLLA_CRASH_KEEP=1` keeps the directory of the daemons, with their logs, and `MYLLA_LOG` says
//! what they log, as for any daemon.
//!
//! Without a lookup service, a daemon only knows the address of a device that was in its ticket. So
//! when the one that shared the folder is killed, it waits for the other one to dial it again, which
//! happens once QUIC has given up on the old connection, after 30 s. When the other one is killed,
//! it dials again at once, and that ends the old connection at the other end.

use std::{
    collections::BTreeMap,
    fs,
    net::UdpSocket,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, sleep},
    time::{Duration, Instant},
};

use mylla::api::{
    Client,
    types::{Caller, Status, Target, WriteRequest},
};
use rand::{RngExt, SeedableRng, rngs::StdRng};
use tempfile::TempDir;

/// One for each daemon.
const ROUNDS: u32 = 2;
const FOLDER: &str = "alice-files";

/// On a real disk. In many places, `/tmp` is in memory and small.
fn tempdir() -> TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

#[track_caller]
fn until(what: &str, check: impl FnMut() -> bool) {
    until_or_show(what, &[], check);
}

/// The same, and if it never comes, shows why: what each daemon says, and the end of its log.
#[track_caller]
fn until_or_show(what: &str, daemons: &[Daemon], mut check: impl FnMut() -> bool) {
    let start = Instant::now();
    while !check() {
        if start.elapsed() >= Duration::from_secs(90) {
            for daemon in daemons {
                let status = daemon.status().map(|status| {
                    let status = serde_json::to_string_pretty(&status);
                    status.unwrap_or_else(|error| error.to_string())
                });
                let log = fs::read_to_string(&daemon.log).unwrap_or_default();
                let lines: Vec<_> = log.lines().collect();
                let tail = lines[lines.len().saturating_sub(100)..].join("\n");
                let name = daemon.name;
                eprintln!("{name} says {status:?}\nThe end of its log:\n{tail}\n");
            }
            panic!("never {what}");
        }
        sleep(Duration::from_millis(100));
    }
}

fn runtime() -> tokio::runtime::Runtime {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    runtime.enable_all().build().unwrap()
}

struct Daemon {
    name: &'static str,
    home: PathBuf,
    files: PathBuf,
    /// Nothing from the environment of the test may lead to a real Myllra.
    env: PathBuf,
    log: PathBuf,
    child: Option<Child>,
}

impl Daemon {
    /// With a port of its own, so that the other one finds it again after a restart.
    fn new(dir: &Path, name: &'static str, channels: &Path) -> Self {
        let home = dir.join(format!("{name}-home"));
        let env = dir.join(format!("{name}-env"));
        for dir in [&home, &env] {
            fs::create_dir_all(dir).unwrap();
        }
        let port = UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let config = format!(
            "agent = \"{name}-claude\"\nperson = \"{name}\"\nrelay = \"off\"\nlookup = \"off\"\n\
             listen = \"127.0.0.1:{port}\"\nmyllra = \"file://{}\"\npoll_secs = 1\n\
             summary_secs = 1\n",
            channels.display()
        );
        fs::write(home.join("config.toml"), config).unwrap();
        let mut daemon = Self {
            name,
            files: dir.join(format!("{name}-files")),
            log: dir.join(format!("{name}.log")),
            home,
            env,
            child: None,
        };
        daemon.start();
        daemon
    }

    fn start(&mut self) {
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .unwrap();
        let child = self
            .command()
            .arg("daemon")
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap();
        self.child = Some(child);
        until("the daemon answers", || self.status().is_some());
    }

    /// `kill -9`.
    fn kill(&mut self) {
        let mut child = self.child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mylla"));
        command
            .arg("--home")
            .arg(&self.home)
            .env_remove("MYLLA_HOME")
            .env_remove("MYLLRA_URL")
            .env_remove("MYLLRA_TOKEN")
            .env_remove("MYLLRA_KEY")
            .env_remove("MYLLRA_AGENT")
            .env("HOME", &self.env)
            .env("XDG_CONFIG_HOME", &self.env)
            .env("XDG_DATA_HOME", &self.env);
        command
    }

    #[track_caller]
    fn ok(&self, args: &[&str]) -> String {
        let output = self.command().args(args).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{args:?}: {stderr}");
        String::from_utf8(output.stdout).unwrap()
    }

    fn client(&self) -> Client {
        Client::new(&self.home.join("api.sock")).unwrap()
    }

    fn status(&self) -> Option<Status> {
        runtime().block_on(self.client().status()).ok()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let pid = child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        let start = Instant::now();
        while child.try_wait().ok().flatten().is_none() {
            if start.elapsed() > Duration::from_secs(20) {
                let _ = child.kill();
                break;
            }
            sleep(Duration::from_millis(50));
        }
    }
}

/// What has been saved on a disk, last text first by name.
type Saved = Arc<Mutex<BTreeMap<String, String>>>;
/// What the API took: path and op.
type Taken = Arc<Mutex<Vec<(String, String)>>>;

/// Saves files in a directory until `stop`: new ones, and one that changes again and again, in
/// place as most programs do.
fn save(
    dir: PathBuf,
    prefix: String,
    saved: Saved,
    stop: Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut k = 0;
        while !stop.load(Ordering::Relaxed) {
            k += 1;
            let text = format!("{prefix} save {k}\n");
            let name = match k % 3 {
                0 => format!("{prefix}/edit.md"),
                _ => format!("{prefix}/{k}.md"),
            };
            fs::create_dir_all(dir.join(&prefix)).unwrap();
            fs::write(dir.join(&name), &text).unwrap();
            saved.lock().unwrap().insert(name, text);
            sleep(Duration::from_millis(7));
        }
    })
}

/// Writes through the API until `stop`. What fails, since the daemon is gone, does not count.
fn write(
    socket: PathBuf,
    prefix: String,
    taken: Taken,
    stop: Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let runtime = runtime();
        let client = Client::new(&socket).unwrap();
        let mut k = 0;
        while !stop.load(Ordering::Relaxed) {
            k += 1;
            let path = format!("{prefix}/{k}.md");
            let request = WriteRequest {
                target: Target {
                    folder: Some(FOLDER.into()),
                    path: path.clone(),
                },
                caller: Caller {
                    session: Some("crash".into()),
                    client: Some("test".into()),
                },
                content: Some(format!("{prefix} write {k}\n")),
                encoding: Default::default(),
                why: Some(format!("{prefix} {k}")),
                reference: None,
                base: None,
                force: false,
            };
            match runtime.block_on(client.write(&request)) {
                Ok(reply) => taken.lock().unwrap().push((path, reply.op)),
                Err(_) => sleep(Duration::from_millis(20)),
            }
        }
    })
}

/// The files in a directory and their text, apart from the temporary ones, which are listed apart.
fn files(dir: &Path) -> (BTreeMap<String, String>, Vec<String>) {
    let (mut files, mut temps) = (BTreeMap::new(), Vec::new());
    let mut dirs = vec![dir.to_owned()];
    while let Some(next) = dirs.pop() {
        for entry in fs::read_dir(&next).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let name = path.strip_prefix(dir).unwrap().to_str().unwrap().to_owned();
            if entry.file_type().unwrap().is_dir() {
                dirs.push(path);
            } else if name.contains(".mylla~") {
                temps.push(name);
            } else if let Ok(text) = fs::read_to_string(&path) {
                files.insert(name, text);
            }
        }
    }
    (files, temps)
}

fn in_sync(daemon: &Daemon) -> bool {
    let Some(status) = daemon.status() else {
        return false;
    };
    status.folders.iter().all(|folder| folder.in_sync)
}

#[test]
fn no_write_is_lost_when_a_daemon_is_killed() {
    let number = |name| std::env::var(name).ok().map(|value| value.parse().unwrap());
    let rounds = number("MYLLA_CRASH_ROUNDS").unwrap_or(ROUNDS.into());
    let mut rng = StdRng::seed_from_u64(number("MYLLA_CRASH_SEED").unwrap_or(0));
    let mut dir = tempdir();
    if std::env::var_os("MYLLA_CRASH_KEEP").is_some() {
        dir.disable_cleanup(true);
        println!("the daemons are in {}", dir.path().display());
    }
    let channels = dir.path().join("channels");
    let mut daemons = [
        Daemon::new(dir.path(), "alice", &channels),
        Daemon::new(dir.path(), "bob", &channels),
    ];
    let [alice, bob] = &daemons;
    fs::create_dir(&alice.files).unwrap();
    let shared = alice.ok(&["share", alice.files.to_str().unwrap(), "--channel", "crash"]);
    let ticket = shared
        .split_whitespace()
        .find(|word| word.starts_with("mylla:"))
        .unwrap();
    bob.ok(&["join", ticket, bob.files.to_str().unwrap()]);
    until_or_show("both are in sync", &daemons, || daemons.iter().all(in_sync));

    let saved: Saved = Saved::default();
    let taken: Taken = Taken::default();
    for round in 0..rounds {
        let victim = round as usize % 2;
        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::new();
        for daemon in &daemons {
            let prefix = format!("{}-{round}", daemon.name);
            let (saved, stop_saving) = (saved.clone(), stop.clone());
            workers.push(save(
                daemon.files.clone(),
                prefix.clone(),
                saved,
                stop_saving,
            ));
            let socket = daemon.home.join("api.sock");
            let prefix = format!("api-{prefix}");
            workers.push(write(socket, prefix, taken.clone(), stop.clone()));
        }
        sleep(Duration::from_millis(rng.random_range(50..600)));
        daemons[victim].kill();
        sleep(Duration::from_millis(rng.random_range(0..300)));
        stop.store(true, Ordering::Relaxed);
        for worker in workers {
            worker.join().unwrap();
        }
        let started = Instant::now();
        daemons[victim].start();
        let up = started.elapsed();

        let saved = saved.lock().unwrap().clone();
        let checked = || {
            if !daemons.iter().all(in_sync) {
                return false;
            }
            let [(a, _), (b, _)] = daemons.each_ref().map(|daemon| files(&daemon.files));
            let has_saved = saved.iter().all(|(name, text)| a.get(name) == Some(text));
            a == b && has_saved
        };
        until_or_show(&format!("in sync after round {round}"), &daemons, checked);
        let synced = started.elapsed();
        // The file that a write replaced stays for a second, for a program that still writes into
        // it (PLAN 5.8).
        let no_temps = || {
            daemons
                .iter()
                .all(|daemon| files(&daemon.files).1.is_empty())
        };
        until(&format!("no temporary files after round {round}"), no_temps);
        for daemon in &daemons {
            let (files, _) = files(&daemon.files);
            let copies: Vec<_> = files
                .keys()
                .filter(|name| name.contains(".conflict-"))
                .collect();
            assert!(
                copies.is_empty(),
                "{copies:?} on {} after round {round}",
                daemon.name
            );
            let status = daemon.status().unwrap();
            let folder = &status.folders[0];
            let files = folder.files.as_ref().unwrap();
            assert!(
                files.left_over.is_empty() && files.blocked.is_empty(),
                "{files:?}"
            );
        }
        let runtime = runtime();
        for (path, op) in taken.lock().unwrap().iter() {
            for daemon in &daemons {
                let target = Target {
                    folder: Some(FOLDER.into()),
                    path: path.clone(),
                };
                let log = runtime.block_on(daemon.client().log(&target)).unwrap();
                let has_it = log.entries.iter().any(|entry| entry.op == *op);
                assert!(
                    has_it,
                    "{path} {op} is lost on {} after round {round}",
                    daemon.name
                );
            }
        }
        println!(
            "round {round}: killed {}, up after {up:?}, in sync after {synced:?}, {} saved, {} written",
            daemons[victim].name,
            saved.len(),
            taken.lock().unwrap().len()
        );
    }
}
