//! `mylla git export`: the history of a folder as Git commits (spec §6).
//!
//! Each op that counts becomes a commit, or each window of time with `--batch`, on a branch of a Git
//! repository. Who, which session and why come from the ops, and so do the times, so the same ops
//! give the same commits, down to their ids. A commit's files are what the ops so far leave at each
//! path, with the version that wins: conflict copies are not files in Git, though each side is in
//! the history. What the folder ignores, what was purged, and names that Git refuses are never
//! written.
//!
//! A run writes only what is new. Where an earlier run's commits no longer fit the ops, as after an
//! op that came late, a purge or new ignore rules, it writes again from the first commit that does
//! not, and the branch moves to the new commits. Content that is no longer on this device, as after
//! retention, comes from the commits that it replaces.
//!
//! After a purge, new rules or a change that stopped counting, the commits that were replaced have
//! content that no commit may have. Git deletes them, but only in a repository that the export
//! made, and the export says so until they are gone. So it does what a run that stopped before it
//! ended, as when the daemon died, had sent Git.
//!
//! The export trusts the commits on its branch: their `Mylla-` keys, and the content that it takes
//! from them for what is no longer on this device, are not checked against the ops.
//!
//! Git does the writing, through `git fast-import`: the program is there wherever a Git repository
//! is wanted, and a library for it would be by far the largest dependency of all (PLAN section 3).

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    ops::{Bound, Range},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use mylla_core::{
    chunk::{Content, MIN_CHUNK},
    id::{DeviceId, FolderId, OpId},
    op::Author,
    path::RelPath,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter},
    process::{Child, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::timeout,
};

use crate::{
    secret,
    store::{self, ContentStore, StoreError},
    text::shown,
};

/// The latest time that Git takes, in seconds: the end of the year 9999.
const MAX_SECS: i64 = 253_402_300_799;
/// How much of a reason goes in the first line of a commit.
const SUBJECT: usize = 72;
/// How many agents the first line of a batch names.
const NAMED: usize = 3;
/// The setting that marks a repository that the export made. Only there does it delete objects.
const MADE: &str = "mylla.export";
/// The setting that is there while a run writes: if it is there when a run starts, an earlier one
/// stopped before it ended, and the repository may have what it sent Git, which no ref has.
const WRITING: &str = "mylla.writing";

#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    /// The caller can do something about it.
    #[error("{0}")]
    Refused(String),
    #[error("cannot run git, which the export needs: {0}")]
    NoGit(io::Error),
    #[error("git {what} failed: {why}")]
    Git { what: String, why: String },
    #[error("cannot read the content of a file: {0}")]
    Store(#[from] store::StoreError),
    #[error("{0}")]
    Io(#[from] io::Error),
}

/// One op that counts, as the export needs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub id: OpId,
    pub writer: DeviceId,
    pub wall_ms: i64,
    /// `put`, `delete`, `move`, `restore`, `merge` or `purge`.
    pub kind: &'static str,
    /// The path that it is about: for a move, where the file went.
    pub path: RelPath,
    /// For a move, where the file was.
    pub from: Option<RelPath>,
    /// What it leaves at each path: content, or none for a deletion. Only paths that are exported.
    pub results: Vec<(RelPath, Option<Content>)>,
    /// Whether the folder's owner purged the content that it wrote. Then no commit has it.
    pub purged: bool,
    pub author: Author,
    /// Whether the device that wrote it was bound to its agent and person. If not, it only claims
    /// them, and the commit says so.
    pub verified: bool,
    pub why: Option<String>,
    pub reference: Option<String>,
}

/// How to lay the ops out as commits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Options {
    /// Only ops from this time on, in milliseconds since 1970, each as a commit of its own. What
    /// came before is one commit, of the folder as those ops left it.
    pub since_ms: Option<i64>,
    /// One commit for each window of this many milliseconds, by the writers' clocks.
    pub batch_ms: Option<i64>,
}

/// What a run did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Exported {
    /// The commit at the top of the branch, if the branch has one.
    pub head: Option<String>,
    /// How many commits the branch has.
    pub commits: usize,
    /// How many this run wrote.
    pub written: usize,
    /// How many commits of an earlier run this one replaced.
    pub replaced: usize,
    /// How many files the commits of this run left out, since their content is not on this device.
    pub missing: usize,
    /// Whether Git deleted the commits that were replaced, since they had content that was purged
    /// since, that the folder ignores now, or of a change that no longer counts; or what a run that
    /// stopped before it ended had sent Git.
    pub pruned: bool,
    /// Why the repository still has such commits or objects, and how they go. None if it has none.
    pub kept: Option<String>,
}

/// What the first commit says about the export as a whole.
pub struct Folder<'a> {
    pub id: FolderId,
    pub name: &'a str,
    /// A hash of the ignore rules that the export follows. Other rules make other commits.
    pub rules: String,
}

/// Whether Git takes a path. Besides `.git`, which no path in a folder is, Git refuses names that
/// are `.git` on Windows (`git~1`, `.git.`, `.git `, `.git:x`, also after a `\`), and a commit
/// with one of them would fail as a whole.
///
/// Nor are the files that Git reads for itself exported, under any name that Git takes for them:
/// `.gitmodules` and `.gitattributes`, since a host that checks what is pushed (`git fsck`) would
/// refuse the branch over a bad one, in every later run too, and attributes would change the files
/// that a checkout writes; and `.mailmap`, which would change who `git log` says made a change.
pub fn takes(path: &RelPath) -> bool {
    let ignorable = |c: &char| matches!(c, '\u{200c}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{206a}'..='\u{206f}' | '\u{feff}');
    !path.as_str().split(['/', '\\']).any(|part| {
        let part: String = part.chars().filter(|c| !ignorable(c)).collect();
        let part = part.split(':').next().unwrap_or_default();
        let part = part.trim_end_matches(['.', ' ']).to_ascii_lowercase();
        let git = [".git", "git~1", ".gitmodules", ".gitattributes", ".mailmap"];
        git.contains(&part.as_str())
            || is_short(&part, "gitmod", "gi7eba")
            || is_short(&part, "gitatt", "gi7d29")
    })
}

/// Whether Git takes a name, in lower case, for a short name that Windows gives a file whose name
/// starts with `.` and `long`: `long~1` to `long~4`, or eight characters: the start of `hashed`, a
/// `~` and digits.
fn is_short(name: &str, long: &str, hashed: &str) -> bool {
    if let Some(n) = name.strip_prefix(long).and_then(|n| n.strip_prefix('~')) {
        return matches!(n, "1" | "2" | "3" | "4");
    }
    let Some((start, n)) = name.split_once('~') else {
        return false;
    };
    name.len() == 8
        && hashed.starts_with(start)
        && n.starts_with(|c: char| matches!(c, '1'..='9'))
        && n.chars().all(|c| c.is_ascii_digit())
}

/// The default branch for a folder: `mylla/<name>`, with what Git does not take in a name as `-`.
pub fn branch_for(name: &str) -> String {
    let safe = |c: char| match c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
        true => c,
        false => '-',
    };
    let name: String = name.chars().map(safe).collect();
    let name = name.replace("..", "-");
    let name = name.trim_matches(['.', '-']);
    let name = name.strip_suffix(".lock").unwrap_or(name);
    match name {
        "" => "mylla/folder".into(),
        name => format!("mylla/{name}"),
    }
}

/// Whether Git takes `branch` as the name of a branch.
pub async fn is_branch_name(branch: &str) -> Result<bool, ExportError> {
    let name = format!("refs/heads/{branch}");
    let status = command().args(["check-ref-format", &name]).status().await;
    Ok(status.map_err(ExportError::NoGit)?.success())
}

/// `git`, with nothing from the daemon's environment or the user's config that could point it at
/// another repository, or make it run other programs.
fn command() -> Command {
    let mut command = Command::new("git");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("GIT_") {
            command.env_remove(name);
        }
    }
    command
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}

fn failed(what: &str, stderr: &[u8]) -> ExportError {
    let why = String::from_utf8_lossy(stderr);
    let why: Vec<_> = why
        .lines()
        .filter(|line| !line.trim().is_empty())
        .take(4)
        .collect();
    ExportError::Git {
        what: what.into(),
        why: shown(&why.join("; ")).into_owned(),
    }
}

/// A Git repository, through the `git` program.
pub struct Git {
    repo: PathBuf,
}

impl Git {
    fn command(&self) -> Command {
        let mut command = command();
        command.arg("-C").arg(&self.repo);
        command
    }

    /// Runs git, and returns what it printed, or why it failed.
    async fn run(&self, args: &[&str]) -> Result<String, ExportError> {
        let output = self.command().args(args).output().await;
        let output = output.map_err(ExportError::NoGit)?;
        match output.status.success() {
            true => Ok(String::from_utf8_lossy(&output.stdout).into_owned()),
            false => Err(failed(
                args.first().copied().unwrap_or("git"),
                &output.stderr,
            )),
        }
    }

    /// The repository at `path`: one that is there, or a new bare one if `path` is not there or is
    /// an empty directory. Never one that `path` is merely in. Not one that has `branch` checked
    /// out in any of its worktrees, since the export would not change their files.
    pub async fn open(path: &Path, branch: &str) -> Result<Self, ExportError> {
        let git = Self {
            repo: path.to_owned(),
        };
        let reference = format!("refs/heads/{branch}");
        let is_new = match std::fs::read_dir(path) {
            Ok(mut entries) => entries.next().is_none(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                std::fs::create_dir_all(path)?;
                true
            }
            Err(error) => return Err(error.into()),
        };
        if is_new {
            git.run(&["init", "--bare", "--quiet"]).await?;
            // So that a clone checks the export out.
            git.run(&["symbolic-ref", "HEAD", &reference]).await?;
            git.run(&["config", MADE, "true"]).await?;
            return Ok(git);
        }
        let dir = path.canonicalize()?;
        let found = git.run(&["rev-parse", "--absolute-git-dir"]).await;
        let found = found
            .ok()
            .and_then(|found| Path::new(found.trim()).canonicalize().ok());
        if found.as_ref() != Some(&dir) && found != Some(dir.join(".git")) {
            return Err(ExportError::Refused(format!(
                "{} has files and is not a Git repository; give a new or empty directory, or a \
                 repository",
                path.display()
            )));
        }
        // Older versions of Git do not list a branch that has no commit yet, as `HEAD` has.
        let bare = git.run(&["rev-parse", "--is-bare-repository"]).await?;
        let head = git.run(&["symbolic-ref", "--quiet", "HEAD"]).await;
        let is_head = bare.trim() == "false" && head.is_ok_and(|head| head.trim() == reference);
        let worktrees = git.run(&["worktree", "list", "--porcelain"]).await?;
        let checked_out = format!("branch {reference}");
        if is_head || worktrees.lines().any(|line| line == checked_out) {
            return Err(ExportError::Refused(format!(
                "{branch} is checked out in a worktree of {}, and the export would not change its \
                 files; check out another branch there, or export to another one with --branch",
                path.display()
            )));
        }
        Ok(git)
    }

    /// The values of a setting of the repository. None if it has none.
    async fn values(&self, key: &str) -> Result<Vec<String>, ExportError> {
        let output = self.command().args(["config", "--get-all", key]).output();
        let output = output.await.map_err(ExportError::NoGit)?;
        match output.status.code() {
            Some(0) => {
                let values = String::from_utf8_lossy(&output.stdout);
                Ok(values.lines().map(str::to_owned).collect())
            }
            Some(1) => Ok(Vec::new()),
            _ => Err(failed("config", &output.stderr)),
        }
    }

    /// Whether the export made the repository, so that it may delete what no ref has there.
    async fn is_made(&self) -> Result<bool, ExportError> {
        let made = self.values(MADE).await?;
        Ok(made.last().is_some_and(|made| made == "true"))
    }

    /// Notes that the commits from `first` to `head` have content that must go, before the branch
    /// leaves them: then a run that stops before they are gone leaves the note for the next one.
    async fn must_prune(&self, branch: &str, first: &str, head: &str) -> Result<(), ExportError> {
        let (key, note) = (pending(branch), format!("{first} {head}"));
        if !self.values(&key).await?.contains(&note) {
            self.run(&["config", "--add", &key, &note]).await?;
        }
        Ok(())
    }

    /// Whether a run wrote and did not end: then the repository may have what it sent Git.
    async fn is_unfinished(&self) -> Result<bool, ExportError> {
        Ok(!self.values(WRITING).await?.is_empty())
    }

    /// Deletes the commits that runs replaced after a purge, new rules or a change that no longer
    /// counts, and that `must_prune` noted, with what only they had, and if `unfinished`, what a
    /// run that did not end sent Git. Only in a repository that the export made: elsewhere, Git
    /// would delete every object that no ref has, the owner's too, and it says so once.
    /// Returns whether they are gone now, and if some are not, why and how they go.
    async fn prune(
        &self,
        branch: &str,
        reference: &str,
        unfinished: bool,
    ) -> Result<(bool, Option<String>), ExportError> {
        let key = pending(branch);
        let noted = self.values(&key).await?;
        if noted.is_empty() && !unfinished {
            return Ok((false, None));
        }
        let made = self.is_made().await?;
        // Each of the branch's earlier states. In a repository of its own, every one.
        let reflogs = match made {
            true => "--all",
            false => reference,
        };
        if made || self.run(&["reflog", "exists", reference]).await.is_ok() {
            let expire = ["reflog", "expire", "--expire-unreachable=now", reflogs];
            self.run(&expire).await?;
        }
        let gc = match made {
            true => self.run(&["gc", "--prune=now", "--quiet"]).await.err(),
            false => None,
        };
        // What a run that did not end sent Git, and the temporary pack of one that was killed, are
        // gone once `gc` ran. In a repository that the export did not make, that is said once.
        let stopped = unfinished && (gc.is_some() || !made);
        if unfinished && gc.is_none() {
            self.run(&["config", "--unset-all", WRITING]).await?;
        }
        let (mut left, mut refs) = (false, BTreeSet::new());
        for note in noted {
            let mut shas = note.split_whitespace();
            let first = shas.next().unwrap_or_default();
            let head = shas.next().unwrap_or(first);
            let keeping = self.keeping(first, reference).await?;
            if keeping.is_empty()
                && self.is_done(first, reference).await
                && self.is_done(head, reference).await
            {
                let value = format!("^{note}$");
                self.run(&["config", "--unset-all", &key, &value]).await?;
            } else {
                left = true;
                refs.extend(keeping);
            }
        }
        if !left && !stopped {
            return Ok((true, None));
        }
        let refs: Vec<_> = refs.into_iter().collect();
        let held = match refs.is_empty() {
            true => String::new(),
            false => format!(" {} still has them.", refs.join(", ")),
        };
        let replaced = left.then_some(
            "The repository still has commits that the export replaced, with content that was \
             purged, that the folder ignores now, or of changes that no longer count.",
        );
        let sent = stopped.then_some(
            "An export that stopped before it ended may have left objects in the repository that \
             no ref has.",
        );
        let what = replaced
            .into_iter()
            .chain(sent)
            .collect::<Vec<_>>()
            .join(" ");
        let why = match (gc, made) {
            (Some(error), _) => format!("{what} {error}; the next export tries again."),
            (None, true) => format!(
                "{what}{held} Once nothing has them, as after a push with --force-with-lease, the \
                 next export deletes them."
            ),
            (None, false) => format!(
                "{what}{held} The export deletes them only in a repository that it made; here, \
                 `git reflog expire --expire-unreachable=now --all` and then `git gc --prune=now` \
                 delete them, with every other object that no ref has."
            ),
        };
        Ok((false, Some(why)))
    }

    /// Whether a commit that a run replaced is gone, or the branch has it again: the same ops give
    /// the same commits, so a run can write it again, as after rules that changed back.
    async fn is_done(&self, sha: &str, reference: &str) -> bool {
        let ancestor = ["merge-base", "--is-ancestor", sha, reference];
        self.run(&ancestor).await.is_ok() || self.run(&["cat-file", "-e", sha]).await.is_err()
    }

    /// The refs that have the commit `sha`, if it is here, and commits after it that the branch
    /// does not have: those that keep commits that a run replaced from `sha` on.
    async fn keeping(&self, sha: &str, reference: &str) -> Result<Vec<String>, ExportError> {
        if self.run(&["cat-file", "-e", sha]).await.is_err() {
            return Ok(Vec::new());
        }
        let mut args = vec!["for-each-ref", "--format=%(refname)", "--contains", sha];
        let branch = ["rev-parse", "--verify", "--quiet", reference];
        if self.run(&branch).await.is_ok() {
            args.extend(["--no-merged", reference]);
        }
        let found = self.run(&args).await?;
        Ok(found.lines().map(|name| shown(name).into_owned()).collect())
    }

    /// The commits of the branch, oldest first, along first parents: each with its number of
    /// parents and its message.
    async fn commits(&self, reference: &str) -> Result<Vec<(String, usize, String)>, ExportError> {
        let commit = format!("{reference}^{{commit}}");
        let found = self
            .run(&["rev-parse", "--verify", "--quiet", &commit])
            .await;
        if found.is_err() {
            return Ok(Vec::new());
        }
        let log = [
            "-c",
            "log.showSignature=false",
            "log",
            "-z",
            "--first-parent",
            "--reverse",
            "--no-color",
            "--format=%H %P%n%B",
            reference,
        ];
        let log = self.run(&log).await?;
        let commits = log.split('\0').filter(|entry| !entry.trim().is_empty());
        let commits = commits.map(|entry| {
            let entry = entry.trim_start_matches('\n');
            let (ids, message) = entry.split_once('\n').unwrap_or((entry, ""));
            let mut ids = ids.split_whitespace();
            let sha = ids.next().unwrap_or_default().to_owned();
            (sha, ids.count(), message.to_owned())
        });
        Ok(commits.collect())
    }
}

/// The setting that names the first of each run of commits of `branch` that must be deleted.
fn pending(branch: &str) -> String {
    format!("mylla.{branch}.prune")
}

/// `git cat-file --batch-check`, which says what a commit has at a path.
struct Lookup {
    _child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Lookup {
    fn start(git: &Git) -> Result<Self, ExportError> {
        let mut command = git.command();
        let format = "--batch-check=%(objecttype) %(objectname) %(objectsize)";
        command.args(["cat-file", format]);
        command.stdin(Stdio::piped()).stderr(Stdio::null());
        let mut child = command.spawn().map_err(ExportError::NoGit)?;
        Ok(Self {
            input: child.stdin.take().expect("piped"),
            output: BufReader::new(child.stdout.take().expect("piped")),
            _child: child,
        })
    }

    /// The blob at `path` in `commit`, if it has one of `size` bytes there.
    async fn blob(
        &mut self,
        commit: &str,
        path: &RelPath,
        size: u64,
    ) -> Result<Option<String>, ExportError> {
        let asked = format!("{commit}:{}\n", path.as_str());
        let mut line = String::new();
        let answered = async {
            self.input.write_all(asked.as_bytes()).await?;
            self.input.flush().await?;
            self.output.read_line(&mut line).await
        };
        match answered.await {
            Ok(0) => return Err(failed("cat-file", b"it stopped")),
            Ok(_) => {}
            Err(error) => return Err(failed("cat-file", error.to_string().as_bytes())),
        }
        // Or `<what was asked> missing`.
        let mut found = line.split_whitespace();
        Ok(match (found.next(), found.next(), found.next()) {
            (Some("blob"), Some(sha), Some(found)) if found.parse() == Ok(size) => {
                Some(sha.to_owned())
            }
            _ => None,
        })
    }
}

/// The blobs that the branch has already, for content that is no longer on this device, as after
/// retention (spec §4.8). The blob of a file is found by the op that wrote it, in the commit that
/// has that op, where no later op of the commit changed the file.
struct Had<'a> {
    existing: &'a [(String, Keys)],
    /// The commit that has each op of the branch.
    commit_of: BTreeMap<String, usize>,
    /// The ops of the first commit, if it stands for the same ops before `--since` as this run's.
    base: Vec<String>,
    changes: BTreeMap<String, &'a Change>,
    lookup: Option<Lookup>,
}

impl<'a> Had<'a> {
    /// `base` is this run's `Mylla-Base` and the ops of its first commit, if it has one.
    fn new(
        existing: &'a [(String, Keys)],
        changes: &'a [Change],
        base: Option<(String, Vec<String>)>,
    ) -> Self {
        let mut commit_of = BTreeMap::new();
        for (at, (_, keys)) in existing.iter().enumerate() {
            commit_of.extend(keys.ops.iter().map(|op| (op.clone(), at)));
        }
        let changes: BTreeMap<_, _> = changes
            .iter()
            .map(|change| (change.id.to_string(), change))
            .collect();
        let mut had = Self {
            existing,
            commit_of,
            base: Vec::new(),
            changes,
            lookup: None,
        };
        if let (Some((key, ops)), Some((_, first))) = (base, existing.first())
            && first.base.as_ref() == Some(&key)
        {
            had.commit_of.extend(ops.iter().map(|op| (op.clone(), 0)));
            had.base = ops;
        }
        had
    }

    /// The blob of the content that `op` wrote at `path`, if a commit of the branch has it.
    async fn blob(
        &mut self,
        git: &Git,
        op: &OpId,
        path: &RelPath,
        content: &Content,
    ) -> Result<Option<String>, ExportError> {
        let op = op.to_string();
        let Some(&at) = self.commit_of.get(&op) else {
            return Ok(None);
        };
        let (commit, keys) = &self.existing[at];
        if keys.missing.contains(&op) || keys.purged.contains(&op) {
            return Ok(None);
        }
        let ops = match keys.base {
            Some(_) => &self.base,
            None => &keys.ops,
        };
        // An op that is not known now may have written the file after it.
        let later = ops.iter().skip_while(|id| **id != op).skip(1);
        for id in later {
            let change = self.changes.get(id);
            if change.is_none_or(|change| change.results.iter().any(|(at, _)| at == path)) {
                return Ok(None);
            }
        }
        let lookup = match &mut self.lookup {
            Some(lookup) => lookup,
            lookup => lookup.insert(Lookup::start(git)?),
        };
        lookup.blob(commit, path, content.size).await
    }
}

/// The ops of one commit, from a list in order.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Group {
    ops: Range<usize>,
    /// Whether it stands for the ops before `since`.
    is_base: bool,
}

/// Lays the ops out as commits. The same ops and options give the same groups.
fn groups(changes: &[Change], options: &Options) -> Vec<Group> {
    let start = match options.since_ms {
        Some(since) => changes.iter().position(|change| change.wall_ms >= since),
        None => Some(0),
    };
    let start = start.unwrap_or(changes.len());
    let mut groups = Vec::new();
    if start > 0 {
        groups.push(Group {
            ops: 0..start,
            is_base: true,
        });
    }
    let window = |change: &Change| {
        options
            .batch_ms
            .map(|ms| change.wall_ms.div_euclid(ms.max(1)))
    };
    let mut at = start;
    while at < changes.len() {
        let first = window(&changes[at]);
        // A clock that is behind by less than a window does not split it. One that is further
        // behind or ahead makes a commit of its own, and draws no other op into it.
        let fits = |change: &Change| {
            let window = window(change);
            first.is_some()
                && window <= first
                && window >= first.map(|first| first.saturating_sub(1))
        };
        let mut end = at + 1;
        while end < changes.len() && fits(&changes[end]) {
            end += 1;
        }
        groups.push(Group {
            ops: at..end,
            is_base: false,
        });
        at = end;
    }
    groups
}

/// What identifies a commit of the export: its ops, what was left out of it and why, and for the
/// first one, the folder and its rules. In the commit's lines that start with `Mylla-`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Keys {
    folder: Option<String>,
    rules: Option<String>,
    base: Option<String>,
    ops: Vec<String>,
    purged: Vec<String>,
    /// Ops whose device was not bound to the agent and person that they name.
    unverified: Vec<String>,
    /// Ops whose content the commit lacks, since it was not on the device that wrote it.
    missing: BTreeSet<String>,
}

impl Keys {
    fn read(message: &str) -> Self {
        let mut keys = Self::default();
        for line in message.lines() {
            let Some((key, value)) = line.split_once(": ") else {
                continue;
            };
            let value = value.to_owned();
            match key {
                "Mylla-Folder" => keys.folder = Some(value),
                "Mylla-Rules" => keys.rules = Some(value),
                "Mylla-Base" => keys.base = Some(value),
                "Mylla-Op" => keys.ops.push(value),
                "Mylla-Purged" => keys.purged.push(value),
                "Mylla-Unverified" => keys.unverified.push(value),
                "Mylla-Missing" => drop(keys.missing.insert(value)),
                _ => {}
            }
        }
        keys
    }

    /// Whether a commit with these keys stands for the same ops as one with `other`, left out and
    /// named in the same way, but for content that one of them lacked.
    fn fits(&self, other: &Self) -> bool {
        let Self {
            folder,
            rules,
            base,
            ops,
            purged,
            unverified,
            missing: _,
        } = self;
        (folder, rules, base, ops, purged, unverified)
            == (
                &other.folder,
                &other.rules,
                &other.base,
                &other.ops,
                &other.purged,
                &other.unverified,
            )
    }
}

/// The files of the commits so far.
#[derive(Default)]
struct Tree {
    /// What the ops so far leave at each path, and the op that left it.
    want: BTreeMap<RelPath, (Content, OpId)>,
    /// What the last commit has.
    has: BTreeMap<RelPath, Content>,
}

/// What a commit should have at a path, and the op that put it there. `None` if nothing.
type Wanted = Option<(Content, OpId)>;

impl Tree {
    /// Applies the ops of a group, and returns each path where the commit may differ from the last
    /// one, with what it should have there.
    fn apply(&mut self, changes: &[Change]) -> Vec<(RelPath, Wanted)> {
        let mut touched = BTreeSet::new();
        for change in changes {
            for (path, content) in &change.results {
                match content.filter(|_| !change.purged) {
                    Some(content) => drop(self.want.insert(path.clone(), (content, change.id))),
                    None => drop(self.want.remove(path)),
                }
                // The directories above it can become, or stop being, the name of a file.
                let text = path.as_str();
                let dirs = text.match_indices('/').map(|(at, _)| &text[..at]);
                touched.extend(dirs.filter_map(|dir| RelPath::parse(dir).ok()));
                touched.insert(path.clone());
            }
        }
        let differs = touched.into_iter().filter_map(|path| {
            let wanted = self.visible(&path);
            let differs = self.has.get(&path) != wanted.map(|(content, _)| content).as_ref();
            differs.then_some((path, wanted))
        });
        differs.collect()
    }

    /// What a commit has at a path: what the ops left there, unless it is the name of a directory
    /// as well. Then the directory wins, as it does on disk.
    fn visible(&self, path: &RelPath) -> Wanted {
        let dir = format!("{}/", path.as_str());
        let below = (Bound::Included(dir.as_str()), Bound::Unbounded);
        let mut below = self.want.range::<str, _>(below);
        let is_dir = below
            .next()
            .is_some_and(|(path, _)| path.as_str().starts_with(&dir));
        self.want.get(path).copied().filter(|_| !is_dir)
    }

    /// Takes in a commit that is there already. It lacks the content of the ops in `missing`.
    fn take(&mut self, differs: Vec<(RelPath, Wanted)>, missing: &BTreeSet<String>) {
        for (path, wanted) in differs {
            match wanted.filter(|(_, op)| !missing.contains(&op.to_string())) {
                Some((content, _)) => drop(self.has.insert(path, content)),
                None => drop(self.has.remove(&path)),
            }
        }
    }
}

/// Writes the ops to `branch` of `git`, from the first commit of an earlier run that no longer
/// fits them. Content comes from `store`, or else from the commits that it replaces; a file whose
/// content is in neither is left out of the commit, which says so, and a later run that has it
/// writes that commit again.
pub async fn export(
    git: &Git,
    branch: &str,
    folder: &Folder<'_>,
    changes: &[Change],
    void: &BTreeSet<OpId>,
    options: &Options,
    store: &dyn ContentStore,
) -> Result<Exported, ExportError> {
    let reference = format!("refs/heads/{branch}");
    let existing = existing(git, &reference, branch, folder).await?;
    let unfinished = git.is_unfinished().await?;
    let rules_changed = existing
        .first()
        .is_some_and(|(_, keys)| keys.rules.as_ref() != Some(&folder.rules));

    let groups = groups(changes, options);
    let base = groups.first().filter(|group| group.is_base).map(|group| {
        let ops = &changes[group.ops.clone()];
        let key = keys(folder, group, ops, options, true).base;
        let ids = ops.iter().map(|change| change.id.to_string());
        (key.unwrap_or_default(), ids.collect())
    });
    let mut had = Had::new(&existing, changes, base);
    let mut tree = Tree::default();
    let mut writer: Option<Writer> = None;
    let (mut written, mut missing) = (0, 0);
    for (at, group) in groups.iter().enumerate() {
        let ops = &changes[group.ops.clone()];
        let differs = tree.apply(ops);
        let mut keys = keys(folder, group, ops, options, at == 0);
        if writer.is_none() {
            let old = existing.get(at).filter(|(_, old)| old.fits(&keys));
            if let Some((_, old)) = old
                && !has_now(&old.missing, &differs, store).await?
            {
                tree.take(differs, &old.missing);
                continue;
            }
            let parent = at.checked_sub(1).map(|before| existing[before].0.as_str());
            let started = Writer::start(git, &reference, parent, at < existing.len());
            writer = Some(started.await?);
        }
        let writer = writer.as_mut().expect("started");
        let (mut deleted, mut modified) = (Vec::new(), Vec::new());
        for (path, wanted) in differs {
            let Some((content, op)) = wanted else {
                tree.has.remove(&path);
                deleted.push(path);
                continue;
            };
            let mut blob = writer.blob(&content, store).await?;
            if blob.is_none()
                && let Some(found) = had.blob(git, &op, &path, &content).await?
            {
                blob = Some(writer.had(&content, found));
            }
            match blob {
                Some(blob) => {
                    tree.has.insert(path.clone(), content);
                    modified.push((path, content.exec, blob));
                }
                None => {
                    keys.missing.insert(op.to_string());
                    missing += 1;
                    if tree.has.remove(&path).is_some() {
                        deleted.push(path);
                    }
                }
            }
        }
        let message = message(folder, group, ops, options, &keys);
        let who = idents(group, ops, options);
        writer.commit(&who, &message, &deleted, &modified).await?;
        written += 1;
    }
    // What the branch had from the first commit that this run wrote, or that it no longer has.
    let first = groups.len() - written;
    let replaced = existing.len().saturating_sub(first);
    if replaced > 0 && (rules_changed || drops_content(&existing, first, changes, void)) {
        let (first, head) = (&existing[first].0, &existing[existing.len() - 1].0);
        git.must_prune(branch, first, head).await?;
    }
    match writer {
        Some(writer) => {
            writer.finish().await?;
            // What an earlier run that did not end sent Git may still be here: `prune` sees to it.
            if !unfinished {
                git.run(&["config", "--unset-all", WRITING]).await?;
            }
        }
        // The ops of the last commits no longer count, or are no longer exported.
        None if replaced > 0 => match groups.len().checked_sub(1) {
            Some(last) => drop(
                git.run(&["update-ref", &reference, &existing[last].0])
                    .await?,
            ),
            None => drop(git.run(&["update-ref", "-d", &reference]).await?),
        },
        None => {}
    }
    let (pruned, kept) = git.prune(branch, &reference, unfinished).await?;
    let head = match groups.is_empty() {
        true => None,
        false => Some(git.run(&["rev-parse", &reference]).await?.trim().to_owned()),
    };
    Ok(Exported {
        head,
        commits: groups.len(),
        written,
        replaced,
        missing,
        pruned,
        kept,
    })
}

/// The commits of an earlier run, if the branch has any. Refuses a branch with other commits.
async fn existing(
    git: &Git,
    reference: &str,
    branch: &str,
    folder: &Folder<'_>,
) -> Result<Vec<(String, Keys)>, ExportError> {
    let commits = git.commits(reference).await?;
    let mut existing = Vec::new();
    for (at, (sha, parents, message)) in commits.into_iter().enumerate() {
        let keys = Keys::read(&message);
        let is_ours = match at {
            0 => parents == 0 && keys.folder.as_deref() == Some(&folder.id.to_string()),
            _ => parents == 1 && keys.folder.is_none() && !keys.ops.is_empty(),
        };
        if !is_ours {
            return Err(ExportError::Refused(format!(
                "the branch {branch} has commits that are not this folder's export; export to \
                 another branch with --branch"
            )));
        }
        existing.push((sha, keys));
    }
    Ok(existing)
}

/// Whether the commits of an earlier run from `first` on may have content that no commit may have
/// now: what an op wrote that was purged since, or that this run leaves out, as the op no longer
/// counts or the folder ignores it now. `void` has the ops that wrote content and no longer count.
///
/// A commit names its ops, but the one before `--since` only by a hash: it may have any op that is
/// purged or void now, and that no other commit names.
fn drops_content(
    existing: &[(String, Keys)],
    first: usize,
    changes: &[Change],
    void: &BTreeSet<OpId>,
) -> bool {
    let exported: BTreeMap<_, _> = changes
        .iter()
        .map(|change| (change.id.to_string(), change.purged))
        .collect();
    let named: BTreeSet<_> = existing.iter().flat_map(|(_, keys)| &keys.ops).collect();
    let purged = changes.iter().filter(|change| change.purged);
    let gone: Vec<_> = purged
        .map(|change| &change.id)
        .chain(void)
        .map(OpId::to_string)
        .collect();
    existing.iter().skip(first).any(|(_, keys)| {
        let had = |op: &&String| !keys.purged.contains(op);
        match keys.base {
            None => (keys.ops.iter().filter(had)).any(|op| exported.get(op) != Some(&false)),
            Some(_) => gone.iter().filter(had).any(|op| !named.contains(op)),
        }
    })
}

/// Whether content that an earlier commit lacked is here now, so that the commit can be written
/// in full.
async fn has_now(
    missing: &BTreeSet<String>,
    differs: &[(RelPath, Wanted)],
    store: &dyn ContentStore,
) -> Result<bool, ExportError> {
    for (_, wanted) in differs {
        if let Some((content, op)) = wanted
            && missing.contains(&op.to_string())
            && is_whole(store, content).await?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether all of a file is in the store, as far as a tree of its size can name blobs. A tree that
/// names more is not looked through (decision D13). Nor is one of a size that does not fit on the
/// disk of the store, past what a file on that disk can name, as for a fetch (Q11).
///
/// A file larger than the whole disk is not here for an export: only a tree that names the same
/// chunks again and again can have all of it there, and [`is_whole`] would read many times the disk
/// to check it, in each run.
async fn is_here(store: &dyn ContentStore, content: &Content) -> bool {
    let mut most = 2 * (content.size / MIN_CHUNK as u64 + 1) + 64;
    if let Ok(Some(disk)) = store.disk().await
        && disk.fits(content.size).is_err()
    {
        if content.size > disk.size {
            return false;
        }
        most = most.min(disk.most_lookups());
    }
    let here = store::is_all_here(store, content, false, most).await;
    here.unwrap_or(false)
}

/// Whether a file is here and can be put together: it is read in full. A record whose chunks
/// cannot be the file, or a blob that was damaged on disk, is as if it were not here (Q11), so
/// that it fails no export: Git cannot take back part of a blob that it was given.
async fn is_whole(store: &dyn ContentStore, content: &Content) -> Result<bool, ExportError> {
    if !is_here(store, content).await {
        return Ok(false);
    }
    match store.export(content, &mut tokio::io::sink()).await {
        Ok(()) => Ok(true),
        Err(StoreError::Missing(_) | StoreError::Content(_) | StoreError::TooLarge(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn keys(folder: &Folder, group: &Group, ops: &[Change], options: &Options, is_first: bool) -> Keys {
    let ids = ops.iter().map(|change| change.id.to_string());
    let purged = ops.iter().filter(|change| change.purged);
    // The commit before `since` is by mylla, and names nobody.
    let unverified = changes_of(group, ops).filter(|change| !change.verified);
    let (base, ops) = match group.is_base {
        true => {
            let mut hasher = blake3::Hasher::new_derive_key("mylla 2026-12-16 git export base");
            hasher.update(&options.since_ms.unwrap_or_default().to_le_bytes());
            for id in ids {
                hasher.update(id.as_bytes());
            }
            (Some(hasher.finalize().to_hex().to_string()), Vec::new())
        }
        false => (None, ids.collect()),
    };
    Keys {
        folder: is_first.then(|| folder.id.to_string()),
        rules: is_first.then(|| folder.rules.clone()),
        base,
        ops,
        purged: purged.map(|change| change.id.to_string()).collect(),
        unverified: unverified.map(|change| change.id.to_string()).collect(),
        missing: BTreeSet::new(),
    }
}

/// The ops of a commit that it names the authors of: none for the one before `since`.
fn changes_of<'a>(group: &Group, ops: &'a [Change]) -> impl Iterator<Item = &'a Change> + Clone {
    let ops = match group.is_base {
        true => &[][..],
        false => ops,
    };
    ops.iter()
}

/// Text from people as a commit has it: on one line, without what looks like a secret, since
/// a purge cannot take it out of the history.
fn clean(text: &str) -> String {
    shown(&secret::mask(text)).into_owned()
}

/// A name for Git, which takes no `<`, `>` or line break in one.
fn ident(text: &str) -> String {
    let text = clean(text).replace(['<', '>'], "?");
    match text.trim() {
        "" => "unknown".into(),
        text => text.to_owned(),
    }
}

/// Seconds since 1970, as Git takes them, in UTC.
fn when(wall_ms: i64) -> String {
    format!("{} +0000", wall_ms.div_euclid(1000).clamp(0, MAX_SECS))
}

/// The author and the committer of a commit: the agent that made the last op, and the device that
/// it wrote on (spec §6), with `(unverified)` after an agent that the device was not bound to.
/// Mylla itself for what came before `--since`.
fn idents(group: &Group, ops: &[Change], options: &Options) -> (String, String) {
    if group.is_base {
        let mylla = format!(
            "mylla <mylla@mylla> {}",
            when(options.since_ms.unwrap_or_default())
        );
        return (mylla.clone(), mylla);
    }
    let last = ops.last().expect("a group has ops");
    let agent = ident(&last.author.agent);
    let mail = agent.replace(char::is_whitespace, "-");
    let claimed = match last.verified {
        true => "",
        false => " (unverified)",
    };
    let writer = last.writer.to_string();
    let when = when(last.wall_ms);
    (
        format!("{agent}{claimed} <{mail}@mylla> {when}"),
        format!("{} <{writer}@mylla> {when}", &writer[..12]),
    )
}

/// The first line of a reason, shortened. Secrets are masked before it is cut, so that the cut
/// cannot leave a piece too short to be found.
fn subject(why: &str) -> String {
    let why = secret::mask(why);
    let line = shown(why.lines().next().unwrap_or_default().trim()).into_owned();
    let mut subject: String = line.chars().take(SUBJECT).collect();
    if subject.len() < shown(why.trim()).len() {
        subject.push('…');
    }
    subject
}

fn what(change: &Change) -> String {
    let path = shown(change.path.as_str());
    match &change.from {
        Some(from) => format!("{} {} to {path}", change.kind, shown(from.as_str())),
        None => format!("{} {path}", change.kind),
    }
}

fn why(change: &Change) -> Option<&str> {
    change
        .why
        .as_deref()
        .map(str::trim)
        .filter(|why| !why.is_empty())
}

/// The message of a commit. Every line that comes from people starts with words of ours, and has
/// no line break, so that none can look like a line that starts with `Mylla-`.
fn message(
    folder: &Folder,
    group: &Group,
    ops: &[Change],
    options: &Options,
    keys: &Keys,
) -> String {
    let mut text = String::new();
    if group.is_base {
        let since = crate::time::shown(options.since_ms.unwrap_or_default());
        let name = clean(folder.name);
        let count = ops.len();
        text.push_str(&format!("mylla: {name} as of {since}\n\n"));
        text.push_str(&format!(
            "The files as the {count} changes before then left them.\n"
        ));
    } else if let [change] = ops {
        text.push_str(&what(change));
        if let Some(why) = why(change) {
            text.push_str(&format!(": {}", subject(why)));
        }
        text.push('\n');
    } else {
        let agents: BTreeSet<_> = ops
            .iter()
            .map(|change| ident(&change.author.agent))
            .collect();
        let mut named: Vec<_> = agents.iter().take(NAMED).cloned().collect();
        if agents.len() > NAMED {
            named.push(format!("{} more", agents.len() - NAMED));
        }
        text.push_str(&format!(
            "{} changes by {}\n\n",
            ops.len(),
            named.join(", ")
        ));
        for change in ops {
            let author = &change.author;
            let (agent, person) = (ident(&author.agent), ident(&author.person));
            let claimed = match change.verified {
                true => "",
                false => ", unverified",
            };
            text.push_str(&format!("{} by {agent} ({person}{claimed})", what(change)));
            if let Some(session) = &author.session {
                text.push_str(&format!(", session {}", clean(session)));
            }
            if let Some(why) = why(change) {
                text.push_str(&format!(": {}", clean(why)));
            }
            text.push('\n');
        }
    }
    if !keys.purged.is_empty() {
        text.push_str("\nThe folder's owner purged what this wrote, so it is left out.\n");
    }
    if !keys.missing.is_empty() {
        text.push_str("\nSome of what this wrote was not on the device that exported it.\n");
    }
    if !keys.unverified.is_empty() {
        text.push_str(
            "\nThe device that wrote this was not bound to the agent and person that it names, so \
             it only claims them.\n",
        );
    }
    text.push('\n');
    let mut trailer = |key: &str, value: &str| text.push_str(&format!("{key}: {value}\n"));
    if let Some(folder) = &keys.folder {
        trailer("Mylla-Folder", folder);
    }
    if let Some(rules) = &keys.rules {
        trailer("Mylla-Rules", rules);
    }
    if let Some(base) = &keys.base {
        trailer("Mylla-Base", base);
    }
    keys.ops.iter().for_each(|op| trailer("Mylla-Op", op));
    keys.purged
        .iter()
        .for_each(|op| trailer("Mylla-Purged", op));
    keys.unverified
        .iter()
        .for_each(|op| trailer("Mylla-Unverified", op));
    keys.missing
        .iter()
        .for_each(|op| trailer("Mylla-Missing", op));
    // Each value once, in the order of the ops.
    let mut once = |key: &str, values: Vec<String>| {
        let mut seen = BTreeSet::new();
        for value in values
            .into_iter()
            .filter(|value| seen.insert(value.clone()))
        {
            trailer(key, &value);
        }
    };
    let named = changes_of(group, ops);
    once(
        "Myllra-Person",
        named.clone().map(|c| ident(&c.author.person)).collect(),
    );
    let sessions = named.clone().filter_map(|c| c.author.session.as_deref());
    once("Myllra-Session", sessions.map(clean).collect());
    let references = named.clone().filter_map(|c| c.reference.as_deref());
    once("Myllra-Ref", references.map(clean).collect());
    once("Why", named.filter_map(why).map(clean).collect());
    text
}

/// A path as `git fast-import` takes it: quoted if it starts with a quote. A path in a folder has
/// no line break or other control character.
fn quoted(path: &RelPath) -> String {
    let path = path.as_str();
    match path.starts_with('"') {
        true => format!("\"{}\"", path.replace('\\', "\\\\").replace('"', "\\\"")),
        false => path.to_owned(),
    }
}

/// Feeds `git fast-import`, which writes the branch once all is in.
struct Writer {
    child: Child,
    input: BufWriter<ChildStdin>,
    stderr: JoinHandle<Vec<u8>>,
    reference: String,
    /// The commit to start from, until the first commit is written.
    from: Option<Option<String>>,
    /// How each content is named in the stream, without its executable bit: the mark of a blob
    /// that was written, or the id of one that the repository has.
    blobs: BTreeMap<Content, String>,
    marks: u64,
}

impl Writer {
    /// Starts fast-import, once the repository notes that a run writes: Git keeps what it was sent
    /// if the stream stops early, as when the daemon dies, though no ref has it.
    async fn start(
        git: &Git,
        reference: &str,
        parent: Option<&str>,
        force: bool,
    ) -> Result<Self, ExportError> {
        git.run(&["config", WRITING, "true"]).await?;
        let mut command = git.command();
        command.args(["fast-import", "--quiet", "--done"]);
        if force {
            command.arg("--force");
        }
        command.stdin(Stdio::piped()).stdout(Stdio::null());
        let mut child = command.spawn().map_err(ExportError::NoGit)?;
        let input = child.stdin.take().expect("piped");
        let mut stderr = child.stderr.take().expect("piped");
        let stderr = tokio::spawn(async move {
            let mut read = Vec::new();
            let _ = stderr.read_to_end(&mut read).await;
            read
        });
        Ok(Self {
            child,
            input: BufWriter::new(input),
            stderr,
            reference: reference.to_owned(),
            from: Some(parent.map(str::to_owned)),
            blobs: BTreeMap::new(),
            marks: 0,
        })
    }

    /// Writes a content once, and returns how the stream names it. `None` if it is not all here.
    async fn blob(
        &mut self,
        content: &Content,
        store: &dyn ContentStore,
    ) -> Result<Option<String>, ExportError> {
        let key = Content {
            exec: false,
            ..*content
        };
        if let Some(blob) = self.blobs.get(&key) {
            return Ok(Some(blob.clone()));
        }
        if !is_whole(store, content).await? {
            return Ok(None);
        }
        let mark = format!(":{}", self.marks + 1);
        let head = format!("blob\nmark {mark}\ndata {}\n", content.size);
        let written = async {
            self.input.write_all(head.as_bytes()).await?;
            store.export(content, &mut self.input).await?;
            self.input.write_all(b"\n").await?;
            Ok(())
        };
        if let Err(error) = written.await {
            return Err(self.broken(error).await);
        }
        self.marks += 1;
        self.blobs.insert(key, mark.clone());
        Ok(Some(mark))
    }

    /// Takes a blob that the repository has for a content, and returns how the stream names it.
    fn had(&mut self, content: &Content, blob: String) -> String {
        let key = Content {
            exec: false,
            ..*content
        };
        self.blobs.insert(key, blob.clone());
        blob
    }

    async fn commit(
        &mut self,
        (author, committer): &(String, String),
        message: &str,
        deleted: &[RelPath],
        modified: &[(RelPath, bool, String)],
    ) -> Result<(), ExportError> {
        let mut text = String::new();
        let reference = &self.reference;
        if let Some(from) = self.from.take() {
            text.push_str(&format!("reset {reference}\n"));
            if let Some(from) = from {
                text.push_str(&format!("from {from}\n"));
            }
            text.push('\n');
        }
        text.push_str(&format!(
            "commit {reference}\nauthor {author}\ncommitter {committer}\n"
        ));
        text.push_str(&format!("data {}\n{message}\n", message.len()));
        for path in deleted {
            text.push_str(&format!("D {}\n", quoted(path)));
        }
        for (path, exec, blob) in modified {
            let mode = if *exec { "100755" } else { "100644" };
            text.push_str(&format!("M {mode} {blob} {}\n", quoted(path)));
        }
        text.push('\n');
        if let Err(error) = self.input.write_all(text.as_bytes()).await {
            return Err(self.broken(error.into()).await);
        }
        Ok(())
    }

    /// Why writing to fast-import failed: what Git said, if it stopped, as it does when it refuses
    /// the stream or the disk is full. Otherwise `error`.
    async fn broken(&mut self, error: ExportError) -> ExportError {
        match timeout(Duration::from_secs(1), self.child.wait()).await {
            Ok(Ok(status)) if !status.success() => {
                let stderr = (&mut self.stderr).await.unwrap_or_default();
                failed("fast-import", &stderr)
            }
            _ => error,
        }
    }

    /// Ends the stream, and waits until Git has written all of it and moved the branch.
    async fn finish(mut self) -> Result<(), ExportError> {
        let ended = async {
            self.input.write_all(b"done\n").await?;
            self.input.shutdown().await
        };
        if let Err(error) = ended.await {
            return Err(self.broken(error.into()).await);
        }
        drop(self.input);
        let status = self.child.wait().await?;
        let stderr = self.stderr.await.unwrap_or_default();
        match status.success() {
            true => Ok(()),
            false => Err(failed("fast-import", &stderr)),
        }
    }
}

#[cfg(test)]
mod tests {
    use mylla_core::{chunk::MAX_CHUNK, id::Hash};

    use super::*;

    fn path(path: &str) -> RelPath {
        RelPath::parse(path).unwrap()
    }

    fn change(n: u8, wall_ms: i64, results: &[(&str, Option<u8>)]) -> Change {
        let content = |n: u8| Content {
            size: u64::from(n),
            exec: false,
            tree: Hash([n; 32]),
            root: Hash([n; 32]),
        };
        Change {
            id: OpId(Hash([n; 32])),
            writer: DeviceId([1; 32]),
            wall_ms,
            kind: "put",
            path: path(results[0].0),
            from: None,
            results: results
                .iter()
                .map(|(at, n)| (path(at), n.map(content)))
                .collect(),
            purged: false,
            author: Author {
                person: "alice".into(),
                agent: "alice-claude".into(),
                session: Some("s1".into()),
                client: None,
            },
            verified: true,
            why: Some("because\nof this".into()),
            reference: Some("412".into()),
        }
    }

    #[test]
    fn names_that_git_refuses_are_left_out() {
        let refused = [
            "git~1",
            "a/GIT~1/b",
            ".git.",
            "a/.git ",
            ".Git:x",
            "a\\.git",
            ".g\u{200c}it.",
            "x/.git . .",
            ".gitmodules",
            "a/.GitModules",
            ".gitmodules .",
            ".gitmodules:x",
            "gitmod~1",
            "a/GI7EBA~1",
            "gi7eb~12",
            "x/g~123456",
            "~1234567",
            ".gitattributes",
            "x/.GitAttributes .",
            ".gitattributes:x",
            ".gitattributes/y",
            "gitatt~1",
            "GI7D29~1",
            "gi7d2~12",
            ".mailmap",
            "a/.MailMap.",
        ];
        for name in refused {
            assert!(!takes(&path(name)), "{name}");
        }
        let taken = [
            ".gitignore",
            "git",
            "git~2",
            "a.git",
            "x/.github/ci.yml",
            "notes.",
            "\"q",
            "a:b",
            "ä.md",
            "gitmodules",
            ".gitmodules2",
            ".gitattributes2",
            "gitattributes",
            "gitatt~5",
            "gi7d29~0",
            "gi7d30~1",
            "mailmap",
            ".mailmap2",
            "gitmod~5",
            "gi7eba~0",
            "gi7ebb~1",
            "g~12345",
        ];
        for name in taken {
            assert!(takes(&path(name)), "{name}");
        }
    }

    #[test]
    fn a_branch_is_named_for_its_folder() {
        assert_eq!(branch_for("notes"), "mylla/notes");
        assert_eq!(branch_for("team memory/../x"), "mylla/team-memory---x");
        assert_eq!(branch_for("räka.lock"), "mylla/r-ka");
        assert_eq!(branch_for(".."), "mylla/folder");
    }

    #[test]
    fn ops_are_grouped_by_window_and_since() {
        let times = [0, 1_000, 61_000, 59_000, 120_000];
        let ops = times.map(|ms| change((ms / 1000) as u8, ms, &[("a", Some(1))]));
        let ranges = |options: Options| -> Vec<_> {
            let groups = groups(&ops, &options).into_iter();
            groups.map(|group| (group.ops, group.is_base)).collect()
        };
        assert_eq!(ranges(Options::default()).len(), 5);
        let batch = Options {
            batch_ms: Some(60_000),
            ..Options::default()
        };
        // 59 s comes after 61 s, from a clock that is behind, and stays in that window.
        assert_eq!(ranges(batch), [(0..2, false), (2..4, false), (4..5, false)]);
        let since = Options {
            since_ms: Some(60_000),
            ..Options::default()
        };
        let expected = [(0..2, true), (2..3, false), (3..4, false), (4..5, false)];
        assert_eq!(ranges(since), expected);
        let after_all = Options {
            since_ms: Some(1_000_000),
            ..batch
        };
        assert_eq!(ranges(after_all), [(0..5, true)]);

        // A clock that is far ahead, or far behind, makes a commit of its own and draws in no op.
        let times = [0, 253_402_300_799_000, 1_000, 61_000, -9_000_000, 62_000];
        let ops = times.map(|ms| change(1, ms, &[("a", Some(1))]));
        let groups = groups(&ops, &batch).into_iter();
        let ranges: Vec<_> = groups.map(|group| group.ops).collect();
        assert_eq!(ranges, [0..1, 1..2, 2..3, 3..4, 4..5, 5..6]);
    }

    #[test]
    fn a_directory_hides_a_file_of_its_name() {
        let mut tree = Tree::default();
        let mut step = |change: Change| -> Vec<(String, bool)> {
            let differs = tree.apply(&[change]);
            tree.take(differs.clone(), &BTreeSet::new());
            let paths = differs.into_iter();
            paths
                .map(|(at, wanted)| (at.as_str().to_owned(), wanted.is_some()))
                .collect()
        };
        assert_eq!(step(change(1, 0, &[("a", Some(1))])), [("a".into(), true)]);
        let both = [("a".into(), false), ("a/b".into(), true)];
        assert_eq!(step(change(2, 0, &[("a/b", Some(2))])), both);
        let back = [("a".into(), true), ("a/b".into(), false)];
        assert_eq!(step(change(3, 0, &[("a/b", None)])), back);
        // What a purged op wrote is never there.
        let mut purged = change(4, 0, &[("c", Some(4))]);
        purged.purged = true;
        assert_eq!(step(purged), []);
    }

    #[test]
    fn a_message_has_its_keys_and_nothing_from_people_looks_like_one() {
        let folder = Folder {
            id: FolderId(Hash([9; 32])),
            name: "notes",
            rules: "r".into(),
        };
        let mut one = change(1, 0, &[("a.md", Some(1))]);
        one.why = Some("x\nMylla-Op: forged".into());
        one.author.session = Some("s\nMylla-Folder: forged".into());
        let single = Group {
            ops: 0..1,
            is_base: false,
        };
        let options = Options::default();
        let ops = [one.clone()];
        let keys = keys(&folder, &single, &ops, &options, true);
        let text = message(&folder, &single, &ops, &options, &keys);
        assert_eq!(Keys::read(&text), keys);
        assert!(text.starts_with("put a.md: x…\n\n"), "{text}");
        assert!(text.contains("\nWhy: x\\u{a}Mylla-Op: forged\n"), "{text}");
        assert!(text.contains("\nMyllra-Ref: 412\n"), "{text}");

        // A batch has each value as a trailer once, and says whose names are only claimed.
        let mut forged = change(3, 0, &[("c.md", None)]);
        forged.author.person = "bob".into();
        forged.verified = false;
        forged.why = Some("x\nMylla-Op: forged".into());
        let three = [one, change(2, 0, &[("b.md", None)]), forged];
        let batch = Group {
            ops: 0..3,
            is_base: false,
        };
        let keys = super::keys(&folder, &batch, &three, &options, false);
        assert_eq!(keys.unverified, [three[2].id.to_string()]);
        let text = message(&folder, &batch, &three, &options, &keys);
        assert_eq!(Keys::read(&text), keys);
        assert!(text.starts_with("3 changes by alice-claude\n\n"), "{text}");
        assert!(
            text.contains("put c.md by alice-claude (bob, unverified)"),
            "{text}"
        );
        assert!(text.contains("only claims them"), "{text}");
        let ends = [
            "Myllra-Person: alice",
            "Myllra-Person: bob",
            "Myllra-Session: s\\u{a}Mylla-Folder: forged",
            "Myllra-Session: s1",
            "Myllra-Ref: 412",
            "Why: x\\u{a}Mylla-Op: forged",
            "Why: because\\u{a}of this",
            "",
        ];
        assert!(text.ends_with(&ends.join("\n")), "{text}");
    }

    /// Text that looks like a secret goes in no commit: a purge could not take it out.
    #[test]
    fn a_message_has_no_secrets() {
        let folder = Folder {
            id: FolderId(Hash([9; 32])),
            name: "notes",
            rules: "r".into(),
        };
        let token = format!("ghp_{}", "a1B2".repeat(9));
        let mut one = change(1, 0, &[("a.md", Some(1))]);
        one.why = Some(format!("rotate {token}"));
        one.reference = Some(token.clone());
        one.author.session = Some(token.clone());
        one.author.agent = token.clone();
        let group = Group {
            ops: 0..1,
            is_base: false,
        };
        let options = Options::default();
        let ops = [one];
        let keys = keys(&folder, &group, &ops, &options, true);
        let text = message(&folder, &group, &ops, &options, &keys);
        let (author, _) = idents(&group, &ops, &options);
        assert!(!text.contains(&token) && !author.contains(&token), "{text}");
        assert!(
            text.starts_with("put a.md: rotate [secret removed]\n"),
            "{text}"
        );
        assert!(author.starts_with("[secret removed] <"), "{author}");

        // Nor does the name of the folder, in the commit before `--since`.
        let folder = Folder {
            name: &token,
            ..folder
        };
        let base = Group {
            ops: 0..1,
            is_base: true,
        };
        let since = Options {
            since_ms: Some(1_000),
            batch_ms: None,
        };
        let keys = super::keys(&folder, &base, &ops, &since, true);
        let text = message(&folder, &base, &ops, &since, &keys);
        assert!(!text.contains(&token), "{text}");
        assert!(text.starts_with("mylla: [secret removed] as of "), "{text}");
    }

    #[test]
    fn idents_have_no_brackets_and_times_fit_git() {
        let mut one = change(1, -5, &[("a.md", Some(1))]);
        one.author.agent = "evil <x@y>\nbot".into();
        let group = Group {
            ops: 0..1,
            is_base: false,
        };
        let (author, committer) = idents(&group, &[one.clone()], &Options::default());
        assert_eq!(
            author,
            "evil ?x@y?\\u{a}bot <evil-?x@y?\\u{a}bot@mylla> 0 +0000"
        );
        one.verified = false;
        let (claimed, _) = idents(&group, &[one], &Options::default());
        assert!(
            claimed.starts_with("evil ?x@y?\\u{a}bot (unverified) <evil-"),
            "{claimed}"
        );
        assert!(committer.starts_with("010101010101 <0101"), "{committer}");
        assert_eq!(when(i64::MAX), "253402300799 +0000");
    }

    /// A file whose content this device lacks is left out, and is written once it is here.
    #[tokio::test]
    async fn content_that_is_not_here_is_written_once_it_is() {
        use crate::store::MemStore;

        let (store, elsewhere) = (MemStore::default(), MemStore::default());
        let text = |text: &'static str| Box::new(text.as_bytes());
        let here = store.import(text("here\n"), false).await.unwrap();
        let later = elsewhere.import(text("later\n"), false).await;
        let mut ops = [
            change(1, 0, &[("a.md", None)]),
            change(2, 0, &[("b.md", None)]),
        ];
        ops[0].results[0].1 = Some(here);
        ops[1].results[0].1 = Some(later.unwrap());
        let folder = Folder {
            id: FolderId(Hash([9; 32])),
            name: "notes",
            rules: "r".into(),
        };
        let dir = tempfile::tempdir().unwrap();
        let export = |repo: &'static str| {
            let (dir, ops, folder, store) = (dir.path(), &ops, &folder, &store);
            async move {
                let git = Git::open(&dir.join(repo), "mylla/notes").await.unwrap();
                let options = Options::default();
                let none = BTreeSet::new();
                let exported = export(&git, "mylla/notes", folder, ops, &none, &options, store);
                let exported = exported.await.unwrap();
                let files = git
                    .run(&["ls-tree", "-r", "--name-only", "mylla/notes"])
                    .await;
                let message = git.run(&["log", "-1", "--format=%B", "mylla/notes"]).await;
                (exported, files.unwrap(), message.unwrap())
            }
        };

        let (first, files, message) = export("r").await;
        assert_eq!((first.commits, first.written, first.missing), (2, 2, 1));
        assert_eq!(files, "a.md\n");
        assert!(
            message.contains(&format!("\nMylla-Missing: {}\n", ops[1].id)),
            "{message}"
        );
        let (again, ..) = export("r").await;
        assert_eq!((again.written, again.head), (0, first.head.clone()));

        store.import(text("later\n"), false).await.unwrap();
        let (now, files, message) = export("r").await;
        assert_eq!(
            (now.written, now.replaced, now.missing, now.pruned),
            (1, 1, 0, false)
        );
        assert_eq!(files, "a.md\nb.md\n");
        assert!(!message.contains("Mylla-Missing"), "{message}");
        assert_eq!(export("other").await.0.head, now.head);
    }

    /// Git in `repo`, for a test.
    async fn git(repo: &Path, args: &[&str]) -> String {
        let git = Git {
            repo: repo.to_owned(),
        };
        git.run(args).await.unwrap()
    }

    /// Every object in a repository, also those that no ref has.
    async fn objects(repo: &Path) -> String {
        git(repo, &["cat-file", "--batch-all-objects", "--batch"]).await
    }

    /// Two puts of `s.md`, the first with a secret, as the export takes them, and a store with both.
    async fn secret_then_clean() -> (Vec<Change>, crate::store::MemStore) {
        let store = crate::store::MemStore::default();
        let mut ops = vec![
            change(1, 0, &[("s.md", None)]),
            change(2, 1_000, &[("s.md", None)]),
        ];
        for (op, text) in ops.iter_mut().zip(["secret 7a1c\n", "clean\n"]) {
            let content = store.import(Box::new(text.as_bytes()), false).await;
            op.results[0].1 = Some(content.unwrap());
        }
        (ops, store)
    }

    fn notes(rules: &str) -> Folder<'static> {
        Folder {
            id: FolderId(Hash([9; 32])),
            name: "notes",
            rules: rules.into(),
        }
    }

    async fn export_to(repo: &Path, ops: &[Change], store: &dyn ContentStore) -> Exported {
        export_with(repo, ops, &BTreeSet::new(), Options::default(), "r", store).await
    }

    /// An export of `ops`, while the ops in `void` no longer count, with these options and rules.
    async fn export_with(
        repo: &Path,
        ops: &[Change],
        void: &BTreeSet<OpId>,
        options: Options,
        rules: &str,
        store: &dyn ContentStore,
    ) -> Exported {
        let git = Git::open(repo, "mylla/notes").await.unwrap();
        let folder = notes(rules);
        let exported = export(&git, "mylla/notes", &folder, ops, void, &options, store);
        exported.await.unwrap()
    }

    /// A purge whose prune Git could not do, here since another gc runs, is pruned by the next run,
    /// though that run finds the branch as it should be.
    #[tokio::test]
    async fn a_prune_that_failed_is_done_by_the_next_run() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("r");
        let (mut ops, store) = secret_then_clean().await;
        export_to(&repo, &ops, &store).await;
        ops[0].purged = true;
        std::fs::write(repo.join("gc.pid"), "1 another-host").unwrap();
        let first = export_to(&repo, &ops, &store).await;
        assert_eq!((first.replaced, first.pruned), (2, false));
        let kept = first.kept.unwrap();
        assert!(
            kept.contains("another-host") && kept.contains("tries again"),
            "{kept}"
        );
        assert!(
            git(&repo, &["log", "mylla/notes"])
                .await
                .contains("Mylla-Purged")
        );
        assert!(objects(&repo).await.contains("secret 7a1c"));

        std::fs::remove_file(repo.join("gc.pid")).unwrap();
        let again = export_to(&repo, &ops, &store).await;
        assert_eq!((again.written, again.pruned, again.kept), (0, true, None));
        assert!(!objects(&repo).await.contains("secret 7a1c"));
        let after = export_to(&repo, &ops, &store).await;
        assert_eq!((after.pruned, after.kept), (false, None));
    }

    /// What a run that stopped before it ended sent Git stays in the repository, though no ref has
    /// it, as when the daemon dies: Git reads the end of the stream before `done` and keeps what it
    /// had. The next run deletes it from a repository that the export made, so that what was purged
    /// meanwhile goes, with the temporary pack of a fast-import that was killed. In any other
    /// repository, it says how to delete it, once.
    #[tokio::test]
    async fn what_a_run_that_stopped_sent_git_goes() {
        for made in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let repo = dir.path().join("r");
            if !made {
                std::fs::create_dir(&repo).unwrap();
                git(&repo, &["init", "--quiet", "--initial-branch", "main"]).await;
            }
            let (mut ops, store) = secret_then_clean().await;
            let opened = Git::open(&repo, "mylla/notes").await.unwrap();
            let writer = Writer::start(&opened, "refs/heads/mylla/notes", None, false);
            let mut writer = writer.await.unwrap();
            let secret = ops[0].results[0].1.unwrap();
            let blob = writer.blob(&secret, &store).await.unwrap().unwrap();
            let who = (
                "a <a@mylla> 0 +0000".to_owned(),
                "a <a@mylla> 0 +0000".to_owned(),
            );
            let modified = [(path("s.md"), false, blob)];
            writer.commit(&who, "x\n", &[], &modified).await.unwrap();
            writer.input.flush().await.unwrap();
            let Writer {
                mut child, input, ..
            } = writer;
            drop(input);
            assert!(!child.wait().await.unwrap().success());
            assert!(objects(&repo).await.contains("secret 7a1c"));
            let packs = PathBuf::from(
                git(&repo, &["rev-parse", "--git-path", "objects/pack"])
                    .await
                    .trim(),
            );
            let packs = repo.join(packs);
            std::fs::write(packs.join("tmp_pack_x"), "secret 7a1c\n").unwrap();

            ops[0].purged = true;
            let purged = export_to(&repo, &ops, &store).await;
            assert_eq!((purged.written, purged.replaced), (2, 0));
            let writing = Git { repo: repo.clone() }.values(WRITING).await.unwrap();
            assert_eq!(writing, Vec::<String>::new());
            match made {
                true => {
                    assert_eq!((purged.pruned, purged.kept), (true, None));
                    assert!(!objects(&repo).await.contains("secret 7a1c"));
                    assert!(!packs.join("tmp_pack_x").exists());
                }
                false => {
                    assert!(!purged.pruned);
                    let kept = purged.kept.unwrap();
                    assert!(kept.contains("stopped before it ended"), "{kept}");
                    assert!(kept.contains("git gc --prune=now"), "{kept}");
                    assert!(objects(&repo).await.contains("secret 7a1c"));
                }
            }
            let again = export_to(&repo, &ops, &store).await;
            assert_eq!((again.written, again.pruned, again.kept), (0, false, None));
        }
    }

    /// A run that fails while it writes, as when content cannot be read, leaves the note that it
    /// wrote, so that the next run deletes what it sent Git; a run that ends drops it.
    #[tokio::test]
    async fn a_run_that_fails_while_it_writes_is_noted() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("r");
        let (ops, store) = secret_then_clean().await;
        let failing = Failing(store);
        let git = Git::open(&repo, "mylla/notes").await.unwrap();
        let folder = notes("r");
        let (none, options) = (BTreeSet::new(), Options::default());
        let run = export(
            &git,
            "mylla/notes",
            &folder,
            &ops,
            &none,
            &options,
            &failing,
        );
        assert!(matches!(run.await, Err(ExportError::Store(_))));
        assert_eq!(git.values(WRITING).await.unwrap(), ["true"]);
        let after = export_to(&repo, &ops, &failing.0).await;
        assert_eq!((after.written, after.pruned, after.kept), (2, true, None));
        assert_eq!(git.values(WRITING).await.unwrap(), Vec::<String>::new());
        let again = export_to(&repo, &ops, &failing.0).await;
        assert_eq!((again.written, again.pruned), (0, false));
        export_to(&dir.path().join("fresh"), &ops, &failing.0).await;
        let fresh = Git {
            repo: dir.path().join("fresh"),
        };
        assert_eq!(fresh.values(WRITING).await.unwrap(), Vec::<String>::new());
    }

    /// A store that cannot read the content `clean`, as after a disk error.
    struct Failing(crate::store::MemStore);

    #[async_trait::async_trait]
    impl ContentStore for Failing {
        async fn put(&self, blob: bytes::Bytes) -> store::Result<mylla_core::id::Hash> {
            self.0.put(blob).await
        }

        async fn get(&self, id: Hash, max: u64) -> store::Result<Option<bytes::Bytes>> {
            let blob = self.0.get(id, max).await?;
            match blob {
                Some(blob) if blob.as_ref() == b"clean\n" => {
                    Err(io::Error::other("cannot read").into())
                }
                blob => Ok(blob),
            }
        }

        async fn has(&self, id: Hash) -> store::Result<bool> {
            self.0.has(id).await
        }

        async fn flush(&self) -> store::Result<()> {
            Ok(())
        }

        async fn size(&self) -> store::Result<u64> {
            self.0.size().await
        }

        async fn serve(
            &self,
            to: ::iroh::endpoint::SendStream,
            from: ::iroh::endpoint::RecvStream,
        ) -> store::Result<()> {
            self.0.serve(to, from).await
        }
    }

    /// A store on a full disk of 64 MiB.
    /// With the bytes that were read from it.
    #[derive(Default)]
    struct Full(crate::store::MemStore, std::sync::atomic::AtomicU64);

    #[async_trait::async_trait]
    impl ContentStore for Full {
        async fn put(&self, blob: bytes::Bytes) -> store::Result<Hash> {
            self.0.put(blob).await
        }

        async fn get(&self, id: Hash, max: u64) -> store::Result<Option<bytes::Bytes>> {
            let blob = self.0.get(id, max).await?;
            let read = blob.as_ref().map_or(0, |blob| blob.len() as u64);
            self.1.fetch_add(read, std::sync::atomic::Ordering::Relaxed);
            Ok(blob)
        }

        async fn has(&self, id: Hash) -> store::Result<bool> {
            self.0.has(id).await
        }

        async fn flush(&self) -> store::Result<()> {
            Ok(())
        }

        async fn size(&self) -> store::Result<u64> {
            self.0.size().await
        }

        async fn disk(&self) -> store::Result<Option<store::Disk>> {
            Ok(Some(store::Disk {
                free: 0,
                size: 64 << 20,
            }))
        }

        async fn serve(
            &self,
            to: ::iroh::endpoint::SendStream,
            from: ::iroh::endpoint::RecvStream,
        ) -> store::Result<()> {
            self.0.serve(to, from).await
        }
    }

    /// A writer can put a few nodes in every member's store that name each other over and over,
    /// over one chunk, and a record that claims any size over them (Q11). The export looked up
    /// every place of that tree, 2^50 of them, before it wrote any. Now it looks up at most what a
    /// file on the disk of the store can have, and a file that is here still counts as here.
    #[tokio::test]
    async fn a_record_that_claims_more_than_the_disk_costs_what_the_disk_holds() {
        let store = Full::default();
        let here = store
            .0
            .import(Box::new(&b"here\n"[..]), false)
            .await
            .unwrap();
        assert!(is_whole(&store, &here).await.unwrap());

        let chunk = bytes::Bytes::from(vec![7; MIN_CHUNK]);
        let mut below = store.put(chunk).await.unwrap();
        for level in 0..=9 {
            let node: Vec<u8> = std::iter::once(level)
                .chain((0..32).flat_map(|_| below.0))
                .collect();
            below = store.put(node.into()).await.unwrap();
        }
        let claims = Content {
            size: u64::MAX,
            exec: false,
            tree: below,
            root: Hash::of(b"file"),
        };
        let whole = timeout(Duration::from_secs(10), is_whole(&store, &claims));
        assert!(!whole.await.expect("it stops").unwrap());
    }

    /// A tree of a few nodes that name a chunk of 256 KiB over and over can claim more than the
    /// whole disk with fewer places than may be looked up. The export then read all of it to check
    /// it, up to about 32 times the disk in each run, before it found that it is not the file. Now
    /// a file larger than the disk is not read at all.
    #[tokio::test]
    async fn a_record_larger_than_the_disk_is_not_read() {
        let store = Full::default();
        let disk = store.disk().await.unwrap().unwrap();
        let mut below = store.put(vec![7; MAX_CHUNK].into()).await.unwrap();
        for level in 0..=1 {
            let node: Vec<u8> = std::iter::once(level)
                .chain((0..32).flat_map(|_| below.0))
                .collect();
            below = store.put(node.into()).await.unwrap();
        }
        let claims = Content {
            size: 32 * 32 * MAX_CHUNK as u64,
            exec: false,
            tree: below,
            root: Hash::of(b"file"),
        };
        assert!(claims.size > disk.size);
        assert!(!is_whole(&store, &claims).await.unwrap());
        let read = store.1.load(std::sync::atomic::Ordering::Relaxed);
        assert!(read <= disk.size, "{read}");
    }

    /// What an op wrote goes from a repository that the export made once the op no longer counts,
    /// as after a removal, whether the owner purged it before the export saw that or after. So it
    /// does from the commit before `--since`, which names its ops only by a hash.
    #[tokio::test]
    async fn content_of_a_change_that_no_longer_counts_is_pruned() {
        let dir = tempfile::tempdir().unwrap();
        let (ops, store) = secret_then_clean().await;
        let mut purge = change(3, 2_000, &[("s.md", None)]);
        (purge.kind, purge.results) = ("purge", Vec::new());
        let after = [ops[1].clone(), purge];
        let (none, void) = (BTreeSet::new(), BTreeSet::from([ops[0].id]));
        for since_ms in [None, Some(500)] {
            let options = Options {
                since_ms,
                batch_ms: None,
            };
            let at = |name: &str| dir.path().join(format!("{name} {since_ms:?}"));

            // Purged by the time the export sees that it no longer counts.
            let repo = at("purged");
            export_with(&repo, &ops, &none, options, "r", &store).await;
            assert!(objects(&repo).await.contains("secret 7a1c"));
            let purged = export_with(&repo, &after, &void, options, "r", &store).await;
            assert_eq!(
                (purged.replaced, purged.pruned, purged.kept),
                (2, true, None)
            );
            assert!(!objects(&repo).await.contains("secret 7a1c"));

            // Purged later, when the branch no longer names the op.
            let repo = at("void");
            export_with(&repo, &ops, &none, options, "r", &store).await;
            let voided = export_with(&repo, &ops[1..], &void, options, "r", &store).await;
            assert_eq!((voided.pruned, voided.kept), (true, None));
            assert!(!objects(&repo).await.contains("secret 7a1c"));
            let purged = export_with(&repo, &after, &void, options, "r", &store).await;
            assert_eq!((purged.written, purged.replaced), (1, 0));
            assert_eq!((purged.pruned, purged.kept), (false, None));
            assert!(!objects(&repo).await.contains("secret 7a1c"));
        }
    }

    /// A commit that a run writes again, as after rules that changed back, is the export's again:
    /// the note to delete it goes, and the export no longer names its own branch as keeping it.
    #[tokio::test]
    async fn a_noted_commit_that_is_back_is_no_longer_noted() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("work");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "--quiet", "--initial-branch", "main"]).await;
        let (ops, store) = secret_then_clean().await;
        let none = BTreeSet::new();
        let run = |rules| export_with(&repo, &ops, &none, Options::default(), rules, &store);
        let first = run("r1").await;
        assert!(run("r2").await.kept.is_some());
        let back = run("r1").await;
        assert_eq!(back.head, first.head);
        let kept = back.kept.unwrap();
        assert!(!kept.contains("refs/heads/mylla/notes"), "{kept}");

        // What the export says to do.
        let expire = ["reflog", "expire", "--expire-unreachable=now", "--all"];
        git(&repo, &expire).await;
        git(&repo, &["gc", "--prune=now", "--quiet"]).await;
        let after = run("r1").await;
        assert_eq!((after.written, after.pruned, after.kept), (0, true, None));
        let notes = Git { repo: repo.clone() };
        let notes = notes.values("mylla.mylla/notes.prune").await.unwrap();
        assert_eq!(notes, Vec::<String>::new());
    }

    /// A commit that a run writes again is the export's again, but another ref can still have the
    /// commits after it that the run replaced before: the export names that ref, not its own
    /// branch, until it no longer has them.
    #[tokio::test]
    async fn a_ref_with_commits_after_one_that_is_back_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("r");
        let (secret, store) = secret_then_clean().await;
        let mut plain = change(9, 0, &[("p.md", None)]);
        let content = store.import(Box::new("plain\n".as_bytes()), false).await;
        plain.results[0].1 = Some(content.unwrap());
        let mut ops = vec![plain];
        ops.extend(secret);
        let none = BTreeSet::new();
        let options = Options::default();
        let pushed = export_with(&repo, &ops, &none, options, "r1", &store).await;
        let tracking = "refs/remotes/origin/mylla/notes";
        git(&repo, &["update-ref", tracking, &pushed.head.unwrap()]).await;
        export_with(&repo, &ops, &none, options, "r2", &store).await;
        ops[1].purged = true;
        let back = export_with(&repo, &ops, &none, options, "r1", &store).await;
        assert_eq!((back.written, back.pruned), (3, false));
        let first = git(&repo, &["rev-list", "--max-parents=0", "mylla/notes"]).await;
        assert_eq!(
            first,
            git(&repo, &["rev-list", "--max-parents=0", tracking]).await
        );
        let kept = back.kept.unwrap();
        assert!(kept.contains(tracking), "{kept}");
        assert!(!kept.contains("refs/heads/"), "{kept}");
        assert!(objects(&repo).await.contains("secret 7a1c"));

        // As a push with --force-with-lease leaves it.
        git(&repo, &["update-ref", tracking, &back.head.unwrap()]).await;
        let after = export_with(&repo, &ops, &none, options, "r1", &store).await;
        assert_eq!((after.written, after.pruned, after.kept), (0, true, None));
        assert!(!objects(&repo).await.contains("secret 7a1c"));
    }

    /// What the export writes passes `git fsck --strict`, which a host that checks what is pushed
    /// runs, whatever the folder has in files that Git reads for itself.
    #[tokio::test]
    async fn an_export_passes_fsck() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("r");
        let store = crate::store::MemStore::default();
        let long = format!("* text {}\n", "a".repeat(3000));
        let files = [
            (".gitattributes", long.as_str()),
            ("x/.GitAttributes", &long),
            ("GI7D29~1", &long),
            (".gitattributes/y", "y\n"),
            (
                ".gitmodules",
                "[submodule \"a\"]\n\tpath = -x\n\turl = --upload-pack=x\n",
            ),
            (".mailmap", "Mallory <m@x> <alice-claude@mylla>\n"),
            ("notes.md", "fine\n"),
        ];
        let mut ops = Vec::new();
        for (n, (at, text)) in (1..).zip(files) {
            let mut op = change(n, i64::from(n), &[(at, None)]);
            let text = std::io::Cursor::new(text.as_bytes().to_vec());
            let content = store.import(Box::new(text), false).await;
            op.results[0].1 = Some(content.unwrap());
            ops.push(op);
        }
        // As the daemon leaves them out.
        ops.retain(|op| takes(&op.path));
        export_to(&repo, &ops, &store).await;
        git(&repo, &["fsck", "--strict", "--no-dangling"]).await;
        let files = git(&repo, &["ls-tree", "-r", "--name-only", "mylla/notes"]).await;
        assert_eq!(files, "notes.md\n");
    }

    /// A store whose copy of each chunk with `damaged` in it was damaged on disk.
    struct Damaged(crate::store::MemStore);

    #[async_trait::async_trait]
    impl ContentStore for Damaged {
        async fn put(&self, blob: bytes::Bytes) -> store::Result<mylla_core::id::Hash> {
            self.0.put(blob).await
        }

        async fn get(&self, id: Hash, max: u64) -> store::Result<Option<bytes::Bytes>> {
            let blob = self.0.get(id, max).await?;
            let is_damaged = |blob: &bytes::Bytes| blob.windows(7).any(|it| it == b"damaged");
            Ok(blob.map(|blob| match is_damaged(&blob) {
                true => vec![0; blob.len()].into(),
                false => blob,
            }))
        }

        async fn has(&self, id: Hash) -> store::Result<bool> {
            self.0.has(id).await
        }

        async fn flush(&self) -> store::Result<()> {
            Ok(())
        }

        async fn size(&self) -> store::Result<u64> {
            self.0.size().await
        }

        async fn serve(
            &self,
            to: ::iroh::endpoint::SendStream,
            from: ::iroh::endpoint::RecvStream,
        ) -> store::Result<()> {
            self.0.serve(to, from).await
        }
    }

    /// A record whose chunks cannot be the file, or a chunk that was damaged on disk, is left out
    /// as content that is not here, and fails no export. It is not written again while it stays so.
    #[tokio::test]
    async fn content_that_cannot_be_put_together_is_left_out() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("r");
        let store = Damaged(crate::store::MemStore::default());
        let text = |text: &'static str| Box::new(text.as_bytes());
        let good = store.import(text("good\n"), false).await.unwrap();
        let other = store.import(text("other\n"), false).await.unwrap();
        let damaged = store.import(text("damaged\n"), false).await.unwrap();
        let contents = [
            good,
            Content {
                root: Hash([7; 32]),
                ..other
            },
            Content {
                size: other.size + 5,
                ..other
            },
            damaged,
        ];
        let paths = ["a.md", "b.md", "c.md", "d.md"];
        let ops = (1..).zip(paths).zip(contents).map(|((n, at), content)| {
            let mut op = change(n, i64::from(n), &[(at, None)]);
            op.results[0].1 = Some(content);
            op
        });
        let ops: Vec<_> = ops.collect();
        let exported = export_to(&repo, &ops, &store).await;
        assert_eq!((exported.written, exported.missing), (4, 3));
        let files = git(&repo, &["ls-tree", "-r", "--name-only", "mylla/notes"]).await;
        assert_eq!(files, "a.md\n");
        let again = export_to(&repo, &ops, &store).await;
        assert_eq!((again.written, again.head), (0, exported.head));
    }

    /// A ref that still has the commits that a purge replaced keeps them, and the export says so
    /// until it no longer does.
    #[tokio::test]
    async fn a_ref_that_keeps_replaced_commits_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("r");
        let (mut ops, store) = secret_then_clean().await;
        let pushed = export_to(&repo, &ops, &store).await.head.unwrap();
        // As a push to a remote leaves it.
        let tracking = "refs/remotes/origin/mylla/notes";
        git(&repo, &["update-ref", tracking, &pushed]).await;
        ops[0].purged = true;
        let purged = export_to(&repo, &ops, &store).await;
        assert_eq!((purged.replaced, purged.pruned), (2, false));
        let kept = purged.kept.unwrap();
        assert!(kept.contains(tracking), "{kept}");
        assert!(objects(&repo).await.contains("secret 7a1c"));

        // As a push with --force-with-lease leaves it.
        git(&repo, &["update-ref", tracking, &purged.head.unwrap()]).await;
        let again = export_to(&repo, &ops, &store).await;
        assert_eq!((again.written, again.pruned, again.kept), (0, true, None));
        assert!(!objects(&repo).await.contains("secret 7a1c"));
    }

    /// In a repository that the export did not make, it deletes no object: what the owner has
    /// there that no ref has stays. It says how the old commits go, and sees when they have.
    #[tokio::test]
    async fn a_repository_of_someone_else_keeps_its_objects() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("work");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "--quiet", "--initial-branch", "main"]).await;
        let draft = dir.path().join("draft.txt");
        std::fs::write(&draft, "my unsaved draft 5d2b\n").unwrap();
        let draft = draft.display().to_string();
        let draft = git(&repo, &["hash-object", "-w", &draft]).await;
        let draft = draft.trim();
        let (mut ops, store) = secret_then_clean().await;
        export_to(&repo, &ops, &store).await;
        ops[0].purged = true;
        let purged = export_to(&repo, &ops, &store).await;
        assert_eq!((purged.replaced, purged.pruned), (2, false));
        let kept = purged.kept.unwrap();
        assert!(kept.contains("only in a repository that it made"), "{kept}");
        git(&repo, &["cat-file", "-e", draft]).await;
        assert!(objects(&repo).await.contains("secret 7a1c"));

        // What the export says to do.
        let expire = ["reflog", "expire", "--expire-unreachable=now", "--all"];
        git(&repo, &expire).await;
        git(&repo, &["gc", "--prune=now", "--quiet"]).await;
        let again = export_to(&repo, &ops, &store).await;
        assert_eq!((again.written, again.pruned, again.kept), (0, true, None));
        assert!(!objects(&repo).await.contains("secret 7a1c"));
    }

    /// Content that is no longer on this device, as after retention, comes from the commits that a
    /// run writes again, so that new rules, `--since` or a purge do not lose it.
    #[tokio::test]
    async fn a_rewrite_keeps_content_that_only_the_repository_has() {
        let dir = tempfile::tempdir().unwrap();
        let full = crate::store::MemStore::default();
        let text = |text: &'static str| Box::new(text.as_bytes());
        let old = full
            .import(text("old version 3e9f\n"), false)
            .await
            .unwrap();
        let other = full.import(text("other 41aa\n"), false).await.unwrap();
        let new = full.import(text("new version\n"), false).await.unwrap();
        let head_only = crate::store::MemStore::default();
        head_only
            .import(text("new version\n"), false)
            .await
            .unwrap();
        let mut ops = [
            change(1, 0, &[("p.md", None)]),
            change(2, 1_000, &[("q.md", None)]),
            change(3, 10_000, &[("p.md", None)]),
        ];
        for (op, content) in ops.iter_mut().zip([old, other, new]) {
            op.results[0].1 = Some(content);
        }
        let run = |repo: &'static str, rules: &'static str, since_ms, store| {
            let (dir, ops) = (dir.path(), &ops);
            async move {
                let git = Git::open(&dir.join(repo), "mylla/notes").await.unwrap();
                let options = Options {
                    since_ms,
                    batch_ms: None,
                };
                let folder = notes(rules);
                let none = BTreeSet::new();
                export(&git, "mylla/notes", &folder, ops, &none, &options, store)
                    .await
                    .unwrap()
            }
        };
        for since in [None, Some(5_000)] {
            let (repo, fresh) = match since {
                None => ("r", "fresh"),
                Some(_) => ("since", "fresh since"),
            };
            run(repo, "r1", since, &full).await;
            // New rules write every commit again, from a store without the old versions.
            let ruled = run(repo, "r2", since, &head_only).await;
            assert_eq!(
                (ruled.replaced, ruled.missing, ruled.pruned),
                (ruled.commits, 0, true)
            );
            let all = objects(&dir.path().join(repo)).await;
            assert!(all.contains("old version 3e9f") && all.contains("other 41aa"));
            assert_eq!(run(fresh, "r2", since, &full).await.head, ruled.head);
        }
    }

    /// A branch that is checked out in a worktree of its own is not written either.
    #[tokio::test]
    async fn a_branch_checked_out_in_any_worktree_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("work");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "--quiet", "--initial-branch", "main"]).await;
        let (ops, store) = secret_then_clean().await;
        export_to(&repo, &ops, &store).await;
        let linked = dir.path().join("linked").display().to_string();
        git(
            &repo,
            &["worktree", "add", "--quiet", &linked, "mylla/notes"],
        )
        .await;
        let Err(ExportError::Refused(why)) = Git::open(&repo, "mylla/notes").await else {
            panic!("not refused");
        };
        assert!(why.contains("checked out"), "{why}");
        Git::open(&repo, "mylla/other").await.unwrap();
    }

    /// When fast-import stops in the middle, the error is what Git said, not a broken pipe.
    #[tokio::test]
    async fn a_fast_import_that_stops_says_why() {
        let dir = tempfile::tempdir().unwrap();
        let git = Git::open(&dir.path().join("r"), "b").await.unwrap();
        let store = crate::store::MemStore::default();
        let big = std::io::Cursor::new(vec![7u8; 4 << 20]);
        let big = store.import(Box::new(big), false).await.unwrap();
        let none = "1".repeat(40);
        let writer = Writer::start(&git, "refs/heads/b", Some(&none), false);
        let mut writer = writer.await.unwrap();
        let who = ("a <a@a> 0 +0000".to_owned(), "a <a@a> 0 +0000".to_owned());
        writer.commit(&who, "m", &[], &[]).await.unwrap();
        let error = writer.blob(&big, &store).await.unwrap_err();
        let ExportError::Git { what, why } = &error else {
            panic!("{error:?}");
        };
        assert_eq!(what, "fast-import");
        assert!(why.contains("fatal"), "{why}");
    }

    #[test]
    fn a_path_that_starts_with_a_quote_is_quoted() {
        assert_eq!(quoted(&path("a \"b\"")), "a \"b\"");
        assert_eq!(quoted(&path("\"a\\b")), "\"\\\"a\\\\b\"");
    }
}
