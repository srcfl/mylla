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
//! not, and the branch moves to the new commits.
//!
//! Git does the writing, through `git fast-import`: the program is there wherever a Git repository
//! is wanted, and a library for it would be by far the largest dependency of all (PLAN section 3).

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    ops::{Bound, Range},
    path::{Path, PathBuf},
    process::Stdio,
};

use mylla_core::{
    chunk::{Content, MIN_CHUNK},
    id::{DeviceId, FolderId, OpId},
    op::Author,
    path::RelPath,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufWriter},
    process::{Child, ChildStdin, Command},
    task::JoinHandle,
};

use crate::{
    store::{self, ContentStore},
    text::shown,
};

/// The latest time that Git takes, in seconds: the end of the year 9999.
const MAX_SECS: i64 = 253_402_300_799;
/// How much of a reason goes in the first line of a commit.
const SUBJECT: usize = 72;
/// How many agents the first line of a batch names.
const NAMED: usize = 3;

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
    /// since, or that the folder ignores now.
    pub pruned: bool,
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
pub fn takes(path: &RelPath) -> bool {
    let ignorable = |c: &char| matches!(c, '\u{200c}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{206a}'..='\u{206f}' | '\u{feff}');
    !path.as_str().split(['/', '\\']).any(|part| {
        let part: String = part.chars().filter(|c| !ignorable(c)).collect();
        let part = part.split(':').next().unwrap_or_default();
        let part = part.trim_end_matches(['.', ' ']).to_ascii_lowercase();
        part == ".git" || part == "git~1"
    })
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
    /// out, since the export would not change its files.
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
        let bare = git.run(&["rev-parse", "--is-bare-repository"]).await?;
        let head = git.run(&["symbolic-ref", "--quiet", "HEAD"]).await;
        if bare.trim() == "false" && head.is_ok_and(|head| head.trim() == reference) {
            return Err(ExportError::Refused(format!(
                "{branch} is checked out in {}, and the export would not change its files; check \
                 out another branch, or export to another one with --branch",
                path.display()
            )));
        }
        Ok(git)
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

    /// Deletes the commits that the branch no longer has, with what only they had: also from the
    /// branch's reflog, if it has one.
    async fn prune(&self, reference: &str) -> Result<(), ExportError> {
        if self.run(&["reflog", "exists", reference]).await.is_ok() {
            let expire = ["--expire=now", "--expire-unreachable=now", reference];
            self.run(&[&["reflog", "expire"], &expire[..]].concat())
                .await?;
        }
        self.run(&["gc", "--prune=now", "--quiet"]).await?;
        Ok(())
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
        let mut end = at + 1;
        // A clock that is behind does not split a window.
        while end < changes.len() && first.is_some() && window(&changes[end]) <= first {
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
                "Mylla-Missing" => drop(keys.missing.insert(value)),
                _ => {}
            }
        }
        keys
    }

    /// Whether a commit with these keys stands for the same ops as one with `other`, left out in
    /// the same way, but for content that one of them lacked.
    fn fits(&self, other: &Self) -> bool {
        let Self {
            folder,
            rules,
            base,
            ops,
            purged,
            missing: _,
        } = self;
        (folder, rules, base, ops, purged)
            == (
                &other.folder,
                &other.rules,
                &other.base,
                &other.ops,
                &other.purged,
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
/// fits them. Content comes from `store`; a file whose content is not there is left out of the
/// commit, which says so, and a later run that has it writes that commit again.
pub async fn export(
    git: &Git,
    branch: &str,
    folder: &Folder<'_>,
    changes: &[Change],
    options: &Options,
    store: &dyn ContentStore,
) -> Result<Exported, ExportError> {
    let reference = format!("refs/heads/{branch}");
    let existing = existing(git, &reference, branch, folder).await?;
    // Whether the commits that this run may replace have content that no commit may have now.
    let was_purged: BTreeSet<_> = existing.iter().flat_map(|(_, keys)| &keys.purged).collect();
    let newly_purged = changes
        .iter()
        .any(|change| change.purged && !was_purged.contains(&change.id.to_string()));
    let rules_changed = existing
        .first()
        .is_some_and(|(_, keys)| keys.rules.as_ref() != Some(&folder.rules));

    let groups = groups(changes, options);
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
                && !has_now(&old.missing, &differs, store).await
            {
                tree.take(differs, &old.missing);
                continue;
            }
            let parent = at.checked_sub(1).map(|before| existing[before].0.as_str());
            writer = Some(Writer::start(git, &reference, parent, at < existing.len())?);
        }
        let writer = writer.as_mut().expect("started");
        let (mut deleted, mut modified) = (Vec::new(), Vec::new());
        for (path, wanted) in differs {
            let Some((content, op)) = wanted else {
                tree.has.remove(&path);
                deleted.push(path);
                continue;
            };
            match writer.blob(&content, store).await? {
                Some(mark) => {
                    tree.has.insert(path.clone(), content);
                    modified.push((path, content.exec, mark));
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
    let replaced = existing.len().saturating_sub(groups.len() - written);
    match writer {
        Some(writer) => writer.finish().await?,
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
    let pruned = replaced > 0 && (newly_purged || rules_changed);
    if pruned {
        git.prune(&reference).await?;
    }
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

/// Whether content that an earlier commit lacked is here now, so that the commit can be written
/// in full.
async fn has_now(
    missing: &BTreeSet<String>,
    differs: &[(RelPath, Wanted)],
    store: &dyn ContentStore,
) -> bool {
    for (_, wanted) in differs {
        if let Some((content, op)) = wanted
            && missing.contains(&op.to_string())
            && is_here(store, content).await
        {
            return true;
        }
    }
    false
}

/// Whether all of a file is in the store, as far as a tree of its size can name blobs. A tree that
/// names more is not looked through (decision D13).
async fn is_here(store: &dyn ContentStore, content: &Content) -> bool {
    let most = 2 * (content.size / MIN_CHUNK as u64 + 1) + 64;
    let here = store::is_all_here(store, content, false, most).await;
    here.unwrap_or(false)
}

fn keys(folder: &Folder, group: &Group, ops: &[Change], options: &Options, is_first: bool) -> Keys {
    let ids = ops.iter().map(|change| change.id.to_string());
    let purged = ops.iter().filter(|change| change.purged);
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
        missing: BTreeSet::new(),
    }
}

/// A name for Git, which takes no `<`, `>` or line break in one.
fn ident(text: &str) -> String {
    let text = shown(text).replace(['<', '>'], "?");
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
/// it wrote on (spec §6). Mylla itself for what came before `--since`.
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
    let writer = last.writer.to_string();
    let when = when(last.wall_ms);
    (
        format!("{agent} <{mail}@mylla> {when}"),
        format!("{} <{writer}@mylla> {when}", &writer[..12]),
    )
}

/// The first line of a reason, shortened.
fn subject(why: &str) -> String {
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
        let name = shown(folder.name);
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
            text.push_str(&format!("{} by {agent} ({person})", what(change)));
            if let Some(session) = &author.session {
                text.push_str(&format!(", session {}", shown(session)));
            }
            if let Some(why) = why(change) {
                text.push_str(&format!(": {}", shown(why)));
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
    keys.missing
        .iter()
        .for_each(|op| trailer("Mylla-Missing", op));
    if let ([change], false) = (ops, group.is_base) {
        let author = &change.author;
        trailer("Myllra-Person", &ident(&author.person));
        if let Some(session) = &author.session {
            trailer("Myllra-Session", &shown(session));
        }
        if let Some(reference) = &change.reference {
            trailer("Myllra-Ref", &shown(reference));
        }
        if let Some(why) = why(change) {
            trailer("Why", &shown(why));
        }
    }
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
    /// The mark of each content that was written, without its executable bit.
    marks: BTreeMap<Content, u64>,
}

impl Writer {
    fn start(
        git: &Git,
        reference: &str,
        parent: Option<&str>,
        force: bool,
    ) -> Result<Self, ExportError> {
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
            marks: BTreeMap::new(),
        })
    }

    /// Writes a content once, and returns its mark. `None` if it is not all here.
    async fn blob(
        &mut self,
        content: &Content,
        store: &dyn ContentStore,
    ) -> Result<Option<u64>, ExportError> {
        let key = Content {
            exec: false,
            ..*content
        };
        if let Some(mark) = self.marks.get(&key) {
            return Ok(Some(*mark));
        }
        if !is_here(store, content).await {
            return Ok(None);
        }
        let mark = self.marks.len() as u64 + 1;
        let head = format!("blob\nmark :{mark}\ndata {}\n", content.size);
        self.input.write_all(head.as_bytes()).await?;
        store.export(content, &mut self.input).await?;
        self.input.write_all(b"\n").await?;
        self.marks.insert(key, mark);
        Ok(Some(mark))
    }

    async fn commit(
        &mut self,
        (author, committer): &(String, String),
        message: &str,
        deleted: &[RelPath],
        modified: &[(RelPath, bool, u64)],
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
        for (path, exec, mark) in modified {
            let mode = if *exec { "100755" } else { "100644" };
            text.push_str(&format!("M {mode} :{mark} {}\n", quoted(path)));
        }
        text.push('\n');
        self.input.write_all(text.as_bytes()).await?;
        Ok(())
    }

    /// Ends the stream, and waits until Git has written all of it and moved the branch.
    async fn finish(mut self) -> Result<(), ExportError> {
        self.input.write_all(b"done\n").await?;
        self.input.shutdown().await?;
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
    use mylla_core::id::Hash;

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
        ];
        for name in refused {
            assert!(!takes(&path(name)), "{name}");
        }
        let taken = [
            ".gitignore",
            ".gitmodules",
            "git",
            "git~2",
            "a.git",
            "x/.github/ci.yml",
            "notes.",
            "\"q",
            "a:b",
            "ä.md",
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

        let two = [one, change(2, 0, &[("b.md", None)])];
        let batch = Group {
            ops: 0..2,
            is_base: false,
        };
        let keys = super::keys(&folder, &batch, &two, &options, false);
        let text = message(&folder, &batch, &two, &options, &keys);
        assert_eq!(Keys::read(&text), keys);
        assert!(text.starts_with("2 changes by alice-claude\n\n"), "{text}");
        assert!(!text.contains("Why:"), "{text}");
    }

    #[test]
    fn idents_have_no_brackets_and_times_fit_git() {
        let mut one = change(1, -5, &[("a.md", Some(1))]);
        one.author.agent = "evil <x@y>\nbot".into();
        let group = Group {
            ops: 0..1,
            is_base: false,
        };
        let (author, committer) = idents(&group, &[one], &Options::default());
        assert_eq!(
            author,
            "evil ?x@y?\\u{a}bot <evil-?x@y?\\u{a}bot@mylla> 0 +0000"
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
                let exported = export(&git, "mylla/notes", folder, ops, &options, store);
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

    #[test]
    fn a_path_that_starts_with_a_quote_is_quoted() {
        assert_eq!(quoted(&path("a \"b\"")), "a \"b\"");
        assert_eq!(quoted(&path("\"a\\b")), "\"\\\"a\\\\b\"");
    }
}
