//! What agents and the command line ask of a folder: read, write, history.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::Cursor,
    path::{Component, Path},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use data_encoding::BASE64;
use mylla_core::{
    chunk::Content,
    engine::Engine,
    history::{self, Blamed},
    id::{DeviceId, FolderId, OpId, VersionId},
    merge::MAX_TEXT,
    op::{Author, Op, OpKind, Precision},
    path::RelPath,
    state::{DraftError, FolderState, LocalWrite, LogEntry as Entry, Version},
};
use tokio::{
    sync::mpsc,
    task::spawn_blocking,
    time::{Instant, timeout_at},
};
use tracing::debug;

use super::{Daemon, Open, lock};
use crate::{
    api::types::{
        BlameLine, BlameReply, BlameRequest, Caller, DiffReply, DiffRequest, Encoding, ListEntry,
        ListReply, LogEntry, LogReply, Outcome, PurgeReply, PurgeRequest, ReadReply, ReadRequest,
        RestoreRequest, Target, WriteReply, WriteRequest,
    },
    fs,
    index::Index,
    secret,
    store::StoreError,
    sync::SyncError,
    text::shown,
};

/// The largest file that the API gives or takes. Larger ones go through the directory.
pub const MAX_API_FILE: u64 = 64 * 1024 * 1024;
/// How long a write waits to learn whether it was merged.
const SETTLE: Duration = Duration::from_secs(3);
/// How many versions `blame` looks at, the newest first.
const MAX_BLAME: usize = 256;
/// The session of a caller that names none, as in Myllra.
const DEFAULT_SESSION: &str = "default";

/// The session that a caller names. Only the reads of a named session are remembered: callers that
/// name none could be anyone, and what one of them read must not be the base of another's write
/// (decision D2).
fn session(caller: &Caller) -> Option<String> {
    let session = caller.session.as_deref().map(str::trim);
    session.filter(|s| !s.is_empty()).map(str::to_owned)
}

type ReadKey = (FolderId, String, RelPath);

/// What each named session last read: the versions that a file showed (decision D2). When there
/// are too many, the one that was noted longest ago goes.
pub(super) struct Reads {
    max: usize,
    entries: BTreeMap<ReadKey, (u64, Vec<VersionId>)>,
    /// The keys by when they were noted.
    order: BTreeMap<u64, ReadKey>,
    next: u64,
}

impl Reads {
    pub(super) fn new(max: usize) -> Self {
        Self {
            max: max.max(1),
            entries: BTreeMap::new(),
            order: BTreeMap::new(),
            next: 0,
        }
    }

    fn insert(&mut self, key: ReadKey, versions: Vec<VersionId>) {
        if let Some((noted, _)) = self.entries.remove(&key) {
            self.order.remove(&noted);
        }
        while self.entries.len() >= self.max {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.next += 1;
        self.order.insert(self.next, key.clone());
        self.entries.insert(key, (self.next, versions));
    }

    fn get(&self, key: &ReadKey) -> Option<&Vec<VersionId>> {
        self.entries.get(key).map(|(_, versions)| versions)
    }
}

/// Refuses text that looks like a secret (spec §4.7). The scan looks at every byte, so it runs
/// off the async workers.
pub(super) async fn refuse_secrets(
    content: Option<Bytes>,
    notes: Vec<String>,
) -> Result<(), ApiError> {
    let scan = move || {
        let content = content.as_deref().map(String::from_utf8_lossy);
        let texts = content.iter().map(AsRef::as_ref);
        let mut texts = texts.chain(notes.iter().map(String::as_str));
        texts.find_map(secret::first_shape)
    };
    match spawn_blocking(scan).await.map_err(ApiError::internal)? {
        Some(shape) => Err(ApiError::new(
            "secret_in_text",
            format!("this looks like a secret ({shape}); write it with force if it is not"),
        )),
        None => Ok(()),
    }
}

/// A refusal or a failure, with a code that a program can act on.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ApiError {
    pub code: &'static str,
    pub message: String,
}

impl ApiError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid", message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new("not_found", message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new("conflict", message)
    }

    pub fn internal(error: impl std::fmt::Display) -> Self {
        Self::new("internal", error.to_string())
    }
}

impl From<SyncError> for ApiError {
    fn from(error: SyncError) -> Self {
        match error {
            SyncError::Draft(error) => error.into(),
            SyncError::NotThere => Self::new("unavailable", error.to_string()),
            SyncError::Purged => Self::new("gone", error.to_string()),
            SyncError::Closed => {
                Self::new("unavailable", "the folder is closed; restart the daemon")
            }
            error => Self::internal(error),
        }
    }
}

impl From<DraftError> for ApiError {
    fn from(error: DraftError) -> Self {
        match error {
            DraftError::NotAWriter => Self::new("forbidden", error.to_string()),
            DraftError::UnknownVersion(_) | DraftError::TooManyVersions | DraftError::Op(_) => {
                Self::invalid(error.to_string())
            }
            DraftError::Behind | DraftError::Forked => Self::new("unavailable", error.to_string()),
            DraftError::Purged => Self::new("gone", error.to_string()),
        }
    }
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        Self::internal(error)
    }
}

fn path(text: &str) -> Result<RelPath, ApiError> {
    let text = text.strip_prefix("./").unwrap_or(text);
    RelPath::parse(text).map_err(|error| {
        ApiError::invalid(format!(
            "{} is not a path in a folder: {error}",
            shown(text)
        ))
    })
}

/// A file as the folder shows it: the versions at its name, and the path they were written to,
/// which differs for a conflict copy.
struct Shown {
    versions: Vec<VersionId>,
    path: RelPath,
    content: Content,
}

fn shown_at(state: &FolderState, name: &RelPath) -> Option<Shown> {
    shown_in(state, state.tree_ref(), name)
}

fn shown_in(
    state: &FolderState,
    tree: &BTreeMap<RelPath, Vec<VersionId>>,
    name: &RelPath,
) -> Option<Shown> {
    let versions = tree.get(name)?.clone();
    let first = state.version(&versions[0])?;
    Some(Shown {
        path: first.path.clone(),
        content: first.content?,
        versions,
    })
}

/// The deletions among the heads of a path.
fn deletions(state: &FolderState, path: &RelPath) -> Vec<VersionId> {
    let heads = state.heads(path).into_iter();
    heads
        .filter(|head| head.content.is_none())
        .map(|head| head.id)
        .collect()
}

/// The path that `name` shows, and what a caller that looks at it sees, and so what its write
/// replaces when it names no other base: the versions of the file shown there or, where none is,
/// the deletions at that path (docs/PLAN.md, 5.2). Never a version that is shown only as a conflict
/// copy under another name, which the caller did not see (decision D2).
fn seen_at(state: &FolderState, name: &RelPath) -> (RelPath, Vec<VersionId>) {
    match shown_at(state, name) {
        Some(shown) => (shown.path, shown.versions),
        None => (name.clone(), deletions(state, name)),
    }
}

fn hex_versions(versions: &[VersionId]) -> Vec<String> {
    versions.iter().map(ToString::to_string).collect()
}

pub(super) fn kind(op: &Op) -> &'static str {
    match op.kind {
        OpKind::Put { .. } => "put",
        OpKind::Delete { .. } => "delete",
        OpKind::Move { .. } => "move",
        OpKind::Restore { .. } => "restore",
        OpKind::Merge { .. } => "merge",
        OpKind::Purge { .. } => "purge",
    }
}

/// Why this device cannot show a version, if it cannot (spec §4.8). `kept` is what
/// [`Engine::kept`] says.
fn gone(
    engine: &Engine<Index>,
    kept: &BTreeSet<Content>,
    version: &Version,
) -> Option<&'static str> {
    let content = version.content.as_ref()?;
    match engine.state().is_purged(content) {
        true => Some("purged"),
        false => engine.is_collected(version, kept).then_some("collected"),
    }
}

fn entry(entry: &Entry, n: Option<String>, gone: Option<&str>) -> LogEntry {
    let op = entry.op;
    let from = match &op.kind {
        OpKind::Move { from, .. } => Some(from.as_str().to_owned()),
        _ => None,
    };
    LogEntry {
        n,
        folder: None,
        op: entry.id.to_string(),
        version: entry.version.id.to_string(),
        kind: kind(op).into(),
        path: entry.version.path.as_str().to_owned(),
        from,
        size: entry.version.content.map(|content| content.size),
        writer: op.writer.to_string(),
        person: op.author.person.clone(),
        agent: op.author.agent.clone(),
        session: op.author.session.clone(),
        client: op.author.client.clone(),
        precision: op.precision.to_string(),
        verified: entry.verified,
        counts: entry.counts,
        why: op.why.clone(),
        reference: op.reference.clone(),
        wall_ms: op.wall_ms,
        gone: gone.map(Into::into),
    }
}

/// The history of a path, latest first, each with the number of its version: `v1` is the oldest.
/// Ops that made the same version, as devices that did the same merge, have the same number.
/// A purge has the number of the version that it purged.
fn numbered<'a>(state: &'a FolderState, path: &RelPath) -> Vec<(String, Entry<'a>)> {
    let entries = state.history(path);
    let versions: BTreeSet<_> = entries.iter().map(|e| e.version.id).collect();
    let mut numbers = BTreeMap::new();
    let mut next = versions.len();
    let made = entries.iter().filter(|e| e.op.kind.purged().is_none());
    for entry in made {
        numbers.entry(entry.version.id).or_insert_with(|| {
            next -= 1;
            next + 1
        });
    }
    let numbered = entries
        .into_iter()
        .map(|e| (format!("v{}", numbers[&e.version.id]), e));
    numbered.collect()
}

/// Finds a version by `v12`, `@v12`, or the start of an op or version id (at least 6 hex digits).
fn find<'a, 'b>(
    entries: &'b [(String, Entry<'a>)],
    text: &str,
) -> Result<&'b (String, Entry<'a>), ApiError> {
    let text = text.trim().trim_start_matches('@').to_ascii_lowercase();
    if text.starts_with('v') {
        let found = entries.iter().find(|(n, _)| *n == text);
        return found.ok_or_else(|| ApiError::not_found(format!("there is no {}", shown(&text))));
    }
    if text.len() < 6 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ApiError::invalid(
            "name a version as v12, or with at least 6 hex digits of its op or version",
        ));
    }
    let matches = |(_, e): &&(String, Entry)| {
        e.id.to_string().starts_with(&text) || e.version.id.to_string().starts_with(&text)
    };
    let found: Vec<_> = entries.iter().filter(matches).collect();
    // One version can have several ops, from devices that did the same merge.
    let versions: BTreeSet<_> = found.iter().map(|(_, e)| e.version.id).collect();
    match (found.first(), versions.len()) {
        (Some(found), 1) => Ok(found),
        (None, _) => Err(ApiError::not_found(format!(
            "no version starts with {text}"
        ))),
        _ => Err(ApiError::invalid(format!(
            "more than one version starts with {text}"
        ))),
    }
}

impl Daemon {
    /// The folder, and the path in it, that a request is about.
    pub(super) fn locate(&self, target: &Target) -> Result<(Arc<Open>, RelPath), ApiError> {
        let folders = self.folders();
        if let Some(name) = &target.folder {
            let name = name.to_ascii_lowercase();
            let found: Vec<_> = folders
                .iter()
                .filter(|open| {
                    open.genesis.name.eq_ignore_ascii_case(&name)
                        || (name.len() >= 6 && open.id().to_string().starts_with(&name))
                })
                .collect();
            return match &found[..] {
                [open] => Ok(((*open).clone(), path(&target.path)?)),
                [] => Err(ApiError::not_found(format!(
                    "there is no folder {}",
                    shown(&name)
                ))),
                _ => Err(ApiError::invalid(
                    "more than one folder has that name; use its id",
                )),
            };
        }
        let on_disk = Path::new(&target.path);
        if !on_disk.is_absolute() {
            return match &folders[..] {
                [open] => Ok((open.clone(), path(&target.path)?)),
                _ => Err(ApiError::invalid(
                    "name the folder, or give an absolute path",
                )),
            };
        }
        for open in folders {
            let Some(dir) = open.meta().path else {
                continue;
            };
            if let Ok(rest) = on_disk.strip_prefix(&dir) {
                let parts: Option<Vec<_>> = rest
                    .components()
                    .map(|part| match part {
                        Component::Normal(part) => part.to_str(),
                        _ => None,
                    })
                    .collect();
                let parts = parts.ok_or_else(|| ApiError::invalid("not a path in a folder"))?;
                return Ok((open, path(&parts.join("/"))?));
            }
        }
        Err(ApiError::not_found(format!(
            "{} is in no folder",
            shown(&target.path)
        )))
    }

    /// Notes what a named session saw of a file. Nothing is noted for a caller that names no session.
    fn remember(
        &self,
        open: &Open,
        session: Option<&str>,
        name: &RelPath,
        versions: Vec<VersionId>,
    ) {
        if let Some(session) = session {
            let key = (open.id(), session.to_owned(), name.clone());
            lock(&self.0.reads).insert(key, versions);
        }
    }

    fn recall(&self, open: &Open, session: Option<&str>, name: &RelPath) -> Option<Vec<VersionId>> {
        let key = (open.id(), session?.to_owned(), name.clone());
        lock(&self.0.reads).get(&key).cloned()
    }

    /// Refuses a file that the folder keeps out, as the directory does: what no rule can let in
    /// (decision D12), and what the folder's own rules ignore.
    async fn refuse_ignored(open: &Open, paths: &[&RelPath]) -> Result<(), ApiError> {
        for path in paths {
            if fs::is_ignored(&open.folder, path).await? {
                return Err(ApiError::new(
                    "ignored",
                    format!(
                        "the folder keeps {} out, as its ignore rules say",
                        shown(path.as_str())
                    ),
                ));
            }
        }
        Ok(())
    }

    pub async fn list(&self, folder: Option<String>, prefix: &str) -> Result<ListReply, ApiError> {
        let target = Target {
            folder,
            path: "x".into(),
        };
        let (open, _) = self.locate(&target)?;
        let prefix = prefix.trim_start_matches("./").to_owned();
        let files = open.folder.view(move |engine| {
            let state = engine.state();
            let tree = state.tree_ref();
            let files = tree
                .iter()
                .filter(|(name, _)| name.as_str().starts_with(&prefix));
            files
                .filter_map(|(name, versions)| {
                    let first = state.version(&versions[0])?;
                    let content = first.content?;
                    Some(ListEntry {
                        path: name.as_str().to_owned(),
                        size: content.size,
                        exec: content.exec,
                        base: hex_versions(versions),
                        conflict_of: (first.path != *name).then(|| first.path.as_str().to_owned()),
                    })
                })
                .collect()
        });
        Ok(ListReply {
            files: files.await?,
        })
    }

    pub async fn read(&self, request: ReadRequest) -> Result<ReadReply, ApiError> {
        let (open, name) = self.locate(&request.target)?;
        let session = session(&request.caller);
        let session = session.as_deref();
        let at = name.clone();
        let found = open.folder.view(move |engine| {
            let state = engine.state();
            match shown_at(state, &at) {
                Some(shown) => Ok(shown),
                // A write after this builds on the deletion.
                None => Err(deletions(state, &at)),
            }
        });
        let shown = match found.await? {
            Ok(shown) => shown,
            Err(deleted) => {
                if !deleted.is_empty() {
                    self.remember(&open, session, &name, deleted);
                }
                return Err(ApiError::not_found(format!(
                    "there is no file {}",
                    shown(name.as_str())
                )));
            }
        };
        if shown.content.size > MAX_API_FILE {
            return Err(ApiError::invalid(
                "the file is too large for the API; read it from disk",
            ));
        }
        let bytes = open.folder.read(&shown.content, MAX_API_FILE).await?;
        self.remember(&open, session, &name, shown.versions.clone());
        let (encoding, content) = match String::from_utf8(bytes.to_vec()) {
            Ok(text) => (Encoding::Utf8, text),
            Err(_) => (Encoding::Base64, BASE64.encode(&bytes)),
        };
        // Who holds a lease on it, as far as Myllra says in time. A read goes on without that.
        let leases = self.leases_of(&open).await.unwrap_or_default();
        let lease = leases.into_iter().find(|lease| lease.path == name.as_str());
        Ok(ReadReply {
            path: name.as_str().to_owned(),
            size: shown.content.size,
            exec: shown.content.exec,
            encoding,
            content,
            base: hex_versions(&shown.versions),
            conflict_of: (shown.path != name).then(|| shown.path.as_str().to_owned()),
            lease,
        })
    }

    pub async fn write(&self, request: WriteRequest) -> Result<WriteReply, ApiError> {
        let (open, name) = self.locate(&request.target)?;
        let session = session(&request.caller);
        let session = session.as_deref();
        let bytes = match (&request.content, request.encoding) {
            (None, _) => None,
            (Some(text), Encoding::Utf8) => Some(Bytes::from(text.clone().into_bytes())),
            (Some(text), Encoding::Base64) => {
                Some(Bytes::from(BASE64.decode(text.as_bytes()).map_err(
                    |_| ApiError::invalid("the content is not base64"),
                )?))
            }
        };
        if bytes
            .as_ref()
            .is_some_and(|b| b.len() as u64 > MAX_API_FILE)
        {
            return Err(ApiError::invalid(
                "the file is too large for the API; save it to disk",
            ));
        }
        if !request.force {
            let notes = [&request.why, &request.reference];
            let notes = notes.into_iter().flatten().cloned().collect();
            refuse_secrets(bytes.clone(), notes).await?;
        }

        let at = name.clone();
        let current = open.folder.view(move |engine| {
            let state = engine.state();
            let tree = state.tree_ref();
            let shown = shown_in(state, tree, &at);
            let exec = shown.as_ref().is_some_and(|shown| shown.content.exec);
            let path = shown
                .as_ref()
                .map_or(at.clone(), |shown| shown.path.clone());
            // A writer that sees no file has seen the deletion (docs/PLAN.md, 5.2).
            let deleted = match shown {
                Some(_) => Vec::new(),
                None => deletions(state, &path),
            };
            // What stays at the path when a conflict copy of it is deleted: the file shown there,
            // or else its deletion.
            let stays = (path != at).then(|| match shown_in(state, tree, &path) {
                Some(file) if file.path == path => (Some(file.content), file.versions),
                _ => (None, deletions(state, &path)),
            });
            (path, exec, deleted, stays)
        });
        let (path, exec, deleted, stays) = current.await?;
        // A deletion may clean up what got in before; anything else stays out.
        if bytes.is_some() {
            Self::refuse_ignored(&open, &[&name, &path]).await?;
        }
        let mut base = match &request.base {
            Some(base) => parse_versions(base)?,
            // A session that never read the file wrote it without knowing what it was. If it has
            // content, both are kept.
            None => self.recall(&open, session, &name).unwrap_or(deleted),
        };
        let kind = match (bytes, stays) {
            (Some(bytes), _) => {
                let source = Box::new(Cursor::new(bytes));
                let content = open.folder.import(source, exec).await?;
                OpKind::Put {
                    path: path.clone(),
                    content,
                }
            }
            // Deleting a conflict copy settles the conflict (decision D4): what stays at the path
            // is written again, over the copy and over itself, as when the copy is deleted on
            // disk. A deletion of the path itself would hide that file instead.
            (None, Some((stays, replaced))) => {
                base.extend(replaced);
                match stays {
                    Some(content) => OpKind::Put {
                        path: path.clone(),
                        content,
                    },
                    None => OpKind::Delete { path: path.clone() },
                }
            }
            (None, None) => OpKind::Delete { path: path.clone() },
        };
        let write = LocalWrite {
            kind,
            base,
            author: self.author(&request.caller, session),
            precision: Precision::Exact,
            why: request.why.clone(),
            reference: request.reference.clone(),
        };
        self.finish_write(&open, session, &name, path, write).await
    }

    fn author(&self, caller: &Caller, session: Option<&str>) -> Author {
        let me = self.me();
        Author {
            person: me.person,
            agent: me.agent,
            session: Some(session.unwrap_or(DEFAULT_SESSION).to_owned()),
            client: Some(caller.client.clone().unwrap_or_else(|| "api".into())),
        }
    }

    /// Writes, and waits a moment to see what became of it.
    async fn finish_write(
        &self,
        open: &Open,
        session: Option<&str>,
        name: &RelPath,
        path: RelPath,
        write: LocalWrite,
    ) -> Result<WriteReply, ApiError> {
        let id = open.folder.write(write).await?;
        let version = open
            .folder
            .view(move |engine| engine.state().made(&id))
            .await?;
        self.remember(open, session, name, vec![version]);
        if *name != path {
            self.remember(open, session, &path, vec![version]);
        }

        let deadline = Instant::now() + SETTLE;
        let mut changes = open.folder.changes();
        let outcome = loop {
            changes.mark_unchanged();
            let at = path.clone();
            let look = open
                .folder
                .view(move |engine| settled(engine, &at, version));
            if let Some(outcome) = look.await? {
                break outcome;
            }
            if timeout_at(deadline, changes.changed()).await.is_err() {
                break Outcome::Pending;
            }
        };
        let at = path.clone();
        let copies = open.folder.view(move |engine| {
            let state = engine.state();
            if !state.has_conflicts() {
                return Vec::new();
            }
            let tree = state.tree_ref();
            let copies = tree.iter().filter(|(name, versions)| {
                **name != at && state.version(&versions[0]).is_some_and(|v| v.path == at)
            });
            copies.map(|(name, _)| name.as_str().to_owned()).collect()
        });
        Ok(WriteReply {
            outcome,
            path: path.as_str().to_owned(),
            op: id.to_string(),
            version: version.to_string(),
            base: vec![version.to_string()],
            conflict_copies: copies.await?,
        })
    }

    pub async fn restore(&self, request: RestoreRequest) -> Result<WriteReply, ApiError> {
        let (open, name) = self.locate(&request.target)?;
        let session = session(&request.caller);
        let session = session.as_deref();
        if !request.force {
            refuse_secrets(None, request.why.iter().cloned().collect()).await?;
        }
        let base = request.base.as_deref().map(parse_versions).transpose()?;
        let at = name.clone();
        let wanted = request.version.clone();
        let found = open.folder.view(move |engine| {
            let state = engine.state();
            let (path, seen) = seen_at(state, &at);
            let entries = numbered(state, &path);
            let (n, entry) = find(&entries, &wanted)?;
            let content = entry.version.content.ok_or_else(|| {
                ApiError::invalid("that version is a deletion; delete the file instead")
            })?;
            let gone = gone(engine, &engine.kept(), entry.version);
            let gone = gone.map(|gone| (n.clone(), gone));
            Ok::<_, ApiError>((path, entry.id, content, seen, gone))
        });
        let (path, of, content, seen, gone) = found.await??;
        Self::refuse_ignored(&open, &[&name, &path]).await?;
        // The content must be here before a file shows it again.
        if let Some((n, gone)) = gone {
            let what = format!("{}@{n}", path.as_str());
            if gone == "purged" {
                return Err(self.gone(&open, &what, gone));
            }
            match open.folder.repair(&content).await {
                Ok(()) => {}
                Err(SyncError::NotThere | SyncError::Purged) => {
                    return Err(self.gone(&open, &what, gone));
                }
                Err(error) => return Err(error.into()),
            }
        }
        let write = LocalWrite {
            kind: OpKind::Restore {
                path: path.clone(),
                of,
                content,
            },
            // Without the versions that the caller saw, it restores over what the file shows, and
            // not over a conflict copy of it.
            base: base.unwrap_or(seen),
            author: self.author(&request.caller, session),
            precision: Precision::Exact,
            why: request.why.clone(),
            reference: None,
        };
        self.finish_write(&open, session, &name, path, write).await
    }

    /// Deletes the content of an old version on every device, for good (spec §4.8).
    pub async fn purge(&self, request: PurgeRequest) -> Result<PurgeReply, ApiError> {
        let (open, name) = self.locate(&request.target)?;
        if open.genesis.owner != self.device() {
            return Err(ApiError::new(
                "forbidden",
                "only the folder's owner can purge content, and this device is not it",
            ));
        }
        if !request.force {
            refuse_secrets(None, request.why.iter().cloned().collect()).await?;
        }
        let wanted = request.version.clone();
        let found = open.folder.view(move |engine| {
            let state = engine.state();
            let (path, _) = seen_at(state, &name);
            let entries = numbered(state, &path);
            let (n, entry) = find(&entries, &wanted)?;
            let version = entry.version;
            let content = version.content.ok_or_else(|| {
                ApiError::invalid(format!("{n} is a deletion, which has no content"))
            })?;
            // A purge refuses its content everywhere, for good, and the empty file has no bytes.
            if content.size == 0 {
                return Err(ApiError::invalid(format!(
                    "{n} is an empty file, which has nothing to purge"
                )));
            }
            if state.is_purged(&content) {
                return Err(ApiError::conflict(format!("{n} is purged already")));
            }
            if state.is_shown(&content) {
                return Err(ApiError::conflict(format!(
                    "a file shows what {n} has now; change or delete it first"
                )));
            }
            // An op that put the content there, as a purge must name.
            let put = |op: &Op| {
                op.kind
                    .results()
                    .any(|r| r == (&version.path, Some(&content)))
            };
            let of = entries
                .iter()
                .find(|(_, e)| e.version.id == version.id && put(e.op))
                .map(|(_, e)| e.id);
            let of = of.ok_or_else(|| ApiError::internal("no op made the version"))?;
            Ok((version.path.clone(), of, content, version.id))
        });
        let (path, of, content, version) = found.await??;
        let session = session(&request.caller);
        let write = LocalWrite {
            kind: OpKind::Purge {
                path: path.clone(),
                of,
                content,
            },
            base: Vec::new(),
            author: self.author(&request.caller, session.as_deref()),
            precision: Precision::Exact,
            why: request.why.clone(),
            reference: None,
        };
        let op = open.folder.write(write).await?;
        Ok(PurgeReply {
            path: path.as_str().to_owned(),
            op: op.to_string(),
            version: version.to_string(),
        })
    }

    /// Why a version cannot be shown, as [`gone`] says, for a caller.
    fn gone(&self, open: &Open, what: &str, gone: &str) -> ApiError {
        let message = match gone {
            "purged" => format!("the folder's owner purged {what}; its content is gone for good"),
            _ => format!(
                "{what} was replaced more than {} days ago, so devices no longer keep it, and no \
                 connected device has it",
                self.retention_days(open)
            ),
        };
        ApiError::new("gone", message)
    }

    pub async fn log(&self, target: Target) -> Result<LogReply, ApiError> {
        let (open, name) = self.locate(&target)?;
        let entries = open.folder.view(move |engine| {
            let state = engine.state();
            let (path, seen) = seen_at(state, &name);
            let entries = numbered(state, &path);
            let kept = engine.kept();
            let entries: Vec<_> = entries
                .iter()
                .map(|(n, e)| entry(e, Some(n.clone()), gone(engine, &kept, e.version)))
                .collect();
            (path, entries, hex_versions(&seen))
        });
        let (path, entries, base) = entries.await?;
        if entries.is_empty() {
            return Err(ApiError::not_found(format!(
                "{} has no history",
                shown(path.as_str())
            )));
        }
        Ok(LogReply {
            path: path.as_str().to_owned(),
            entries,
            base,
        })
    }

    /// The latest change of a file: who, which agent and session, and why.
    pub async fn why(&self, target: Target) -> Result<LogEntry, ApiError> {
        let log = self.log(target).await?;
        Ok(log
            .entries
            .into_iter()
            .next()
            .expect("the log is not empty"))
    }

    pub async fn diff(&self, request: DiffRequest) -> Result<DiffReply, ApiError> {
        let (open, name) = self.locate(&request.target)?;
        let (from, to) = (request.from.clone(), request.to.clone());
        let found = open.folder.view(move |engine| {
            let state = engine.state();
            let shown = shown_at(state, &name);
            let path = shown
                .as_ref()
                .map_or(name.clone(), |shown| shown.path.clone());
            let entries = numbered(state, &path);
            let label = |id: &VersionId| {
                let found = entries.iter().find(|(_, e)| e.version.id == *id);
                found.map_or_else(|| id.to_string(), |(n, _)| n.clone())
            };
            let to = match (&to, &shown) {
                (Some(to), _) => find(&entries, to)?.1.version.id,
                (None, Some(shown)) => shown.versions[0],
                (None, None) => {
                    entries
                        .first()
                        .ok_or_else(|| ApiError::not_found("the file has no history"))?
                        .1
                        .version
                        .id
                }
            };
            let to_version = state.version(&to).expect("found in the history");
            let from = match &from {
                Some(from) => Some(find(&entries, from)?.1.version.id),
                // The parent that was written last.
                None => to_version
                    .parents
                    .iter()
                    .filter_map(|id| state.version(id))
                    .max_by_key(|v| v.order)
                    .map(|v| v.id),
            };
            let kept = engine.kept();
            let side = |id: &VersionId| {
                let version = state.version(id).expect("found in the history");
                (label(id), version.content, gone(engine, &kept, version))
            };
            Ok::<_, ApiError>((path, from.as_ref().map(side), side(&to)))
        });
        let (path, from, (to_label, to_content, to_gone)) = found.await??;
        let read = async |label: &str, content: Option<Content>, gone: Option<&str>| {
            let what = || format!("{}@{label}", path.as_str());
            match (content, gone) {
                (None, _) => Ok(Some(Bytes::new())),
                // Its blobs may still be here, until the next collection.
                (Some(_), Some(gone @ "purged")) => Err(self.gone(&open, &what(), gone)),
                (Some(content), _) if content.size >= MAX_TEXT => Ok(None),
                (Some(content), gone) => match (open.folder.read(&content, MAX_TEXT).await, gone) {
                    (Ok(bytes), _) => Ok(Some(bytes)),
                    (Err(SyncError::NotThere | SyncError::Purged), Some(gone)) => {
                        Err(self.gone(&open, &what(), gone))
                    }
                    (Err(error), _) => Err(ApiError::from(error)),
                },
            }
        };
        let old = match &from {
            Some((label, content, gone)) => read(label, *content, *gone).await?,
            None => Some(Bytes::new()),
        };
        let new = read(&to_label, to_content, to_gone).await?;
        let from_label = from.map(|(label, _, _)| label);
        let names = (
            format!(
                "{}@{}",
                path.as_str(),
                from_label.as_deref().unwrap_or("none")
            ),
            format!("{}@{to_label}", path.as_str()),
        );
        let diff = match (old, new) {
            (Some(old), Some(new)) => {
                let diff = move || history::diff(&names.0, &names.1, &old, &new);
                spawn_blocking(diff).await.map_err(ApiError::internal)?
            }
            _ => None,
        };
        Ok(DiffReply {
            from: from_label,
            to: to_label,
            diff,
        })
    }

    pub async fn blame(&self, request: BlameRequest) -> Result<BlameReply, ApiError> {
        let (open, name) = self.locate(&request.target)?;
        let version = request.version.clone();
        let found = open.folder.view(move |engine| {
            let state = engine.state();
            let shown = shown_at(state, &name);
            let path = shown
                .as_ref()
                .map_or(name.clone(), |shown| shown.path.clone());
            let entries = numbered(state, &path);
            let target = match (&version, &shown) {
                (Some(version), _) => find(&entries, version)?.1.version.id,
                (None, Some(shown)) => shown.versions[0],
                (None, None) => return Err(ApiError::not_found("there is no such file")),
            };
            let purged = state.version(&target).and_then(|v| v.content);
            if purged.is_some_and(|content| state.is_purged(&content)) {
                let found = entries.iter().find(|(_, e)| e.version.id == target);
                let n = found.map_or("that version", |(n, _)| n.as_str());
                let message =
                    format!("the folder's owner purged {n}; its content is gone for good");
                return Err(ApiError::new("gone", message));
            }
            Ok((path, target, versions_to_blame(state, &entries)))
        });
        let (path, target, versions) = found.await??;
        // Older versions are read only if they are here, so that blame never waits for a peer.
        let mut texts = BTreeMap::new();
        for (id, (_, content, _)) in &versions {
            let Some(content) = content.filter(|c| c.size < MAX_TEXT) else {
                continue;
            };
            let bytes = match *id == target {
                true => open
                    .folder
                    .read(&content, MAX_TEXT)
                    .await
                    .map_err(ApiError::from),
                false => open
                    .folder
                    .store()
                    .read(&content, MAX_TEXT)
                    .await
                    .map_err(Into::into),
            };
            match bytes {
                Ok(bytes) => drop(texts.insert(*id, bytes)),
                Err(error) => debug!(%error, "a version for blame is not here"),
            }
        }
        let parents: Vec<_> = versions
            .iter()
            .map(|(id, (parents, _, _))| (*id, parents.clone()))
            .collect();
        // Comparing up to 256 versions of a large file takes a while.
        let blame = move || {
            let blamed: BTreeMap<_, _> = parents
                .into_iter()
                .map(|(id, parents)| {
                    let text = texts.get(&id).and_then(|bytes| history::text(bytes));
                    (id, Blamed { parents, text })
                })
                .collect();
            let lines = history::blame(target, &blamed)?;
            let lines = lines.into_iter().map(|(id, text)| (id, text.to_owned()));
            Some(lines.collect::<Vec<_>>())
        };
        let lines = spawn_blocking(blame).await.map_err(ApiError::internal)?;
        let lines = lines.ok_or_else(|| ApiError::invalid("the file is not text, or not here"))?;
        let lines = lines
            .into_iter()
            .map(|(id, text)| {
                let (_, _, who) = &versions[&id];
                BlameLine {
                    n: who.n.clone(),
                    op: who.op.clone(),
                    agent: who.agent.clone(),
                    person: who.person.clone(),
                    session: who.session.clone(),
                    text: text.trim_end_matches(['\n', '\r']).to_owned(),
                }
            })
            .collect();
        Ok(BlameReply {
            path: path.as_str().to_owned(),
            lines,
        })
    }

    /// Ops from now on, as they come: those of a folder, or without one, of all folders that are
    /// open now.
    pub fn watch(&self, folder: Option<String>) -> Result<mpsc::Receiver<LogEntry>, ApiError> {
        let opens = match folder {
            None => self.folders(),
            folder => {
                let path = "x".into();
                vec![self.locate(&Target { folder, path })?.0]
            }
        };
        let (tx, rx) = mpsc::channel(256);
        for open in opens {
            let (tx, cancel) = (tx.clone(), self.0.cancel.clone());
            self.0.tasks.spawn(async move {
                cancel.run_until_cancelled(watch_folder(&open, tx)).await;
            });
        }
        // It does not end while someone listens, also if there is no folder yet.
        let cancel = self.0.cancel.clone();
        self.0.tasks.spawn(async move {
            cancel.run_until_cancelled(tx.closed()).await;
        });
        Ok(rx)
    }
}

async fn watch_folder(open: &Open, tx: mpsc::Sender<LogEntry>) {
    let mut changes = open.folder.changes();
    changes.mark_unchanged();
    // Where each log is now, without a walk through the history.
    let now = open
        .folder
        .view(|engine| highest(&engine.state().frontier()));
    let Ok(mut seen) = now.await else {
        return;
    };
    loop {
        tokio::select! {
            changed = changes.changed() => if changed.is_err() { return },
            () = tx.closed() => return,
        }
        changes.mark_unchanged();
        let seen_now = seen.clone();
        let new = open.folder.view(move |engine| new_ops(engine, seen_now));
        let Ok((new, now)) = new.await else {
            return;
        };
        seen = now;
        for mut entry in new {
            entry.folder = Some(open.genesis.name.clone());
            if tx.send(entry).await.is_err() {
                return;
            }
        }
    }
}

fn parse_versions(base: &[String]) -> Result<Vec<VersionId>, ApiError> {
    base.iter()
        .map(|hex| {
            let bytes = data_encoding::HEXLOWER_PERMISSIVE
                .decode(hex.trim().as_bytes())
                .ok()
                .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok());
            let bytes = bytes.ok_or_else(|| ApiError::invalid("a base is a version id in hex"))?;
            Ok(VersionId(mylla_core::id::Hash(bytes)))
        })
        .collect()
}

/// What became of a write, if that is clear yet.
fn settled(engine: &Engine<Index>, path: &RelPath, ours: VersionId) -> Option<Outcome> {
    let state = engine.state();
    let heads = state.heads(path);
    match &heads[..] {
        [head] if head.id == ours => Some(Outcome::Written),
        [head] => {
            let (_, op) = state.maker(head);
            match op.kind {
                OpKind::Merge { .. } => Some(Outcome::Merged),
                _ => Some(Outcome::Written),
            }
        }
        [] => Some(Outcome::Written),
        _ if !heads.iter().any(|head| head.id == ours) => Some(Outcome::Written),
        _ if engine.merging().contains_key(path) => None,
        _ => Some(Outcome::Conflict),
    }
}

/// Who wrote a version, for `blame`.
struct Who {
    n: String,
    op: String,
    agent: String,
    person: String,
    session: Option<String>,
}

type ToBlame = BTreeMap<VersionId, (Vec<VersionId>, Option<Content>, Who)>;

/// The newest versions in a history, each with the versions that it was made from.
fn versions_to_blame(state: &FolderState, entries: &[(String, Entry)]) -> ToBlame {
    let mut versions = BTreeMap::new();
    for (n, entry) in entries {
        if versions.len() >= MAX_BLAME {
            break;
        }
        if versions.contains_key(&entry.version.id) {
            continue;
        }
        let mut parents = entry.version.parents.clone();
        // A move and a restore come from another version, which may be at another path.
        let came_from: Vec<OpId> = match &entry.op.kind {
            OpKind::Move { .. } => entry.op.parents.clone(),
            OpKind::Restore { of, .. } => vec![*of],
            _ => Vec::new(),
        };
        parents.extend(
            came_from
                .iter()
                .filter(|op| state.op(op).is_some())
                .map(|op| state.made(op)),
        );
        let (_, op) = state.maker(entry.version);
        let who = Who {
            n: n.clone(),
            op: entry.id.to_string(),
            agent: op.author.agent.clone(),
            person: op.author.person.clone(),
            session: op.author.session.clone(),
        };
        // What was purged is not read, though it may be here until the next collection.
        let content = entry.version.content.filter(|c| !state.is_purged(c));
        versions.insert(entry.version.id, (parents, content, who));
    }
    versions
}

/// The last op of each writer.
fn highest(frontier: &BTreeMap<DeviceId, Vec<mylla_core::op::Tip>>) -> BTreeMap<DeviceId, u64> {
    let highest = frontier.iter().map(|(writer, tips)| {
        let seq = tips.iter().map(|tip| tip.seq).max().unwrap_or(0);
        (*writer, seq)
    });
    highest.collect()
}

/// The ops that are new since `seen`, the last op of each writer that was looked at, oldest first.
fn new_ops(
    engine: &Engine<Index>,
    mut seen: BTreeMap<DeviceId, u64>,
) -> (Vec<LogEntry>, BTreeMap<DeviceId, u64>) {
    let state = engine.state();
    let mut new = BTreeMap::new();
    let frontier = state.frontier();
    for (writer, tips) in &frontier {
        let last = seen.get(writer).copied().unwrap_or(0);
        for tip in tips {
            let mut next = Some(tip.op);
            while let Some(id) = next {
                let Some(op) = state.op(&id) else { break };
                if op.seq <= last || new.contains_key(&(op.lamport, id)) {
                    break;
                }
                new.insert((op.lamport, id), ());
                next = op.prev;
            }
        }
    }
    for (writer, seq) in highest(&frontier) {
        let last = seen.entry(writer).or_default();
        *last = seq.max(*last);
    }
    let entries = new.into_keys().filter_map(|(_, id)| {
        let found = state.entry(&id)?;
        Some(entry(&found, None, None))
    });
    (entries.collect(), seen)
}

#[cfg(test)]
mod tests {
    use mylla_core::id::Hash;

    use super::*;

    fn key(session: &str) -> ReadKey {
        let path = RelPath::parse("a.md").unwrap();
        (FolderId(Hash([0; 32])), session.into(), path)
    }

    fn versions(n: u8) -> Vec<VersionId> {
        vec![VersionId(Hash([n; 32]))]
    }

    #[test]
    fn the_read_noted_longest_ago_goes_first() {
        let mut reads = Reads::new(2);
        reads.insert(key("z"), versions(1));
        reads.insert(key("a"), versions(2));
        // Noting a read again makes no room.
        reads.insert(key("a"), versions(3));
        assert_eq!(reads.get(&key("z")), Some(&versions(1)));
        reads.insert(key("m"), versions(4));
        assert_eq!(reads.get(&key("z")), None);
        assert_eq!(reads.get(&key("a")), Some(&versions(3)));
        assert_eq!(reads.get(&key("m")), Some(&versions(4)));
    }
}
