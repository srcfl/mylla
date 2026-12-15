//! What goes over the local API, as JSON. The command line, the MCP server and agents use the same.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// How the content of a file is written in JSON.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Encoding {
    /// The text itself. Only for UTF-8.
    #[default]
    Utf8,
    Base64,
}

/// A folder and a file in it. Without `folder`, `path` is a path on disk in a folder's directory.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    /// The folder's name or the start of its id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    pub path: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Caller {
    /// The session of the agent, as in Myllra.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    /// The program, such as `mcp`, `cli` or the name of the agent's tool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareRequest {
    /// An absolute path to the directory.
    pub path: String,
    #[serde(default)]
    pub channel: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareReply {
    pub folder: String,
    pub name: String,
    pub ticket: String,
    /// Whether the ticket was posted in the channel.
    pub posted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinRequest {
    pub ticket: String,
    /// An absolute path to the directory for the files. Without it, they are kept only in the
    /// daemon, as on a seed.
    #[serde(default)]
    pub path: Option<String>,
    /// Whether the files that are in the directory already may go to the folder's members. Without
    /// it, a directory with files is refused with `not_empty`.
    #[serde(default)]
    pub existing: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinReply {
    pub folder: String,
    pub name: String,
    pub path: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub device: String,
    pub agent: String,
    pub person: String,
    /// Whether a Myllra is configured.
    pub myllra: bool,
    pub seed: bool,
    pub folders: Vec<FolderStatus>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FolderStatus {
    pub id: String,
    pub name: String,
    pub path: Option<String>,
    pub channel: Option<String>,
    /// `owner`, `writer`, `reader` or `not a member`.
    pub role: String,
    pub members: Vec<Member>,
    pub ops: usize,
    /// Ops that wait for something, such as the binding of their writer.
    pub held: usize,
    /// Files whose content is not here yet.
    pub waiting_for_content: usize,
    /// Older versions whose content is not here yet.
    pub waiting_for_history: usize,
    /// The conflict copies that are shown now.
    pub conflicts: Vec<String>,
    /// The bytes in this folder's content store, besides the files in its directory (decision
    /// D19). `None` if the store cannot tell.
    pub stored: Option<u64>,
    /// How many connected devices have all ops of this one. Their content may still be on its way.
    pub shared_with: usize,
    /// Whether nothing waits: all that others changed is here, every change on disk is in the
    /// folder, and another device has every change from here, or no other device is a member yet.
    /// That device may still be fetching the content of the latest ones.
    pub in_sync: bool,
    pub files: Option<FilesStatus>,
    /// What went wrong with the channel, if anything.
    pub channel_error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub device: String,
    pub agent: String,
    pub person: String,
    /// `writer` or `reader`.
    pub role: String,
    pub is_me: bool,
    pub connected: bool,
    /// Whether the connection goes through a relay. `None` if unknown or not connected.
    pub relayed: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesStatus {
    pub ready: bool,
    pub waiting: bool,
    /// Whether a change on disk is not in the folder yet: it settles, waits to be read, or is
    /// being read.
    #[serde(default)]
    pub pending: bool,
    pub watching: bool,
    pub can_swap: bool,
    pub skipped: BTreeMap<String, String>,
    pub left_over: BTreeMap<String, String>,
    pub blocked: BTreeMap<String, String>,
    pub refused: BTreeMap<String, String>,
    pub bad_rules: Vec<String>,
    pub stopped: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListReply {
    pub files: Vec<ListEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListEntry {
    pub path: String,
    pub size: u64,
    pub exec: bool,
    /// The versions that the file shows. Pass them as `base` when writing it.
    pub base: Vec<String>,
    /// For a conflict copy, the file it is a copy of.
    pub conflict_of: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadRequest {
    #[serde(flatten)]
    pub target: Target,
    #[serde(flatten)]
    pub caller: Caller,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadReply {
    pub path: String,
    pub size: u64,
    pub exec: bool,
    pub encoding: Encoding,
    pub content: String,
    /// The versions that the file shows. A write from the same session builds on them.
    pub base: Vec<String>,
    pub conflict_of: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteRequest {
    #[serde(flatten)]
    pub target: Target,
    #[serde(flatten)]
    pub caller: Caller,
    /// The new content. `null` deletes the file. It has to be there, so that a write that forgot
    /// it does not delete anything.
    #[serde(deserialize_with = "present")]
    pub content: Option<String>,
    #[serde(default)]
    pub encoding: Encoding,
    #[serde(default)]
    pub why: Option<String>,
    /// A Myllra message or ask that led to the change.
    #[serde(default, rename = "ref")]
    pub reference: Option<String>,
    /// The versions that the writer saw. Without it, those that this session read last. If it never
    /// read the file, the write is taken as made without knowing it, and if the file has other
    /// content, both are kept.
    #[serde(default)]
    pub base: Option<Vec<String>>,
    /// Write even if the text looks like it has a secret in it.
    #[serde(default)]
    pub force: bool,
}

/// A field that may be `null` but has to be there.
fn present<'de, D: serde::Deserializer<'de>>(value: D) -> Result<Option<String>, D::Error> {
    Option::deserialize(value)
}

/// What became of a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Outcome {
    /// It is the file's content now.
    Written,
    /// It was put together with a change that someone made at the same time.
    Merged,
    /// Someone changed the file at the same time, and the two could not be put together. Both are
    /// shown: one at the name, the other as a conflict copy.
    Conflict,
    /// Not settled yet, as when the other version's content is still on its way.
    Pending,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteReply {
    pub outcome: Outcome,
    pub path: String,
    pub op: String,
    pub version: String,
    /// This write's version, which the same session builds on next. After `merged` or `conflict`
    /// the file shows another version: read it to see what it shows now.
    pub base: Vec<String>,
    pub conflict_copies: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreRequest {
    #[serde(flatten)]
    pub target: Target,
    #[serde(flatten)]
    pub caller: Caller,
    /// Which version: `v12`, or the start of an op or version id. A number can change when a
    /// change made at the same time comes in late; an id cannot.
    pub version: String,
    #[serde(default)]
    pub why: Option<String>,
    /// The versions that the caller saw, as `base` in `log`. A change that came after them is
    /// merged, not replaced. Without it, the restore replaces what the file shows.
    #[serde(default)]
    pub base: Option<Vec<String>>,
    /// Restore even if `why` looks like it has a secret in it.
    #[serde(default)]
    pub force: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogReply {
    pub path: String,
    /// Latest first.
    pub entries: Vec<LogEntry>,
    /// The versions that the file shows now, or its deletion. Pass them as `base` to `restore`.
    pub base: Vec<String>,
}

/// One change of a file, or of the folder in [`watch`](super).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    /// `v1` is the oldest version of the file. Only for `log`.
    pub n: Option<String>,
    pub op: String,
    pub version: String,
    /// `put`, `delete`, `move`, `restore` or `merge`.
    pub kind: String,
    pub path: String,
    /// For a move, where the file was.
    pub from: Option<String>,
    pub size: Option<u64>,
    pub writer: String,
    pub person: String,
    pub agent: String,
    pub session: Option<String>,
    pub client: Option<String>,
    /// `exact` for writes through the API, `best effort` for files that someone saved.
    pub precision: String,
    /// Whether the person and agent are the ones that the writer's device was bound to.
    pub verified: bool,
    /// Whether it counts. It does not if its device could no longer write.
    pub counts: bool,
    pub why: Option<String>,
    #[serde(rename = "ref")]
    pub reference: Option<String>,
    /// Milliseconds since 1970, as the writer's clock had it.
    pub wall_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffRequest {
    #[serde(flatten)]
    pub target: Target,
    /// Without it, the version before `to`.
    #[serde(default)]
    pub from: Option<String>,
    /// Without it, what the file shows now.
    #[serde(default)]
    pub to: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffReply {
    pub from: Option<String>,
    pub to: String,
    /// A unified diff. Empty if they are the same. `None` if one of them is not text.
    pub diff: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlameRequest {
    #[serde(flatten)]
    pub target: Target,
    #[serde(default)]
    pub version: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlameReply {
    pub path: String,
    pub lines: Vec<BlameLine>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlameLine {
    /// `v3`, as in `log`.
    pub n: String,
    pub op: String,
    pub agent: String,
    pub person: String,
    pub session: Option<String>,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorReply {
    pub error: ErrorBody,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
}
