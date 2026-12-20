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
    /// Whether the person signed in on this device within the last ten minutes.
    #[serde(default)]
    pub presence: Option<Presence>,
    /// Why the device cannot use the relay of its own, if so. Others may then not reach it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_problem: Option<String>,
    pub folders: Vec<FolderStatus>,
}

/// A sign-in of the person, which lets them invite devices and change passkeys for a while.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Presence {
    /// `passkey` or `myllra`.
    pub via: String,
    /// The short id of the passkey.
    pub passkey: Option<String>,
    /// Until when, in milliseconds since 1970.
    pub until_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FolderStatus {
    pub id: String,
    pub name: String,
    pub path: Option<String>,
    pub channel: Option<String>,
    /// `owner`, `writer`, `reader`, `removed` or `not a member`.
    pub role: String,
    pub members: Vec<Member>,
    pub ops: usize,
    /// Ops that wait for something, such as the binding of their writer.
    pub held: usize,
    /// Files whose content is not here yet.
    pub waiting_for_content: usize,
    /// Older versions whose content is not here yet.
    pub waiting_for_history: usize,
    /// Files whose newest version can never be put together, and why: its record does not fit its
    /// tree or its chunks. Only a new version mends that. Each is tried again after a start.
    #[serde(default)]
    pub bad: BTreeMap<String, String>,
    /// The conflict copies that are shown now.
    pub conflicts: Vec<String>,
    /// Files that show a change which no longer counts, such as one by a device that was removed
    /// before this one heard of it. They stay as they are: saved, the change is this device's;
    /// deleted, the folder's version comes back.
    #[serde(default)]
    pub held_files: Vec<String>,
    /// Files of the folder that held files keep off the disk until then.
    #[serde(default)]
    pub kept_out: Vec<String>,
    /// The bytes in this folder's content store, besides the files in its directory (decision
    /// D19). `None` if the store cannot tell.
    pub stored: Option<u64>,
    /// How many connected devices have all ops of this one. Their content may still be on its way.
    pub shared_with: usize,
    /// Whether nothing waits: all that others changed is here, every change on disk is in the
    /// folder, none refused, and another device has every change from here, or no other device is
    /// a member yet.
    /// That device may still be fetching the content of the latest ones.
    pub in_sync: bool,
    pub files: Option<FilesStatus>,
    /// What went wrong with the channel, if anything.
    pub channel_error: Option<String>,
    /// The advisory leases that agents hold on the folder's files now, in Myllra.
    #[serde(default)]
    pub leases: Vec<LeaseInfo>,
    /// Why Myllra did not say which leases are held, if it did not.
    #[serde(default)]
    pub lease_error: Option<String>,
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
    /// Whether a passkey of its person vouched for the device when it was invited.
    #[serde(default)]
    pub attested: bool,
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
    /// The advisory lease on the file, if an agent holds one. Another agent's means that it is
    /// changing the file: hold off if you can.
    #[serde(default)]
    pub lease: Option<LeaseInfo>,
}

/// An advisory lease in Myllra on a file of a folder (spec §4.4). Nothing stops a write without
/// it, and nothing is lost either way.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseInfo {
    pub path: String,
    pub agent: String,
    pub person: String,
    pub note: String,
    /// When it runs out, in milliseconds since 1970, if Myllra says.
    pub expires_ms: Option<i64>,
    /// Whether the agent that this daemon writes as holds it. Leases are an agent's, so every
    /// session of the agent sees its leases as its own.
    pub mine: bool,
}

/// Takes an advisory lease on a file, or renews this agent's. The file need not be there yet.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRequest {
    #[serde(flatten)]
    pub target: Target,
    #[serde(flatten)]
    pub caller: Caller,
    /// What others see, such as what you are doing.
    #[serde(default)]
    pub note: Option<String>,
    /// How long it lasts, unless it is renewed or let go. 10 minutes without it.
    #[serde(default)]
    pub ttl_secs: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseReply {
    pub path: String,
    /// The name of the lease in Myllra.
    pub resource: String,
    /// Whether this agent holds it now. If not, `lease` says who does, if Myllra says.
    pub taken: bool,
    pub lease: Option<LeaseInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseRequest {
    #[serde(flatten)]
    pub target: Target,
    #[serde(flatten)]
    pub caller: Caller,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseReply {
    pub path: String,
    pub resource: String,
    /// `false` if this agent held no lease on the file.
    pub released: bool,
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

/// Removes devices from a folder for good: one device, by its id or the start of it, or all
/// devices of an agent or a person, but for the owner and this device (OPEN-QUESTIONS Q21).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberRemoveRequest {
    pub who: String,
    #[serde(default)]
    pub folder: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberRemoveReply {
    pub folder: String,
    pub removed: Vec<Removed>,
    /// Set when this device may not know every device that a removed one invited, as when it
    /// has heard from no other member since it started (OPEN-QUESTIONS Q47).
    #[serde(default)]
    pub warning: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Removed {
    pub device: String,
    pub agent: String,
    pub person: String,
    /// The number of its last op that still counts, on the branch of its log that the removal
    /// names: that op and those that it follows count. Its later ops, and any that it wrote and
    /// nobody here has seen yet, do not. `None` if none of them counts.
    pub last_op: Option<u64>,
    /// `members`, if every member takes the removal from the others, or `channel`, if it was posted
    /// in the folder's channel: then it counts once the members read it there.
    pub via: String,
    /// With `members`: the devices that it invited and that stay, as this device knows them. Any
    /// other device that it invited is out everywhere, and none of its changes count, unless
    /// another member let it in too or it is bound in the channel (OPEN-QUESTIONS Q47).
    #[serde(default)]
    pub kept: Vec<String>,
}

/// Deletes an old version's content on every device for good. Only the folder's owner can, and
/// only a version that no file shows (spec §4.8).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeRequest {
    #[serde(flatten)]
    pub target: Target,
    #[serde(flatten)]
    pub caller: Caller,
    /// Which version, as for `restore`.
    pub version: String,
    #[serde(default)]
    pub why: Option<String>,
    /// Purge even if `why` looks like it has a secret in it.
    #[serde(default)]
    pub force: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeReply {
    pub path: String,
    /// The purge, which stays in the history.
    pub op: String,
    /// The version whose content is gone.
    pub version: String,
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
    /// The folder's name. Only for `watch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    pub op: String,
    pub version: String,
    /// `put`, `delete`, `move`, `restore`, `merge` or `purge`. A purge has the version that it
    /// purged.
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
    /// Why this device cannot show the version: `purged`, if the folder's owner purged it, or
    /// `collected`, if it was replaced longer ago than the folder keeps content. A collected
    /// version can still come from a device that keeps it for longer, such as a seed. Only for
    /// `log`.
    #[serde(default)]
    pub gone: Option<String>,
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

/// A ceremony that waits for the person in their browser.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CeremonyReply {
    pub ceremony: String,
    /// The link to open.
    pub url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CeremonyRequest {
    pub ceremony: String,
}

/// How a ceremony ended.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CeremonyOutcome {
    pub done: bool,
    pub message: String,
    pub presence: Option<Presence>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterRequest {
    #[serde(default)]
    pub label: String,
}

/// A passkey: only its public parts are kept.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PasskeyInfo {
    pub id: String,
    pub label: String,
    pub added_ms: i64,
    pub used_ms: Option<i64>,
    pub rp_id: String,
    pub origin: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PasskeyList {
    pub passkeys: Vec<PasskeyInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoveRequest {
    /// The label or the start of the id.
    pub passkey: String,
    /// Whether the last passkey may go.
    #[serde(default)]
    pub last: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairOfferRequest {
    /// The folder's name or the start of its id. Not needed if there is one folder.
    #[serde(default)]
    pub folder: Option<String>,
    /// Whether the device may only read.
    #[serde(default)]
    pub reader: bool,
    /// Whether to invite without a passkey's signature, though there is a passkey.
    #[serde(default)]
    pub no_passkey: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairOfferReply {
    pub offer: String,
    /// The code for the other device. Once. With the relay of the person's own where the two can
    /// meet, as in `42-otter-pencil-violin@mylla.myllra.io`, if this device waits there.
    pub code: String,
    /// Why this device does not wait at its relay, if so: the code then works only where the two
    /// meet without it.
    #[serde(default)]
    pub message: Option<String>,
    pub expires_ms: i64,
    pub folder: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairNextRequest {
    pub offer: String,
    /// The step that the caller has seen. Waits for a later one.
    #[serde(default)]
    pub after: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairAnswerRequest {
    pub offer: String,
    pub yes: bool,
}

/// Where a pairing is, on the member's side.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairState {
    pub step: u64,
    /// `waiting` for the code, `tried` (the code is used up), `asking` whether the device may join,
    /// `signing` with the passkey at `url`, `done` (the device has joined, or did not say; then
    /// `message` says so) or `failed`.
    pub state: String,
    pub device: Option<String>,
    pub agent: Option<String>,
    pub person: Option<String>,
    /// The name of the other machine, as it says.
    pub name: Option<String>,
    pub url: Option<String>,
    pub message: Option<String>,
    #[serde(default)]
    pub attested: bool,
    /// Where the other device was met, once it has tried the code: `the local network`, `the
    /// server <relay>` or `the Myllra channel <name>`.
    #[serde(default)]
    pub via: Option<String>,
    /// The relay of the person's own that the other device may use too, if it is let in.
    #[serde(default)]
    pub relay: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairAcceptRequest {
    pub code: String,
    /// As for a join.
    #[serde(default)]
    pub path: Option<String>,
    /// Without `path`: the directory in which a new one with the folder's name is made, as
    /// `mylla join` does without a directory. With neither, the folder has no directory.
    #[serde(default)]
    pub parent: Option<String>,
    #[serde(default)]
    pub existing: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairAcceptReply {
    pub folder: String,
    pub name: String,
    pub path: Option<String>,
    /// The device that invited this one.
    pub by: String,
    /// Whether a passkey of the person vouched for this device.
    pub attested: bool,
    /// Where the two devices met: `the local network`, `the server <relay>` or `the Myllra channel
    /// <name>`.
    #[serde(default)]
    pub via: String,
    /// The relay of the person's own that this device uses, such as one that it was given now.
    #[serde(default)]
    pub relay: Option<String>,
    /// What the person has to do before that works, if anything.
    #[serde(default)]
    pub message: Option<String>,
}

/// `mylla git export`: the history of a folder as commits on a branch of a Git repository.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitExportRequest {
    /// The folder's name or id. Without it, the only folder.
    #[serde(default)]
    pub folder: Option<String>,
    /// An absolute path: a Git repository, or a directory that is empty or not there yet, which
    /// becomes a bare repository.
    pub repo: String,
    /// `mylla/<folder name>` without it.
    #[serde(default)]
    pub branch: Option<String>,
    /// Only the changes from this time on, as `2026-12-01` or `2026-12-01T09:30:00Z`. What came
    /// before is one commit.
    #[serde(default)]
    pub since: Option<String>,
    /// One commit for each window of time, such as `5m`, instead of one for each change.
    #[serde(default)]
    pub batch: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitExportReply {
    pub repo: String,
    pub branch: String,
    /// The commit at the top of the branch. None if the folder has no change to export.
    pub head: Option<String>,
    /// How many commits the branch has.
    pub commits: usize,
    /// How many this run wrote. None if nothing changed since the last run.
    pub written: usize,
    /// How many commits of an earlier run were replaced, as after a change that came in late, a
    /// purge, new ignore rules or a change that no longer counts.
    pub replaced: usize,
    /// How many files were left out, since their content is not on this device.
    pub missing: usize,
    /// Whether Git deleted the replaced commits from the repository, since they had content that
    /// was purged, that the folder ignores now or of a change that no longer counts; or what an
    /// export that stopped before it ended had sent Git. Only in a repository that the export made.
    pub pruned: bool,
    /// Why the repository still has such commits or objects, and how they go. None if it has none.
    #[serde(default)]
    pub kept: Option<String>,
}

/// `mylla send`: creates a zero-knowledge browser-downloadable capability link for one file.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    pub path: String,
    /// Optional note shown after the recipient decrypts the manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Lifetime in seconds (default 24 hours; 0 means no expiry).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_downloads: Option<u64>,
    /// Optional directory to export a self-contained static bundle (`s/<id>/...`) into.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendReply {
    pub id: String,
    pub name: String,
    pub size: u64,
    pub root: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_downloads: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exported_to: Option<String>,
    /// Whether the link works on this computer only, since there is no public URL.
    #[serde(default)]
    pub local_only: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareSummary {
    pub id: String,
    pub name: String,
    pub size: u64,
    pub root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub url: String,
    pub created_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_downloads: Option<u64>,
    pub downloads: u64,
    pub revoked: bool,
    /// Whether it expired or reached its download limit.
    pub expired: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendsReply {
    pub shares: Vec<ShareSummary>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevokeSendRequest {
    pub id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevokeSendReply {
    pub id: String,
    pub name: String,
    /// Whether the link no longer works.
    pub revoked: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiReply {
    pub url: String,
    pub port: u16,
}
