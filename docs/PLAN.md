# Mylla v0: build plan

Written 2026-12-14 on `claude/v0`, based on `origin/main` at `663b8e1`. [SPEC.md](SPEC.md) is the source of truth. This plan says how we build it, in which order, and how the parts fit. [PRIOR-ART.md](PRIOR-ART.md) explains why many decisions look the way they do. Defaults and deviations are in [OPEN-QUESTIONS.md](OPEN-QUESTIONS.md).

Code blocks show the intended interfaces. Names and details may change during the build, but the boundaries and the decisions D1 to D20 may not change without an edit here.

## 1. Design decisions

Every phase follows these. Reviews check against the numbers.

**Correctness**

- **D1. State is a pure function of the ops.** One engine per folder, single-threaded, with no clock, network, disk or randomness of its own. It takes events and returns effects. The daemon and the simulation run the same engine. *(Dropbox)*
- **D2. A write's parent is what the writer saw, never just "the latest".** For a file save, that is the version Mylla last put on disk. For the agent API, it is the version that session last read. If something newer arrived in between, the write becomes a concurrent version and is merged.
- **D3. Swap, then look.** Remote content goes to a temp file, is synced, and is atomically *swapped* with the target. We then check the file that came out. If it is not the version we expected, someone saved in that instant, and it becomes a new local version before it is removed.
- **D4. Conflict copies are shown, not created.** When a path has several heads, every peer computes the same winner and the same `name.conflict-<agent>-<ts>.ext` files from state. They are not new files in the log, so they cannot spread or multiply. Saving a conflict copy extends that version. Deleting it settles the conflict. *(Syncthing)*
- **D5. No wall clock in any decision.** `lamport = 1 + max(lamport of prev op, lamport of parents)`, and every peer checks it, so nobody can win by setting a huge number. Time is for display only. *(Syncthing)*
- **D6. Merging is part of the protocol.** Line-based three-way merge, inputs in a fixed order, no time limits. When both sides only *insert* at the same place in a note-like file, both insertions are kept, ordered by (lamport, writer). A change in merge output needs a new protocol version.
- **D7. A move is one op.** Never a delete and an add that can be separated. On disk, the new file appears before the old one goes. *(Dropbox)*
- **D8. Durable before sent, and a restored backup is a normal event.** An op is on disk before any peer sees it. Peers compare log tips by hash, not only by number. A device whose log was rolled back first fetches its own ops from peers. If a log has really forked, both branches are kept and the device gets a new key. *(Syncthing index ID)*
- **D9. Nothing in the log expires.** Deletes are remembered forever, so a device that was away for two years cannot bring files back. Revoking a device names its last accepted op, so all peers agree on what counts. *(Syncthing)*

**Content and safety**

- **D10. Knowing a hash gives no access.** Each folder has its own content store. A peer must be a member of the folder before the first blob byte, and gets the same answer for "no such folder" and "not a member". *(Dropbox, iroh-blobs defaults)*
- **D11. Verify everything, version everything.** Each chunk is checked against its hash, and the whole file against `file_root` before the swap. Every format has a version number. Chunk sizes are protocol constants, because peers that chunk differently share nothing. *(BitTorrent v2)*
- **D12. A path from a peer is an attack until proven otherwise.** `RelPath` is the only path type, checked when an op arrives and again at the write, which never follows symlinks. `.git` is never synced in either direction, in any letter case, since a hook file from a peer would be code execution. *(croc)*
- **D13. Bounded and escaped.** Every length, count and queue from a peer has a limit. File names, `why` texts and agent names are escaped before they reach a terminal or a channel post, including `@`, so a file name cannot ping people. *(croc, magic-wormhole)*
- **D14. Hold, do not reject, what we cannot judge yet.** Ops from a writer whose binding has not arrived, with a missing parent, or of a newer kind, wait in a bounded queue. Only ops that can never be valid are refused.
- **D15. Tell outsiders nothing about folders.** No DHT. Folder ids and names never appear in ALPN, DNS, mDNS or logs at relays. Relays see endpoint ids, IP addresses, timing and volume, and the docs say so. *(IPFS, Syncthing)*

**Experience**

- **D16. People get short codes, scripts get tickets.** Both lead to the same join. *(magic-wormhole, sendme)*
- **D17. A pairing code is used once.** Number for routing, three words for the secret, never mixed. Any started attempt burns the code. The member sees who is joining and says yes. A typed prompt is offered so that the code need not be on a command line. *(magic-wormhole, croc)*
- **D18. `mylla status` answers "is it safe to close my laptop?"** In sync or not, conflicts by count and path, direct or relayed per peer, held ops, skipped files and why. *(Syncthing, sendme)*
- **D19. The content store is replaceable.** No `iroh_blobs` type outside `store`. We compute what is live ourselves before any garbage collection. v0 stores content twice (in the folder and in the store), and `status` shows the size. *(IPFS, iroh-blobs)*
- **D20. Every bug gets a seed.** The simulation is seeded and replayable, and grows in every phase. What it cannot prove (fsync, real crashes) has its own test with real processes. *(Dropbox)*

## 2. Targets

Targets, not measurements. Each has a test or a script, and results go in `docs/SIM.md` or the PR.

| # | Target | How we check |
|---|---|---|
| T1 | A small file (4 KiB) written on one daemon is visible on the other in under 1 s, p50, on one machine or a LAN. Goal for p95: 2 s | Integration test with two daemons, 100 writes |
| T2 | A 1-byte insert in a 100 MB file sends at most 2 chunks (at most 512 KiB) plus the chunk list | Store test counts new chunks; sync test counts bytes |
| T3 | Zero lost writes and full convergence in the simulation: 1,000 seeds in CI, 10,000 before the PR | `sim` test, section 7 |
| T4 | Zero lost writes when a real daemon is killed with `kill -9` during writes, 50 rounds | Process test |
| T5 | An op is under 1 KiB without `why` | Encoding test |
| T6 | Restart with a warm index and 10,000 files: ready in under 5 s | Script |
| T7 | Idle daemon: under 50 MB RSS, about 0% CPU | Script |
| T8 | Pairing on a LAN: two commands, done within 3 s of entering the code | Integration test, in-memory and LAN |

We tried T2 in a scratch program on 100 MB of random data: 1,231 chunks, and each of 8 inserts changed exactly 1 chunk. The chunk list itself was 39 KB, which is more than the "under 2 KiB of metadata" in spec §7 (see deviations).

## 3. Pinned versions

Checked against crates.io on 2026-12-14. `Cargo.toml` uses `=` for the crates below, and `Cargo.lock` is committed. This set resolves and type-checks together on Linux aarch64 with Rust 1.100. The macOS and musl builds are not tried yet.

Edition 2024, `rust-version = "1.91"` (required by iroh).

| Crate | Version | Use | Note |
|---|---|---|---|
| iroh | 1.7.0 | transport | default features use `ring` and the X25519MLKEM768 hybrid |
| iroh-blobs | 0.105.0 | content store and transfer | only inside `store`; default features off, `fs-store` on |
| iroh-mdns-address-lookup | 0.6.1 | LAN discovery, LAN pairing | |
| blake3 | 1.8.9 | hashes, key derivation | |
| fastcdc | 5.0.0 | chunking, `v2020` | sizes must be even in 5.x |
| ed25519-dalek | 3.0.0 | op signatures | `verify_strict`; same version as iroh |
| postcard | 1.2.0 | canonical encoding | |
| similar | 3.3.0 | diff, blame, three-way merge | replaces a separate diff3 crate; never set a deadline |
| unicode-normalization | 0.1.26 | NFC paths | |
| notify | 9.0.0 | file watching | |
| ignore | 0.4.35 | `.myllaignore` | |
| rustix | 1.1.6 | atomic swap, no-follow opens | |
| rusqlite | 0.44.0 | index and op log | feature `bundled` |
| tokio | 1.54.2 | async runtime | |
| tokio-util | 0.7.20 | cancellation, codecs | |
| axum | 0.8.9 | local API and passkey page | |
| rmcp | 3.13.0 | MCP server | `server`, `transport-io` |
| reqwest | 0.13.5 | Myllra API | `rustls-no-provider`, `json`; install `ring` at start, so aws-lc is not built |
| webauthn-rs | 0.6.3 | passkey register and login | no OpenSSL since 0.6 |
| p256 | 0.14.0 | verify passkey-signed certificates | |
| spake2 | 0.4.0 | pairing | has no key confirmation, we add it |
| serde, serde_json | 1.0.230, 1.0.157 | | |
| toml | 1.2.3 | config | |
| clap | 4.6.10 | CLI | |
| tracing, tracing-subscriber | 0.1.44, 0.3.23 | logs | |
| thiserror, anyhow | 2.0.21, 1.0.105 | errors in the library, errors in the binary | |
| bytes, async-trait, data-encoding | 1.12.2, 0.1.92, 2.11.1 | | |
| rand | 0.10.5 | keys, codes | |
| *dev:* rand_chacha, proptest, tempfile | 0.10.0, 1.12.0, 3.27.0 | seeded simulation, property tests | |
| *dev:* redb | 4.6.0 | store tests edit the database of iroh-blobs to act out a power cut | the version that iroh-blobs uses |
| *dev:* webauthn-authenticator-rs | 0.6.3 | software passkey in tests | feature `softpasskey` |

Not used: `iroh-gossip` (a folder has 2 to 10 peers, so direct push is enough), `iroh-docs`, `iroh-tickets`, `diffy`, `git2`/`gix` (Git export writes a `git fast-import` stream).

## 4. Layout

A workspace with two crates. The split is there so that the build enforces D1: `mylla-core` depends on no async runtime, network or database crate, and Clippy bans the parts of `std` that would break D1.

~~~
Cargo.toml                 workspace, lints, pins
crates/mylla-core/         pure: no tokio, iroh, rusqlite, std::fs, std::net, clock
  src/id.rs                Hash, DeviceId, FolderId, OpId, VersionId
  src/path.rs              RelPath
  src/chunk.rs             FastCDC parameters, chunk list, Content
  src/op.rs                Op, SignedOp, encoding, signing
  src/member.rs            MemberRecord, MemberSet, roles, cut-offs
  src/state.rs             oplog + version DAG: admit, heads, merge base, digest
  src/project.rs           heads -> files on disk, conflict names
  src/merge.rs             three-way merge, insert rule, blame, diff
  src/proto.rs             wire messages, limits
  src/engine.rs            Event -> Effect
  tests/sim/               simulation: MemDisk, MemNet, checks, seeds
crates/mylla/              library + the `mylla` binary
  src/store/               ContentStore trait; iroh.rs, mem.rs
  src/index.rs             SQLite: op log, disk table, records
  src/sync/                endpoint, ALPN handlers, peer sessions, fetch queue
  src/fs/                  watcher, scanner, ignore, atomic swap
  src/identity/            device key, presence, passkey relying party, certificates
  src/pair/                PAKE session, word list, rendezvous trait and implementations
  src/myllra/              Myllra trait, HTTP client, mock, bindings, summaries
  src/api/                 unix socket HTTP, SSE, MCP, secret check
  src/daemon.rs            wires engine, store, sync and fs for each folder
  src/cli/                 clap commands, output escaping
  src/git.rs               `mylla git export`
  src/config.rs            every default from OPEN-QUESTIONS.md, in one place
  tests/                   two-daemon, crash, API, CLI and pairing tests
~~~

The bans are in `crates/mylla-core/clippy.toml`: `HashMap` and `HashSet` (random order), clocks, files, sockets, processes and threads. They go by name, so a new way to do I/O in `std` has to be added there.

State directory: `~/.local/share/mylla/`, mode 0700.

~~~
device.key        0600, one Ed25519 key per daemon and agent pair
api.sock          0600
passkeys.json     public credentials only
folders/<id>/     index.db, blobs/
~~~

## 5. Interfaces

### 5.1 Data types (`mylla-core`)

~~~rust
pub struct Hash(pub [u8; 32]);       // BLAKE3, with a separate context per use
pub struct DeviceId(pub [u8; 32]);   // Ed25519 public key, equals the iroh EndpointId
pub struct FolderId(pub Hash);       // hash of Genesis
pub struct OpId(pub Hash);           // hash of the signed body
pub struct VersionId(pub Hash);      // hash of (path, content or "deleted", sorted parents)

pub struct Genesis { v: u8, owner: DeviceId, name: String, nonce: [u8; 16] }

/// "a/b.md". NFC, at most 1024 bytes, parts at most 255 bytes. No empty, "." or ".." part,
/// no leading "/", no control characters, no part equal to ".git" in any case,
/// no part that starts with ".mylla~". The only constructor is `parse`.
pub struct RelPath(String);

/// The file version record of spec §4.1.
pub struct Content { size: u64, exec: bool, chunks: Hash /* HashSeq blob */, root: Hash }

pub struct Op {
    pub v: u8,
    pub folder: FolderId,
    pub writer: DeviceId,
    pub seq: u64,                    // 1, 2, 3, ... without gaps
    pub prev: Option<OpId>,          // None only when seq is 1
    pub lamport: u64,                // D5
    pub wall_ms: i64,                // display only
    pub kind: OpKind,
    pub parents: Vec<VersionId>,     // sorted, unique, at most 16
    pub author: Author,              // person, agent, session, client
    pub precision: Precision,        // Exact | BestEffort
    pub why: Option<String>,         // at most 1 KiB
    pub reference: Option<String>,   // Myllra message or ask id, at most 256 bytes
}
pub enum OpKind {
    Put     { path: RelPath, content: Content },
    Delete  { path: RelPath },
    Move    { from: RelPath, to: RelPath, content: Content },
    Restore { path: RelPath, of: VersionId, content: Content },
}
pub struct SignedOp { pub body: Bytes, pub sig: [u8; 64] }   // body kept byte for byte
~~~

Why `VersionId` leaves out the writer: two peers that compute the same merge, or import the same file, get the *same* version. There is no second head to resolve. Both ops stay in the log, so both authors are visible.

For a `Move`, `parents` may hold versions of both paths. The deleted version at `from` and the new version at `to` come from the same op. `log` and `blame` follow the link.

Not synced in v0: symlinks, sockets, devices, empty directories, modification times, owners and permissions other than the executable bit. `status` lists skipped entries.

### 5.2 State

~~~rust
pub enum Admit { Applied(Vec<RelPath>), Duplicate, Held(HeldReason), Invalid(InvalidReason) }

impl FolderState {
    pub fn new(genesis: Genesis) -> Self;
    pub fn set_members(&mut self, members: MemberSet) -> Vec<RelPath>;  // paths that changed
    pub fn admit(&mut self, op: SignedOp) -> Admit;
    pub fn heads(&self, path: &RelPath) -> Vec<&Version>;               // winner first
    pub fn merge_base(&self, a: VersionId, b: VersionId) -> Option<VersionId>;
    pub fn frontier(&self) -> Frontier;                                 // tips per writer
    pub fn project(&self, path: &RelPath) -> Vec<(RelPath, VersionId)>; // what belongs on disk
    pub fn history(&self, path: &RelPath) -> Vec<LogEntry>;
    pub fn digest(&self) -> Hash;                                       // equal state, equal digest
}
~~~

- **Winner:** highest lamport, then highest writer key, then highest version id.
- **Conflict name:** agent and `wall_ms` from the losing op. If two names collide, the first 4 hex digits of the version id are added.
- **Same name in another letter case** (`Notes.md`, `notes.md`): both cannot exist on a Mac. Every peer, also on Linux, shows the winner at its name and the other as a conflict copy, so all peers have the same tree. The index keeps the real on-disk spelling, so NFD names from a Mac work.
- **Settling a conflict:** a write whose parents include all heads. `mylla resolve <path> --keep <version>` does it directly.
- **Revoked writers:** versions after the cut-off are kept but not shown, unless a version from a current member builds on them. Otherwise, one late revocation could block an honest writer's log.

### 5.3 Engine

~~~rust
impl<S: OpStore> Engine<S> {
    pub fn open(store: S, key: DeviceKey, genesis: Genesis, rng_seed: u64) -> Result<Self>;
    pub fn step(&mut self, now_ms: i64, event: Event) -> Vec<Effect>;
    pub fn state(&self) -> &FolderState;
}
pub enum Event {
    Local(LocalWrite),                       // from the watcher or the API
    PeerUp(DeviceId), PeerDown(DeviceId), PeerMsg(DeviceId, Msg),
    Members(MemberSet),
    Fetched { content: Content, ok: bool },
    Applied { path: RelPath, result: Applied },   // Done | Displaced(Content) | Blocked(reason)
    Merged { job: MergeJob, result: MergeOutcome },
    Tick,
}
pub enum Effect {
    Send(DeviceId, Msg),
    Fetch { content: Content, from: Vec<DeviceId>, priority: Priority },
    Apply { path: RelPath, want: Option<Content>, expect: Option<Content> },
    Merge(MergeJob),                         // base, ours, theirs as Content
    Notify(Notice),                          // for watch, summaries, status
    WakeAt(i64),
}
pub struct LocalWrite {
    pub change: Change,                      // Put | Delete | Move
    pub base: Vec<VersionId>,                // what the writer saw (D2)
    pub author: Author, pub precision: Precision,
    pub why: Option<String>, pub reference: Option<String>,
}
/// Synchronous on purpose. `append` returns only when the ops are durable (D8).
pub trait OpStore {
    fn append(&mut self, ops: &[SignedOp]) -> Result<()>;
    fn all(&self) -> Result<Vec<SignedOp>>;
    fn range(&self, writer: DeviceId, after: u64, limit: usize) -> Result<Vec<SignedOp>>;
}
~~~

A version is shown on disk only when all its content has arrived. Until then the old version stays, and `status` says "waiting for content".

### 5.4 Merge

~~~rust
pub enum MergeOutcome { Clean(Vec<u8>), Conflict }
/// `ours` and `theirs` are ordered by (lamport, writer, version id) by the caller.
pub fn merge3(path: &RelPath, base: &[u8], ours: &[u8], theirs: &[u8]) -> MergeOutcome;
~~~

- Text means valid UTF-8, no NUL, under 2 MiB, for all three inputs. Anything else is a conflict.
- Uses `similar::TextMerge`. A conflict region with an *empty* base range means that both sides only inserted there. In `.md`, `.markdown`, `.txt`, `.log`, `.org`, `.rst`, `.jsonl` and `.csv` files, we keep both insertions, with lines they share at the start or end kept once. In other files it stays a conflict, since two inserted lines can break JSON or code. The list is a protocol constant.
- A file whose last line has no newline gives a non-empty base range and stays a conflict. Cover it with a test. Handling it better is optional.
- No common ancestor, or its content is already removed by retention: conflict.
- The peer that first sees the fork merges after a random wait of 0 to 500 ms. If two do it anyway, they produce the same `VersionId`. Readers never merge.
- A merge op has its daemon's agent as author and `why: "merge"`. `blame` looks through it to the original writers.

### 5.5 Content store (`mylla::store`)

~~~rust
pub type Source = Box<dyn Read + Send>;

#[async_trait]
pub trait ContentStore: Send + Sync + 'static {
    // Each backend:
    async fn put(&self, blob: Bytes) -> Result<Hash>;
    async fn get(&self, id: Hash, max: u64) -> Result<Option<Bytes>>;       // None if not all here
    async fn has(&self, id: Hash) -> Result<bool>;
    async fn flush(&self) -> Result<()>;                                    // survives kill -9
    async fn size(&self) -> Result<u64>;
    // The same for all backends:
    async fn import(&self, source: Source, exec: bool) -> Result<Content>;  // chunk, hash, store, flush
    async fn missing(&self, c: &Content) -> Result<Vec<Hash>>;              // only the list, if that is missing or damaged
    async fn export(&self, c: &Content, to: &mut dyn AsyncWrite) -> Result<()>;  // verifies chunks and root
    async fn read(&self, c: &Content, max: u64) -> Result<Bytes>;
    // To come, in Sync:
    async fn fetch(&self, c: &Content, from: Vec<DeviceId>) -> Result<FetchStats>;
    // To come, with retention (see section 9):
    async fn retain(&self, live: BTreeSet<Hash>) -> Result<u64>;            // bytes freed
}
pub struct FetchStats { pub chunks: u64, pub bytes: u64, pub providers: u32 }
~~~

`IrohStore` is one `iroh_blobs` fs store per folder. `MemStore` is for tests. Splitting and checking live in `mylla-core` (`chunk.rs`), so they do not depend on the backend. Fetching an incomplete `Content` gets the chunk list first, then only missing chunks, split over providers (`SplitStrategy::Split`), with the op's writer tried first.

- An empty file has no chunks. Any other file under 16 KiB is one chunk.
- A file is at most 64 GiB (`MAX_FILE`, a protocol constant). That bounds the chunk list, which is held in memory, to 128 MiB (D13). `ChunkList::max_len` gives the limit for one file. Ask it before fetching a list.
- `import` returns when the content survives a crash of the process. iroh-blobs alone can lose blobs that it has acknowledged up to 500 ms earlier.
- Reading a chunk that was damaged on disk fails with `BadBlob`, which names it. `missing` does not list it, since finding it means reading the whole file. A damaged chunk list is listed. Storing the blob again with `put` repairs it, and returns when it can be read again (at most 1 s, then an error).

**For Sync: repair damaged chunks.** When `read` or `export` fails with `BadBlob(id)`, fetch that chunk from a peer into memory and `put` it. A normal iroh-blobs download does not help: it skips a blob that the store counts as complete, and ignores data written to one.

**Power loss.** In its default crash mode, iroh-blobs does not sync files to disk, so a power cut or kernel crash can lose the most recent chunks. If the machine goes down while the store is open, iroh-blobs marks every blob over 16 KiB as incomplete at the next start, until it has checked the blob's file. `IrohStore` triggers that check the first time it is asked for such a blob. Intact blobs are then complete again, and only what was really lost is missing. Measured once: checking a 400 MB file took 2 s. We accept the loss: the op is durable, so a missing blob is imported again from the file on disk or fetched from a peer. A power cut within seconds after a clean `close` is not noticed, and can leave damaged chunks as above.

### 5.6 Protocol (`mylla/0` and `mylla-blobs/0`)

One QUIC connection per peer carries all shared folders. One stream per folder, postcard messages with a length prefix, at most 1 MiB.

~~~rust
pub enum Msg {
    Hello { proto: u16, folder: FolderId, records: Vec<SignedRecord>, frontier: Frontier },
    Records(Vec<SignedRecord>),
    Ops(Vec<SignedOp>),              // at most 256 ops
    Have(Frontier),                  // after admitting; tells the peer what to send next
    WantLog { writer: DeviceId },    // tips do not match: send this writer's whole log
}
pub struct Tip { pub seq: u64, pub op: OpId }
pub type Frontier = BTreeMap<DeviceId, Vec<Tip>>;   // one tip, unless a log has forked
~~~

- **Access:** the QUIC handshake proves the device key. The `Hello` may bring the peer's own binding. Without membership, the stream closes with one generic code (D10).
- **Order:** records, then ops, then small files, then files an agent asked for, then the rest.
- **Live:** newly admitted ops go to every connected peer whose `Have` lacks them. This also forwards through the seed when two laptops cannot reach each other.
- **Blobs:** on a `mylla-blobs/0` connection, the client first sends the folder id on a stream. The server checks membership and then hands the connection to that folder's store. On the client side this is the connection pool's `on_connected` hook. The folder id never goes in the ALPN, which the relay could read.
- **Addresses:** config chooses n0 DNS, none, or a custom server, and the relay is default, off or a URL. Tests use `RelayMode::Disabled` with `MemoryLookup`, and touch no network outside the machine.

### 5.7 Membership

~~~rust
pub enum MemberRecord {
    Bind      { folder, device, agent, person, role, proof: Proof },
    Unbind    { folder, device, last: Option<Tip> },     // last accepted op (D9)
    PersonKey { folder, person, credential: PublicCredential, rp_id, origins },
}
pub enum Proof {
    Channel { message_id },        // read from the bound Myllra channel
    Invited { by: DeviceId },      // signed by a member after pairing
    Passkey { cert: DeviceCert },  // signed by a person's passkey
}
pub trait MemberSource { fn records(&self) -> BoxStream<'static, SignedRecord>; }
~~~

The owner in `Genesis` is the root. The records are a set that only grows, so the result does not depend on order, and an `Unbind` always wins over a `Bind` for the same device. A returning device gets a new key. The Sync phase uses a static source. Surface adds the channel, and Passkeys adds invitations and certificates.

### 5.8 Files (`mylla::fs`)

- **Size first:** check a file's size against `MAX_FILE` before `import`, and skip it with a reason in `status`. `import` itself stops only at the limit, and the 64 GiB it has stored by then stay, since nothing is deleted yet. The same goes for `write` in the agent API.
- **Watcher:** a burst of events settles for 100 ms, with a cap of 400 ms so that T1 holds. A cheap rescan (size, mtime, inode) runs at start, when the watcher reports overflow, and every 10 minutes.
- **No echo:** the disk table records which version each file holds. A change counts only if size, mtime or inode differ *and* the hash differs.
- **Write:** temp file `.mylla~<random>` in the target's own directory, `fsync`, swap with `RENAME_EXCHANGE` (Linux) or `RENAME_SWAP` (macOS), `fsync` the directory, inspect what came out (D3). If the file system cannot swap, check and then rename, and say so in `status`.
- **No escape:** open each directory part relative to the previous one without following symlinks.
- **Moves:** a file that disappears and one that appears with the same inode and content in one burst become a `Move`. If unsure, use a delete and a put.

### 5.9 Agent API

`write` takes `path, content, why?, ref?, base?, force?`. `read` returns the version. If `base` is missing, the daemon uses the version this session last read (D2), so an agent that thinks for two minutes cannot silently overwrite what came in meanwhile. The answer says what happened: `written`, `merged` or `conflict`, with the version.

Secret-shaped text is refused unless forced, with the same shapes as Myllra: `myllra_sk_`, `myllra_in_`, `sk-ant-`, `sk-proj-`, `ghp_`, `github_pat_`, `gho_`, `xoxb-`, `xoxp-` followed by 16 or more of `A-Za-z0-9_-`, `AKIA` with 16 capitals or digits, and PEM private key headers. The error names the shape, never the text.

### 5.10 Myllra

~~~rust
#[async_trait]
pub trait Myllra: Send + Sync {
    async fn me(&self) -> Result<Identity>;                                        // GET /api/v1/me
    async fn post(&self, ch: &str, text: &str, client_id: &str) -> Result<MsgId>;  // POST /api/v1/channels/{ch}/messages
    async fn read(&self, ch: &str, after: Option<MsgId>) -> Result<Vec<Message>>;  // GET, same path
    fn feed(&self, after: Option<MsgId>) -> BoxStream<'static, Message>;           // GET /api/v1/feed (SSE)
    async fn lease(&self, resource: &str, note: &str, ttl: u32) -> Result<Lease>;  // POST /api/v1/leases
}
~~~

Checked against the Myllra v0.25.1 spec: text is at most 16 KiB, `client_id` makes a retry safe, 120 posts a minute per agent, and the feed ends every 15 minutes and continues with `Last-Event-ID`. The feed moves no cursor, so Mylla never takes messages from the agent.

Token order: `MYLLRA_TOKEN`, `MYLLRA_KEY`, then the Myllra CLI's config for the chosen agent. Mylla never writes that file and never refreshes a token in it, since that could sign out the CLI. The token type has no readable `Debug` output.

## 6. Pairing and passkeys

### 6.1 `mylla pair`

~~~
member$ mylla pair --folder team-memory --agent alice-claude
  On the new device, run:  mylla pair 47-drumbeat-hamlet-sawdust      (10 minutes, one try)
  Laptop "build-2" wants to join as alice-claude, writer. Key 3f9a-11c0. Add it? [y/N]

new$ mylla pair 47-drumbeat-hamlet-sawdust        (or `mylla pair -` to type it at a prompt)
  Joined team-memory. 214 files, 12 MB to fetch.
~~~

1. The member needs fresh human presence (6.2). The code is a random number (nameplate) and three words from a list of 256 for each position, 24 bits in total. Only the number goes to the rendezvous.
2. Both sides run SPAKE2. The identity strings hold the protocol name, the number and the role. The session key also covers both messages.
3. Key confirmation, which the crate leaves to us: the new device proves first, then the member. A wrong code stops here. The attempt is used up as soon as the first PAKE message is processed.
4. Inside the encrypted channel, the new device sends its device id, a name and a signature over the session. The member shows it and asks. Then the member sends the ticket and a signed `Bind`, with a passkey certificate when there is one.
5. Three burned codes within 10 minutes pause pairing for 10 minutes and say why.

~~~rust
#[async_trait]
pub trait Rendezvous: Send + Sync {
    async fn meet(&self, nameplate: u32, role: PairRole) -> Result<Box<dyn PairPipe>>;  // exactly two sides
}
~~~

Implementations: `mem` (tests), `lan` (mDNS from a throwaway endpoint, so the device id is not announced) and `myllra` (messages in the person's own channel, when both sides have a Myllra key). `auto` tries `lan`, then `myllra`. If neither works, the CLI offers the ticket.

### 6.2 Passkeys

- `webauthn-rs` handles registration and login, with user verification required. The page listens on loopback only, at one fixed port, since the origin is part of what we verify. It checks the `Host` header and needs a one-time token from the CLI's link. If the port is taken, it fails instead of picking another.
- A login gives **presence** for 10 minutes. Binding a device, pairing and adding a passkey need presence. A stored static agent key never counts as presence.
- `DeviceCert { v, folder, device, agent, person, role, issued_ms, nonce }`. The passkey signs a challenge equal to the hash of these bytes. `webauthn-rs` always picks its own random challenge, so certificates have a small verifier of their own: type, challenge, origin, RP ID hash, user presence, user verification, then the signature with ES256 or EdDSA. Peers run the same verifier offline.
- The page shows folder, device name and key before the prompt, because the system's passkey dialog does not.

## 7. Tests

**Simulation** (`crates/mylla-core/tests/sim/`). 2 to 5 engines, an in-memory disk and an in-memory network, driven by one ChaCha8 seed. Random writes, edits, appends, deletes, moves, case clashes and saves in the middle of an apply. Random delay, reordering, duplication, partitions and restarts. A restart loses everything that was not durable, and some restarts restore an old copy of the log.

After healing, each run checks:

1. Same `digest` and same files on every peer.
2. No lost write: every version that was ever accepted is at its path, in a conflict copy, or an ancestor of a head, and its content can be read.
3. It settles within a fixed number of steps.
4. No reader ever saw a partial file, or content that nobody wrote.
5. The same seed gives the same trace hash when run twice.

`MYLLA_SIM_SEED=<n> cargo test -p mylla-core --test sim` replays one run. A failing seed is added to `seeds.txt` with its fix. The in-memory disk and the real one pass the same test suite, so that the mock stays honest.

**Other layers**

| Layer | Examples |
|---|---|
| Unit and property tests | Any op order gives the same digest. Any byte string is refused or parsed, never a panic. Path rules |
| Golden files | Op encoding, `VersionId`, chunk borders, merge output. A change here is a protocol change |
| Integration | Two or three daemons in one process on localhost, then as real processes |
| Crash | `kill -9` in a loop during writes (T4) |
| Passkeys and pairing | Software passkey; wrong origin, RP ID, challenge or user verification; wrong, reused and expired codes |

**Gate for every phase:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`. CI runs on Ubuntu. Locally, use at most 2 parallel build jobs.

## 8. Phases

The simulation starts in Core and grows with each phase, as the spec asks ("from day one"). The Sim phase widens it and hunts for bugs.

| Phase | Builds | Done when | Decisions |
|---|---|---|---|
| 1. Scaffold | Workspace, lints, CI, `id`, `path`, `chunk`, `ContentStore` with iroh and memory versions | Roundtrip, T2 chunk count, corrupt chunk refused, same content stored once | D10, D11, D12, D19 |
| 2. Core | `op`, `member`, `state`, `project`, `OpStore` in SQLite, device key; first simulation of op delivery | Any order gives the same digest; bad signature, chain, gap or lamport refused; fork and rollback handled; restart from index | D1, D4, D5, D7, D8, D9, D14 |
| 3. Sync | `proto`, `engine`, `sync`; static members; simulation gets a network | Three peers sync; late joiner catches up; partition heals; non-member gets nothing, blobs included; a chunk damaged on disk is fetched again; T1 without the watcher | D8, D10, D13, D14, D15 |
| 4. Files | `fs`, `merge`, conflict copies; simulation gets a disk | Both edit offline and reconnect; two agents append to one note with no conflict; save during apply is kept; `../`, symlink and `.git` attacks refused; a file over `MAX_FILE` is skipped before anything is stored; T1 in full | D2, D3, D4, D6, D7, D12 |
| 5. Surface | Daemon, CLI, API, MCP, tickets, Myllra binding and summaries, Git export if time allows | Two-daemon demo from the README; stale `base` merges; secrets refused; file names cannot ping or forge output | D2, D13, D16, D18 |
| 6. Passkeys | Relying party, certificates, presence, `mylla pair` | The attack cases in section 7; T8 | D9, D16, D17 |
| 7. Sim | All faults together, the real-disk suite, the crash test, `docs/SIM.md` | T3, T4; each bug has a seed | D20 |
| 8. Review and PR | Full gate, README, open questions up to date, PR against `main` | Green gate. Never merged without Fredrik's yes | all |

If time runs short, cut in this order: Git export, leases, `purge`, LAN discovery for sync. Never cut D1 to D15.

## 9. Known risks

- **iroh-blobs is not called production quality by its authors.** Contained by D19, our own hash check at export, and refetch.
- **Many small blob files.** Each chunk over 16 KiB is its own file. Measured once on the Linux build machine, in a debug build with optimized dependencies: 1 GiB of random data became 13,462 files. The import took 9 s, importing it again 7 s, and exporting it 9 s. Importing a 4 KiB file took 3 ms, so 10,000 small files take about 30 s. If that is too slow, flush once for many files. A custom backend is possible later (`Store::from_client`).
- **Retention has no phase yet.** iroh-blobs 0.105 cannot delete a blob or collect garbage on demand. It only does so on a timer, with a callback that names what to keep. `retain` has to hand its live set to that callback. Until it exists, garbage collection is off, nothing is deleted, and the store only grows (Q10).
- **Damage on disk shows only when a file is read.** Nothing checks old chunks in the background, so a damaged old version can go unnoticed until someone restores it. Sync repairs a damaged chunk if a peer still has it (5.5).
- **Plain editors.** An editor that loaded an old version and saves over a newer one looks like a normal edit. The overwritten version stays in history. Only the API can do better (D2).
- **Members are trusted.** A member can write a script into the folder that someone else runs. Mylla shows who did it, but does not prevent it.
- **8 GB build machine.** Two build jobs, and heavy tests one at a time.
