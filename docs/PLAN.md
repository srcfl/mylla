# Mylla v0: build plan

Written 2026-12-14 on `claude/v0`, based on `origin/main` at `663b8e1`. [SPEC.md](SPEC.md) is the source of truth. This plan says how we build it, in which order, and how the parts fit. [PRIOR-ART.md](PRIOR-ART.md) explains why many decisions look the way they do. Defaults and deviations are in [OPEN-QUESTIONS.md](OPEN-QUESTIONS.md).

Code blocks show the intended interfaces. Names and details may change during the build, but the boundaries and the decisions D1 to D20 may not change without an edit here.

## 1. Design decisions

Every phase follows these. Reviews check against the numbers.

**Correctness**

- **D1. State is a pure function of the ops.** One engine per folder, single-threaded, with no clock, network, disk or randomness of its own. It takes events and returns effects. The daemon and the simulation run the same engine. *(Dropbox)*
- **D2. A write's parent is what the writer saw, never just "the latest".** For a file save, that is the version Mylla last put on disk, or all of them if the file shows several with the same content. For the agent API, it is the version that session last read. If something newer arrived in between, the write becomes a concurrent version and is merged.
- **D3. Swap, then look.** Remote content goes to a temp file, is synced, and is atomically *swapped* with the target. We then check the file that came out. If it is not the version we expected, someone saved in that instant, and it becomes a new local version before it is removed.
- **D4. Conflict copies are shown, not created.** When a path has several heads, every peer computes the same winner and the same `name.conflict-<agent>-<ts>.ext` files from state. They are not new files in the log, so they cannot spread or multiply. Saving a conflict copy extends that version. Deleting it settles the conflict. *(Syncthing)*
- **D5. No wall clock decides what a folder shows.** An op's `lamport` is one more than the highest `lamport` of the ops it builds on (the one before it in the log, its parents, the one it restores or purges). Every peer checks it, so nobody can win by setting a huge number. Heads, winners and merges follow from lamport times and ids. An op's `wall_ms`, its writer's clock, is shown, names conflict copies, and says how long each device keeps the content of the versions that the op replaced (retention, 5.11). Every device reads the same ops, so they agree on those too, and no clock can change which version a file shows. *(Syncthing)*
- **D6. Merging is part of the protocol.** Line-based three-way merge, inputs in a fixed order, no time limits. When both sides only *insert* at the same place in a note-like file, both insertions are kept, ordered by (lamport, writer). A change in merge output needs a new protocol version.
- **D7. A move is one op.** Never a delete and an add that can be separated. On disk, the new file appears before the old one goes. *(Dropbox)*
- **D8. Durable before sent, and a restored backup is a normal event.** An op is on disk before any peer sees it. Peers compare log tips by hash, not only by number. A device whose log was rolled back first fetches its own ops from peers. If a log has really forked, both branches are kept and the device gets a new key. *(Syncthing index ID)*
- **D9. Nothing in the log expires.** Deletes are remembered forever, so a device that was away for two years cannot bring files back. Revoking a device, or making it read-only, names its last accepted op, so all peers agree on what counts. *(Syncthing)*

**Content and safety**

- **D10. Knowing a hash gives no access.** Each folder has its own content store. A peer must be a member of the folder before the first blob byte, and gets the same answer for "no such folder" and "not a member". *(Dropbox, iroh-blobs defaults)*
- **D11. Verify everything, version everything.** Each chunk is checked against its hash, and the whole file against `file_root` before the swap. Every format has a version number. Chunk sizes are protocol constants, because peers that chunk differently share nothing. *(BitTorrent v2)*
- **D12. A path from a peer is an attack until proven otherwise.** `RelPath` is the only path type, checked when an op arrives and again at the write, which never follows symlinks. `.git` is never synced in either direction, in any letter case, since a hook file from a peer would be code execution. *(croc)*
- **D13. Bounded and escaped.** Every length, count and queue from a peer has a limit. File names, `why` texts and agent names are escaped before they reach a terminal or a channel post, including `@`, so a file name cannot ping people. *(croc, magic-wormhole)*
- **D14. Hold, do not reject, what we cannot judge yet.** Ops from a writer whose binding has not arrived, or with a missing parent, wait in a bounded queue. Ops in a newer format are not refused either, but they are not kept: only a newer program can read them, and it fetches them again. Only ops that can never be valid are refused.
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
| T2 | A 1-byte insert in a 100 MB file sends at most 2 chunks (at most 512 KiB), the nodes of the chunk tree on their way to the root and the op, under 2 KiB together | Chunk and store tests count new chunks and the bytes of new nodes; sync test counts the blobs that were asked for and the bytes that came |
| T3 | Zero lost writes and full convergence in the simulation: 1,000 seeds in CI, 2,000 before the release (10,000 before 2026-12-16, when Fredrik lowered it to save time) | `sim` test, section 7 |
| T4 | Zero lost writes when a real daemon is killed with `kill -9` during writes, 50 rounds | Process test |
| T5 | An op is under 1 KiB without `why` | Encoding test: a move between two 100-byte names fits |
| T6 | Restart with a warm index and 10,000 files: ready in under 5 s | `cargo test -p mylla --test fs -- --ignored --nocapture warm_start` |
| T7 | Idle daemon: under 50 MB RSS, about 0% CPU | `scripts/idle.sh target/release/mylla` |
| T8 | Pairing on a LAN: two commands, done within 3 s of entering the code | Integration test, in-memory and LAN |

We tried T2 in a scratch program on 100 MB of random data: 1,231 chunks, and each of 8 inserts changed exactly 1 chunk. The chunk list itself was 39 KB, which is more than the "under 2 KiB of metadata" in spec §7. So the list became a tree (5.5).

T2 with the chunk tree, measured on 2026-12-15 (`chunk::tests::one_byte_more_in_100_mb_changes_one_or_two_chunks_and_a_few_nodes`): 100 MB of random data is 1,215 chunks under a tree of 4 levels and 205 nodes, 45.6 KB in all. A 1-byte insert at the start, a third, the middle and the end changed 1 chunk each, and 484 to 964 bytes of nodes. How much an edit costs depends on the file and on where the edit falls, so we measured it in scratch runs over many places. Over 6 files of 100 MB of random data, each with 200 random places for a 1-byte insert and 200 for a 1-byte deletion, the new nodes came to 1,053 to 1,178 bytes on average for each file and kind of edit, 1,511 to 1,768 at the 95th percentile, and 2,411 at most. The op adds 299 bytes with a short path and reason (`after_a_small_edit_only_the_changed_chunks_and_nodes_come`). So a 1-byte edit costs about 1.4 KB of metadata on average, under the 2 KiB of spec §7, but not always: 73 of those 2,400 edits came to 2,048 bytes or more, 2.7 KB at most. That was 1% to 4.5% of the inserts and 2.5% to 6.5% of the deletions, depending on the file. Earlier samples of 200 places found 3 such edits on one file, and a review sample about 8 times as many on another. Nothing bounds the largest: a node holds up to 1 KB, and a long reason makes the op larger. An insert of 300 KB, which adds chunks, cost 1,283 bytes of nodes on average and 1,798 at most over 60 places.

The same scratch run compared shapes of tree on the same file, each edit against the original. A fixed fan-out of 8, by position, cost 868 bytes for a 1-byte edit, but 20 to 39 KB once an edit added or removed a chunk, since every node after it moved. Nodes that end where the ids say, as here, cost at most 1.8 KB in every case of that run of 60 places, and at most 2.4 KB in the larger samples above. With 4 to 32 entries and an end after one id in four, about 7 entries a node, they were small and few: 2 to 32 entries cost the same bytes with a level more, 2 to 64 entries with an end after one id in eight up to 3.3 KB, since the node with the change tends to be one of the large ones, and 6 to 32 entries with an end after every other id up to 4.4 KB, since a high minimum keeps a shift going for longer.

T1 without the watcher, measured once on 2026-12-14 in a debug build, between two nodes in one process over loopback: p50 2.8 ms, p95 3.6 ms, max 7.8 ms for 100 writes. Later the same day, with other programs running: p50 9 to 13 ms, p95 22 to 29 ms, max 53 ms, with the code from before and after the limits in 5.6 alike. T2 over the network: after one byte was inserted in the middle of a 30 MB file, the other device asked for 2 blobs, the chunk list and one chunk, and got 101 KB. With the chunk tree (2026-12-15): 5 blobs, 4 nodes of 612 bytes in all and one chunk of 89,506 bytes, and nothing else. The op was 299 bytes.

A new device, measured three times in a release build on the same machine, where both ends share one disk, on 2026-12-15 with the chunk tree and its windows of 1,024 blobs (5.6): 10,000 ops took 0.7 s and their files of 2 KB 12 to 16 s (4 s in a file system in memory, measured once before requests were limited per device). A file of 500 MB took 3.8 to 4.6 s, after an import of 5 s. All of it from two devices took 21 to 22 s. The code from just before the chunk tree, measured the same day in the same way, took 13 to 16 s for the files, 3.3 to 3.8 s for the large file after an import of 4.2 to 4.6 s, and 20 to 21 s for all of it. So the tree and its windows cost the large file about half a second. An earlier run of the same test, on older code, gave 11 s for the files and 13 to 15 s for all of it; we have not looked into what changed in between. `cargo test --release -p mylla --test sync how_long -- --ignored --nocapture` repeats this.

T7, measured on 2026-12-17 with `scripts/idle.sh` on a Linux arm64 machine with 8 GB: two daemons share a folder of small files, without relay or lookup and with channels in a directory, rest for a minute once both are in sync, and are measured for 60 s. The static musl binary that the release workflow built (for the commit before these fixes) had 26 to 27 MiB resident with 200 files and 36 to 37 MiB with 2,000, and used 10 to 40 ms of CPU in the 60 s, under 0.1%. A release build against glibc on the same machine had 37 to 43 MiB with 200 files and 52 to 56 MiB with 2,000, over the target, with the same CPU. Nothing was swapped out in these runs. So T7 holds for the binaries that we release, up to 2,000 files. Memory grows by about 6 KB per file (8 KB with glibc), and we have not looked into what holds it: at that rate, the 10,000 files that spec §7 assumes would come to about 80 MB, over the target. That is not measured: on this machine, the join of 10,000 files did not end within the 5 minutes that the script then allowed, and a second try ran out of temporary space. While other programs needed the memory, the kernel swapped the idle daemons out, and their RSS fell as low as 9 MiB, so the script also says how much is swapped out. macOS is not measured.

T6, measured once for the index alone, in a debug build with optimized dependencies: 1.1 s to open the index, check the signatures of 10,000 ops, work out the state and look at 10,000 files. The scan for new files is not in that number.

T1 and T6 with files on disk, measured once on 2026-12-15 in a debug build on Linux, with two nodes in one process over loopback, each with a directory of its own. From a save of 4 KiB until the other directory had the file: p50 140 ms, p95 149 ms, max 154 ms for 100 saves. Most of that is the 100 ms that a burst of events has to settle. A warm start with 10,000 files, from opening the index until every file had been compared with the disk table, took 1.5 s. The first start, which read and imported them all and wrote 10,000 ops, took 13 s. `cargo test -p mylla --test fs -- --ignored --nocapture` repeats both.

## 3. Pinned versions

Checked against crates.io on 2026-12-14. `Cargo.toml` uses `=` for the crates below, and `Cargo.lock` is committed. This set resolves and type-checks together on Linux aarch64 with Rust 1.100. CI builds and tests it on macOS and with musl too, and with Rust 1.91 (section 8).

Edition 2024, `rust-version = "1.91"` (required by iroh).

| Crate | Version | Use | Note |
|---|---|---|---|
| iroh | 1.7.0 | transport | default features use `ring` and the X25519MLKEM768 hybrid |
| iroh-blobs | 0.105.0 | content store and transfer | only inside `store`; default features off, `fs-store` on |
| iroh-mdns-address-lookup | 0.6.1 | LAN discovery, LAN pairing | |
| blake3 | 1.8.9 | hashes, key derivation | |
| caseless | 0.2.2 | names that are one file on a Mac | Unicode 16; the table is part of the protocol, since the one in `std` changes with the compiler |
| fastcdc | 5.0.0 | chunking, `v2020` | sizes must be even in 5.x |
| ed25519-dalek | 3.0.0 | op signatures | `verify_strict`; same version as iroh |
| postcard | 1.2.0 | canonical encoding | |
| similar | 3.3.0 | diff, blame, three-way merge | replaces a separate diff3 crate; never set a deadline |
| unicode-normalization | 0.1.26 | NFC paths, letter case | its tables are part of the protocol |
| notify | 9.0.0 | file watching | |
| ignore | 0.4.35 | `.myllaignore` | |
| rustix | 1.1.6 | atomic swap, no-follow opens | |
| rusqlite | 0.44.0 | index and op log | feature `bundled` |
| tokio | 1.54.2 | async runtime | |
| tokio-util | 0.7.20 | cancellation, tracking tasks | |
| axum | 0.8.9 | local API and passkey page | |
| rmcp | 3.13.0 | MCP server | `server`, `transport-io` |
| reqwest | 0.13.5 | Myllra API | `rustls-no-provider`, `json`; install `ring` at start, so aws-lc is not built |
| webauthn-rs | 0.6.3 | passkey register and login | no OpenSSL since 0.6; default features off |
| ring | 0.17.14 | verify passkey-signed certificates (ES256, ES384, RS256, Ed25519), SHA-256, ChaCha20-Poly1305 for pairing | the same `ring` as iroh; replaces the planned `p256`, which would only cover ES256 |
| spake2 | 0.4.0 | pairing | has no key confirmation, we add it |
| serde, serde_json | 1.0.230, 1.0.157 | | |
| toml | 1.2.3 | config | |
| clap | 4.6.10 | CLI | |
| tracing, tracing-subscriber | 0.1.44, 0.3.23 | logs | |
| thiserror, anyhow | 2.0.21, 1.0.105 | errors in the library, errors in the binary | |
| bytes, async-trait, data-encoding | 1.12.2, 0.1.92, 2.11.1 | | |
| rand | 0.10.5 | keys, codes; seeded simulation | feature `chacha` in tests |
| tempfile | 3.27.0 | the key file, tests | |
| *dev:* proptest | 1.12.0 | property tests | |
| *dev:* redb | 4.6.0 | store tests edit the database of iroh-blobs to act out a power cut | the version that iroh-blobs uses |
| *dev:* webauthn-authenticator-rs | 0.6.3 | software passkey in tests | feature `softpasskey` |

Not used: `iroh-gossip` (a folder has 2 to 10 peers, so direct push is enough), `iroh-docs`, `iroh-tickets`, `diffy`, `git2`/`gix`. Git export runs the `git` program and writes a `git fast-import` stream: no new crate (only tokio's `process` feature), no C library and no OpenSSL, and Git itself makes the commit ids, so they are the same as any Git's. `git2` would link libgit2, and `gix` would be by far the largest dependency of all, for a feature that needs a Git repository, and so Git, anyway.

## 4. Layout

A workspace with three crates. `mylla-relay` is the server, which devices do not need to have. The split of the other two is there so that the build enforces D1: `mylla-core` depends on no async runtime, network or database crate, and Clippy bans the parts of `std` that would break D1.

~~~
Cargo.toml                 workspace, lints, pins
crates/mylla-core/         pure: no tokio, iroh, rusqlite, std::fs, std::net, clock
  src/id.rs                Hash, DeviceId, FolderId, OpId, VersionId
  src/path.rs              RelPath
  src/chunk.rs             FastCDC parameters, chunk tree, Content, Walk
  src/op.rs                Op, SignedOp, encoding, signing, DeviceKey, Genesis, OpStore trait
  src/member.rs            MemberSet, roles, cut-offs; later MemberRecord
  src/state.rs             oplog + version DAG: admit, draft, heads, merge base, digest
  src/project.rs           heads -> files on disk, conflict names
  src/files.rs             the disk table: what a change on disk means, what to write, swaps, recovery
  src/fork.rs              which versions to merge now, and the result as an op
  src/merge.rs             three-way merge, insert rule, blame, diff
  src/proto.rs             ALPN, messages, limits
  src/meet.rs              the keys of the two sides that pair at a relay
  src/engine.rs            Event -> Effect
  tests/common/            devices, writes, contents and an op store for the tests
  tests/files.rs           files on a directory in memory (tests/common/dir.rs)
  tests/sim/               simulation: engines, links, disks, faults, checks; seeds.txt
crates/mylla/              library + the `mylla` binary
  src/store/               ContentStore trait; iroh.rs, mem.rs; transfer.rs, one blob over a stream
  src/index.rs             SQLite: op log, members, disk table, warm start
  src/sync/                Node and Folder; endpoint, connections, streams, fetching
  src/fs/                  Mount and its worker; dir.rs (no links, swaps), ignore.rs, watch.rs;
                           in_memory.rs: the simulation's directory against this one (tests)
  src/merge.rs             runs the merges of a folder, also of one without a directory
  src/identity/            device key (mod.rs), presence, passkey relying party (passkey.rs),
                           certificates (cert.rs), the passkey page (page.rs), Myllra sign-in
                           (oauth.rs)
  src/invite.rs            invitations: a member's signed word that a device may join
  src/removal.rs           removals: the owner's signed word that a device is out
  src/pair/                PAKE session and codes (mod.rs), word list, rendezvous, lan.rs (mDNS),
                           relay.rs (over the internet), quic.rs (what those two share)
  src/myllra/              Myllra trait; http.rs, local.rs (channels in files, also the mock);
                           record.rs (bindings), summary.rs
  src/api/                 unix socket HTTP with SSE (mod.rs), types.rs, client.rs, mcp.rs
  src/daemon/              the folders of a daemon (mod.rs), what the API asks for (ops.rs),
                           a folder's channel (channel.rs), leases (leases.rs), Git export
                           (export.rs), passkeys and presence (keys.rs),
                           pairing (pairing.rs), invitations and removals of a folder
                           (records.rs), removing a device (members.rs)
  src/cli.rs, src/main.rs  clap commands and their output; build.rs names the commit for --version
  src/secret.rs            secret-shaped text, as Myllra finds it
  src/text.rs              escaping for terminals and channel posts (D13)
  src/ticket.rs            `mylla:` tickets (D16)
  src/git.rs               `mylla git export`: ops laid out as commits, fed to `git fast-import`
  src/time.rs              times as people read and write them, in UTC
  src/config.rs            the defaults that can be set; OPEN-QUESTIONS.md says where the others are
  tests/                   two-daemon, API, CLI and pairing tests; crash.rs, kill -9 (T4)
crates/mylla-relay/        the server: an iroh relay that keeps nothing; door.rs says who gets in
dist/                      a launchd agent and a systemd user unit for the daemon; vps/, the server
scripts/                   for CI and releases: smoke.sh (two daemons from a built binary),
                           launchd.sh, musl-setup.sh, package.sh
docs/releases/             the notes of each release, by tag
.github/workflows/         ci.yml; release.yml, which builds a release from a tag
~~~

The bans are in `crates/mylla-core/clippy.toml`: `HashMap` and `HashSet` (random order), clocks, files, sockets, processes and threads. They go by name, so a new way to do I/O in `std` has to be added there.

State directory: `~/.local/share/mylla/`, mode 0700, unless `--home`, `MYLLA_HOME` or `XDG_DATA_HOME` says otherwise (in that order).

~~~
config.toml       optional: agent, person, relay, relay_token, lookup, listen, myllra, poll_secs,
                  summary_secs, passkey_port, passkey_rp_id, passkey_link_secs, pair_channel,
                  pair_code_secs, pair_lan, retention_days
relay.toml        0600, the relay and its token, from the device that this one paired with;
                  config.toml comes first
device.key        0600, one Ed25519 key per daemon and agent pair
daemon.lock       0600, locked while a daemon runs
api.sock          0600
passkeys.json     0600, public credentials only
myllra-client.json  0600, the client id that Myllra's OAuth broker gave this home
folders/<id>/     folder.toml (directory, channel, channel cursor, inviters), index.db, blobs/,
                  invitations.json
~~~

## 5. Interfaces

### 5.1 Data types (`mylla-core`)

~~~rust
pub struct Hash(pub [u8; 32]);       // BLAKE3, with a separate context per use
pub struct DeviceId(pub [u8; 32]);   // Ed25519 public key, equals the iroh EndpointId
pub struct FolderId(pub Hash);       // hash of Genesis
pub struct OpId(pub Hash);           // hash of the signed body
pub struct VersionId(pub Hash);      // hash of (path, content or "deleted", sorted parents, op unless it is a merge)

/// `check` before use: the version must be 1, and the name must be safe as a directory name.
pub struct Genesis { v: u8, owner: DeviceId, name: String, nonce: [u8; 16] }

/// "a/b.md". NFC, at most 1024 bytes, parts at most 255 bytes. No empty, "." or ".." part,
/// no leading "/", no control characters, no part equal to ".git" in any case,
/// no part that starts with ".mylla~". The only constructor is `parse`.
pub struct RelPath(String);

/// The file version record of spec §4.1.
pub struct Content { size: u64, exec: bool, tree: Hash /* root node of the chunk tree */, root: Hash }

pub struct Op {
    pub v: u8,
    pub folder: FolderId,
    pub writer: DeviceId,
    pub seq: u64,                    // 1, 2, 3, ... without gaps
    pub prev: Option<OpId>,          // None only when seq is 1
    // The five fields above start every version of the format.
    pub lamport: u64,                // D5
    pub wall_ms: i64,                // its writer's clock: display, conflict names, retention (D5)
    pub kind: OpKind,
    pub parents: Vec<OpId>,          // sorted, unique, at most 16
    pub author: Author,              // person, agent, session, client; at most 128 bytes each
    pub precision: Precision,        // Exact | BestEffort
    pub why: Option<String>,         // at most 1 KiB
    pub reference: Option<String>,   // Myllra message or ask id, at most 256 bytes
}
pub enum OpKind {
    Put     { path: RelPath, content: Content },
    Delete  { path: RelPath },
    Move    { from: RelPath, to: RelPath, content: Content },
    Restore { path: RelPath, of: OpId, content: Content },
    Merge   { path: RelPath, content: Content },      // by a program, of 2 or more versions
    Purge   { path: RelPath, of: OpId, content: Content },  // owner only, no parents (5.11)
}
pub struct SignedOp { pub body: Bytes, pub sig: [u8; 64] }   // body kept byte for byte, at most 8 KiB
~~~

**Every write is a version of its own**, also if another device writes the same at the same time. If the two were one version, then whoever replaced or deleted one of them would do the same to the other one without having seen it, and a write would be lost without a trace. So the id of a version has the op in it.

**A merge is the exception.** Two peers that compute the same merge get the *same* version, so there is no second head to resolve. Both ops stay in the log. Nobody wrote anything in a merge, so nothing is lost when someone builds on one of the two. This is why `Merge` is a kind of op. A person or an agent that settles a conflict makes a `Put`, and a peer refuses a `Merge` of fewer than two versions.

Two devices that import the same file make two versions with the same content. They are shown as one file. But if one of them has been changed before the devices meet, the old content becomes a conflict copy, because nobody can tell it from a write that someone meant. **For Files:** a device that joins with files already in its folder gets the ops first. A file whose content is in that path's history is then taken for that version, and not for a new write.

Why `parents` and `of` are ops: when two ops are the same merge, they have different lamport times. If an op only named the version, its own lamport time could not be checked: a peer that knows one of the two ops would refuse what a peer that knows the other accepts. The state finds the versions behind the ops, and `VersionId` is still built from versions.

The signature covers the op's id, which is a hash of the whole body. Postcard also reads longer forms of a number and ignores bytes after the end, so a body is refused unless encoding it again gives the same bytes.

For a `Move`, `parents` may hold ops for both paths. The deleted version at `from` and the new version at `to` come from the same op. `log` and `blame` follow the link.

Not synced in v0: symlinks, sockets, devices, empty directories, modification times, owners and permissions other than the executable bit. `status` lists skipped entries.

### 5.2 State

~~~rust
pub enum Admit {
    Applied(Changes),
    Duplicate,
    Held(HeldReason),       // Unbound(device) | Missing(op) | Late(device)
    Dropped(DropReason),    // QueueFull | Newer(format): send it again later
    Invalid(OpError),
}
pub struct Changes {
    pub ops: Vec<SignedOp>,        // all that were applied, in the order to store them
    pub paths: BTreeSet<RelPath>,
}
pub struct LocalWrite {
    pub kind: OpKind,
    pub base: Vec<VersionId>,      // what the writer saw (D2)
    pub author: Author, pub precision: Precision,
    pub why: Option<String>, pub reference: Option<String>,
}

impl FolderState {
    pub fn new(genesis: Genesis) -> Self;
    pub fn add_members(&mut self, members: MemberSet) -> Changes;       // a union, never a replacement
    pub fn admit(&mut self, op: SignedOp) -> Admit;
    pub fn admit_from(&mut self, peer: DeviceId, op: SignedOp) -> Admit;
    pub fn draft(&self, writer: DeviceId, wall_ms: i64, write: LocalWrite) -> Result<Op, DraftError>;
    pub fn heads(&self, path: &RelPath) -> Vec<&Version>;               // winner first
    pub fn merge_base(&self, a: &VersionId, b: &VersionId) -> Option<VersionId>;
    pub fn frontier(&self) -> BTreeMap<DeviceId, Vec<Tip>>;             // tips per writer
    pub fn lacking(&self, writer: DeviceId, theirs: &[Tip]) -> Option<Vec<OpId>>;  // what to send
    pub fn ask_again(&mut self) -> BTreeSet<DeviceId>;                  // who should send again what had no room
    pub fn tree(&self) -> BTreeMap<RelPath, Vec<VersionId>>;            // what belongs on disk
    pub fn history(&self, path: &RelPath) -> Vec<LogEntry>;             // latest first, through moves
    pub fn digest(&self) -> Hash;                                       // equal state, equal digest
}
~~~

- **Applying one op can apply others** that were waiting for it. `Changes::ops` has them all. Store them in that order, then pass on *all* of them, not only the one that came in. The simulation showed why: after a restored backup, the only copy of an op can be in another device's queue.
- **The queue** holds at most 4,096 ops, in memory. At most half of them are by devices that are not bound, since anyone can make keys. One peer can put in at most 1,024, so `admit_from` has to know who sent an op. If a peer sends ops in the order of its own store, and we know their writers, nothing has to wait.
- **If the queue is full**, late ops of readers (5.7) give way first, and then ops that nobody waits for, the newest ones first. `ask_again` names the peers to ask again for what had no room, once there is some or something new is needed. So a reader can have added any number of ops that others build on: 4,500 late ops arrived after 9,657 were sent, in the worst order that we tried.
- **`draft` refuses to fork the log** (D8). `Behind` means that later ops of this device are waiting here or were dropped, so its log is longer than what it has: fetch the rest from peers first. They are forgotten when a write has waited for 10 s (`stop_waiting`, 5.3), unless the device that sent them is still connected, or one is in a newer format. `Forked` means that it is too late, and the device needs a new key. `draft` cannot know about ops that no peer has sent yet, so the engine refuses to write while a peer says that it has later ops of ours (5.3), and the first write waits a moment for the other members (5.6).
- **Winner:** highest lamport, then highest writer key, then highest version id.
- **Conflict name:** agent and `wall_ms` (UTC) from the losing op. In the agent's name, everything but ASCII letters and digits becomes `-`. If the name is taken, the first 4 hex digits of the version id are added. A long name is cut, and if there is no room in the directory at all, the copy goes in the one above it.
- **Equal content is shown once.** Heads of a path with the same content are one file, and `tree` gives all of their versions for it, highest first. A save or a deletion of that file has *all* of them as its base. If one is left out, its content comes back as a conflict copy. Such heads need no merge: the next write settles them.
- **A file with the name of a directory** (`plan` and `plan/a.md`): the directory stays, and the file is shown as a conflict copy until the directory is gone.
- **Same name in another letter case** (`Notes.md`, `notes.md`): both cannot exist on a Mac. Names are compared by Unicode's canonical caseless matching, with fixed tables. Every peer, also on Linux, shows the winner at its name and the other as a conflict copy, so all peers have the same tree. The index keeps the real on-disk spelling, so NFD names from a Mac work.
- **Settling a conflict:** a write whose base has all heads: a save of the file on disk, a write through the API by a session that read it, or `mylla restore <path>@<version>`, which keeps one of the versions. There is no `resolve` command. One op names at most 16, and `draft` says `TooManyVersions` if there are more. So `Engine::write` and the Files layer write the same thing in steps (`in_steps`): the first op names 16 heads, and each one after it names the version before it and up to 15 more. An op names the ops that made its base, so a version that the base names twice, or two versions that one op made, count once; a base of 1,000 copies of one version is one op. The whole base is checked before the first op, so a write in steps is made whole or refused.
- **Writing after a deletion:** the base is the deletion, also when the writer sees no file at all. Otherwise the deletion stays a head. If it has the higher lamport time, the new file shows up under the name of a conflict copy.
- **Revoked writers and readers:** ops after the cut-off are kept but not shown, unless a version from a writer builds on them. Otherwise, one late revocation could block an honest writer's log. `history` marks them with `counts: false`. If the log has forked, only the branch with the last accepted op counts.
- **Who wrote it:** the person and agent in an op are what the writer's device claims. `history` compares them with the device's binding and says `verified`. Nothing is verified while the binding has no names, as for the owner at first. A mismatch is not refused, since the set of members can still grow (D14).
- **Cost:** `tree` goes through all paths, since a file can take the name of another path's conflict copy. Measured once: 87 ms for 10,000 files in a debug build. Call it once per batch of ops.

### 5.3 Engine

Built so far: ops, content and files.

~~~rust
impl<S: OpStore> Engine<S> {
    pub fn new(state: FolderState, files: Files, store: S, key: DeviceKey) -> Self;   // what `store` has
    pub fn step(&mut self, now_ms: u64, event: Event) -> Result<Vec<Effect>, S::Error>;
    pub fn write(&mut self, wall_ms: i64, write: LocalWrite) -> Result<(OpId, Vec<Effect>), WriteError<S::Error>>;
    pub fn wake_at(&self) -> Option<u64>;                                  // when it wants a Tick
    pub fn state(&self) -> &FolderState;
    pub fn stop_waiting(&mut self);                                        // a write has waited long enough for its own later ops
    pub fn ready(&self) -> BTreeMap<Link, DeviceId>;                       // peers that can be asked for content
    pub fn has_heard_from_all(&self) -> bool;                              // from all other members, since the start
    pub fn has(&self, content: &Content) -> bool;
    pub fn wanted(&self) -> usize;                                         // contents of files that are not here yet
    pub fn wanted_for_history(&self) -> usize;                             // the same for older versions
    pub fn mark_bad(&mut self, content: &Content, error: ContentError);    // its record is wrong: not here, not asked for
    pub fn bad(&self) -> BTreeMap<RelPath, ContentError>;                  // files whose newest version that is
}
pub struct Link(pub u64);                    // one stream to a peer; there can be two to one device
pub enum Event {
    Up(Link, DeviceId), Down(Link), Msg(Link, Msg),
    Members(MemberSet),
    Fetched(Content, Fetched),               // All | Some | Nothing | Bad(ContentError)
    Tick,
}
pub enum Effect {
    Send(Link, Msg),
    Close(Link),
    Fetch { content: Content, priority: Priority, writers: BTreeSet<DeviceId> },   // from all that are `ready`, also later
}
/// In `op.rs`. Synchronous on purpose. Each call adds all or nothing, and returns only when it is
/// durable (D8).
pub trait OpStore {
    type Error;
    fn add_members(&mut self, members: &MemberSet) -> Result<(), Self::Error>;
    /// The ops and what they changed in the disk table, both or neither.
    fn save(&mut self, ops: &[SignedOp], files: &FilesChange) -> Result<(), Self::Error>;
    fn append(&mut self, ops: &[SignedOp]) -> Result<(), Self::Error>;   // `save` without files
}
~~~

Files and merges are not events, but calls that answer at once with what to do next (5.8): `compare`, `found`, `plan`, `will_swap`, `swapped`, `came_out`, `recover`, `removed`, `next_merge` and `merged`. Each saves what it changed, ops and disk table together, before it returns.

- **A link is not a device.** Two devices can have two links for a while, when both connect at once or one has not noticed that the old one is dead. Each link has its own record of what the other side has. At worst, an op goes twice.
- **`write` says `Behind`** while a peer has told us of later ops by this device (D8). That does not end when the link breaks: the peer may be back in a second, and a write in between would fork the log. The caller waits for the ops and tries again. When it has waited for long enough, it calls `stop_waiting`, which forgets what peers that are gone by now have said. It also forgets later ops of ours that such peers sent, which wait in the queue for an op that they build on, or had no room there (5.2). The peer that had them may never send them again. Ops of ours that a peer that is still connected sent are still waited for: it has what they build on, and sends them again when there is room. So is an op of ours in a newer format (`Dropped(Newer)`), which this program cannot read: it exists, a write would fork the log for good, and an updated program reads it. The cost: a member that lies about our log, or sends a later op of ours without what it builds on, can stop our writes for as long as it is connected, and hold up one more when it has gone.
- **Content** is wanted for every op that counts: for the heads, and also for older versions that the device keeps (5.11). Otherwise, the only copy of a version that was replaced while a device was away could disappear with the writer's laptop. After a try that brought nothing, the engine waits 100 ms, doubling up to 30 s, or up to an hour for an older version, which may be gone for good. A new peer ends the wait, since it may have what the others lack. Without any peer, there is no next try until a peer comes, or until other content comes, all of it or some: files share chunks, so the content may then be all here (`Engine::alone`). An old version that is needed again, after a restore for example, is asked for at once. Each content has at most one time to be asked for again (`Wanted::retry`), and every new try replaces it. Otherwise each peer that comes and goes would add a retry that never stops, and an idle daemon would do more and more (T7). A content whose record is wrong (5.5), found by a fetch (`Fetched::Bad`) or by a write to disk (`mark_bad`), is neither here nor asked for again until the next start: no copy of its blobs helps, and each try would cost as much as the first. `bad` lists the files whose newest version that is. `status` shows them, and the folder is not in sync while there are any.
- **Turns.** Up to 16 small files (up to 1 MiB), 2 large ones and 4 older versions are fetched at a time *for each device that wrote them*. So if nobody can send us the files of one device, only the files of that device wait. Whether something is still a head is looked up when its turn comes, so the newest version does not wait for those that it has replaced. An older version that becomes a head again while it is on its way starts over with its new priority, and keeps the blobs that it has.
- **Whom to ask** is not up to the engine. It only says who wrote the content. The caller asks all peers that are `ready`, also those that come while a fetch is running.
- **After an error**, the engine is of no more use. Make a new one from the store.

A version is shown on disk only when all its content has arrived. Until then the old version stays, and `status` says "waiting for content".

**If `append` fails**, the state has ops that the store has not, and would take them for duplicates when they come again. Throw the state away and `load` it from the store. `append` also refuses an op if one that it builds on is not stored, so a caller that gets this wrong cannot damage the index.

**The index** (`mylla::index::Index`) is the `OpStore` of the daemon: one SQLite database per folder, with the genesis, the members, the ops and the disk table. Only one process can have it open, since two would both continue the same log. `load` gives the state back, or an error if a single op does not fit. Going on without an op could fork the log. For the same reason, store new members with `add_members` *before* the ops that were accepted because of them. Like the one of the state, it adds and never replaces.

### 5.4 Merge

~~~rust
pub enum MergeOutcome { Clean(Vec<u8>), Conflict }
/// `ours` and `theirs` are ordered by (lamport, writer, version id) by the caller.
pub fn merge3(path: &RelPath, base: &[u8], ours: &[u8], theirs: &[u8]) -> MergeOutcome;
~~~

- Text means valid UTF-8, no NUL, under 2 MiB and at most 100,000 lines, for all three inputs. A line ends with `\n`, `\r\n` or `\r`, as `similar` splits them. Anything else is a conflict. The line limit bounds the time without a clock: two files of 100,000 short random lines take about 5 s.
- Uses `similar::TextMerge`. A conflict region with an *empty* base range means that both sides only inserted there. In `.md`, `.markdown`, `.txt`, `.log`, `.org`, `.rst`, `.jsonl` and `.csv` files, we keep both insertions, with lines that they start with kept once. Lines that they end with are kept twice: in `- fix the roof` and `  owner: bob`, the second line belongs to each task. If one insertion holds all of the other, as after someone else's merge, only it is kept. In other files it stays a conflict, since two inserted lines can break JSON or code. The list is a protocol constant.
- A file whose last line has no newline gives a non-empty base range and stays a conflict. Cover it with a test. Handling it better is optional.
- No common ancestor, or its content is already removed by retention: conflict. A device that was away for long and changed a file built on the common ancestor, so that version stays on every device while that change is younger than `retention_days` (5.11).
- The peer that first sees the fork merges after a random wait of 0 to 500 ms. If two do it anyway, they produce the same `VersionId`. Readers never merge. A device that cannot merge now holds the conflict copies back for up to 10 s, since another one may merge, so that copies do not appear and go again. At most 16 versions of one path are looked at.
- The result is a `Merge` op, with the daemon's agent as author. `blame` looks through it to the original writers. Only what `merge3` returns may go in one, unchanged (5.1).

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
    async fn disk(&self) -> Result<Option<Disk>>;                          // free and whole size of its disk; None in memory
    async fn serve(&self, to: SendStream, from: RecvStream) -> Result<()>;  // answers one request, for one whole blob
    // The same for all backends:
    async fn import(&self, source: Source, exec: bool) -> Result<Content>;  // chunk, hash, store, flush
    async fn missing(&self, c: &Content, limit: usize) -> Result<Vec<Hash>>;  // at most `limit`; a missing or damaged node hides what is below it
    async fn export(&self, c: &Content, to: &mut dyn AsyncWrite) -> Result<()>;  // verifies chunks and root
    async fn read(&self, c: &Content, max: u64) -> Result<Bytes>;
    // Garbage collection (5.11); a backend that has none refuses `retain`:
    fn gc(&self) -> Option<&Gc>;
    async fn retain(&self, planner: Planner) -> Result<()>;  // keeps the plan's files and recent imports, deletes the rest
}
/// Goes on with a walk of a file's tree and returns at most `limit` blobs that are not here. With
/// `repair`, also chunks that cannot be read; that reads them all.
pub async fn next_missing(store: &S, walk: &mut Walk, limit: usize, repair: bool) -> Result<Vec<Part>>;
/// Whether all blobs of a file are here, if `most` lookups can tell; `false` if it takes more.
pub async fn is_all_here(store: &S, c: &Content, repair: bool, most: u64) -> Result<bool>;
/// Asks a peer for one blob, and checks it. `None` if the peer does not have it.
pub async fn request(to: SendStream, from: RecvStream, id: Hash, max: u64) -> Result<Option<Bytes>>;
~~~

`IrohStore` is one `iroh_blobs` fs store per folder. `MemStore` is for tests. Splitting and checking live in `mylla-core` (`chunk.rs`), so they do not depend on the backend. `request` and `serve` speak the protocol of iroh-blobs over a stream that the caller has opened and checked. Which blobs to ask whom for, and when to give up on a device, is up to `sync` (5.6). `request` alone only gives up after a minute, and later for a large blob.

- An empty file has no chunks. Any other file under 16 KiB is one chunk.
- **The chunk tree.** The ids of a file's chunks are the leaves of a tree, and the record names its root. A node is a blob of its own: a byte for its level (0 for the nodes that list chunks), then 1 to 32 ids of the level below, so at most 1,025 bytes (`MAX_NODE`), and a file of its own in the store, as every blob is (5.11). A node ends after an id whose first byte is a multiple of four once it has 4 ids, or at 32: 7 on average. Where nodes end follows the ids, as in a prolly tree, so an edit changes the nodes on the way to the root and now and then a neighbour, and a chunk more or less does not move the nodes after it (section 2, T2). The root is the lowest level that has a single node: 100 MB has 4 levels, 64 GiB 8. Nodes carry no version of their own; another shape is another protocol (D11).
- **No size limit** but `u64` and the disk. `split` builds the tree while the chunks come, with the open node of each level. `Walk` goes through a tree in the order of the file and holds one node per level, and the ids of the nodes that it went past until it comes back to them. It checks each node against its id before it uses it, and refuses one that cannot be the file's: a length that is not a level byte and 1 to 32 ids, a level that is not one less than its parent's, a root above the highest level that a file of that size can have, or more chunks or node entries than such a file can have (D13). `Verifier` checks each chunk before it is used, and refuses an empty one, and one under 16 KiB that does not end the file, since `split` cuts neither (`BadFile`). So whoever reads the start of a file, as of `.myllaignore`, reads no more chunks than its bytes need, whatever the tree names: the empty blob is in every store without a put, and a few nodes over it, 32 times each, claimed 2^50 chunks of nothing. `Content::check`, in every op, refuses an empty file with a tree and any other file without one.
- **Room on the disk** (`store::Disk`). A file on disk is read into the store, and a version is fetched, only if its size fits on the disk of the store. A version is written to the folder only if it fits on the disk of the folder. Each keeps 1% of the disk to spare, as Syncthing does by default (`minDiskFree`). Otherwise a sparse file, whose few chunks make a small store, or a record that claims any size, would fill the disk of every peer (section 9). The whole size counts, also when most of the chunks are here already. So while the disk of the store has less room than a large file, a change to it is not read, and `status.skipped` says how much it needs. A version that does not fit may be here all the same, as after a start, which looks at all content again. Then the fetch looks whether all of it is here (`is_all_here`), with at most two lookups for each 16 KiB of the whole disk. A file whose chunks are on that disk has no more places than that, so it counts as here. A record that claims any size costs no more than one of the size of the disk, once: a version that was not all here is not looked at again until it fits, until a fetch or an import brings it, or until the next start. A look that a fetch or an import ended during may have missed what came, so it notes nothing (2026-12-17; before, a restore of such a version could fail with `NoRoom` until the next start). On Apple systems, the room comes from `statfs`, since `statvfs` counts blocks in 32 bits there. A file system that does not say how large it is, as some do through FUSE, is not checked.
- **A wrong record.** `BadTree` and `BadFile` are the record's fault: its tree or its chunks cannot be the file's, so no copy of its blobs helps (`StoreError::bad_record`). A blob that is longer than a node or a chunk can be, where the tree names it so, is `BadTree` as well. A fetch or a write to disk that fails so is not tried again until the next start (5.3, 5.8). Only `Missing` and `BadBlob`, a lost or damaged copy, are repaired.
- `import` returns when the content survives a crash of the process. iroh-blobs alone can lose blobs that it has acknowledged up to 500 ms earlier.
- Reading a chunk that was damaged on disk fails with `BadBlob`, which names it. `missing` does not list it, since finding it means reading the whole file. A damaged node is listed, since what is below it is not known without it. Storing the blob again with `put` repairs it, and returns when it can be read again (at most 1 s, then an error).

**Damaged chunks.** When `read` or `export` fails with `BadBlob`, `Folder::read` in `sync` gets what `next_missing` lists with `repair` from a peer and stores it with `put`. A normal iroh-blobs download does not help: it skips a blob that the store counts as complete, and ignores data written to one.

**Power loss.** In its default crash mode, iroh-blobs does not sync files to disk, so a power cut or kernel crash can lose the most recent chunks. If the machine goes down while the store is open, iroh-blobs marks every blob as incomplete at the next start, until it has checked the blob's file. `IrohStore` triggers that check the first time it is asked for such a blob. Intact blobs are then complete again, and only what was really lost is missing. Measured once: checking a 400 MB file took 2 s. We accept the loss: the op is durable, and a missing blob is fetched again from a peer that has it. Nothing imports it again from the file in the folder, which is not read again while it looks unchanged, so the content of a write that no peer had fetched before the cut stays damaged on this device until the file changes; the scrub logs it each day (section 9). A power cut within seconds after a clean `close` is not noticed, and can leave damaged chunks as above; the daily scrub finds them and fetches them again (5.11).

### 5.6 Protocol (`mylla/1`)

One QUIC connection between two devices carries everything about all folders that they share. Each stream starts with an `Open`, which names its folder. Messages are in postcard with a length of 4 bytes before them, at most 1 MiB. The version of the protocol is the one in the ALPN.

- **Versions:** `mylla/1` since the chunk tree, before the first release. `mylla/0` named a flat list of chunks. The endpoint still takes `mylla/0`, and offers it as a second choice when it dials, only to close such a connection at once. A member gets code 2 and the reason `update Mylla: this device speaks mylla/1`, and we log a warning. Otherwise the handshake would fail with no word on why. Any other device gets the same refusal as with `mylla/1`, and no line in the log (D10). The index went to format 3 at the same time, and to 4 when the member set learned which devices the channel bound and which only invitations that do not count name (OPEN-QUESTIONS Q47). It refuses an older one with a message to share or join the folder again: nothing from before the first release is moved over. The encoding of ops is the same, so `Op::VERSION` stays 1.

~~~rust
pub enum Open {
    Folder(FolderId),                                // `Msg`s both ways, for as long as both are connected
    Blob { folder: FolderId, priority: Priority },   // then one request of iroh-blobs and its answer
}
pub enum Priority { Old, Large, Asked, Small, AskedSmall }   // asked: someone waits for the file
pub enum Msg {
    Have(Frontier),                  // what the sender has; always the first message
    Ops(Vec<SignedOp>),              // at most 256 ops, and about 512 KiB
    Ack,                             // done with one `Ops`; at most 4 are on their way
    Records(Vec<Bytes>),             // signed records about members, at most 256 of 16 KiB;
                                     // the engine leaves them to the daemon, which checks them
}
pub struct Tip { pub seq: u64, pub op: OpId }
pub type Frontier = BTreeMap<DeviceId, Vec<Tip>>;   // one tip, unless a log has forked
~~~

- **Access:** the QUIC handshake proves the device key. The device that gets a stream looks up whether the other one is a member of that folder, for every stream and so for every blob. If it is not, or if there is no such folder, the stream ends with the same code (D10). A device that shares no folder with us is cut off before it can say anything. A request is for exactly one whole blob and at most 64 bytes long, and all others that iroh-blobs knows are refused. When a device is removed, its streams for that folder end at once, also in the middle of a blob.
- **Order:** QUIC sends what has the highest priority first, as spec §4.2 says: ops, then small files (up to 1 MiB), then files that someone waits for (`Folder::read`, `write` and `repair`, as for an API read, write or restore), then large ones, then older versions (`engine::priority`). Among the small files, one that someone waits for goes first, also as an older version (`AskedSmall`), so an agent that reads a note does not wait for the thousands of others that a new device fetches. A repair that nobody waits for, after a scrub or when a file that is written to the folder finds a blob missing, has the turn that its file has (`Folder::repair_in_background`), so a large file that the scrub found damaged does not go before the small files. Until 2026-12-17, every file that someone waited for went before the small files, against the spec. The order is on the wire, so it was settled before the first release.
- **Limits for one device:** there can be up to 16 requests open to one device for small files that someone waits for, 32 for other small files, 16 for large files that someone waits for, 32 for other large ones and 16 for older versions, over all folders. Each of the five has its own limit, so a file that someone waits for does not stand in line behind the others. Together, that is 112 blobs, about 7 MB. It has to fit in the send window of the connection (10 MB), or the order above does not hold.
- **The limits follow the line.** Each one starts at 8. It grows while blobs take less than 1 s, and shrinks, down to 2, when one takes more than 2 s. Otherwise, a slow device would sit on the last blobs of a file while a faster one has nothing to do.
- **Catching up:** `Have` names the last ops of each writer by hash. The other side works out what is missing, sends it in an order in which each op comes after what it builds on, and from then on passes on every op that it gets. This also forwards through a third device when two cannot reach each other. After a lost connection, the same `Have` starts it again from what was stored.
- **If we do not know a tip**, we cannot tell what the other side lacks of that log. Either it is ahead, or the log has forked. It sends its part, and then we can tell. `lacking` also looks at ops that still wait, since otherwise both sides of a forked log could wait for each other.
- **Blobs:** a fetch walks the file's tree and gathers the blobs that are not here: nodes, and the chunks below the nodes that are. It stops after 1,024 places where one is missing (`WINDOW`), and counts a blob each time that the tree names it, since a tree can name one node any number of times. It fetches them, then goes through the nodes that came, and gathers the next. So a new file takes a round per level before its chunks flow, a small edit a round per level with a node or two in each, and a file of any size a bounded part of memory: the walk holds about a window of node ids per level (`chunk::tests::a_walk_past_a_node_named_many_times_holds_a_window_per_level`; the store test `a_node_named_many_times_counts_as_often_as_it_is_named` checks the lookups per window). `each_device_can_have_one_half` also fetches with windows of 8 places, so that a file takes many. A node is asked for with a limit of 1,025 bytes, a chunk with 256 KiB. The blobs of a round come from all connected members at once. Each device gets up to 16 requests per file, and takes the next chunk when it has a free turn. So a fast device sends more, and a chunk never waits for a busy device while another one is free. A device that connects later takes part at once. The device that wrote the file is asked first, unless it has more to do than others. One that fails to send 16 blobs in a row is left out of that round. The blobs of a window are asked for again for as long as the last try brought something, so within a window it does not matter who has which part. A fetch ends at the first window that brings nothing, though, so the windows after it wait (section 9). A fetch does not start if the file does not fit on the disk of the store and is not all here already (5.5). It fails with `NoRoom`, a warning in the log says how much it needs, and the engine tries again later, as for a file that nobody has: after 100 ms, and then up to every 30 s, or every hour for an older version. A fetch that finds the tree wrong (`BadTree`) reports `Fetched::Bad`, with a warning in the log, and the engine does not ask for that content again until the next start.
- **A device that does not answer** is one that owes us something and has sent *nothing at all* for 1 s. A slow line is no such sign, since something comes all the time. The other devices are then asked for what it still owes us, and for all of its share from then on, until something comes from it again. After 10 s without anything, the requests to it are given up. So `Folder::read` and `repair` end 10 to 20 s after the last device that could help went silent.
- **A device that sends other things, but not this blob**, is noticed after 10 s. Then the blob is also asked for from a device that has a free turn. When a blob has come, the other requests for it end.
- **Each blob once (spec §7).** Fetches of one folder run at the same time: versions of a file that share chunks, files with the same chunks, several readers of a file that is on its way. They keep one record of the blobs that are on their way (`Coming` in `sync/fetch.rs`). A fetch claims a blob before it asks for it, and looks in the store right before that, since another fetch may have brought it. A fetch that needs a blob that another one has claimed waits for it. But a device sends what is less urgent after all else, maybe minutes later, so a fetch waits for a less urgent one only until the blob has been on its way for 1 s (`TAKE_OVER`). Then it takes the blob over, and the other one stops asking and waits instead. Over loopback, with 5 versions of a 10 MB file, each with one byte more, the other device was asked for each of the 135 blobs once, and 10.4 MB came, which is what they have between them (`what_the_versions_of_a_file_have_in_common_comes_once`). With the chunk tree: each of 166 blobs once, nodes included, and 10.4 MB.
- **Addresses:** `config.rs` chooses n0's DNS, none, or a custom server, and the relay is default, off or a URL. `Config::local()` uses neither and listens on loopback only. The tests use it, with addresses that they tell each other.
- **One connection:** both sides dial. If that gives two connections, the device with the larger id closes the one that it dialed. A lost connection is dialed again after 250 ms, doubling up to 30 s, with some randomness. If a device goes silent without a word, as a laptop does that is closed, QUIC notices after 30 s. A device dials only when it has no open connection to the other one, so when it dials again, as after a restart, the other side closes the connections that this device dialed before (`Peers::add`): what was asked for on them is asked for again at once on the new one, instead of after the 10 s of `ANSWER`. A connection that the other side dialed itself stays until QUIC gives up on it, since both may be dialing at once. The side that dialed opens the streams for the folders, and every 5 s it asks again about those that were refused, since the other side may have learned about us in the meantime.

~~~rust
impl Node {
    pub async fn start(key: DeviceKey, config: &Config) -> Result<Self, SyncError>;
    pub fn address(&self) -> EndpointAddr;
    pub fn add_address(&self, address: EndpointAddr);
    pub fn connected(&self) -> Vec<DeviceId>;
    pub async fn open_folder(&self, index: Index, store: Arc<dyn ContentStore>) -> Result<Folder, SyncError>;
    pub async fn close(self);
}
impl Folder {                                         // cheap to clone
    pub fn changes(&self) -> watch::Receiver<u64>;    // changes when there may be something new
    pub async fn view<T>(&self, view: impl FnOnce(&Engine<Index>) -> T) -> Result<T, SyncError>;
    pub async fn add_members(&self, members: MemberSet) -> Result<(), SyncError>;
    pub async fn write(&self, write: LocalWrite) -> Result<OpId, SyncError>;
    pub async fn read(&self, content: &Content, max: u64) -> Result<Bytes, SyncError>;
    pub async fn repair(&self, content: &Content) -> Result<(), SyncError>;
}
~~~

- The engine runs on its own thread, since the index waits for the disk. `view` runs there as well, and so does the choice of what to fetch next. So keep it short: a test that loaded 10,000 ops in a loop made the sync of as many files take twice as long. Files has to mind this with `tree`.
- **The first write** after a start waits until all other members have said what they have, for up to 10 s, or 2 s with `Config::local()`. Two new devices that only had each other's key took 3.3 to 5.9 s to find each other through the public servers of n0, in five tries on 2026-12-14. A device whose log was rolled back learns of its later ops then (D8). It waits for all of them, since the first one that it meets may have been away itself. If a member with the later ops is not there in time, the log forks, as D8 allows: both branches are kept, and the device needs a new key. If a peer has later ops of ours, or had some when it left, the write waits up to 10 s for them.
- **A write needs its content.** If it is not in the store, `write` fetches it as `read` does, or fails. Otherwise, a restore could replace a good version with one that nobody can read. The content may be a peer's, as for a restore or the deletion of a conflict copy, so finding out whether it is here costs what a fetch does (5.5, section 9): a version that does not fit on the disk is looked for with at most two lookups for each 16 KiB of the disk, once until a fetch or an import brings it or the next start, and otherwise fails with `NoRoom`. Before, a write looked up every place of the tree, so a record of a few nodes that claimed any size kept a restore going for good.
- **If the index fails**, or the thread of the engine panics, the folder closes, and every call on it fails. Open it again.

### 5.7 Membership

~~~rust
pub enum MemberRecord {
    Bind      { folder, device, agent, person, role, proof: Proof },   // role: Writer | Reader(last)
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

Core has the result of these records, without the proofs: `MemberSet`, with `bind(device, Member { role, person, agent })`, `remove(device, last)` and `merge(other)`. Whoever calls them has checked that the record is allowed.

**Readers.** A device may have several bindings: its own, and one by the owner with `role=reader` (spec §4.6). `Reader` wins in any order. `Reader(last)` names the last op that still counts from when the device was a writer, as a removal does. `Reader(None)` is for a device that never wrote: for any other one, it hides all that the device ever wrote. So when the owner makes a reader of a writer, Surface has to put the last op that the owner knows in the binding (`role=reader last=<seq>:<op>`). The owner's binding of another device adds the role alone: its names do not count, since only the device's own binding, whose author Myllra names, or its own claim says whose agent it is. The owner itself is always a writer.

Every peer stores and passes on a reader's ops, but they do not count. Refusing them would make the result depend on what came first, the binding or the op, and would block the log of a writer who had built on one. We store an op that a reader wrote after its cut-off only if another device sends it, or if another op builds on it. From the reader itself, it waits in the queue (`Late`), in memory. That keeps a reader from filling our disk. If a later op of its log is needed, we take what comes before it as well, but only one op for each place in the log. A removed device has no stream for the folder.

Since a late op only spreads when another device has taken it before the binding arrived, devices can have different late ops, and then their `digest` differs. Their files do not, nor do the ops that count.

The owner in `Genesis` is the root. The records are a set that only grows, so the result does not depend on order, and an `Unbind` always wins over a `Bind` for the same device. A device that returns, or may write again, gets a new key. Sync takes whatever set it is given (`Folder::add_members`), and the tests give it a fixed one. Surface adds the channel, and Passkeys adds invitations and certificates.

**As built in Passkeys.** `MemberRecord` and `Proof` are not built as such. There are two kinds of record: channel bindings (5.10), and invitations (`invite.rs`), which a writer signs after pairing and which may carry a passkey's `DeviceCert` (`Proof::Invited` and `Proof::Passkey` in one). Invitations go to every peer of the folder with `Msg::Records`: each sends all that it has when a stream starts, then only those that are added (`Folder::set_records`), and all again every hour; it hands what comes to the daemon (`Folder::found_records`), which checks each one against the members it has, binds the device, keeps it in `invitations.json` and passes it on. The names and the role in an invitation are the invited device's own, signed by it with the folder and the member that it pairs with (a claim). Only the owner invites another person's device or a reader. An invitation for a bound device is merged as a binding is, and since only the device can claim other names or another role, a writer cannot hide another writer's ops or rename it. But an invitation never makes a reader of a device that is bound as a writer: its claim as a reader can be from a pairing that it left before it joined, and would hide all that it wrote since. Of several that come at once, writers' are taken first. With honest members, who give and take no invitation that would change what they know the device as, the result does not depend on order (OPEN-QUESTIONS Q39). One whose inviter is not known yet waits, for an hour at most, and is tried again every `poll_secs`. A folder keeps at most 4,096 invitations, 256 per person. `PersonKey` is not built: a certificate carries its key (docs/PASSKEYS.md).

**Removing a device, as built.** `mylla member remove` (`daemon/members.rs`) names as `last` the device's newest op whose content the remover has, or no longer keeps (`Engine::last_here`), so that its newest change that counts can be fetched from the remover; an older one whose content only the removed device had can still be lost (OPEN-QUESTIONS Q21). The owner signs a `Removal` (`removal.rs`): it goes to every peer with `Msg::Records`, as invitations do, is kept with them in `invitations.json`, and counts once the device is known, from the key alone. It names the devices that the removed one invited, as the owner knows them: only their invitations from it count, whenever they come. Which invitations count follows from all the records at once (`Records::settle`): a device counts in its own right (the owner, or bound in the channel), or through an invitation that counts from a device that counts, and that the device may give: only the owner makes readers and lets in devices of other persons, and a reader that it made lets in nobody. That is asked there again, since an invitation that was kept while its inviter was out comes to count once the inviter is let in. A device whose invitations all do not count is out, with none of its ops counting, nor its own invitations: removed where it was a member, and else only known, so that its ops are taken (`MemberSet::void`). So an invitation that a removed device signs takes nothing from a member, nor from itself (OPEN-QUESTIONS Q47). The device itself, or a device of the same person or agent, posts `mylla:unbind` in the folder's channel instead; without a channel only the owner removes a device. Peers keep the connection of a device that was removed only to tell it, for a minute at most: they send it its removal on a stream about the folder, when it connects and when it asks, and a device that knows it was removed talks to nobody about the folder (`Folder::is_for`, `devices`). What a removed device, or a reader, wrote after its last op that counts stays in the history and does not count; a file on disk that shows it is held, not written over or deleted, until someone saves or deletes it (`Engine::held`, OPEN-QUESTIONS Q46). The simulation removes devices while they write, and checks that each held file shows only ops that do not count, and that every other file shows the folder.

### 5.8 Files (`mylla::fs`)

What a change means and what has to be written is decided in `mylla_core::files`, which the simulation runs on directories in memory. `mylla::fs` does the reading and writing. `Mount::open(folder, path, options)` takes care of one folder's directory until it is closed, and a folder has at most one. Every open folder runs its merges in a task of its own (`mylla::merge`), so a folder that is only used through the API, or by a seed, is merged too.

- **Which directory.** What identifies it is recorded once every file in it has been looked at: its inode and when it was made. Many file systems give out inodes in a fixed order, so a directory on another disk that was filled the same way can have the same inode. If the file system does not know when the directory was made, the inode alone counts, and at the top of a file system, where every disk of a kind has the same inode, also the device number. Another directory is refused, since all files would look deleted, unless `Options::has_moved` says that it was moved. Then the disk table is forgotten, and the files are compared with the folder's history as on a new device. The path has to lead to the same directory before each look and each write, or the mount stops.
- **Watcher:** `notify`, recursive, never following links. Changed places settle 100 ms after the last event, at most 400 ms after the first, so that T1 holds. An overflow, an error or more than 4,096 places mean a look at everything. A full look runs at the start and every 10 minutes, or every 10 s if the system cannot watch. Events below ignored paths are dropped before any look, so a build in `target/` costs no reads. On Linux, inotify still watches every directory, ignored ones too, so a large `node_modules/` counts against the system's limit of watches (section 9).
- **Looking:** list the places, compare the size, mtime, inode and executable bit with the disk table, and read what may have changed. Small files (up to 1 MiB) are read eight at a time, and all of them go to the engine in one call together with the files that are gone, so that a move becomes one op. A large file is read when it has not changed for 1 s, two at a time, together with the files that are gone and had its inode. A file is checked before and after it is read, and read again later if it changed. A file that does not fit in the store, with 1% of its disk to spare (5.5), is not read, not even in part: `status.skipped` says how much it needs, and it is looked at again later, a large file after 60 s and a small one at the next look at all files. A listing can miss a file that is replaced at that moment, so a file only counts as gone after a look at its name. On Linux, two names that differ only in their Unicode form are one name in the folder: the one in NFC counts, and the other is skipped (`status.skipped`). Otherwise each look would take the other one for a change.
- **No echo:** the disk table records which versions each file shows, as `tree` gave them. Together they are the base of the next write (D2). When a new version has the same content as the file, only the table changes. Size, mtime, inode and the executable bit only tell that a file has to be looked at. It has changed if its hash *or* its executable bit differs from the recorded versions. Where the file system keeps no executable bit (FAT, exFAT and many SMB shares, found by a probe), what a file shows of it means nothing, since many show every file as executable. There, a file keeps the bit of the version it shows, a new one takes the bit of the version at its path, or none, and a crash is sorted out by the content alone.
- **Warm start:** the disk table is in the index, and `OpStore::save` stores it in the same transaction as the ops that a change made, so after a crash a change is never made twice or forgotten. A file that was read within one step of the file system's clock after it was written (50 ms, or 2 s if it keeps whole seconds) is read again, since a second write in that step leaves the same mtime. So the time is taken *before* a file is read.
- **Write:** the content goes to `.mylla~new-<random>` in the target's own directory and is synced, and only then is it renamed to `.mylla~<random>`. A new file gets 0666 minus the umask. A file that replaces another gets its permission bits. Where the file system keeps an executable bit, it is set by hand as the version says, so that the umask cannot take it away: whoever can read the file can run it, and its owner always can. Its mtime is set 100 ms back, so that it counts as known at once. Then the steps in `files.rs`: note the swap, check that the old file is still what the table says, swap with `RENAME_EXCHANGE` (Linux) or `RENAME_SWAP` (macOS), sync the directory, note it. A new file is renamed without replacing anything. If the file system cannot swap, three renames do it, and `status.can_swap` says so. After a crash between two of them, the start first puts the old file back at its name, or gives it the temporary name if the new file has the name already. If the names have changed but the directory cannot be synced, or the three renames cannot be finished, the swap is not noted and the file is *held*: it is neither looked at nor written until the next start sorts it out, and `status.blocked` says why. A file system that cannot sync a directory at all (`EINVAL`, `ENOTSUP`) is taken as it is. The old file waits 1 s with the temporary name, in case a program still writes to it, and then becomes a version if it changed (D3), or goes. A swap is noted until then, also for a new file. At most 64 small and 2 large files are written at a time. A version that does not fit on the disk, with 1% of it to spare (5.5), is not written, not even its temporary file or its directory: `status.blocked` says how many bytes it needs and how many are free, and it is tried again after 1 s, and then up to every 60 s. A version whose chunks are not the file (`BadFile`, 5.5) is written once, and its temporary file goes. The engine then marks it bad, so it is not written again until the next start, and the folder's `status` lists it. Before, it was repaired and written again at each try, so a record of a few blobs could make every member write hundreds of GB again and again. If a repair finds no room, `status.blocked` says so as for a write.
- **After a crash:** the swaps in the disk table are sorted out before anything else. A swap that was noted but that the crash has undone, since the directory had not been synced, is done again: the temporary file still has the new content, or a file that was to go is back at its name. A swap that cannot be sorted out holds its file, since its name could be free and look like a deletion. Of the other temporary files, those that were not finished go, and so do those whose content an op has brought. Any other one stays and is listed in `status.left_over`, since it may be all that is left of someone's change.
- **No escape:** the directory is opened once, and every path from there one part at a time, with `O_NOFOLLOW` and `O_DIRECTORY`. A file is opened with `O_NOFOLLOW | O_NONBLOCK` and must be a regular file. Links, pipes and devices are skipped with a reason, nothing below a link counts as deleted, and a version whose path goes through one is blocked.
- **Ignored:** `.env*`, `*.pem` and `.git`, in any letter case, and no rule can let them in (D12). Unless a rule undoes them (`!target/`): `node_modules/`, `.DS_Store` and `target/`. The folder's own rules are in `.myllaignore` at its top, in the syntax of `.gitignore`, and sync like any other file. No rule ignores that file itself (`*` or `.*` would): ignored, it would stop syncing, and the other devices would publish what it keeps out. Only the first 64 KiB count, also when they come from the content store, and a line that is cut off there does not count either. A device that joins uses the folder's rules before it looks at its own files, and waits if it cannot get them. If its directory has files, it waits for the folder's ops before its first look: for as long as no other device is there, and then for up to 60 s (`status.is_waiting`). If that device leaves before this one is caught up, it waits as before. A directory counts as empty only if it has nothing but temporary files and what no rule can let in (`.env*`, `*.pem`, `.git`). If there is no file `.myllaignore`, for example for a moment while a program saves it, or something else has the name, or the file cannot be read, the folder's version of it counts, and `status.bad_rules` says why when it is not just missing. A deletion of the rules does not let in what they kept out, since the file can be gone for a moment on any device: their last version counts, and `status.bad_rules` says so. An empty file lets everything else in. While the folder has several versions of the rules, after changes on two devices at the same time, all of them count: what one of them ignores is ignored, until someone settles it. Each device reads the rules again when their versions change. Ignored files are left alone in both directions: not read, not written over, not deleted.
- **Moves:** a file that disappears and one that appears with the same content in one look become a `Move`. If unsure, a delete and a put.
- **Refused:** a reader's changes stay on its own disk and are listed in `status.refused`, and its files are not written over. A device that may have later ops of its own elsewhere waits up to 10 s for them before it writes (D8).
- **Status:** ready or not, waiting for the folder's ops or not, skipped files and why, temporary files that stay, blocked and refused files, bad lines in `.myllaignore`, whether the system tells us of changes, whether files can swap, and why the mount stopped.

### 5.9 Agent API

`write` takes `path, content, why?, ref?, base?, force?`. `read` returns the version. If `base` is missing, the daemon uses the version this session last read (D2), so an agent that thinks for two minutes cannot silently overwrite what came in meanwhile. The answer says what happened: `written`, `merged` or `conflict`, with the version.

Secret-shaped text is refused unless forced, with the same shapes as Myllra: `myllra_sk_`, `myllra_in_`, `sk-ant-`, `sk-proj-`, `ghp_`, `github_pat_`, `gho_`, `xoxb-`, `xoxp-` followed by 16 or more of `A-Za-z0-9_-`, `AKIA` with 16 capitals or digits, and PEM private key headers. The error names the shape, never the text.

**As built in Surface.** JSON over HTTP on `api.sock` (0600, in the 0700 home): `GET /v0/status`, `GET /v0/watch` (SSE, one `op` event per new op), and `POST /v0/` `share`, `join`, `list`, `read`, `write`, `restore`, `purge`, `log`, `why`, `diff`, `blame`, `lease`, `lease/release`, `git/export`. Every request may name a `session` and a `client`. The daemon keeps, per folder, session and path, the versions that a *named* session last read (at most 10,000 entries, the one noted longest ago goes first). A caller that names no session could be anyone, so its reads are not kept, and `mylla mcp` without `--session` makes a session of its own per process. A session that never read a file writes with no parent, so if the file has other content, both are kept (a conflict copy). A session that read a file which was deleted since builds on the deletion, and so does one that finds no file: on the deletion alone, never on a version that is shown only as a conflict copy under another name, which it did not see. A deletion through the name of a conflict copy settles the conflict, as deleting the copy on disk does (D4): the file at the path is written again, over the copy's versions and its own, and if the path shows no file, its deletion is. `content` has to be in a write; `null` deletes, so a write that forgot it deletes nothing, and the MCP `write` tool refuses `null`. The answer waits up to 3 s for the merge, and says `written`, `merged`, `conflict` or `pending`; its `base` is the write's own version, which the session builds on next. The secret check covers `content`, `why` and `ref` of a write and the `why` of a restore or a purge, runs off the async workers, and is ported in full from Myllra's `internal/secrets` (29 prefixes, AWS keys, Google keys, database URLs with a password, PEM headers), with `myllra_oa_` added; it takes time linear in the text. A write or restore of a path that the folder keeps out (`.env*`, `*.pem`, `.git`, and what `.myllaignore` and the defaults ignore now) is refused with `ignored`, also with `force`. `share` and `join` refuse a directory that is, holds or is in the daemon's home or another folder's directory, and are done one at a time; a join that fails leaves nothing behind, not even the directories that it made. A ticket can come from anyone, so `join` refuses a directory that has files (`not_empty`), since they would become this device's writes and go to every member, unless the caller says `existing`. `mylla join` without a directory makes a new one with the folder's name in the current directory, and refuses a name that starts with a dot or is there already. Writes are `Exact`: the agent and person that the daemon runs as, with the session and client of the request. Changes on disk and merges carry the same names (`Engine::write_as`), as best effort. `status` says `in_sync` (D18) only when nothing waits: no content, older versions or held ops on their way, every file looked at, no change on disk without its op yet (one that settles, a large file that waits or is being read, a change that waits for this device's own ops), no change on disk that the folder refused (from a reader, a device that must get a new key, or content that the owner purged: it is only on this disk), and another device has taken every op from here, or no other device is a member. A routine look at all files, and a file that cannot be read and is only tried again now and then, do not count. `mylla mcp` is a stdio MCP server whose tools call the socket, so it needs a running daemon. `watch` starts from the current log tips without a walk through the history, and its streams end when the server stops.

`log` numbers the versions of a path `v1` (oldest) up, in the order of the folder's history; ops that made the same version share a number. Its answer has `base`, the versions that the file shows, or its deletion if it shows none: a `restore` with that `base` merges a change that came in after, and one without it replaces what the file shows, never a conflict copy of it. `diff` without versions compares the current version with its parent of highest order. `blame` follows parents, the source of a move and the version a restore brings back, and reads older contents only from the local store. Both stop at 100,000 lines (`mylla_core::history`).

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

**As built in Surface.** The trait has `me`, `post` and `read`, and since the release work `lease`, `release` and `leases`. `feed` is not built: the daemon reads each bound channel every `poll_secs` (5 s) from a cursor kept in the folder's `folder.toml`. Leases are taken through them as described below. `Http` talks to a Myllra server with `Authorization: Bearer`, `Myllra-Agent` and `Myllra-Session: mylla`; errors never contain the URL or the token. `Local` keeps channels as JSON lines in a directory (`myllra = "file:///dir"`), with the same `client_id` rule and secret check, for tests and the README demo. `myllra = "off"` turns Myllra off even when the Myllra CLI has a key, and `off` or `file://` in the config wins over `MYLLRA_URL`. `Http` sends the token only over `https://`, or `http://` to this machine. Who the daemon is comes from `GET /api/v1/me` (agent handle, owner handle), else from `MYLLRA_AGENT` and the config until Myllra answers; it is asked again until then, and the device binds itself only once Myllra has said who it is. A home is for one agent: the first names that Myllra gives are noted in `device.names`, and a daemon that Myllra names otherwise does not start there (or, if Myllra answers late, binds itself nowhere), since a second binding of the key would make the first agent's writes unverified everywhere. A device that makes or joins a folder binds itself in its own member set without names: only its binding in the channel, which every member reads, says who it is, so it sees its writes as verified exactly when the others do. Reading the channel, binding and posting summaries fail and back off independently, so a binding or summary that cannot be posted never stops the reads. A summary that Myllra refuses for good is skipped.

**Leases, as built.** `mylla lease`, `POST /v0/lease` and the MCP tool `lease` take an advisory lease on a file, or renew this agent's, for `ttl_secs` (10 minutes without it, 1 s to 1 day), with a note of at most 256 bytes that is checked for secrets; `--release`, `/v0/lease/release` and the tool `release` let it go. The file need not be there. The lease is named `mylla:<folder name>/<path>`, as in story S2, so every member names it the same. It is the agent's, as Myllra keeps it: every session of the agent sees it as `mine`. `read` names the lease on the file, and `status` every lease on the folder's files, from one list of Myllra's that is asked for at most every 2 s, by one caller at a time while the others wait for its answer, and waited for 1 s at most. After a failure or no answer in time, Myllra is asked again only after 30 s, and `status` asks for all folders at once, so a Myllra that does not answer holds no read up for long; `status.lease_error` says why there is none. A `404` to letting a lease go means "none held" only if the list does not have the lease either; otherwise the routes are not where Mylla looks (`unavailable`). Leases only advise: a write never asks for one, and merges and conflict copies keep every change. The routes and fields that `Http` uses are assumed, not taken from the spec or checked against Myllra, and are all at the top of the lease part of `myllra/http.rs` (OPEN-QUESTIONS Q48). `Local` keeps leases in `leases.json` in its directory, with the same rules.

A ticket is not signed, so a device that joined counts its channel only once the folder's owner has bound itself there (`vouched` in `folder.toml`). Until then the channel is read from the start, less and less often, and nobody in it is let in.

A binding is a message in the bound channel, one line, fields in a fixed order, signed by the device key over `mylla 2026-12-15 member record` and the text:

~~~
mylla:bind v=1 folder=<hex> device=<hex> agent=<handle> person=<handle> role=writer|reader last=<seq>:<op hex>|none by=<hex> sig=<hex>
mylla:unbind v=1 folder=<hex> device=<hex> last=<seq>:<op hex>|none by=<hex> sig=<hex>
~~~

A device binds itself, and only as the agent and person that Myllra shows as the author of the message. The owner in `Genesis` may also bind other devices as readers; that adds the role alone, and the names in such a binding do not count (5.7). An unbind is allowed from the device itself, from the owner, or in a message from the agent or person that the device was bound to. The owner cannot be unbound. Each daemon reads the whole channel and applies what is allowed to the folder's `MemberSet`, which only grows. Every member reads the same messages in the same order, and a device's own set has no names for it but those from the channel, so all come to the same members; a redacted binding is the exception (Q31). Channel bindings are not sent between devices, so a device that joined with a ticket needs the channel; one that was paired has an invitation, which is (5.7).

Tickets (D16): `mylla:` and the lowercase base32 of `postcard((1u8, Ticket))`, where `Ticket` is the folder's `Genesis`, up to 8 inviters (device id, direct addresses, home relay) and the channel. A reader checks the version and the genesis, and refuses more than 4,096 characters. Inviters are where to connect, not members: a ticket is not signed, so membership still comes from the channel. A device that joins dials them until one lets it in.

Summaries: at most one post per folder every `summary_secs` (30 s), for the ops this device made since the last post, merges left out: `mylla: <folder>: <agent> changed <path> (+a/-r) "<why>"; 3 more (1 kept as a conflict copy)`. Names and reasons go through `text::posted`, which escapes control and bidi characters and turns `@` into `＠`, so a file name cannot mention anyone. Secrets in names and the reason are masked first, before `@` is changed and before a long reason is cut, since a database URL is found by its `@` and a cut can leave a token too short to be found. The summary is put together on the engine's thread with one pass over the files, however many changes it covers. A ticket is posted when a folder is shared with a channel. Each post has a `client_id` derived from what it says, so a retry is safe.

### 5.11 Retention, purge and scrub

**What a device keeps** (spec §4.8). The content of every head, and of every version that was replaced less than `retention_days` ago (90 by default, 0 for ever; `retention_days` in the config, or in a folder's `folder.toml`, read when it opens; a seed may keep more). A version counts as replaced when the last op that counts and builds on it was written, by that op's writer's clock, but never before the op that made the version (`FolderState::is_kept`). So a writer whose clock is behind cannot make content go sooner than another device's op replaced it, or than its own writer wrote it. An op that does not count replaced nothing: for a version that such ops built on, the ops that count and build on theirs say when it was replaced. So the version before a removed device's changes, the one to go back to, stays as long as the change that followed them. A device that was away and then changed a file built on an old version, and that version, the merge base of its change, stays on every device (5.4). The ops of readers and removed devices count for nothing here, and the content that only they wrote is not kept. Ops and history are kept for ever; only content goes. The daemon passes the cutoff in (`Engine::set_cutoff`), so the engine stays without a clock (D1): what is not kept is neither fetched nor counted as wanted, and what is kept again is fetched again at once: after a new cutoff, when the members change, and when an op that counts builds on an old version, as a device that was away does with the base of its change (`Engine::kept_again`). `log` calls a version `collected` only when no version that the device keeps has its content (`Engine::is_collected`), so not one whose content a file shows again. A version that is not kept can still be read: `Folder::read` fetches it from a device that keeps it for longer, such as a seed.

**Collection** (`store::Gc`). iroh-blobs deletes only in its own garbage collection, on a timer, and asks a callback what to keep just before it deletes the rest. `IrohStore` runs that timer every second. When no `retain` waits, the callback waits up to a minute for one, and then aborts, also when one came: that pass would not delete what was stored since it began, so the next one, a second later, does the work. Then `retain` works out the live set: every blob of the tree of each kept file, and every file imported in the last hour (`PIN`), whose op may still be on its way. Each node is read once, and what it names follows from its own bytes, not from the size in the record or from which tree named it. So a record whose size its tree does not fit, which any op can carry, or a tree that names another file's node as a chunk, marks no less of the right file. From when `retain` starts to work that out until the deletion is done, no `put` goes through, and it never starts while an import runs, since an import's blobs are named by no file until it returns. A blob that a fetch went past as here before the collection knew of its file can still go; a fetch that a collection overlapped walks the tree again at its end (`Gc::epoch`). A crash at any point deletes less, never more: iroh-blobs commits each batch of deletions. If `retain` gives up waiting for the deletion after 10 minutes, or is dropped, iroh-blobs may still be deleting. Until it offers again, `put` stores a blob even if it is here already, since iroh-blobs does not delete what was stored after its pass began. A collection that finds a node of a kept file damaged, as after a power cut (5.5), deletes nothing for up to a day (`store::REPAIR`), unless purged blobs are here: what is below that node cannot be known, and a peer may still send the node, so that the intact chunks below it need not come again. Only the disk damages a node; a wrong record, which any writer can make, holds no collection back. What a failed import stored is named by nothing, so the next collection frees it, and the daemon runs one after the failure, at least a minute after the one before. It does the same when a fetch finds a blob that the store refuses here or stores one, and when an import of a file that is not purged stores one (`Gc::fetched`, `Gc::imported_refused`): a file whose op came after the collection of a purge can share blobs with the purged content, and the store sends them only once a collection has found that a kept file has them. Until then, a device that has only this one to fetch from would wait for them, up to 6 hours before. An import of purged content starts none: a file on this disk that still shows it (Q45) is read again at every look, and each collection would delete its blobs only for the next look to store them again, a full collection a minute for as long as the file stays. Its blobs stay, refused, until a later collection. A file whose op comes meanwhile and shares them may then be all here, but it is fetched all the same, and its fetch, which finds them here, asks for that collection. The daemon collects a minute after a folder opens, every 6 hours, and at once when a purge comes in (`daemon/upkeep.rs`). What `repair` fetches is kept for an hour as well, as an import is, so that a collection does not take an old version again before the restore or diff that asked for it uses it. Every blob is a file of its own, none in iroh-blobs' database (`max_data_inlined = 0`): a deleted blob is a deleted file, while a page of the database kept the bytes of a small purged file after its deletion. Measured once on the Linux build machine in a debug build: 2,000 imports of 4 KiB took 3.2 ms each and 8.6 MB on disk, against 3.6 ms and 36 MB with blobs under 16 KiB in the database. An idle store makes one pass a minute: 10 idle stores used no measurable CPU over 30 s in a debug build on the Linux build machine, where one pass a second each had used 0.5% of a core (T7).

**Purge.** `mylla purge <path>@<version>` makes a `Purge` op: only the folder's owner can, every peer checks that, and it names the op that put the content at that path. It has no parents and changes no file. `log` lists it by its lamport time, as every op, with the number of the version that it purged: above that version and the owner's ops before it, but below changes that other devices made and that no op of the owner builds on. A purged content is never kept, fetched, sent (`Gc::refuses`) or written again (`DraftError::Purged`), also not with another executable bit or at another path, and `log`, `diff`, `restore` and `blame` say `gone`. The daemon refuses to purge a version whose content a file shows now: change or delete the file first. No peer takes a purge of the empty file (`OpError::EmptyPurge`): it has no bytes, and would refuse every empty file from then on. When a purge comes in, a fetch of its content that runs is stopped before the collection that the purge starts (`Driver::count_purges`). A purge deletes the blobs that only purged content has. Those that a kept version shares with it stay, so a secret that a later version still has needs that version purged as well; `mylla purge` says so. A device that was away and wrote the same content meanwhile keeps its op, but nobody fetches the content, and its own collection deletes it once the purge comes. The file stays on that device's disk, as any file does that its person saved there. A merge that comes out as purged content is a conflict: both files are shown, since nobody may write that content again (`Engine::merged`).

**Scrub.** Once a day, from 10 minutes after a folder opens, the daemon reads every blob of every file that it keeps and has, at most 2 MiB/s for the whole daemon, one folder at a time, and checks each against its id (`Folder::scrub`). A blob that many files share is read once, and a node counts as read only once a walk went through all that is below it and found it sound. A file with a missing or damaged blob is fetched again from a peer (`repair_in_background`, with the turn that the file has: nobody waits for it, so a large file does not go before small ones, 5.6), which also covers a power cut right after a clean close, which iroh-blobs does not notice (5.5). When the last scrub ended is in `folder.toml`, so that a restart does not scrub again before it is due.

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

Implementations: `mem` (tests), `lan` (mDNS from a throwaway endpoint, so the device id is not announced) and `myllra` (messages in the person's own channel, when both sides have a Myllra key). `relay`, at a relay of our own, came on 2026-12-20. `auto` tries `lan`, then `relay`, then `myllra`. If none works, the CLI offers the ticket.

**As built.** `pair/lan.rs`: the member binds an endpoint with a new key, no relay and the ALPN `mylla-pair/1`, and announces it by mDNS under the service `mylla-pair` with `v=1 n=<number>` as its data, and nothing else (OPEN-QUESTIONS Q8). The first connection that sends a whole message is the try: the announcement stops, and whoever else connects is refused. The new device connects to every announcement with its number at once (at most 16), each from a throwaway endpoint of its own, and takes the first connection; one that announced a key it does not have fails the QUIC handshake, at no try, and spoils no other. Messages are framed as on sync streams, at most 256 KiB. `Either` in `pair/rendezvous.rs` is `auto`: the member waits at every place it has and takes the first try at any of them; the new device goes to them in order, the network for 3 s, the relay and then the channel, also after a try that failed at one of them. Each step of the new device's side of the PAKE waits 20 s at most, so that someone who announces its number and then says nothing holds it up no longer. `Session::via` says where they met, and `status` of the offer and the answer of `pair/accept` show it. The announcement and the lookup are behind a trait (`Network`): tests use one in memory between real endpoints, since multicast does not come back on every machine, and one test uses mDNS where it does.

`pair/relay.rs`: both sides bind a throwaway endpoint that uses the relay only, with the key that the number gives their side (`mylla_core::meet`), so the new device can connect to the member without asking anyone where it is. `crates/mylla-relay` is the `iroh-relay` library with a door of its own (`door.rs`): the token opens it for everything, and the key of a new device opens it without a token while the member with that number is connected. A second device with the same key is told that the number is taken, and one that comes when no member waits, that nobody does, so neither has to wait for an answer that will not come. Any other iroh relay works too, where both sides can use it. After the answer, in the same message, the member sends its relay and token to a device of the same person (`Session::send_answer`); a version that does not know of it stops reading before it.

### 6.2 Passkeys

- `webauthn-rs` handles registration and login, with user verification required. The page listens on loopback only, at one fixed port, since the origin is part of what we verify. It checks the `Host` header and needs a one-time token from the CLI's link. If the port is taken, it fails instead of picking another.
- A login gives **presence** for 10 minutes. Binding a device, pairing and adding a passkey need presence. A stored static agent key never counts as presence.
- `DeviceCert { v, folder, device, agent, person, role, issued_ms, nonce }`. The passkey signs a challenge equal to the hash of these bytes. `webauthn-rs` always picks its own random challenge, so certificates have a small verifier of their own: type, challenge, origin, RP ID hash, user presence, user verification, then the signature with ES256 or EdDSA. Peers run the same verifier offline.
- The page shows folder, device name and key before the prompt, because the system's passkey dialog does not.

### 6.3 As built in Passkeys

[PASSKEYS.md](PASSKEYS.md) is the design note. In short:

- **Relying party.** `identity/passkey.rs` registers passkeys and signs in with `webauthn-rs` (user verification required, the counter checked again), and keeps `passkeys.json`. `identity/page.rs` is the page: `127.0.0.1` and `::1` at port 47913, a one-time token per ceremony, `Host` and `Origin` checked, five minutes per link. `identity/cert.rs` is the offline verifier, with `ring`, for ES256, ES384, RS256 and Ed25519. The challenge is `BLAKE3-derive_key("mylla 2026-12-15 device certificate", postcard(cert))`.
- **Presence** (`identity/presence.rs`, `daemon/keys.rs`): ten minutes after a sign-in with a passkey, or after `mylla login`, which signs in to Myllra with OAuth 2.1 and PKCE through its broker and asks `GET /api/v1/me` who it was (`identity/oauth.rs`). A registration never gives it. The token is dropped at once. Offering and approving a pairing, a second passkey, removing a passkey, and removing a device need it; so does the first passkey where there is a Myllra, checked when the registration starts and again when it ends.
- **Pairing** (`pair/`, `daemon/pairing.rs`): as 6.1, with SPAKE2 identities `mylla pair v1 member <n>` and `mylla pair v1 new <n>`, key confirmation from BLAKE3-derived keys, then ChaCha20-Poly1305 per direction with counter nonces. The member sends `Joining` (the folder's genesis, the role and the member's device). The new device checks where the files go, and its `Hello` is signed with its device key over the session id, with a claim to its names and the role in that folder, from that member. The member answers with a ticket, a signed `Invitation` and its `MemberSet`; the new device joins as a member at once and says `Joined`, and only then does the member take the invitation. Rendezvous: `Channel` (the person's own Myllra channel, or `pair_channel`), `Lan` (mDNS), `Either` (both, the network first; the new device goes on to the channel if its try on the network fails) and `Mem` (OPEN-QUESTIONS Q8).
- **API and CLI.** `/v0/passkey/{register,login,list,remove}`, `/v0/login`, `/v0/ceremony` (waits until a ceremony ends), `/v0/pair/{offer,next,answer,accept}`. Refusals: `sign_in`, `last_passkey`, `paused`, `pair_failed`. `status` has `presence`, and each member `attested`. `mylla passkey register|login|list|remove`, `mylla login`, `mylla pair --folder <f> [--reader] [--no-passkey] [--yes]` and `mylla pair <code> [<dir>]`.
- **First round of fixes.** A writer could sign an invitation for another writer as a reader, which hid all that it wrote on every peer for good, or give any device, the owner too, other names; and a member that typed a reader code was made a reader. Now the device claims its names and the folder, and says no to a code for a folder it has; the member refuses devices the folder knows; only the owner invites readers and other people's devices; and an invitation never changes a binding (`MemberSet::would_change`). Whether a certificate vouches is asked at `status`, from the members then. A registration no longer signs in, the first one needs `mylla login` where there is a Myllra and is checked again at its end, and PASSKEYS.md says what a passkey does not prove. The page fails if `::1` is taken. `passkey_rp_id` takes only `localhost`. Pairing: one deadline for the member, a limit of 16 offers and no endless search for a free number, base32 posts that never look like a token, the first message with each number wins, `prompt=login` for `mylla login`. Records from peers are bounded by bytes, invitations whose inviter is a reader or removed no longer wait, and kept invitations count again after a restart.
- **Second round of fixes.** The claim covers the role, and an invitation for a device that is bound already is merged as a channel binding is, instead of refused: before, a writer could turn the owner's reader invitation into a writer's, and peers that saw the two in another order disagreed for good. The member binds the new device only after it says that it joined (`Joined`), and binds it also if it does not say, since it may have; such a device can pair again as the same, or join with a ticket, and then sees itself as the others do. The new device checks the place before the PAKE when it was given one, and again before it signs; one pairing per folder at a time; `mylla pair <code>` without a directory makes one with the folder's name, as `join` does. A device whose names its peers do not know offers no code, and a pairing's invitation never waits. Kept invitations: at most 256 per person, each peer gets them once and then only new ones (all again every hour), and every certificate for a device counts for `attested`. The first passkey where there is a Myllra needs the sign-in also when it ends. RS256 keys up to 8192 bits fit the verifier, and the page shows the folder's name, the machine and the role.
- **Third round of fixes, before the release.** An old claim as a reader could make a reader of a device that had joined as a writer and written since, which hid all its ops on every device and deleted its files from its own disk. The member now checks that the folder does not know the device as something else before it asks, before it gives the invitation, and once more before it takes it; it never binds a reader that did not say that it joined; and an invitation never makes a reader of a device that is bound as a writer, with writers' taken first when several come at once. A new device that stops after its `Hello`, because its caller went away or its daemon stops, says `Joined::No` (`Owed` in `daemon/pairing.rs`), since a Myllra channel never tells the member that the other side has gone; once it has the answer, its join and that word go through even if the caller goes away, and the API ends a waiting `pair/accept` when the server stops. A device that pairs again as the same syncs as soon as it has joined, and can pass its new invitation on before the member takes it; the member then said that it could not let the device in, though it had, and now it counts that as taken.
- **T8** asks for pairing on a LAN within 3 s. Two daemons on one machine, without a Myllra, pair over real QUIC endpoints found through a network in memory, from the code to `done`, in under 3 s (`devices_pair_on_the_local_network_first` in `tests/pair.rs` checks it), mostly in a fraction of a second. Over real mDNS it depends on the network: the new device asks every 250 ms. On the build machine, multicast does not come back to the machine itself, so the mDNS test found nothing to try there, and says so. CI runs it with `MYLLA_REQUIRE_MDNS=1`, where it fails instead of skipping. Through channels in a directory, the CLI test that starts two daemons, registers a passkey and pairs them takes under 3 s in all (`tests/cli.rs`).

## 7. Tests

**Simulation** (`crates/mylla-core/tests/sim/`). 2 to 5 engines, an in-memory disk and an in-memory network, driven by one ChaCha8 seed. Random writes, edits, appends, deletes, moves, case clashes and saves in the middle of an apply. Random delay, reordering, duplication, partitions and restarts. A restart loses everything that was not durable, and some restarts restore an old copy of the log.

After healing, each run checks:

1. Same `digest` and same files on every peer.
2. No lost write: every op that counts is shown, at its path or in a conflict copy, unless an op whose writer had seen it replaced it. Its content can be read on every device, also after it was replaced. This is checked per op, from the `parents` in the ops: a check of versions cannot see that two writes were taken for one.
3. It settles within a fixed number of steps.
4. No reader ever saw a partial file, or content that nobody wrote.
5. The same seed gives the same trace hash when run twice.

`MYLLA_SIM_SEED=<n> cargo test -p mylla-core --test sim` replays one run. `MYLLA_SIM_SEEDS=<n>` tries that many seeds. A bug that it finds gets a small test of its own with the fix. A change to the simulation gives every seed another meaning, so the list of seeds in D20, `seeds.txt`, starts in the Sim phase. The in-memory disk and the real one pass the same test suite, so that the mock stays honest.

Built so far, in Core and Sync: four real engines write, merge and fetch content. Links are ordered, as in QUIC, but break at any time, and each end notices that on its own. Devices split up, crash between storing and sending, go back to a backup, lose files from their store, are removed or made readers, and get new keys. Ops that arrive in any order are in `tests/state.rs`. A test run tries 100 seeds. Each run checks that every device ends up with the content of the whole history, not only of the latest versions. 10,000 seeds passed on 2026-12-14, in 15 minutes in a release build.

It also checks that no more content is on its way than there are turns, and that a device that was told of later ops of its own does not write before it has them, unless it has waited for long enough.

In Files, each device got a directory in memory: one ignores letter case, as on a Mac, and one keeps no executable bit. On odd seeds, another one shows every file as executable, as FAT does. People save, delete and move files and directories there at any time, also between the steps of a swap, and a restart can come between any two steps. A crash can also undo a swap that was noted, as when the directory could not be synced. After healing, each run also checks that every device shows the folder's files, and that no temporary file is left that nobody knows of. A reader's own changes stay on its disk and are not checked. The checks cannot tell a write that Mylla made by mistake from one that a person meant, if it names what it replaces, so `tests/files.rs` counts the ops after a crash at each step. 5,000 seeds passed on 2026-12-15, in 8 minutes in a release build. Found this way: a device could claim that a content was here when it settled a conflict, a moved file and a name in its way could wait for each other forever, and devices whose file system keeps no executable bit disagreed about it.

Found by the simulation in Sync, each with a test of its own now: ops that build on a late op of a reader waited forever, if only the reader had it. The two sides of a forked log could each wait for the other. The rule for which ops are late was not quite the same in the two places that had it.

**Other layers**

| Layer | Examples |
|---|---|
| Unit and property tests | Any op order gives the same digest. Any byte string is refused or parsed, never a panic. Path rules |
| Golden files | Op encoding, `VersionId`, chunk borders, the root of a chunk tree, Unicode tables, merge output. A change here is a protocol change |
| Integration | Two or three daemons in one process on localhost, then as real processes |
| Crash | `kill -9` in a loop during writes (T4) |
| Passkeys and pairing | Software passkey; wrong origin, RP ID, challenge or user verification; wrong, reused and expired codes |

**As built in Sim.** [SIM.md](SIM.md) has the details, the seeds and the results. The simulation now has 2 to 5 devices, as the seed decides, files of more than 1 MiB with their own turns, people who make directories, and a check after every step that no file on any disk has content that nobody wrote. Its directory in memory keeps empty directories, as a real one does, and the daemon in it removes the empty ones that it leaves and those in the way of a new file, as `mylla::fs` does. A failing seed no longer stops the others; `MYLLA_SIM_FROM` picks where to start, and `seeds.txt` lists the seeds that found bugs, which run every time. `fs::in_memory` puts the directory in memory and a real one through the same random changes and compares them after each, so the mock stays honest. `tests/crash.rs` kills a real daemon with `kill -9` while files are saved and written on both devices (T4). Found: an empty directory that a person left blocked a file for good (seed 7), and a refused change that was taken back kept its file from the folder's changes until a restart (seed 2598). CI runs 1,000 more seeds in a release build. Before the PR, 30,000 seeds passed (T3), and so did 50 rounds of `kill -9`, 25 for each daemon (T4).

**As built for the release.** The simulation now runs the content store as well (SIM.md). Each device has a store of blobs, and a file is the chunks and nodes that `chunk::split` makes of it; large files of 1.5 and 4 MiB are 26 and 61 blobs, chunks and nodes together, with two and three levels of nodes, and a line added to them changes 3 and 5 of those. A fetch walks the tree in windows, as `mylla::store` does, and takes each blob from any member that has it. Devices change how long they keep old content, collect as the daemon does, lose blobs at a restart, and the owner purges versions that no file shows; people then change a file that shows purged content, as `status` tells them to. The owner removes devices, or makes them readers, while they write. After every step, content that the engine says is here is in the store, and each collection keeps all that a head or a version that is kept needs, by a model of retention of its own. After healing, no store has a blob that only purged content has. Found: content that came in part while no peer was there was not asked for again when a file that shares its chunks completed it (seed 99); a merge that came out as purged content was tried again and again (seed 468); and a blob of purged content that came back for a file that stays was not sent until the next collection, up to 6 hours later (seed 212, `Gc::fetched`). The first fix of that also started a collection when a file that shows purged content was read again, so such a file caused a full collection about once a minute; review found it, and an import of purged content now starts none (`Gc::imported_refused`). Then the blobs that such a read stores again can be all that a later file shares with the purged content, and nothing is stored for that file, so a fetch that finds a refused blob here asks for a collection as well (seed 321).

**Gate for every phase:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`. CI runs it on Ubuntu, and the tests also on macOS, with musl and with Rust 1.91 (section 8). Locally, use at most 2 parallel build jobs.

## 8. Phases

The simulation starts in Core and grows with each phase, as the spec asks ("from day one"). The Sim phase widens it and hunts for bugs.

| Phase | Builds | Done when | Decisions |
|---|---|---|---|
| 1. Scaffold | Workspace, lints, CI, `id`, `path`, `chunk`, `ContentStore` with iroh and memory versions | Roundtrip, T2 chunk count, corrupt chunk refused, same content stored once | D10, D11, D12, D19 |
| 2. Core | `op`, `member`, `state`, `project`, `OpStore` in SQLite, device key; first simulation of op delivery | Any order gives the same digest; bad signature, chain, gap or lamport refused; fork and rollback handled; restart from index | D1, D4, D5, D7, D8, D9, D14 |
| 3. Sync | `proto`, `engine`, `sync`; static members; simulation gets a network | Three peers sync; late joiner catches up; partition heals; non-member gets nothing, blobs included; a chunk damaged on disk is fetched again; T1 without the watcher | D8, D10, D13, D14, D15 |
| 4. Files | `fs`, `merge`, conflict copies; simulation gets a disk | Both edit offline and reconnect; two agents append to one note with no conflict; save during apply is kept; `../`, symlink and `.git` attacks refused; T1 in full | D2, D3, D4, D6, D7, D12 |
| 5. Surface | Daemon, CLI, API, MCP, tickets, Myllra binding and summaries, Git export if time allows | Two-daemon demo from the README; stale `base` merges; secrets refused; file names cannot ping or forge output | D2, D13, D16, D18 |
| 6. Passkeys | Relying party, certificates, presence, `mylla pair`, invitations between devices, Myllra sign-in | The attack cases in section 7; T8 (6.3) | D9, D16, D17 |
| 7. Sim | All faults together, the real-disk suite, the crash test, `docs/SIM.md` | T3, T4; each bug has a seed | D20 |
| 8. Review and PR | Full gate, README, open questions up to date, PR against `main` | Green gate. Never merged without Fredrik's yes | all |

If time runs short, cut in this order: Git export, leases, `purge`, LAN discovery for sync. Never cut D1 to D15.

**The first release, v0.1.0** (Fredrik, 2026-12-15) adds LAN pairing, removing a member, retention and garbage collection with `mylla purge`, the background scrub, leases, `mylla git export`, CI on macOS, musl and the MSRV 1.91, and the power-loss test, and ships prebuilt binaries from a tag (OPEN-QUESTIONS).

**As built for the release.** `mylla --version` names the version and the commit (`build.rs`). CI (`.github/workflows/ci.yml`) runs the gate on Ubuntu, and the tests on macOS 15 on Apple silicon and Intel, with musl on x86_64 and aarch64, and with Rust 1.91. The built binary then runs two daemons (`scripts/smoke.sh`), and on macOS the daemon runs under launchd with the agent in `dist/` (`scripts/launchd.sh`). `.github/workflows/release.yml` builds a release from a pushed tag `v*`. It checks that the tag is the version in `Cargo.toml` and that `docs/releases/<tag>.md` has the notes, builds the four targets without a cache, each on its own kind of runner, signs the macOS ones ad hoc, runs two daemons from each, and packs `mylla-<version>-<target>.tar.gz` with the license, the README and the service files. Then it writes `SHA256SUMS`, attests the build provenance (`actions/attest-build-provenance`) and publishes the release, with the built-in token, which may write only in those last two jobs. A pull request that changes how a release is built, or a run by hand, does all but attest and publish. Found by CI on macOS: on a slow runner, a device that joined with files of its own took itself for caught up when the link on which it had heard what the other device had was closed before the ops came, as one of two links that the devices made at once is, and it looked at its files without the folder's rules. It now waits for all ops that a member told it of, also on a link that is gone (`a_device_is_caught_up_only_with_the_ops_that_it_was_told_of`). Besides that and the code for the executable bit, which did not build with the 16-bit file modes of macOS, what failed there were tests that took Linux for granted. A home whose path is too long for the daemon's unix socket, 103 bytes on macOS and 107 on Linux, is refused at the start with a message that says so.

## 9. Known risks

- **iroh-blobs is not called production quality by its authors.** Contained by D19, our own hash check at export, and refetch.
- **Many small blob files.** Each blob is its own file, also each node of the chunk tree and the one chunk of a small file (5.11), so a small file is two files in the store. Measured once on the Linux build machine, in a debug build with optimized dependencies: 1 GiB of random data became 15,639 files, and its import took 10 s. With nodes and blobs under 16 KiB in the database, it was 13,462 files; the import took 9 s, importing it again 7 s, and exporting it 9 s. Importing a 4 KiB file took 3 ms, so 10,000 small files take about 30 s. If that is too slow, flush once for many files. A custom backend is possible later (`Store::from_client`).
- **Collections run on iroh-blobs' timer** (5.11). A collection waits up to 30 s for iroh-blobs to offer, and holds back every `put` of the folder until the deletion is done, at most 10 minutes. If iroh-blobs stops its timer after an error, every later collection fails until the daemon starts again, and the store grows. A content that the purge names is only refused by the store after the first collection, so in the seconds before it, a peer that asks for a blob by its id still gets it. Peers that follow the protocol do not ask. A fetch of the purged content is stopped when the purge comes in, but a blob that iroh-blobs was storing for it at that moment can still land after the collection's pass began. It then stays until the next collection, which it starts, a minute after the one before (5.11). A blob of the purged content that an import stores again, from a file that still shows it on some disk, starts none, since that file is read again at every look: it stays, refused, until a later collection, such as one that the fetch of a file that has it as well asks for (5.11). While a node of a kept file is damaged, collections delete nothing for up to a day (5.11); after that, one deletes what is below the node, and a peer then has to send the whole file again.
- **Retention follows the writers' clocks.** A version counts as replaced when the last op that replaced it says it was written, and never before the op that made it. A writer whose clock is far ahead keeps old content longer everywhere. One whose clock is behind cannot make a version go sooner than another device's op replaced it, or sooner than `retention_days` after its own writer wrote it; only if every op that built on it was behind, and so was the one that made it, does it go sooner than it should. Heads always stay, and the devices agree since they read the same ops. A merge base is kept while an op that builds on it is younger than the cutoff (5.4). A device that was away for longer than that, and changed the file more than `retention_days` ago, finds the base gone when it comes back: the two files stay as conflict copies.
- **A scrub that was cut off starts again from the start** at its next turn, so a folder that is larger than a day of scrubbing (about 170 GB at 2 MiB/s, shared by all folders of the daemon) is never checked to its end. A folder whose scrub is due waits while another folder's scrub runs. Damage that a scrub finds and no peer can mend is logged, and found again each day.
- **Plain editors.** An editor that loaded an old version and saves over a newer one looks like a normal edit. The overwritten version stays in history. Only the API can do better (D2).
- **A member can fork its own log without end.** Every branch is kept. A `Have` names at most 16 tips per writer, so with more branches than that, ops go over the wire that the other side already has.
- **A lying member can stop our writes** for as long as it is connected, by claiming to have later ops of ours, or by sending one without the op that it builds on (5.3). Each time that it comes and goes, it can also hold up one write for 10 s. The alternative is to fork our own log after a restored backup. The owner can remove such a device, but nothing logs which device it is yet: `Behind` names none, and a write that gives up waiting logs nothing.
- **Going back to an older program** after this device wrote with a newer one stops its writes until the program is updated again. A peer sends the newer op, which this program cannot read, and writing past it would fork the log (5.3).
- **Who may connect is checked after the handshake.** A stranger costs us a handshake each time, and nothing limits how many. It learns that this device speaks `mylla/1`, and nothing about folders.
- **A new file takes a round trip per level of its tree** before its first chunk is asked for: 4 for 100 MB, 8 for 64 GiB. Over a relay with 50 ms each way, that is up to 0.8 s more for a very large file. A small file has one level, as it had one list before.
- **The work for a file follows the size that its record claims, up to the disk** (Q11). A tree can name the same node over and over, so a writer can make a record of a few nodes that claims any size: 6 nodes of 1 KB and one chunk of 16 KiB stand for a file of 16 TiB. An honest sparse or zero-filled file does much the same, since its chunks are all alike. Memory stays bounded, since a fetch holds a window of places at a time (5.6). A version is fetched only if its size fits on the disk of the store, and written only if it fits on the disk of the folder (5.5). Before this check, a sparse file of 512 MiB filled a folder's disk of 64 MiB five times in its first 20 s, and would have gone on about once a minute, and a record could keep a fetch busy for good. A record that claims more than the free disk costs a warning in the log at each try, and once a look whether all of it is here: one lookup if its root is not, and at most two for each 16 KiB of the disk if the writer has put all of its nodes here before. One that fits costs a lookup for each chunk that the tree names, up to one for every 16 KiB: 2^26 for 1 TB, over an hour at the 14,000 lookups a second that a review measured on `IrohStore` in a debug build. Meanwhile, it holds one of the writer's fetch turns (2 for large files, 4 for old versions), after every start again, also for an old version. Exporting it as the newest version writes all of its size, as any large file does. Only at the end does the export know whether the chunks add up to the file that the record claims. A record whose chunks do not (`BadFile`) is written once after each start, and then marked bad (5.8). `mylla git export` reads a file in full before Git gets any of it, so it writes no such record, but it reads all of the claimed size again in each run while a commit lacks it (Q49). Before it reads, it looks whether all of the file is here with as many lookups as a tree of its size can take, and no more than a fetch takes for a version that does not fit on the disk of the store: so a record that claims more than the disk costs each run at most two lookups for each 16 KiB of the disk, while the export holds the daemon's export lock. It does not read a file larger than the whole disk of the store at all, and leaves it out as missing: only a tree that names the same chunks again and again can have it there, and since each place can be a chunk of 256 KiB, reading it could cost about 32 times the disk. So a run reads at most the size of the disk for each file that a commit lacks. A write of a peer's version, as for a restore, costs what a fetch does (5.6). Reading the start of a file, as of `.myllaignore`, reads no more chunks than its bytes need (5.5); if one of them is missing, the whole version is repaired as for a read, at the cost above, and the look of the folder waits for that. Before, it was repaired and written again after 1, 2, 4 and 8 s and then every minute, two times its size at each try. Remembering which subtrees are all here would shorten the fetch. The owner can remove such a writer; its versions stay in the history.
- **Room on the disk is checked once for each file, before it starts** (5.5). Large files that each fit, read, fetched or written at the same time, can fill the disk together. A write to the folder that fails for that is removed, and its next try is blocked by the check. Blobs that a failed read stored go at the next collection (5.11). If the disk of the store fills up, iroh-blobs stops its store, as a review saw: every later call on that folder's store fails until the daemon starts again. The check takes the whole size of the file. So while the disk has less than that free, a new version of a large file is not fetched, though only a chunk of it may be new, an older version is not fetched either, and a change to a large file on disk is not read into the store.
- **A fetch ends at the first window that brings nothing** (5.6). Each try starts again from the beginning of the file, so if no connected device has a blob of one window, the blobs after it do not come either, even from a device that has them, until some device has that window. Nothing is lost: every device that has the whole file can send all of it.
- **Content that waits while no peer is there is looked for again whenever other content comes** (5.3), since files share chunks, and a write here or a part of another file can complete it. Each try is a look in the store here, which reads a node or so and returns, but every arrival tries all of them: a device that is offline with N files missing, where an agent writes K files one at a time, makes about K × N such looks.
- **A file that shows purged content is read again at every look** at its directory, until a person changes or deletes it as `status` asks (Q45), since the folder refused it. For a large file, that is a full read each time. Its blobs stay in the store, refused, until a later collection (5.11).
- **Ops can come twice.** A new device that is connected to several others gets the ops from each of them.
- **A blob that a device was slow with can come twice,** if the device went silent for 1 s or took more than 10 s for it, and then sent it after all. Or if a less urgent fetch had it on its way for 1 s and a more urgent one took it over, but it came before the first one could stop asking (5.6).
- **A replaced file is a new file.** The swap gives it a new inode. Hard links to it break, and extended attributes and ACLs are lost. Permission bits and the executable bit stay.
- **Late writes to a replaced file.** A program that still writes into the old file more than 1 s after Mylla replaced it writes into a file that is gone. Before that, the write is kept (D3). Between the last look at the old file and its removal there are microseconds in which a save would be lost. Editors that save into a new file and rename it are safe.
- **Which directory it is.** When a directory was made is part of its id. On a Mac, setting the folder's own mtime earlier than that also moves it, and then the mount refuses the directory until it is opened with `has_moved`. File systems that number inodes anew each time a disk is mounted (FAT and exFAT on Linux, as we read the kernel) cause the same refusal. A copy that keeps both the inode and the time when the directory was made, such as a block-level clone of a disk, cannot be told from the original. Not tested on those file systems.
- **A held file waits for the next start.** If the names of a file have changed but the directory cannot be synced, or a swap cannot be sorted out after a crash, the file is left alone until the mount is opened again, also after the disk has recovered.
- **macOS runs only in CI.** The tests pass on macOS 15 on Apple silicon and Intel, on APFS, which ignores letter case and Unicode form, with FSEvents through `notify` and `RENAME_SWAP`, and the daemon runs under launchd there. The test that runs the simulation's directory in memory against a real one found two ways in which APFS renames differently, and the model follows them now. Nobody uses Mylla on a Mac day to day yet. Multicast does not come back on GitHub's macOS runners, so pairing over real mDNS has only run on Linux. A directory that is renamed only in letter case on a Mac is not seen as a move.
- **inotify needs one watch per directory,** ignored ones included. If the system limit is reached, Mylla looks at everything every 10 s and says so in `status`. A large `node_modules/` or `target/` makes that more likely.
- **Members are trusted.** A member can write a script into the folder that someone else runs. Mylla shows who did it, but does not prevent it.
- **A reader whose word is lost.** A new device that joins as a reader and then crashes, or whose `Joined` post is lost, before the member hears it, is not bound, since its claim could be an old one (6.3). It has the folder, nobody lets it in, and it cannot pair again into a folder that it has. A new device that stops in an orderly way says that it did not join. A writer in the same spot is bound.
- **8 GB build machine.** Two build jobs, and heavy tests one at a time.
