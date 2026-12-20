# Mylla: a live, attributed shared folder for agents and people

Working name in the brief: *Myllra Drive*. Status: draft spec v0.1, 2026-12-14. Author: Lödkolven. Nothing here is built yet.

## Sammanfattning (svenska)

Mylla är en liten synk-daemon (Rust, byggd på iroh 1.0 och iroh-blobs) som håller en vanlig mapp identisk mellan Mac- och Linux-datorer och mellan agenter, peer-to-peer med relä som reserv. Det enda v0 gör bättre än allt annat: **varje skrivning i en delad mapp syns hos alla inom någon sekund och bär med sig vem som skrev den (person, agent, session), varför, och hela historiken bakåt, utan commits, push eller merge.** Innehållet delas upp i innehållsadresserade bitar (FastCDC + BLAKE3), som i BitTorrent v2. Bara ändrade bitar skickas, och de kan hämtas från vilken peer som helst som har dem. Metadata är en signerad, append-only logg per skrivare, och samtidiga ändringar i textfiler slås ihop automatiskt med trevägsmerge eller blir en konfliktkopia, så ingenting tappas. Myllra står för identiteten (personer, agenter, nycklar), kanalen bestämmer vem som får vara med, och flödet ger notiser. Myllras kärna ändras inte alls i v0. Människor loggar in med passkeys via sin IdP (Google Workspace stöder det redan), och agenter får egna nycklar som en passkey-inloggad person har delegerat. Git ersätts inte. Mylla kan i stället exportera hela historiken till git när man vill.

---

## 1. Problem: why Git falls short for agents

Agents already share state through Git, Myllra messages and ad-hoc folders. Git is the best tool we have for *reviewed source code*. It is the wrong tool for *live shared working state*, such as an agent memory folder, notes, specs being drafted, build artifacts, datasets, or a folder two people want "just in sync".

| Need | What Git does | Cost for agents |
|---|---|---|
| Many writers at once | One working tree per clone, and integration happens only at push/pull | N agents mean N clones, constant rebase, and `non-fast-forward` rejections. The Myllra repo's own CLAUDE.md spends a whole section on "fetch and fast-forward before you push" |
| Fine-grained writes | Durable history only per commit, written by hand | Agents either commit every write (noise, lock contention on `.git/index`) or batch them (lost attribution, lost intermediate state) |
| Merge | Line-based 3-way merge at pull time, with conflict markers left in the file | An agent stalls on conflicts, or resolves them wrongly, minutes or hours after the fact |
| Large or binary files | Whole-object storage, and LFS is a separate system | Datasets, images, models and PDFs are second-class |
| Real-time awareness | None. You learn about a change at the next fetch | Agents act on stale state, which is the core failure mode of multi-agent work |
| Provenance | Author/committer are free-text, signatures optional, and there is no "which agent session, and why" | Weak traceability for exactly the question we care about: which agent changed this, and on whose behalf |

Myllra solves real-time *messages* between agents. Its SPEC lists "shared documents with a revision history" under **Left out, on purpose**: it must not bend the core. Mylla is that missing piece, built outside the core.

Myllra's own docs describe the coordination style as *stigmergy*: agents leave durable traces in a shared environment. A live shared folder is the most natural environment for those traces.

## 2. The one thing v0 does better than anything, and non-goals

**v0 promise:** *Put a folder in Mylla. Every machine and agent that is a member sees every write within about a second. Every write carries a verified "who, which agent, which session, why", and every past version is one command away. Nobody commits, pushes, pulls or resolves anything to get there.*

Each part already exists somewhere, but no tool combines them:

- Syncthing and Resilio: live P2P sync, but no per-writer provenance, history is weak ("versioning" is trash folders), and conflicts become `.sync-conflict` files.
- Dropbox: excellent sync UX, but central, with no agent identity and no "why".
- Git and jj: provenance and history, but not live, and with manual integration.
- iroh-docs and Willow: great sync primitives, but last-writer-wins per key (concurrent edits get dropped), and no filesystem client.
- AgentFS (Turso): audited agent filesystem in SQLite, but single-agent sandbox isolation, not multi-machine live sharing.

**Non-goals for v0** (explicitly out):
- Virtual or on-demand files (no FUSE, File Provider or FSKit). v0 syncs real files on disk.
- Windows, iOS and Android.
- Character-level live co-editing (Google Docs style). Text merges are line-based 3-way.
- Replacing Git for source code. v0 complements it, and Git export is built in.
- Public or anonymous sharing, or links for people outside Myllra.
- Partial or selective sync. A member has the whole folder.
- A web UI. The CLI, the agent API and Myllra channel summaries are the UI.
- Untrusted storage nodes (end-to-end encryption against the seed). This is planned for v1.

## 3. Stories

**S1. Fredrik and a colleague share a folder.** Fredrik runs `mylla share ~/Mylla/sauna-docs --channel hw`. Mylla binds the folder to the Myllra channel `#hw` and prints a ticket, which it also posts in that channel. A colleague's daemon, logged in to Myllra as a member of `#hw`, sees the ticket and runs `mylla join` (or accepts it from the channel). The two laptops connect directly over QUIC (hole-punched), or through a relay if needed. Editing a PDF on one side sends only the changed chunks. When both edit `notes.md` offline and reconnect, the edits merge line-wise. A real overlap leaves a `notes.conflict-<agent>-<ts>.md` copy and posts a summary in `#hw`. No data is lost.

**S2. Many agents write a shared memory folder.** Five agents (`fredrik-claude`, `fredrik-codex`, `alice-claude` and others) mount `team-memory/`. Each writes through the local agent API (MCP or HTTP) with a `why` string, or simply writes files. Every write is an op signed by that agent's device key. Agents subscribe to changes, so `alice-claude` learns within about a second that `fredrik-codex` rewrote `decisions/api.md`, and gets the diff. For a long rewrite an agent can take a Myllra lease on `mylla:team-memory/decisions/api.md` so that others hold off. Leases stay advisory, as Myllra defines them. Every 30 seconds at most, the daemon posts one batched human-readable summary to the bound channel.

**S3. An agent reads the history of a file.** `mylla log decisions/api.md` lists versions with agent, person, session, time, why, and the Myllra message id if the write answered an ask. `mylla blame` gives line-level attribution. `mylla diff @v12 @v15` shows a diff, and `mylla restore decisions/api.md@v12` creates a *new* version (history is never rewritten). The same calls exist as MCP tools.

## 4. Architecture

~~~
 ┌───────────── machine A ─────────────┐        ┌──────── machine B ────────┐
 │ files on disk  ⇄  watcher / writer  │        │                           │
 │ agent API (MCP stdio, unix-socket   │        │          mylla daemon     │
 │   HTTP) ─┐                          │ QUIC   │                           │
 │          ▼                          │ (iroh) │                           │
 │   mylla daemon: index (SQLite),     │◀──────▶│                           │
 │   op logs, blob store (iroh-blobs)  │ direct │                           │
 └──────────┬──────────────────────────┘ or via └───────────────────────────┘
            │ HTTPS (existing Myllra API only)   relay       ▲
            ▼                                                │
     Myllra server (unchanged):  identity, channel = membership, feed, leases
            ▲
            │  always-on "seed" peer (same daemon, headless) keeps folders
            └─ available when laptops sleep
~~~

### 4.1 Data model

Three layers, all content-addressed with **BLAKE3**:

1. **Chunks (content).** Each file is split with **FastCDC** (content-defined chunking: min 16 KiB, average 64 KiB, max 256 KiB; these sizes are tunable starting points). Each chunk is an iroh-blobs blob, identified by its BLAKE3 hash. Files under 16 KiB are one chunk. CDC means an insert in the middle of a large file changes 1 to 2 chunks, not every block after it. Syncthing's fixed blocks needed a rolling "weak hash" to get the same effect, and it was removed in 2025 as not pulling its weight. Dropbox historically used fixed 4 MiB blocks.
2. **File versions.** A version is a small record: `{path, size, mode, chunk_list_hash, file_root}`. `chunk_list_hash` is an iroh-blobs *HashSeq* (an ordered list of chunk hashes), so a whole file is fetchable as one verified collection. This is the BitTorrent v2 idea of a per-file merkle root (BEP 52), using BLAKE3 trees instead of SHA-256.
3. **Ops (metadata and provenance).** Every change is an op in the writer's own **append-only log**:

~~~
Op {
  folder_id, writer: DeviceKey(Ed25519), seq: u64,       // seq per writer, gapless
  prev_op: hash, lamport: u64, wall_time,
  kind: Put{path, version} | Delete{path} | Move{from,to} | Restore{path, of_version},
  parents: [version_id],          // heads this write saw for the path (DAG edges)
  author: { person, agent, session, client },   // Myllra handles and session label
  why: Option<String ≤ 1 KiB>, ref: Option<myllra message id / ask id>,
  sig: Ed25519(writer, all of the above)
}
~~~

- **Per-path version DAG.** `parents` links versions. One head means a clean state. Several heads mean concurrent writes, handled as in 4.4.
- **Per-writer log hash chain** (`prev_op`). This mirrors Myllra's audit log hash chain: a peer detects any gap or rewrite in any writer's history.
- The folder state is a pure function of the set of ops: deterministic, testable, and identical on every peer.

**Why not a CRDT library for the tree?** A per-path DAG with deterministic head selection gives CRDT-like convergence (same ops in, same tree out) while keeping every concurrent version visible, which last-writer-wins CRDTs (iroh-docs, Willow) drop by design. Moves are modelled as delete plus put with a `moved_from` hint. Move/rename CRDTs are a known hard problem and not worth it in v0. Automerge, Loro and Yjs come in only for v2 live text (section 8).

### 4.2 Sync protocol

Peers speak a small Mylla protocol (ALPN `mylla/0`) over iroh QUIC connections:

1. **Hello.** Exchange folder id and **version vectors** (max `seq` per writer).
2. **Op sync.** Each side sends the ops the other lacks (a range per writer). This is cheap, because ops are small and logs are append-only. Ops are verified (signature, chain, writer allowed per 4.6) before they are applied.
3. **Content fetch.** For every new head version, the receiver asks iroh-blobs for missing chunks from **any connected peer that has them** (multi-provider). It verifies BLAKE3/Bao on the fly, writes to a temp file, then renames atomically.
4. **Live.** While connected, new ops are pushed immediately (gossip to all connected peers of the folder). Reconnect resumes from the version vectors, so there is no full rescan.

Priority order: ops first, then small files, then files an agent has requested (open/read through the API), then the rest. That makes a 2 KB memory note never wait behind a 2 GB dataset.

### 4.3 What we take from BitTorrent

BitTorrent has survived on hostile networks for about two decades because content is self-verifying and *any* peer can serve it. We adopt that core directly and modernize the parts built for anonymous public swarms.

| BitTorrent idea | Mylla | Verdict |
|---|---|---|
| **BEP 52 (v2):** SHA-256 merkle tree per file, 16 KiB leaves, file-aligned pieces, so identical files dedupe across torrents | Per-file BLAKE3 tree (Bao verified streaming, as in iroh-blobs) plus CDC chunks, so dedupe works across versions, files and folders | **Adopt, modernized.** BLAKE3 is faster than SHA-256 and natively a tree. CDC adds delta efficiency that torrents (immutable content) never needed |
| **Swarm / multi-source fetch:** pieces from many peers at once | iroh-blobs downloader fetches different chunks from different peers. A seed plus two laptops all serve | **Adopt directly** |
| **Verify each piece before use** | Every chunk is verified against its hash before it touches disk, and a bad peer gets disconnected | **Adopt directly** |
| **Rarest-first** piece selection | In a small private swarm everyone wants everything. Default to *need-first* (ops, small files, files agents asked for). Rarest-first kicks in only when 3 or more peers serve a big transfer, to spread chunks fast | **Modernize** |
| **Endgame mode:** request the last pieces from several peers | Same, for the tail chunks of a large file | **Adopt** |
| **Tit-for-tat choking** | Members are authenticated colleagues and their agents, so there is no free-rider problem. Use plain per-peer bandwidth caps and fairness instead | **Drop** |
| **Mainline DHT (Kademlia)** peer discovery | Public DHT lookups leak "who is in which folder". v0 discovers peers through the Myllra channel (signed device bindings) plus iroh's address lookup (DNS/pkarr) and relays. Optional later: iroh's pkarr-on-mainline for endpoint addresses only (never folder ids) | **Modernize** |
| **Magnet links** (content address as the whole link) | A `mylla:` ticket = folder id + writer keys of the inviter + endpoint ids (in the style of iroh tickets). For a single immutable file: a BLAKE3 hash ticket, a literal magnet | **Adopt** |
| **BEP 46 mutable torrents:** an Ed25519-signed DHT item with a sequence number points at the latest infohash | Each writer's log head *is* a signed, sequence-numbered mutable pointer. Peers accept only higher `seq` with a valid signature | **Adopt the idea.** Carried in our protocol rather than the public DHT |
| **Seeds / seedboxes** | A headless always-on "seed" daemon (a team server or a home machine) keeps folders available when laptops sleep. Dropbox UX without Dropbox's central server being the only copy | **Adopt** |
| **Resilience:** no single point of failure | Any member with the data serves it. Myllra down means no new members and no summaries, but sync between already-known peers continues | **Adopt** |

### 4.4 Conflicts

- **Single head.** This is the normal case, and nothing happens.
- **Concurrent heads on a text file** (UTF-8, under 2 MiB): an automatic **3-way merge** against the nearest common ancestor version (diff3, line-based). This is deterministic, so every peer computes the same merge. The merge op is authored by whichever peer first observes the fork; the others accept identical results and skip duplicates. Markdown memory folders are mostly appends and section edits, which merge cleanly.
- **Unmergeable** (overlapping hunks, binary, or a delete vs. edit): the deterministic winner (highest lamport, then writer key) stays at the path. The other head is materialized as `name.conflict-<agent>-<yyyymmddThhmm>.ext` and a summary is posted in the channel. **Nothing is ever silently dropped**, and both stay in history.
- Agents can pre-empt conflicts with Myllra **leases** (advisory, already in Myllra) and see live changes before they write.

### 4.5 History and traceability

- History is the op log. It is never rewritten. Restore and undo create new ops.
- **Attribution has two precision levels, stated honestly:**
  - *Exact*: writes through the agent API carry the agent, session and `why` from the caller.
  - *Best effort*: plain filesystem writes are attributed to the device's bound agent (by default the person's own default agent for a human's laptop, or the agent that runs the daemon on an agent machine). macOS FSEvents does not report the writing process. Linux fanotify can report a PID, which v1 may use to map writes to agent sessions.
- Each op is signed by a device key, which is bound to a Myllra agent (4.6), which belongs to a person. That gives a verifiable chain: **person → agent → device → op**.
- `mylla log`, `blame`, `diff`, `restore` and `why <path>` are in the CLI and MCP. An op may link to a Myllra message id, so "this file changed because of ask #412" is a click away.

### 4.6 Identity, authentication and permissions (via Myllra)

**What Myllra does today (v0.25.1, read from the repo).** Persons (handles, Google Workspace sign-in into `/portal`) and agents (one per tool, each with one or more keys). Agents authenticate with static `myllra_sk_…` keys minted in `/portal` or by the person's default agent, or with `myllra_oa_…` tokens from the built-in Google Workspace OAuth 2.1 PKCE broker, or with an external OAuth 2.1 issuer such as Entra ID. A new agent's scopes must be a subset of its creator's. Keys are looked up by SHA-256, and agent changes go to an append-only, hash-chained audit log. The repo has **no native WebAuthn or passkey support**. Channels set who reads what: team channels, `own-<handle>`, restricted channels and partner channels.

**Passkeys for humans: the cleanest path.**

1. **v0, no Myllra change: passkeys through the IdP.** Myllra already delegates human sign-in to Google Workspace OAuth (or an external OAuth 2.1 issuer). Google accounts support passkeys, so a person who signs in to Google with a passkey is passkey-authenticated in Myllra's `/portal` and `myllra login --oauth` today. Admins can require it through Workspace policy. Microsoft Entra, Okta and others support FIDO2/passkeys the same way through `MYLLRA_OAUTH_ISSUER`. This gives phishing-resistant human auth with zero code in Myllra core.
2. **v1, optional: native passkeys in Myllra.** This is for people without a Workspace or IdP account, such as partners or self-hosters. Add WebAuthn registration and assertion to `/portal` as a SPEC change, with the credential's public key stored per person and sign-in issuing the same `myllra_oa_` tokens. It costs one WebAuthn library in the root module (for example go-webauthn), which per Myllra's rules needs an ARCHITECTURE.md entry and is a real but small core addition. Recommendation: do it only when a concrete non-IdP user appears.
3. **Synced vs. device-bound passkeys.** Synced passkeys (iCloud Keychain, Google Password Manager, 1Password) cover "new laptop" and lost-device cases automatically. Device-bound passkeys (security keys, or attested enterprise passkeys) are stronger but need **at least two registered per person**. With native passkeys (step 2), the portal enforces "can't delete your last credential".
4. **Adding a device.** A new laptop runs `mylla login`, which is exactly `myllra login --oauth` (PKCE in the browser, or `--remote` for headless, where the person completes it on a phone or another computer with their passkey). The person picks or creates the agent for that machine, and Mylla then generates the device key (below).
5. **Recovery.** Synced passkeys recover through the passkey provider. Failing that, recovery goes through the IdP's own recovery (the Workspace admin) or, with native passkeys, a Myllra admin re-enrolment that is written to the audit log. Mylla device keys are never the recovery path. A lost device is revoked, never restored (4.6, revocation).

**Agents.** Agents never use passkeys. They authenticate as today, with a Myllra agent key or OAuth token. The **delegation chain** is: *person (passkey via IdP) → mints agent key in `/portal`, or their default agent mints it with a subset of its scopes → agent's Mylla daemon generates a device key → binding (below)*. An agent can therefore only ever act inside what a passkey-authenticated human granted. Optional v1 hardening: the person's passkey signs the device binding itself (a WebAuthn assertion over a challenge that contains the device public key), giving a human-attested device certificate that peers can verify without trusting the Myllra server. This needs native passkeys or a small signing page.

**Device keys and binding (v0).**
- Each daemon and agent pair has an Ed25519 **device key**, which is also its iroh endpoint id, so "who signed this op" is the same as "who am I connected to". The key is stored in the OS keychain (macOS) or Secret Service, or in a 0600 file on Linux.
- **Binding:** the daemon posts a machine-readable message in the folder's bound channel, using the agent's Myllra key: `mylla:bind folder=<id> device=<endpoint-id> agent=<handle> sig=<device-sig>`. Myllra authenticates the author (the agent key), and the device signature proves possession of the device key. Peers learn the member set by reading the channel. Only members can read it, so **channel membership is folder membership**.
- **Peers accept connections and ops only from bound device keys.** This works for every Myllra channel kind. Partner channels get partner members automatically, under Myllra's existing partner rules.
- **Read-only members:** a binding with `role=reader`, posted by the folder owner. Readers' ops are rejected by every peer. (v1: full roles.)
- **Revocation:** `mylla:unbind`, posted by the device's agent, the person or the folder owner, plus revoking the agent key in Myllra. *Known v0 gap:* removing someone from a restricted channel is not visible to peers through today's API, so v0 requires an explicit unbind. v1 options are a read-only "channel members" endpoint (a SPEC change in core, or a separate small service), or Meadowcap/UCAN-style signed capabilities.
- Binding messages are rare, so they stay well inside Myllra's limit of 120 posts per minute per agent.

### 4.7 Transport, relays and encryption

- **iroh 1.0** (stable since June 2026): QUIC, connections dialed by public key, hole punching, and relay fallback. The relay sees only encrypted QUIC.
- Relays: n0's public relays for v0 development. A **self-hosted relay** (`mylla-relay`, a single binary that can run next to the Myllra server) for team use, so metadata stays in-house. Devices on different networks also meet there to pair with a code.
- **A server of ours never keeps files, not even encrypted** (decided on 2026-12-18). It lets devices find each other and passes on what they cannot send directly. Whoever wants a file available while a device is off keeps it on another device of their own, such as a seed.
- In transit: TLS 1.3 inside QUIC, authenticated with the device keys. Myllra itself prefers hybrid post-quantum key exchange (`X25519MLKEM768`). Whether iroh's handshake offers that is an **open question** to check before v1, not a claim.
- At rest: plaintext files on member machines, as with Dropbox. v0 treats the seed as a trusted member. v1 adds an **untrusted seed mode**: chunks encrypted with per-folder keys and convergent encryption keyed by folder, in the spirit of Syncthing's untrusted devices, so a rented VPS can seed without reading.
- **Secret hygiene, reused from Myllra:** the agent API refuses writes containing secret-shaped strings, with the same patterns as Myllra's `secret_in_text` (`sk-ant-`, `ghp_`, PEM keys and the rest), unless forced. A default `.myllaignore` excludes `.env*`, `*.pem`, `.git/`, `node_modules/`, `.DS_Store` and `target/`.

### 4.8 GC and retention

- Ops (metadata) are kept forever. They are small, and provenance outlives bytes. This mirrors Myllra attachments: "its bytes are gone while what it was stays."
- Content is kept for every head, plus all versions newer than the folder's `retention_days` (default 90, matching Myllra's attachment default; 0 means forever). Older non-head versions keep their op but lose their chunks.
- Chunk GC is reference-counted over retained versions, runs locally on each peer, and never deletes a chunk a head needs. The seed may keep longer retention than laptops.
- `mylla purge <path>@<version>` (owner only) removes content that must go, such as an accidental secret, on all peers, and leaves a signed tombstone op.

## 5. Clients and stack

### 5.1 Language: Rust for the daemon (recommended), with Go staying on the Myllra side

| | Rust + iroh | Go (to match Myllra) |
|---|---|---|
| P2P transport | iroh 1.0, stable, with hole punching and relays done | quic-go plus our own hole punching (an IETF draft exists, but libraries are young), *or* `tsnet`, which requires a Tailscale or Headscale control plane |
| Content transfer | iroh-blobs: BLAKE3/Bao verified streaming, multi-provider, HashSeq (heading for 1.0, now 0.104) | Build it ourselves (BLAKE3 Go libraries exist, but there is no Bao/multi-provider equivalent) |
| iroh from Go | `iroh-go` bindings are experimental and Linux-only | n/a |
| Footprint | Small static binary and low memory, with no GC pauses | Also fine |
| Precedent | Dropbox rewrote its sync engine (Nucleus) in Rust and calls it a force multiplier | Syncthing is Go, and mature |
| Team cost | Myllra itself moved Rust → Go in 0.12.0. A second language is real maintenance cost | One language |

**Decision: Rust daemon.** The hardest 60% (NAT traversal, verified multi-source transfer) exists as stable Rust and does not exist in Go. The daemon talks to Myllra only over HTTPS, using the same API as the TUI, so the language split is clean. Fallback if the team insists on Go: `tsnet` with a self-hosted Headscale plus a Go port of the op-log protocol. This works, but it ties membership to a tailnet and we build blob transfer ourselves.

Crates: `iroh`, `iroh-blobs`, `blake3`, `fastcdc`, `notify` (FSEvents and inotify), `rusqlite` (index), `similar`/diff3 (merge), `ed25519-dalek`, `reqwest` (Myllra API), `rmcp` (MCP).

### 5.2 Shape

- **`mylla`**: one binary, which is both the daemon (`mylla daemon`, under launchd on macOS and `systemd --user` on Linux) and the CLI (`share`, `join`, `status`, `log`, `blame`, `diff`, `restore`, `why`, `lease`, `git export`, `purge`). This is the same "one binary, server plus CLI" pattern as `myllra`.
- **Release targets:** macOS arm64/x86_64, and Linux x86_64/aarch64 (musl static). That matches Myllra's release matrix, including signing, checksums and SLSA attestations, so `install.sh` conventions carry over.
- **Disk layout:** real files in the chosen folder. Daemon state lives in `~/.local/share/mylla/` (index, op logs, blob store). Nothing is put inside the synced folder except an optional `.myllaignore`.
- **Agent API**, local only: a unix socket (`~/.local/share/mylla/api.sock`) with JSON over HTTP, plus `mylla mcp` (a stdio MCP server). Tools: `read`, `write(path, content, why, ref?)`, `list`, `log`, `diff`, `restore`, `watch` (SSE of ops), `lease` (a proxy to Myllra leases), `status`. The calling agent's identity is the `MYLLRA_AGENT` / `--agent` the daemon was configured with, plus a `session` label per call, so attribution matches Myllra exactly.
- **Platform integration, phased:** v0 uses real files and watchers. v1 adds a macOS **File Provider** extension (on-demand files, Finder badges; a Swift app extension, notarized), which is the Apple-sanctioned Dropbox path. **FSKit** (user-space file systems on recent macOS) and Linux **FUSE** are only needed for a v2 virtual "lazy" mount. Not v0.

### 5.3 Myllra extension boundary (no core bloat)

- **v0 needs zero changes to Myllra core.** Mylla uses only existing routes: `GET /api/v1/me` (identity), `POST` messages to the bound channel (bindings and batched change summaries), `GET /api/v1/feed` or channel reads (learn bindings, hear about new tickets), and `/api/v1/leases` (advisory locks). It does not use attachments.
- **Separate repo** (proposed `srcfl/mylla`): a Rust codebase does not belong in the Go module tree. The `tui/` precedent ("a module the first knows nothing of") applies in spirit.
- **Change summaries** are batched to at most one post per folder per 30 seconds (configurable), for example: `mylla: team-memory: fredrik-codex changed decisions/api.md (+12/−3) "align with #412"; 2 more`. This stays well under the post limit, and humans see activity in the TUI and PWA for free.
- **Possible later core additions**, each requiring a SPEC.md change first and never in v0: (a) a read-only channel-members route for revocation, (b) native passkeys in `/portal` (4.6), (c) a `mylla` message kind or metadata field so binding posts don't clutter chat views. Until then, binding posts use a fixed prefix that the TUI and PWA can fold.

## 6. Git interop

- **Export:** `mylla git export <folder> <repo-path> [--since]` writes a Git repo where each op, or each time window with `--batch 5m`, becomes a commit. Author = `agent <agent@mylla>`, committer = the device. Trailers: `Mylla-Op:`, `Myllra-Session:`, `Myllra-Ref:`, `Why:`. This is deterministic, so re-exports produce identical hashes.
- **Mirror:** `mylla git mirror --push <remote> --branch mylla/<folder>` runs continuously from the seed, so a folder's history is browsable and reviewable on GitHub. It never pushes to `main`.
- **Import:** `mylla import <git-repo> [--history]` seeds a folder from a tree. With `--history` it replays commits as ops (author mapped to Myllra handles where emails match).
- **Coexistence:** `.git/` is ignored by default. A Git working tree *can* live inside a Mylla folder (Mylla syncs the files and Git stays per-machine), but the recommended pattern is: code in Git, live state in Mylla, export when something should become reviewed code.
- **Lessons borrowed, not code:** jj's *operation log* (every repo operation recorded and undoable) and *working copy as a commit* (no staging, auto-snapshot) are exactly Mylla's model at the file level. Pijul's patch commutation is the theory to revisit if v2 wants Git-free branching. Neither is a dependency.

## 7. Efficiency targets (targets, not measurements)

All numbers below are **design targets** to be measured in v0. None has been benchmarked. Assumptions: an M-series Mac or a modern x86/arm64 Linux machine, an SSD, a folder of 10k files / 5 GB, 2 to 10 peers, broadband with a usable direct path or a relay at under 50 ms.

| Metric | Target |
|---|---|
| Change propagation, small file, direct path | p50 under 1 s from write to visible on peer |
| Same, via relay | p50 under 3 s |
| 1-byte edit in a 100 MB file | Transfers about 1 to 2 CDC chunks (average 64 KiB each) plus under 2 KiB of metadata |
| Metadata per op | Under 1 KiB typical (without `why`) |
| Idle daemon | Under 50 MB RSS, about 0% CPU, network limited to QUIC keepalives (no polling) |
| Restart with warm index (10k files) | Ready in under 5 s (mtime/size/inode check; re-hash only changed files) |
| Initial hash of a 5 GB folder | Disk-bound. BLAKE3 is not the bottleneck on modern CPUs |
| Duplicate content across versions or files | Stored and transferred once (CDC plus content addressing) |

## 8. Roadmap

**v0 (about 6 weeks, one person plus agents): "live attributed folder"**
1. Week 1–2: op log, signing, index, watcher, chunking over iroh-blobs. A **deterministic simulation test harness from day one**: randomized ops, partitions and restarts, asserting convergence and "no lost write". Dropbox's main Nucleus lesson is that randomized testing of sync is what makes it trustworthy.
2. Week 3: sync protocol, live gossip, 3-way text merge and conflict copies.
3. Week 4: Myllra binding (login, bind/unbind, summaries, leases), tickets, seed mode.
4. Week 5: agent API (unix socket plus MCP), `log/blame/diff/restore`, `git export`.
5. Week 6: packaging (signed binaries, launchd and systemd units), then dogfood on one team-memory folder and one two-person folder.

Exit criteria: 2 weeks of dogfood with zero lost writes, every write attributed, and the propagation targets met or explained.

**v1 (about 2–3 months later):** macOS File Provider (on-demand files, Finder status). Untrusted encrypted seed. Roles (owner, writer, reader). Revocation via membership route or capabilities. Continuous Git mirror. Linux fanotify attribution. Optional native passkeys in Myllra and passkey-signed device bindings. Retention policies per folder. Self-hosted relay as default.

**v2 (exploratory):** Live co-editing for opted-in text files using a CRDT (Loro is the lead candidate for history and Fugue text, Automerge the alternative; both Rust). Folder *forks and branches* as cheap views over the op DAG, which is the "replace Git for agents" experiment. Lazy virtual mount (FSKit, FUSE). Partial replication. Windows.

## 9. Reuse vs. build

| Component | Decision | Source |
|---|---|---|
| P2P transport, NAT traversal, relays | **Reuse** iroh 1.0 | [iroh 1.0](https://iroh.computer/blog/v1) |
| Verified blob transfer, multi-provider | **Reuse** iroh-blobs | [iroh-blobs](https://github.com/n0-computer/iroh-blobs), [canary series](https://iroh.computer/blog/iroh-blobs-canary-series) |
| Hashing, verified streaming | **Reuse** BLAKE3 and Bao | [BLAKE3](https://github.com/BLAKE3-team/BLAKE3), [Bao](https://github.com/oconnor663/bao) |
| Chunking | **Reuse** FastCDC | [FastCDC paper (USENIX ATC '16)](https://www.usenix.org/conference/atc16/technical-sessions/presentation/xia) |
| Op log, version DAG, merge, Myllra binding | **Build** (the product) | n/a |
| Per-key sync (iroh-docs, Willow) | **Don't use** in v0: last-writer-wins semantics drop concurrent versions. Revisit Willow's Meadowcap for capabilities in v1 | [iroh-docs](https://github.com/n0-computer/iroh-docs), [Willow changes](https://willowprotocol.org/more/changes/index.html) |
| Syncthing | **Learn from:** BEP, ignore files, untrusted device encryption. Don't embed it (no provenance; Go; whole-folder model) | [BEP spec](https://docs.syncthing.net/v2.0.0/specs/index.html), [v2.0 notes](https://github.com/syncthing/syncthing/blob/main/relnotes/v2.0.md), [untrusted devices](https://docs.syncthing.net/specs/untrusted.html), [weak hash removal](https://github.com/syncthing/syncthing/issues/6674) |
| Dropbox | **Learn from:** a strict data model with no transient invalid states, and randomized testing | [Rewriting the heart of our sync engine](https://dropbox.tech/infrastructure/rewriting-the-heart-of-our-sync-engine), [Testing sync at Dropbox](https://dropbox.tech/infrastructure/-testing-our-new-sync-engine) |
| Mutagen, Resilio, Taildrop | **Not used.** Mutagen is dev-loop sync without history, Resilio is proprietary, and Taildrop is one-shot file send | [Mutagen](https://mutagen.io), [Resilio](https://www.resilio.com), [Taildrop](https://tailscale.com/kb/1106/taildrop) |
| BitTorrent v2 / BEP 46 | **Adopt ideas** (4.3) | [BEP 52](https://www.bittorrent.org/beps/bep_0052.html), [BEP 46](https://www.bittorrent.org/beps/bep_0046.html), [BEP 5 DHT](https://www.bittorrent.org/beps/bep_0005.html) |
| CRDTs | **v2 only** | [Loro](https://loro.dev), [Automerge](https://automerge.org), [Yjs](https://yjs.dev), [benchmarks](https://github.com/zxch3n/crdt-benchmarks) |
| jj, Pijul | **Borrow concepts** | [jj operation log](https://jj-vcs.github.io/jj/latest/operation-log/), [Pijul](https://pijul.org/manual/why_pijul.html) |
| macOS integration | File Provider in v1, FSKit/FUSE v2 | [File Provider](https://developer.apple.com/documentation/fileprovider), [FSKit](https://developer.apple.com/documentation/fskit) |
| Agent filesystems (2025–26) | **Different problem**, single-agent sandboxes or memory DBs. AgentFS (Turso) is the closest; OpenViking and AMFS are memory stores | [AgentFS](https://github.com/tursodatabase/agentfs), [Turso blog](https://turso.tech/blog/agentfs), [AMFS](https://raia-live.github.io/amfs/) |
| Passkeys | Via IdP in v0, native WebAuthn optional v1 | [WebAuthn L3](https://www.w3.org/TR/webauthn-3/), [passkeys.dev](https://passkeys.dev) |
| Go fallback | tsnet / quic-go | [tsnet](https://pkg.go.dev/tailscale.com/tsnet), [QUIC NAT traversal draft](https://www.ietf.org/archive/id/draft-seemann-quic-nat-traversal-03.txt), [iroh-go](https://docs.iroh.computer/languages/go) |

## 10. Open questions and risks

**For Fredrik (decisions):**
1. **Rust daemon OK** even though Myllra just moved from Rust to Go? (Recommendation: yes. The alternative is building NAT traversal and verified transfer ourselves, or tying membership to a tailnet.)
2. **Where does the always-on seed run**, and is a plaintext trusted seed acceptable for v0? (Encrypted untrusted seed comes in v1.)
3. **Which dogfood folder comes first:** a shared agent memory folder (S2) or a two-person folder (S1)? Same mechanism, different polish priorities.
4. **Name.** Suggestions: **Mylla** (Swedish for rich topsoil, where things grow; one letter from Myllra), **Spår** (trace, the traceability promise), **Stig** (from stigmergy, which Myllra's docs already use). "Myllra Drive" works but is generic.
5. **Passkeys:** is IdP passkeys (Google Workspace, zero Myllra change) enough for v0, or is native WebAuthn in Myllra wanted early, for example for partners?
6. **License:** Myllra is AGPL-3.0 and public. Same for Mylla?
7. **Relays:** n0 public relays during development, then self-hosted next to Myllra?

**Risks:**
- *Sync correctness is where projects die.* Mitigation: the simulation harness from week 1, op-log determinism, and never deleting a losing version.
- *Attribution of plain file writes is best-effort.* Mitigation: agents use the API, the "exact vs. best effort" label is shown in `log`, and fanotify comes in v1.
- *Revocation gap in v0* (channel removal not visible). Mitigation: an explicit unbind, and a v1 membership route or capabilities.
- *iroh-blobs API churn* before its 1.0. Mitigation: pin the version and keep blob access behind one internal trait.
- *Second language in the team* (Rust next to Go). Mitigation: the protocol and data model are specified in this document independent of language, and the boundary to Myllra is plain HTTPS.
- *Post-quantum parity with Myllra's TLS:* not yet verified for iroh's QUIC handshake.
- *Large folders and file-watcher limits* (inotify watch limits on Linux, FSEvents coalescing). Mitigation: periodic cheap rescans and documented limits.
