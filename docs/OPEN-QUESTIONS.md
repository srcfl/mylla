# Open questions, defaults and deviations

Updated 2026-12-15. The defaults that can be changed are in `crates/mylla/src/config.rs` or the config file. Where the table names another place, the default is a constant there.

## Decided by Fredrik (2026-12-14)

| Question | Decision |
|---|---|
| Language | Rust |
| License | AGPL-3.0, open source from the start, the same as Myllra. The repo is public |
| Passkeys | Native passkeys (WebAuthn) in Mylla itself are a first-class part of v0. Myllra/Google sign-in stays as an alternative. No change to Myllra's core |
| Pairing | Short-code pairing in the style of magic-wormhole (`mylla pair`), alongside passkeys |

## Open, with the default we build on

| # | Question | Default in v0 | If the answer changes |
|---|---|---|---|
| Q1 | Where does the always-on seed run? | Nowhere yet. A seed is the same daemon with `mylla daemon --seed`. It is a trusted member and stores plaintext, as the spec says | Start the daemon on the chosen machine |
| Q2 | Which folder do we dogfood first? | A shared agent memory folder (story S2). Nothing real is shared yet | None in code |
| Q3 | Name | "Mylla", a working name | The binary, the `mylla:` prefix, the protocol names and the state directory. Cheap now, expensive after the first real folder |
| Q4 | Relays | n0's public relays, for development only. They see IP addresses, timing and volume, never content | `Config::relay`: `default`, `off` or the URL of our own `iroh-relay` |

## New questions from planning and building

| # | Question | Default in v0 | Why it matters |
|---|---|---|---|
| Q5 | **Which domain do passkeys belong to (RP ID)?** | `localhost`, configurable | A passkey is tied to its RP ID for good. Moving to a real domain later means that everyone registers again. With `localhost`, another local program that gets hold of the same port could ask for a signature. We have not checked how well `localhost` passkeys sync between devices. Worth deciding before real use |
| Q6 | How do endpoints find each other's address? | n0's DNS server. It learns endpoint ids and home relays, never folders | `Config::lookup`: `n0`, `off` or the URL of a pkarr server. Should follow the relay decision (Q4) |
| Q7 | Who may invite a new device? | Any writer, with fresh human presence | The alternative is only the owner |
| Q8 | Where do two devices meet to pair when they share neither a LAN nor Myllra? | They don't. The CLI offers a ticket instead | The seed could host a small mailbox, which depends on Q1 |
| Q9 | Does a Myllra sign-in count as human presence? | Only a browser sign-in that was just completed through `mylla login`, for 10 minutes. A stored agent key never counts | Otherwise, an agent could approve new agents |
| Q10 | How long do we keep old content? | Every device keeps the content of all versions, also of those that were replaced while it was away: it fetches them at the lowest priority. Nothing deletes content yet, and no phase in the plan builds it (PLAN section 9). Ops are kept forever in any case | The store only grows. Once deletion is built, the default is the spec's 90 days, with `retention_days` in the config and 0 for forever |
| Q11 | How large may a file be? | 64 GiB | Not config: `MAX_FILE` in `crates/mylla-core/src/chunk.rs`. All members need the same value. A larger limit lets a peer make us hold a larger chunk list in memory |
| Q12 | How long does the first write after a start wait for members that are not connected? | Up to 10 s, or 2 s without a relay and lookup (`Config::first_write_wait`) | A member that is switched off delays the first write of every start by this much. With a shorter wait, a device that went back to a backup forks its log more often, and then needs a new key |
| Q13 | Can a folder's `.myllaignore` let `.env*`, `*.pem` or `.git` in? | No. Any member can write the rules, and one careless line would publish everyone's secrets. A file that has to sync needs another name | `ALWAYS` in `crates/mylla/src/fs/ignore.rs` |
| Q14 | Do the folder's ignore rules apply to every device? | Yes. `.myllaignore` syncs like any other file, and the defaults `node_modules/`, `.DS_Store` and `target/` can be undone there. A list for one device alone does not exist yet | A local list would go in the config |
| Q15 | How quickly do files react? | A burst of changes settles for 100 ms (at most 400 ms), all files are looked at every 10 minutes, an old file waits 1 s before it goes, a device waits 0 to 500 ms before it merges, conflict copies wait up to 10 s for a merge, and a device that joins with files waits for the folder's ops for as long as no other device is there, and then up to 60 s | Constants, not config yet: `SETTLE` and `MAX_SETTLE` in `crates/mylla/src/fs/watch.rs`, `MAX_WAIT` in `crates/mylla/src/merge.rs`, and the rest at the top of `crates/mylla/src/fs/mod.rs` |
| Q16 | What do the folder's rules say when `.myllaignore` was deleted, or changed on two devices at the same time? | A deletion does not let in what the rules kept out: their last version counts, and `status.bad_rules` says so. An empty file lets everything else in. While there are several versions, what one of them ignores is ignored. Each device has to see the same rules, so this follows from the folder's history alone | The file can be gone for a moment on any device, while a program saves it. If a deletion meant no rules, every device would publish what they kept out, and that cannot be undone (D9). The code is `read_rules` in `crates/mylla/src/fs/mod.rs` |

## Deviations from the spec

[SPEC.md](SPEC.md) is unchanged. These are the places where we knowingly build something else.

| Spec | What we do | Why |
|---|---|---|
| §4.6, §8: native passkeys and passkey-signed bindings in v1 | In v0 | Fredrik's decision |
| §4.1: a file version is `{path, size, mode, chunk_list_hash, file_root}` | No `path`, and only the executable bit of `mode` | The op already has the path. Other permissions mean little on another machine |
| §4.1: files under 16 KiB are one chunk | An empty file has no chunks | There is nothing to store or fetch |
| §4.1: no limit on file size | At most 64 GiB (Q11) | It bounds the chunk list, which is held in memory, to 128 MiB |
| §4.8: old versions lose their content after 90 days, and chunks are garbage collected | Nothing is deleted yet (Q10) | iroh-blobs cannot delete on demand, only on a timer. Not in the phase list |
| §4.4: three-way merge of UTF-8 text under 2 MiB | Also at most 100,000 lines | It bounds the time of a merge without a clock, which every peer would stop at another point |
| §4.4: the peer that first observes the fork merges | Each device that can write waits a random 0 to 500 ms, and merges if nobody has by then | No device can know that it saw the fork first. Two that merge anyway make the same version |
| §4.4: appends to notes "merge cleanly" | We add a rule that keeps both insertions in note-like files | A standard three-way merge reports a conflict when two sides append at the same place. We tested it |
| §4.2: version vectors of max `seq` | Log tips with a hash | A number alone cannot show that a log has forked, for example after a restored backup |
| §4.1: `lamport` is not defined in detail | One more than the highest of the ops that an op builds on, checked by all peers | Otherwise, one device could win every conflict |
| §4.1: `parents` and `Restore` name versions | They name the ops that made those versions. The version DAG is the same | Two devices can make the same version at different lamport times, and then nobody could check `lamport` |
| §4.1: four kinds of op | A fifth one, `Merge`, for the result of an automatic merge | Two devices that do the same merge make one version. For all other writes that would lose one of them, so the two have to be told apart |
| §4.6: every peer rejects a reader's ops | They are stored, but they do not count and are not shown. `log` marks them. The binding says which op is the last one that counts. To write again, the device needs a new key | Bindings can arrive after ops, and a writer may have built on one of them. If peers refused it, they would also have to refuse what came after it |
| §4.5: a verifiable chain from person to op | The op is always verified. If its person or agent is not the one that the device was bound to, the op is kept and `log` marks it as unverified | Bindings can arrive after ops, so refusing them would make the result depend on the order |
| §4.4: a conflict copy for the loser | None if its content equals the winner's. Also one for names that differ only in letter case, and for a file with the name of a directory | All peers show the same files, also on a Mac |
| §4.2: gossip for live ops | Direct push to connected peers, which forward | Enough for 2 to 10 peers, and one dependency less |
| §4.2: `Hello` with the folder id and version vectors, then ranges of ops per writer | A stream starts with the folder id. Then each side says what its last ops are, and gets the ones that it lacks | A range of numbers is not enough if a log has forked. The sender works out the set from the hashes |
| §4.2: blobs come through iroh-blobs | Its store, its request and its check of what arrives, but over streams of our own connection, and we choose whom to ask | Its downloader makes its own connections. With one connection, we check membership for every blob, and ops can go before blobs |
| §4.2: content is fetched for every new head version | Also for all older versions, at the lowest priority | The v0 promise is that every past version is one command away. Without this, a version that was replaced while a device was away could disappear with the laptop that wrote it. The cost is disk space and traffic, until Q10 is settled |
| §4.3: a bad peer gets disconnected | It stays. What it sent is thrown away, it is asked after the others until it sends something good, and the log says so (at debug level) | It may just have a damaged disk, and its ops are still good. The owner can remove a device |
| §4.3: rarest-first when 3 or more peers serve a large transfer | Not built. Each device gets the next chunk in the order of the file | It helps when many devices fetch the same large file at once. With 2 to 10 devices, we first want to see that it matters |
| §4.3: endgame for the last chunks of a large file | Only if a device has sent nothing at all for 1 s, or has taken 10 s for a chunk | Otherwise, the last chunks would often come twice |
| §4.3: bandwidth caps per peer | Not built. The number of open requests to one device is limited, and QUIC shares the line | Nobody has asked for a cap yet. It belongs in the config, with the daemon |
| §4.3: deduplication across folders | Within a folder only | With a shared store, knowing a hash from another folder could give access to its content |
| §4.6: key in the macOS keychain or Secret Service | A 0600 file on both systems in v0 | Keychain later |
| §5.2: nothing inside the synced folder | Short-lived temp files named `.mylla~*` | An atomic swap needs the same file system |
| §5.2: `purge` | Not planned for this build unless time allows | Not in the phase list |
| §7: a 1-byte edit in 100 MB costs under 2 KiB of metadata | About 40 to 50 KB, the chunk list at 32 bytes per chunk | The list is one blob. A two-level list would fix it later |

## Answered during planning

- **Does iroh offer a post-quantum hybrid handshake (§4.7, §10)?** Yes. iroh 1.7.0 negotiates X25519MLKEM768 between two endpoints with default features, and upstream has a test for exactly that. We read the test but did not run it.
- **Weak hash in Syncthing (§9).** The spec links issue #6674, a proposal closed in 2020. The removal is [PR #10005](https://github.com/syncthing/syncthing/pull/10005) from March 2025.
- **"iroh 1.0" (§5.1).** We pin 1.7.0, the current release in the same stable 1.x line.
