# Mylla

A live, attributed shared folder for agents and people. Working name; an extension next to [Myllra](https://github.com/srcfl/myllra), in a separate repo. Myllra's core is not changed.

**v0 promise:** put a folder in Mylla. Every machine and agent that is a member sees every write within about a second. Every write carries a verified "who, which agent, which session, why", and every past version is one command away. Nobody commits, pushes, pulls or resolves anything to get there.

## How it works (from the spec)

- **Content:** files are split with FastCDC (min 16 KiB, avg 64 KiB, max 256 KiB). Each chunk is addressed by its BLAKE3 hash and stored as an iroh-blobs blob. The ids of a file's chunks form a small content-defined tree, so a file has no size limit. A file or version that does not fit on a device's disk, with 1% of the disk to spare, is neither read in, fetched nor written there until it does. A version whose chunks are not the file it claims is written once and then left alone until the next start, and `mylla status` names it. Only changed chunks and the few tree nodes above them are sent, and they can be fetched from any peer that has them (BitTorrent-style multi-source, verified streaming).
- **Metadata:** every change is a signed op in the writer's own append-only, hash-chained log (Ed25519 device key). `parents` link versions into a per-path DAG, so concurrent writes stay visible.
- **Conflicts:** concurrent text edits get a deterministic line-based 3-way merge. Anything that cannot merge becomes a `name.conflict-<agent>-<ts>.ext` copy. Nothing is silently dropped.
- **Transport:** Rust with iroh 1.0 (QUIC, hole punching, relay fallback), protocol ALPN `mylla/1` (a member that speaks the older `mylla/0` is told to update).
- **Identity and membership:** Myllra provides identity (people, agents, keys), and the bound Myllra channel decides who is a member. A person can also vouch for a device with a passkey on this machine (WebAuthn, native in Mylla), or sign in to Myllra in the browser. Agents never use passkeys: they use device keys that a person, signed in just now, let in.
- **Git:** not replaced. `mylla git export` turns history into commits when something should become reviewed code.

## Status

v0 is being built by Claude Code. See [docs/SPEC.md](docs/SPEC.md) for the full spec and [docs/OPEN-QUESTIONS.md](docs/OPEN-QUESTIONS.md) for defaults taken on questions that are still open. Since 2026-12-14 the license is decided: AGPL-3.0, and the repo is public. Native passkeys (WebAuthn) in Mylla itself are part of v0, with Myllra/Google sign-in as an alternative; see [docs/PASSKEYS.md](docs/PASSKEYS.md).

## Install

Each [release](https://github.com/srcfl/mylla/releases) has `mylla` for macOS on Apple silicon (`aarch64-apple-darwin`) and Intel (`x86_64-apple-darwin`), and for Linux on x86_64 (`x86_64-unknown-linux-musl`) and arm64 (`aarch64-unknown-linux-musl`). The Linux binaries are static, so they run on any distribution. Download the archive for your machine and `SHA256SUMS`, check it, unpack it and put `mylla` on your `PATH`:

```sh
version=0.1.0
target=aarch64-apple-darwin
base=https://github.com/srcfl/mylla/releases/download/v$version
curl -fL -O "$base/mylla-$version-$target.tar.gz" -O "$base/SHA256SUMS"
grep " mylla-$version-$target.tar.gz\$" SHA256SUMS | shasum -a 256 -c   # or sha256sum -c
tar -xzf "mylla-$version-$target.tar.gz"
mkdir -p ~/.local/bin && cp "mylla-$version-$target/mylla" ~/.local/bin/
~/.local/bin/mylla --version   # the version, and the commit it was built from
```

GitHub Actions builds each release from its tag and attests where each archive came from: `gh attestation verify mylla-$version-$target.tar.gz --repo srcfl/mylla` checks that. The macOS binaries are not notarized, since there is no Apple certificate yet; they have an ad-hoc signature. Downloaded with `curl`, they run. A browser marks a download as quarantined, and macOS then refuses to open it; after you checked the checksum, `xattr -d com.apple.quarantine ~/.local/bin/mylla` takes the mark off.

**In the background.** Each archive also has a launchd agent for macOS and a systemd user unit for Linux, both in [dist/](dist) too. They run `~/.local/bin/mylla daemon` as you, with the home `~/.local/share/mylla`, and start it again if it fails. A service does not see the variables of your shell, such as `MYLLRA_URL`: put the server in `config.toml` (`myllra = "https://..."`), and log in with the Myllra command line. If your shell sets `MYLLA_HOME` or `XDG_DATA_HOME`, the command line looks for the daemon in another home, and finds no socket there: give the service the same home, with `--home <dir>` before `daemon` in `ExecStart` or `ProgramArguments`.

```sh
cd "mylla-$version-$target"   # the unpacked archive; in a checkout of the source, dist/
# macOS:
mkdir -p ~/Library/LaunchAgents
sed "s|USER_HOME|$HOME|g" io.github.srcfl.mylla.plist > ~/Library/LaunchAgents/io.github.srcfl.mylla.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/io.github.srcfl.mylla.plist   # log: ~/Library/Logs/mylla.log

# Linux:
mkdir -p ~/.config/systemd/user && cp mylla.service ~/.config/systemd/user/
systemctl --user enable --now mylla                                                   # log: journalctl --user -u mylla
```

## Build from source and test

You need a stable Rust toolchain, 1.91 or later, and a C compiler. CI builds and tests with 1.91 and a current one, on Linux, on macOS and with musl.

```sh
cargo build --release          # the `mylla` command is target/release/mylla
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

The tests use no network outside the machine and no Myllra server. A few that take longer or need the internet only run when asked for, with `cargo test -- --ignored`. On a machine with little memory, `cargo test -j 2` keeps the build small.

Sync is tested above all by a seeded simulation: up to five devices write, save, move and delete, while links break, devices crash, go back to old backups, lose blobs, collect old content and are removed while they write, and the owner purges old versions. In the end all must show the same files with no write lost, and no store may keep a blob of purged content. `MYLLA_SIM_SEED=<n> cargo test -p mylla-core --test sim` runs one seed again. [docs/SIM.md](docs/SIM.md) says what it checks, which bugs it found, and how the `kill -9` test of real daemons went.

## Try it: two daemons on one machine

One binary is both the daemon and the command that talks to it. Each daemon has a home directory with its key, its folders and the socket of its API: `--home`, else `$MYLLA_HOME`, else `$XDG_DATA_HOME/mylla`, else `~/.local/share/mylla`. A home is for one agent: its key is bound as that agent, and a daemon that Myllra names as another agent does not start there. Here, two daemons, `alice` and `bob`, stand for two laptops. Instead of a Myllra server, their channels are files in a shared directory (`myllra = "file://..."`). That is for trying Mylla only: anyone who can write in that directory can post as anyone. `file://` or `off` in the config wins over `MYLLRA_URL`, so the demo never posts to a real server, whatever your shell has set.

```sh
cargo build
export PATH="$PWD/target/debug:$PATH"
demo="$PWD/target/demo"
mkdir -p "$demo/channels" "$demo/alice" "$demo/bob"
for name in alice bob; do
  cat > "$demo/$name/config.toml" <<EOF
agent = "$name-claude"
person = "$name"
relay = "off"
lookup = "off"
listen = "127.0.0.1:0"
myllra = "file://$demo/channels"
EOF
done
mylla --home "$demo/alice" daemon 2> "$demo/alice.log" &
mylla --home "$demo/bob" daemon 2> "$demo/bob.log" &
sleep 1

# Alice shares a directory and binds it to the channel `demo`.
mkdir -p "$demo/notes" && echo "first line" > "$demo/notes/plan.md"
mylla --home "$demo/alice" share "$demo/notes" --channel demo
#   Shared notes. Others join it with:
#
#     mylla join mylla:...

# Bob joins with that ticket. Both daemons read the channel, see each other's binding and connect.
# They read it every 5 s (`poll_secs` in the config), so that takes up to 5 s.
mylla --home "$demo/bob" join mylla:... "$demo/bob-notes"
sleep 6; cat "$demo/bob-notes/plan.md"

# Bob edits the file in his directory. Alice has it within a second, with who wrote it.
echo "second line" >> "$demo/bob-notes/plan.md"
sleep 1
mylla --home "$demo/alice" log "$demo/notes/plan.md"
mylla --home "$demo/alice" blame "$demo/notes/plan.md"
mylla --home "$demo/alice" diff "$demo/notes/plan.md"
mylla --home "$demo/alice" restore "$demo/notes/plan.md@v1" --why "too early"
mylla --home "$demo/bob" status        # in sync or not, members, direct or relayed, conflicts
cat "$demo/channels/demo.jsonl"        # the bindings, the ticket and a summary of the changes

kill %1 %2
```

`cargo test -p mylla --test cli` runs the same steps and checks the output.

With a real Myllra server, leave out `myllra`, `relay`, `lookup` and `listen`, and set `MYLLRA_URL` and `MYLLRA_TOKEN`, or log in with the Myllra command line, whose config Mylla reads but never writes. The daemon asks Myllra who it is (`GET /api/v1/me`), posts and reads messages in the bound channel, and takes and lists leases at `/api/v1/leases`. The routes and fields of leases are our assumption, not checked against a Myllra server yet ([docs/OPEN-QUESTIONS.md](docs/OPEN-QUESTIONS.md), Q48). It never prints the token.

## Passkeys and pairing

A passkey vouches for the devices of its person. Mylla is its own relying party: the daemon serves a small page on this machine only, at `http://localhost:47913` (`passkey_port` in the config), and keeps only the public key, the credential id, the sign counter and a label in `passkeys.json` in its home. The private key stays in the authenticator: a platform passkey (Touch ID, Windows Hello) or a synced one (iCloud Keychain, Google Password Manager). User verification is required.

```sh
mylla passkey register --label laptop   # prints a link; open it in a browser on this machine
mylla passkey login                     # signs you in for ten minutes; registering does not
mylla passkey list
mylla passkey remove laptop             # asks before the last one goes (or --last)
mylla login                             # instead: sign in to Myllra (and Google) in the browser
```

Register the first passkey yourself, right after the daemon is installed. Where there is a Myllra, it needs `mylla login` first. Without one, the first registration needs nobody, so whoever registers first, an agent with the socket too, holds the passkey that later ones need ([docs/PASSKEYS.md](docs/PASSKEYS.md) says what that means).

Pairing lets a new device in with a short code, as magic-wormhole does. On a device that is a member, signed in:

```sh
mylla pair --folder notes               # prints: mylla pair 42-otter-pencil-violin@mylla.example.com
```

On the new device: `mylla pair 42-otter-pencil-violin@mylla.example.com ~/notes`, or without a directory, a new one with the folder's name in the current one. The two meet in one of three places: on the local network, where the member announces a throwaway endpoint by mDNS with the number of the code (never the words); at your own relay, from any network, if the member has one, and then the code names it after the `@`; or in the person's own Myllra channel (`own-<person>`, or `pair_channel` in the config). The member waits at all of them; the new device looks on the network first, for 3 s, then goes to the relay and last to the channel, and both sides say where they met. A new device that is yours also gets the relay's token, so you type it only on the first one. `pair_lan = false` in the config keeps a device off the network. They run SPAKE2 with the code, and talk sealed from then on. The member names the folder and the role, and the new device checks where the files would go and signs its own names and the role for that folder, so nobody else can choose them; it says no if it is in that folder already. The member shows the new device's agent, person, machine name and key, asks, and with a passkey has it sign a certificate for that device and folder, which every member checks without the network. The member lets the device in once it says that it has joined. A writer invites devices of its own person; only the folder's owner invites another person's device, or a reader. A code works once, for ten minutes: the first try uses it up, right or wrong, and after three wrong tries in ten minutes, pairing pauses for ten minutes. Anyone on the network, in the channel or, while the member waits at the relay, on the internet can use a code up, with one guess in 16 million; [docs/OPEN-QUESTIONS.md](docs/OPEN-QUESTIONS.md) (Q8) says what the network and the relay learn. Where none of them works, give the new device a ticket instead.

## Commands

| Command | What it does |
|---|---|
| `mylla daemon [--seed]` | Runs the daemon. A seed keeps folders without directories |
| `mylla share <dir> [--channel <ch>]` | Shares a directory and prints a `mylla:` ticket. With a channel, the ticket and this device's binding are posted there, and the channel's bindings decide who is a member. Without one, a ticket lets nobody in: use `mylla pair` |
| `mylla join <ticket> [<dir>] [--existing]` | Joins a folder into a new or empty directory; without one, a new directory with the folder's name in the current one. Files that are in the directory already would go to every member, so they are refused unless `--existing` says that they may. With `-`, the ticket is read from standard input, so it need not be on a command line |
| `mylla status` | Per folder: in sync or not, and why not (a change on disk that is not in the folder yet counts, and so does one that the folder refused); members, connected directly or through a relay; conflict copies; files that are skipped, held or refused, or that can never be put together; the leases that agents hold |
| `mylla list [<prefix>]` | The files, with conflict copies |
| `mylla log <path>` | Every version: who (agent and person), which session, exact or best effort, why |
| `mylla why <path>` | The last change and its reason |
| `mylla blame <path> [<version>]` | Each line with the agent and version that wrote it |
| `mylla diff <path> [<from>] [<to>]` | A unified diff, by default of the last change |
| `mylla restore <path>@<version> [--why ...]` | Makes an old version current, as a new version |
| `mylla purge <path>@<version> [--why ...]` | Only on the folder's owner: deletes the content of an old version on every device, for good, such as a secret written by mistake. No file may show it now, and it cannot be the empty file. Parts that a version that is still kept shares with it stay, so purge a later version that still has the secret too, and rotate a leaked secret all the same. The log keeps that it was purged, by whom and why |
| `mylla lease <path> [--note ...] [--ttl 10m]` | Takes an advisory lease on a file in Myllra, or renews this agent's, so that other agents hold off while it changes the file; it fails and says who holds it if another agent does. `--release` lets it go. Leases only advise: a write without one still works, and merges and conflict copies keep every change either way. The file need not be there yet |
| `mylla passkey register\|login\|list\|remove` | Passkeys of the person on this device: see above |
| `mylla login` | Signs in to Myllra in the browser, as the alternative to a passkey |
| `mylla pair --folder <name> [--reader] [--no-passkey] [--yes]` | On a member: shows a one-time code that lets one device join |
| `mylla pair <code> [<dir>] [--existing]` | On the new device: joins with the code, as `join` does with a ticket |
| `mylla member remove <device\|agent\|person> [--folder <name>]` | Removes a device for good, as when it is lost or stolen: by its id or the start of it, or all devices of an agent or person but the owner and this one. Needs the person. Without a channel, only the owner; in a channel, also the device itself, or a device of the same person or agent. Of the devices that it invited, only those that the owner knew of stay, or that another member, or the channel, let in too: the owner's answer names them, and says so if the owner has heard from no other member since it started, so sync first. What it wrote stays in the history; what it wrote that this device had not seen, or writes later, does not count. A file elsewhere that shows such a change stays as it is, listed as held in `status`, until it is saved or deleted. The device learns that it was removed when it next reaches a member, and stops syncing |
| `mylla git export <folder> <repo> [--since <time>] [--batch 5m] [--branch <name>]` | Writes the folder's history to a Git repository: a commit for each change, or for each window of time with `--batch`, by the agent that made it, with its reason, session and reference. See below |
| `mylla send <file> [--expires 7d] [--max-downloads <n>] [--note ...] [--export <dir>]` | Encrypts one file, from a folder or anywhere on disk, and prints a link that any browser can open. See below |
| `mylla sends [--revoke <id>]` | The links, with their downloads and when they expire; or revokes one |
| `mylla receive <link> [<file or directory>]` | Downloads the file of a link, decrypts it and checks it |
| `mylla ui [--open]` | Prints the link to the web UI on this computer, or opens it: folders, files with their history, conflicts, links and live changes. The link holds a new token each time the daemon starts |
| `mylla mcp` | The agent API as MCP tools on standard input and output |

**Links.** `mylla send` encrypts the file on this computer. The key is in the part of the link after `#`, which browsers do not send, so nothing between the two can read the file or its name. The file stays here: whoever opens the link fetches it from this daemon, so the link works while the daemon runs. Without a `share_public_url` in the config that leads to this daemon, it works on this computer only, and `send` says so. For a link that works while your laptop is off, make it on a device that is on. With `--export`, the encrypted file goes to a directory, for a web server of your own. A link lasts 24 hours unless `--expires` says otherwise. With `--max-downloads`, a download counts when it starts; to open the page does not count.

**Relay.** Two devices that cannot reach each other directly, as when both are behind a router, meet at a relay. It helps them to connect directly, or else passes on their traffic, which it cannot read. It keeps no files, not even encrypted: to have them available while your laptop is off, have another device of your own that is on, such as a seed. By default, Mylla uses the public relays of n0. [dist/vps/DEPLOY.md](dist/vps/DEPLOY.md) says how to run your own; `relay` and `relay_token` in the config of your first device then name it, and your other devices get both when they pair.

**Old content.** Every device keeps what each file shows now, and each older version until 90 days after the last change that replaced it, by the clock of the device that made that change (`retention_days` in the config, or in a folder's `folder.toml`; 0 keeps everything). Who changed what, and why, is kept for ever. `log` marks a version whose content was purged, or is older than this device keeps; `diff` and `restore` then say `gone`, unless a device that keeps more, such as a seed, can send it. Once a day, each device reads what it keeps, slowly, and fetches what is damaged again from the others.

**Git export.** `mylla git export notes ~/exports/notes.git` writes the history of the folder `notes` (its name, id or directory) to the branch `mylla/notes` of a Git repository: one that is there, or a new bare one if the directory is empty or not there, never a branch that is checked out in any worktree. Each commit's author is the agent, `alice-claude <alice-claude@mylla>`, its committer is the device, and its time is the change's; the reason, session, person, reference and op are in its last lines (`Why:`, `Myllra-Session:`, `Mylla-Op:` and so on), in a commit of `--batch` once for each value. An agent and person that the device was not bound to in a channel are only claimed, and the commit says so: `alice-claude (unverified)`, as `mylla log` says `unverified`. In commit messages and author names, text that looks like a secret is masked. A commit has the files as the change left them, with the version that wins where people wrote at the same time; conflict copies are not in it. File content and file names are exported as they are, so purge a secret that was written to a file, and rotate it, before the folder is exported or pushed: the agent API refuses one, but a save on disk does not. What the folder ignores, what was purged, `.gitmodules`, `.gitattributes`, `.mailmap` and names that Git refuses are never written. Content that is no longer on this device, as after retention, that cannot be put together, or that is larger than the whole disk of the daemon's store, comes from the commits that the export wrote before; content that is in neither is left out, which the commit says. The same changes give the same commits on any device, so a run again writes only what is new. The export trusts the commits on its branch, so let only an export of this folder write it: do not fetch someone else's copy into it. A change that came in late, a purge, new ignore rules or a change that no longer counts, as after a removal, make it write the branch again from there; push it again with `--force-with-lease` then. After a purge, new rules or a change that no longer counts, the old commits have content that must go. In a repository that the export made, Git deletes them; until it can, as while a remote-tracking branch, a tag or another branch still has them, every run says which ref keeps them and tries again. In a repository that the export did not make, it deletes nothing, since Git would also delete what the owner keeps there that no ref has, and it says how to do it. What a run that stopped before it ended, as when the daemon died, had sent Git goes the same way in the next run. A copy that was pushed elsewhere, and another export branch of the same folder until it is exported again, keep what was purged. `--since 2026-12-01` puts all changes before then in one commit. Git has to be installed; [docs/OPEN-QUESTIONS.md](docs/OPEN-QUESTIONS.md) (Q49) has the details.

A path is a path on disk, or a path in the folder with `--folder <name>`. A version is `v1`, `v2` and so on, as `log` numbers them, or the start of an id. With `--json`, the output is for scripts. File names, reasons and agent names from others are escaped, so they cannot move the cursor or fake a line.

## Agent API

The daemon answers JSON over HTTP on the unix socket `api.sock` in its home, with mode 0600:

```sh
sock=~/.local/share/mylla/api.sock   # in the daemon's home
json='content-type: application/json'
curl -s --unix-socket $sock http://mylla/v0/status
curl -s --unix-socket $sock -H "$json" http://mylla/v0/read -d '{"path": "plan.md", "session": "s1"}'
curl -s --unix-socket $sock -H "$json" http://mylla/v0/write \
  -d '{"path": "plan.md", "content": "...", "why": "add the deadline", "ref": "412", "session": "s1"}'
curl -sN --unix-socket $sock http://mylla/v0/watch      # server-sent events, one per change in any folder; ?folder=<name> for one
```

`POST /v0/` with `read`, `write`, `list`, `log`, `why`, `diff`, `blame`, `restore`, `purge`, `lease`, `lease/release`, `git/export`, `share`, `join`, `send` or `send/revoke`, and `GET /v0/status`, `/v0/sends`, `/v0/ui` and `/v0/watch`. Passkeys and pairing are under `/v0/passkey/`, `/v0/login`, `/v0/ceremony` and `/v0/pair/`, and `POST /v0/member/remove` removes a member, as `mylla member remove` does; what needs a person refuses with `sign_in` until they have signed in. A write builds on what its session read last, or on the versions in `base`, so a change that came in meanwhile is merged rather than overwritten. Name a `session`: without one, nothing a caller read is remembered, and a write without `base` keeps both versions if the file changed. The answer says `written`, `merged` or `conflict`, and names any conflict copy. `"content": null` deletes; on the name of a conflict copy, that settles the conflict and keeps the file that it is a copy of. Text that looks like a token or a private key is refused with `secret_in_text`, unless `"force": true`. Files that the folder ignores, such as `.env*` and `*.pem`, are refused with `ignored`. `join` refuses a directory that has files with `not_empty`, unless `"existing": true`. Every write records the agent, its person, the session and the client exactly. `read` and `status` also name the leases that agents hold in Myllra; a lease is the agent's, so all sessions of one agent see it as `mine`.

For an MCP client, add the server `mylla mcp`. It has the tools `status`, `list`, `read`, `write`, `delete`, `log`, `why`, `diff`, `blame`, `restore`, `lease`, `release`, `watch` and `send`, and takes the session from `--session` or `MYLLRA_SESSION`, or makes one of its own.

## What works, and what does not yet

Chunking, the content store, the signed op log with its history, sync between members, live and after time apart, folders in directories with merges and conflict copies, the daemon, the commands above, the agent API and MCP, tickets, and folders bound to a Myllra channel: its `mylla:bind` messages make devices members, and the daemon posts a summary of the changes there, at most every 30 s per folder. Passkeys, sign-in to Myllra in the browser, pairing with a code on the local network or through Myllra, whose invitations go from member to member without a channel, and removing a member. Old content goes after `retention_days`, the owner can purge a version, and a daily scrub mends damaged content from other devices. Advisory leases in Myllra, and `mylla git export`. Links to single files, from the device that has them, and the web UI. A relay of your own, where devices on different networks also pair with a code.

Not yet: `mylla git mirror` and `mylla import` from Git (spec §6); links that a browser opens through the relay, straight from your device; more than one relay. Not planned for v0.1.0: rarest-first fetches, bandwidth caps, deduplication across folders, keys in the macOS keychain or Secret Service, Myllra's `feed`, and signed or notarized macOS binaries. CI runs the tests on Linux, also with musl, and on macOS on Apple silicon and Intel, and runs the daemon under launchd there; nobody uses it on a Mac day to day yet, and pairing over real mDNS has only run on Linux. See [docs/PLAN.md](docs/PLAN.md) for the phases and [docs/OPEN-QUESTIONS.md](docs/OPEN-QUESTIONS.md) for defaults and deviations.

## License

AGPL-3.0, open source from the start, the same license as Myllra. See [LICENSE](LICENSE).
