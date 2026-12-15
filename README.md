# Mylla

A live, attributed shared folder for agents and people. Working name; an extension next to [Myllra](https://github.com/srcfl/myllra), in a separate repo. Myllra's core is not changed.

**v0 promise:** put a folder in Mylla. Every machine and agent that is a member sees every write within about a second. Every write carries a verified "who, which agent, which session, why", and every past version is one command away. Nobody commits, pushes, pulls or resolves anything to get there.

## How it works (from the spec)

- **Content:** files are split with FastCDC (min 16 KiB, avg 64 KiB, max 256 KiB). Each chunk is addressed by its BLAKE3 hash and stored as an iroh-blobs blob. Only changed chunks are sent, and they can be fetched from any peer that has them (BitTorrent-style multi-source, verified streaming).
- **Metadata:** every change is a signed op in the writer's own append-only, hash-chained log (Ed25519 device key). `parents` link versions into a per-path DAG, so concurrent writes stay visible.
- **Conflicts:** concurrent text edits get a deterministic line-based 3-way merge. Anything that cannot merge becomes a `name.conflict-<agent>-<ts>.ext` copy. Nothing is silently dropped.
- **Transport:** Rust with iroh 1.0 (QUIC, hole punching, relay fallback), protocol ALPN `mylla/0`.
- **Identity and membership:** Myllra provides identity (people, agents, keys), and the bound Myllra channel decides who is a member. People log in with passkeys through their IdP (Google Workspace). Agents use keys that a person delegated.
- **Git:** not replaced. `mylla git export` turns history into commits when something should become reviewed code.

## Status

v0 is being built by Claude Code on Fredrik's Mac mini. See [docs/SPEC.md](docs/SPEC.md) for the full spec and [docs/OPEN-QUESTIONS.md](docs/OPEN-QUESTIONS.md) for defaults taken on questions that are still open. Since 2026-12-14 the license is decided: AGPL-3.0, and the repo is public. Native passkeys (WebAuthn) in Mylla itself are wanted as a first-class part of v0, with Myllra/Google sign-in as an alternative.

## Build and test

You need a stable Rust toolchain, 1.91 or later.

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

The tests use no network outside the machine. A few that take longer or need the internet only run when asked for, with `cargo test -- --ignored`.

There is no `mylla` command yet. So far, there is chunking, the content store, the signed op log with its version history, the index that brings a folder back after a restart, sync: devices that are members of a folder get each other's ops and content, live and after they were apart, and files: a folder lives in a directory, where saved files become versions and versions from others appear, with merges and conflict copies when two changed the same file. There is no way yet to start it outside of the tests. See [docs/PLAN.md](docs/PLAN.md) for the phases.

## License

AGPL-3.0, open source from the start, the same license as Myllra. See [LICENSE](LICENSE).
