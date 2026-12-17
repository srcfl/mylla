# Handoff: where v0.1.0 stands (2026-12-17, updated after 021c65d)

The work stopped here on purpose, to go on on a larger machine. Remove this file before PR #1 is merged.

## State

- Branch `claude/v0`, pushed. PR #1 is open against `main` (663b8e1). Nothing is merged, tagged or released.
- These steps are done and approved by both reviewers: fixes from the first run, storage (GC, purge, scrub), members (removal, leases), tools (git export, pairing), platform (macOS, musl, Rust 1.91, `release.yml`), the simulation and the chunk tree. The release review of the whole branch ran 3 rounds.
- The macOS pair test failed because of a real bug, fixed in 021c65d: the new device made its `Owed` only after the send of its hello returned, so a Ctrl-C in that gap told the member nothing, and it bound the device after 60 s. A new test holds the gap open.
- The minor findings of review round 2 were fixed in 6b0943a (round 3), except two: the T4 failure of 2026-12-16 is still not explained (`docs/SIM.md`), and the simulation cannot catch a file showing purged content that starts a collection at every look (a unit test covers it).

## Runs on 021c65d

Every gate passes: fmt, clippy, `cargo test`, T3 (2,000 seeds) and T4 (50 rounds of kill -9), see `docs/SIM.md`. Every CI job passes, macOS included, and the release dry run.

## What blocked the tag, all done

1. **Fredrik decided both things on 2026-12-17:** he accepts Q11 and §7 for the first release (`docs/OPEN-QUESTIONS.md`).
2. **The last release review is done.** The review of the whole branch on 2026-12-17 found two major problems, fixed in 08b1e0d (a device whose hello seemed to fail was bound after 60 s) and 0d4c327 (two ceremonies at once could find the passkey page's port taken). A review of those fixes found no important problems.
3. **The PR #1 description is up to date** (2026-12-17). The release notes are in `docs/releases/v0.1.0.md`.

## How to go on

`git fetch --all --prune`, then check out `claude/v0`. Run the gates:

- `cargo fmt --check`
- `cargo clippy --locked --all-targets -- -D warnings`
- `cargo test --locked`
- the simulation (see `docs/SIM.md`)

Then:

1. Remove this file. Once CI is green, merge PR #1, tag `v0.1.0` on `main`, and let `release.yml` publish the binaries.
