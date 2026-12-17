# Handoff: where v0.1.0 stands (2026-12-17)

The work stopped here on purpose, to go on on a larger machine. Remove this file before PR #1 is merged.

## State

- Branch `claude/v0` at 7c9ba1d plus this file, all pushed. PR #1 is open against `main` (663b8e1). Nothing is merged, tagged or released.
- These steps are done and approved by both reviewers: fixes from the first run, storage (GC, purge, scrub), members (removal, leases), tools (git export, pairing), platform (macOS, musl, Rust 1.91, `release.yml`) and the simulation (2,000 seeds, 50 kill -9 rounds).
- The chunk tree took out the size limit on a file. Its two open DoS findings, `read_start` with chunks of 0 bytes and `Folder::write` on a record with a huge claimed size, were fixed in the first round of the release review (up to 3c85303).
- The release review of the whole branch ran 3 rounds. The third round of fixes was stopped while it worked on the macOS test below.

## CI at 7c9ba1d

Every job passes except `macOS (macos-15)`. There, `a_device_that_stops_while_asked_is_not_bound_through_a_channel` failed at `crates/mylla/tests/pair.rs:508` (run 49978166734). On Linux it passed 300 times on its own. It looks like a timing problem on a runner with 3 cores, where all 15 pair tests run at once. The release dry run (4 targets, checksums, version) passes.

## What blocks the tag

1. **Fredrik decides two things.** See "Waiting for Fredrik before v0.1.0" in `docs/OPEN-QUESTIONS.md`:
   - **Q11:** whether he accepts that the work for a file follows its claimed size.
   - **§7:** whether he accepts the metadata cost of an edit, and T7 at 10,000 files.

   The third item there, §4.2, no longer waits.
2. **The macOS pair test is green again.**
3. **A last release review finds no major problems.**
4. **The PR #1 description is up to date.** It still says "files limited to 64 GiB" and other things that are no longer true. The release notes are in `docs/releases/v0.1.0.md`.

## Minor findings still open (release review, round 2)

- `sync/folder.rs` (~597): a race in the not-here memo. If `is_here_without_room` starts before a fetch ends, it can put content back after `arrived()` removed it. The effect lasts until the next start. Not in the docs.
- `sync/upkeep.rs:135` and `fs/mod.rs` (~1494): background repairs (the scrub, a lost blob) fetch at `Priority::Asked`, though nobody waits for them.
- `docs/SIM.md`: the T4 failure of 2026-12-16 is still not explained. Under load, Bob was not in sync within 90 s. Alice takes 30 to 41 s to be back in sync after a kill -9.
- `README.md`: the Agent API list leaves out `/v0/member/remove`. The service install snippets run in the wrong directory: the download directory, not `mylla-$version`.
- The simulation cannot catch it if a file showing purged content starts a collection at every look again. A unit test covers it.

## How to go on

`git fetch --all --prune`, then check out `claude/v0`. Run the gates:

- `cargo fmt --check`
- `cargo clippy --locked --all-targets -- -D warnings`
- `cargo test --locked`
- the simulation (see `docs/SIM.md`)

Then:

1. Fix the macOS test and the minor findings.
2. Run one more review of the whole branch.
3. Update PR #1.
4. Once the decisions above are given and CI is green, merge PR #1, tag `v0.1.0` on `main`, and let `release.yml` publish the binaries.
