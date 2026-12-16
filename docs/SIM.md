# Simulation and crash tests

Decision D20 in [PLAN.md](PLAN.md): every bug gets a seed. This file says what the simulation does, what it checks, what it cannot see, which seeds found bugs, and how the runs went. Targets T3 and T4 are in PLAN section 2.

## Running it

~~~sh
cargo test -p mylla-core --test sim                                      # seeds 0 to 99 and the listed ones
MYLLA_SIM_SEED=2598 cargo test -p mylla-core --test sim -- --nocapture  # one seed again, with what happened in it
MYLLA_SIM_SEEDS=10000 MYLLA_SIM_FROM=0 cargo test --release -p mylla-core --test sim -- --nocapture
cargo test -p mylla --lib fs::in_memory                                  # the directory in memory against a real one
MYLLA_DIRS_SEEDS=1000 cargo test -p mylla --lib fs::in_memory            # more of it
MYLLA_CRASH_ROUNDS=50 cargo test -p mylla --test crash -- --nocapture    # T4: kill -9, 50 rounds
~~~

A failing seed does not stop the others. At the end, the test names all seeds that failed, and each one can be run again on its own. The same seed always gives the same run: `the_same_seed_gives_the_same_run` checks that the trace hash of five seeds is the same twice.

[`crates/mylla-core/tests/sim/seeds.txt`](../crates/mylla-core/tests/sim/seeds.txt) lists the seeds that found bugs. They run every time. A change to the simulation gives every seed another meaning, so each bug also has a small test of its own, which stays when the seed no longer finds it.

CI runs the 100 seeds in every `cargo test`, and 1,000 more in a release build (T3).

## What a run is

`crates/mylla-core/tests/sim/main.rs` runs the real engine of `mylla-core` (decision D1), one per device, with a disk, a network and a directory in memory. One ChaCha8 seed decides everything.

- **Devices:** 2 to 5, the seed decides how many. Device 0 owns the folder. Device 1 has a Mac's disk, where `Notes.md` and `notes.md` are one file. Device 2, where there is one, has a disk without an executable bit, and on odd seeds that disk shows every file as executable, as FAT does.
- **Writes:** 250 random steps. Agents write, delete, move and restore through the engine, often on an old base (D2). People save files in place or through another file, rename them, delete them, flip the executable bit and make directories, also in the middle of a swap (D3). Eight names clash on purpose: letter case, a file where a directory should be, a name that looks like a conflict copy, and a non-ASCII one. One write in eight is a file of more than 1 MiB, which has its own turns and limits.
- **Network:** links are ordered, as QUIC streams are, but break at any time, and each end notices that on its own. Messages wait for a random time, so links overtake each other. Devices split into two sides that cannot reach each other, and two links can exist between the same devices for a while, so ops come twice.
- **Faults:** a crash after any effect and between any two steps of a swap, a crash that undoes a swap that was not synced, a restart that loses blobs, a restore of an old backup of the index (D8), lost files in the content store, a peer that has only part of a blob, removed devices, writers made readers, new keys, clocks that jump by up to 90 s, and devices that change how long they keep old content.
- **Healing:** all trouble stops, every member learns all members, the devices are connected in a random tree, and they run until nothing is left to do, or fail after 100,000 steps or 50 rounds of file changes.

## What it checks

During the run:

1. An op that goes to a peer is stored first (D8).
2. A device that was told of later ops of its own does not write before it has them, unless it has waited for long enough (D8).
3. No more content is asked for at once than the turns allow, per device and priority.
4. No file on any disk, at its name or a temporary one, has content that nobody wrote: each has what a person saved there or what an op brought. The daemon writes a file only when all of its content is here, so nobody ever sees a part of one.
5. A temporary file is removed only if its content is in the folder's history (D3).
6. After a restart, the state from the index is the state that the engine had.

After healing:

1. All members have the same ops that count, the same heads for every path, the same tree, and an index that loads to the same digest.
2. **No lost write:** every op that counts is shown, at its path or in a conflict copy, unless an op whose writer had seen it replaced it. This is worked out from the ops' parents, not from the versions, since a check of versions cannot see that two writes were taken for one. The only exceptions are ops that only a restored backup had and nobody else, and ops on a device that was removed before it could pass them on.
3. Every member has the content of every version that counts, old ones too, unless the only copy was lost or a member does not keep it (retention, below).
4. Every member's directory shows exactly the folder's files, with the right content and executable bit, and no temporary file that nobody knows of. A reader's own changes stay on its disk and are not checked. A file that shows a change which stopped counting, as one by a device that was removed after it was written here, stays as it is (`Engine::held`, OPEN-QUESTIONS Q46): every op of what it shows must not count, and only the files of the folder that it, or a file that waits for it, is in the way of may be missing (`Engine::kept_out`). A file on disk that the folder neither shows nor holds has to be one that waits to be moved to such a name, or to the name of a held file (decision D7). A conflict copy counts as moved when the file that it shows was moved, from the name that the folder had for that file.
5. Every kind of trouble happened in at least one seed of fifty, so that the simulation is not too kind.

## The directory in memory against a real one

The simulation is only as good as its directory in memory (`crates/mylla-core/tests/common/dir.rs`). `crates/mylla/src/fs/in_memory.rs` puts it and a real directory through the same 300 random changes per seed, by people (`write`, save through another file, `rm`, `mkdir -p`, `mv`, `chmod`) and by the daemon (`Dir::create`, `Dir::swap`, `Dir::remove`, `Dir::remove_empty_dirs` of `mylla::fs`), and after each change compares what worked, the files with their text and executable bit, the directories, which file each one was before (by inode), whether its time changed, and the daemon's own listing. It runs on the disk of the machine, so on a Mac it also checks letter case.

It found two ways in which the directory in memory was kinder than a real one. Both are fixed in the test code:

- It had no empty directories. A directory went away with its last file, but `rm plan/a.md` leaves `plan` behind, and nothing syncs empty directories. With them, the simulation found the first bug below at once.
- `mv plan plan/a.md` worked, since it took the file away before it looked at the path.

On macOS in CI (2026-12-16), on APFS, which ignores letter case, it found two more, both in `mv`, and both are fixed in the test code too:

- A file that is moved onto another whose name differs only in letter case keeps the spelling of the one that it replaces: `mv a/b/c Notes.md` over `notes.md` leaves `notes.md`. The model took the new spelling.
- `mv Notes.md Notes.md`, where the file is spelled `notes.md`, changes nothing. The model gave the file the new spelling.

## Bugs found in this phase

| Seed | What happened | Fix | Its own test |
|---|---|---|---|
| 7 (also 9, 12, 22) | An empty directory that a person left behind, or made, had the name of a file that another device wrote. The file never came, and the devices disagreed for good | `mylla::fs` removes a directory with the name of a new file if it has nothing in it but empty directories, 16 levels at most, and follows no link. Anything else in it, even an ignored file, keeps it, and the file stays blocked (OPEN-QUESTIONS Q42) | `fs::dir::tests::an_empty_directory_with_the_name_of_a_new_file_goes` |
| 2598 | A device that could not write a change (a reader, or one waiting for its own ops) refuses it and leaves the file alone. If the person then took the change back, for example by moving the file away and back, the file was as the disk table knew it, so no look read it again, and it stayed refused: the folder's later versions never came to it until a restart | A look reads a refused file again, also if it seems unchanged | `files::changes::are_refused_no_more_when_they_are_taken_back` |
| 37 (also 26, 44, 67, 94, 116, 121, with random cutoffs) | A device that no longer kept an old version got an op that built on it, from a device that had been away, so the version was kept again. The engine asked for it only at the next collection, up to 6 hours later, and the merge with it waited as long | The engine asks for the content of what an op that counts replaces, also below ops that do not count, as soon as the op comes, if it is kept again (`Engine::kept_again`) | `a_version_that_a_new_op_builds_on_is_fetched_again` in `crates/mylla-core/tests/engine.rs` |

Found in earlier phases, each with a test of its own (PLAN section 7): ops that built on a late op of a reader waited forever if only the reader had it; the two sides of a forked log waited for each other; two places had slightly different rules for which ops are late; a device could claim that a content was here when it settled a conflict; a moved file and a name in its way waited for each other; devices whose disk keeps no executable bit disagreed about it.

## Kill -9 (T4)

`crates/mylla/tests/crash.rs` starts two real daemons, as processes, that share a folder through channels in a directory. In each round, people save files on both disks, some new and one again and again in place, every 7 ms, and an agent writes through the API of each daemon. One daemon, in turn, is killed with `kill -9` after 50 to 600 ms, the saves and writes go on for up to 300 ms more, and it is started again. Then both must have every file as it was saved last, every write that the API answered must be in the log of its file on both, and there must be no temporary file, no conflict copy, and nothing left over or blocked.

A daemon only knows the address of a device that was in its ticket when there is no lookup service, as in the test. So when the device that shared the folder is killed, it waits until the other one gives up on the old connection and dials again, which QUIC does after 30 s (OPEN-QUESTIONS Q43). The other one, which has the address in its ticket, is back in sync within a second. `cargo test` runs two rounds, one for each daemon.

In the 50 rounds, a daemon answered again 0.1 to 0.7 s after its start, more as the folder grew to 4,400 files. Bob was back in sync after 0.5 to 10 s, Alice after 30 to 31 s. The agent's writes went through more slowly as the folder grew: 93 in the first round, 2 to 5 per round once it had 3,000 files, while the saves kept on every 7 ms. Nothing was lost, but an API write that waits that long on a busy folder is worth a look.

## Results

| Date | Commit | What | Result |
|---|---|---|---|
| 2026-12-14 | Sync phase | 10,000 seeds, 4 devices, no files | passed, 15 min in a release build |
| 2026-12-15 | Files phase | 5,000 seeds, 4 devices with directories | passed, 8 min in a release build |
| 2026-12-15 | Sim phase, before the fixes | 10,200 seeds, 2 to 5 devices, large files | passed, 3 × 6.5 min in parallel |
| 2026-12-15 | Sim phase, with empty directories | 10,200 seeds | seed 2598 failed (the refusal bug) |
| 2026-12-15 | Sim phase, with both fixes | 30,000 seeds, 0 to 29,999 | passed, 6 × 9 min, three at a time in a release build |
| 2026-12-15 | Sim phase | the CI step: 1,000 seeds from 100, and the listed ones | passed, 101 s in a release build |
| 2026-12-15 | Sim phase | directory suite, 1,000 seeds of 300 changes on btrfs | passed, 63 s |
| 2026-12-15 | Sim phase | kill -9, 50 rounds, 25 kills of each daemon | passed in 36 min, a debug build: 4,393 saves and 383 API writes, none lost, no conflict copy, no temporary file left |
| 2026-12-15 | Storage, with random cutoffs | the CI step: 1,000 seeds from 100, and the listed ones | passed, 103 s in a release build. The first try left 9 of seeds 0 to 99 unsettled: the heal links members in a tree, and old content cannot pass a member that does not keep it, so now only what every member keeps must reach all |

## What the simulation cannot see

- **Durability.** The disk in memory is either stored or not. fsync, power loss and the page cache are covered by `crates/mylla/tests/store.rs` (a copy of an open store, as a `kill -9` leaves it, and one after a reboot), the index tests, and the kill -9 test above.
- **Power cuts** are modelled, not done. `after_a_power_cut_a_scrub_fetches_what_was_lost` in `crates/mylla/tests/sync.rs` closes a device's store and then takes from it what a page cache that was never written would: the files of the blobs that came last are zeros, or end early, and iroh-blobs' database still counts them as complete, as after a power cut within seconds of a clean close. The index is kept as it is, since SQLite syncs each commit (`synchronous = FULL`). After the restart, every acknowledged write is there and the digest is the same (D8), the store cannot read the damaged files, a damaged node of a chunk tree is found when the folder opens and fetched as any missing blob is, and a scrub finds the damaged chunks and fetches them again from the peer that has them. `a_crash_during_a_collection_keeps_what_it_keeps` in `crates/mylla/tests/gc.rs` copies a store again and again while a collection deletes, and each copy still has everything that the collection keeps. A real power cut would add what a model cannot: whether the file system, the disk's cache and SQLite really keep what they say they synced, a database of iroh-blobs that loses its own tail (we only model its data files), damage in the middle of a file rather than at its end, and what macOS does, where `fsync` does not reach the disk without `F_FULLFSYNC`. It needs a machine whose power we can cut, or a VM whose disk can drop unsynced writes, such as one under `dm-log-writes`.
- **Retention and purge.** Now and then a device's config changes, and from then on, also after a restart, it keeps only the content that was replaced at some random time or later, or all of it. The heal starts with a collection on each member, as after a start, and runs one more if nothing else would ask for what is missing. The heads and the files must still agree. Content that a device keeps is checked as before, but only what every member keeps must reach every member, since a device gets content only from those it has a link to, and the heal links the members in a tree. The simulation never purges. Retention with removed devices, and purges, are also tested in `crates/mylla-core/tests/state.rs` and `engine.rs` (who may purge, what a purge names, that it waits for its op, that purged and expired content is neither kept nor fetched, also after a start), in `crates/mylla/tests/gc.rs` (what a collection keeps, also next to a record whose size or tree is wrong, a failed import, an import or a fetch during a collection, a crash during one, and that a purged small file leaves no bytes in the store's files), and with real devices in `crates/mylla/tests/sync.rs` and `api.rs`. Random purges would need the simulated people to change a file whose content was purged, as the engine refuses to write it.
- **Real timing.** Time in the simulation is a counter. Timeouts, backoff and the QUIC idle timeout are only in the integration tests.
- **Records and the channel.** Members come as a set that only grows. Channel bindings, invitations, pairing and passkeys are tested in `crates/mylla/tests`, not here.
- **Blobs.** Content arrives whole, in part, or not at all, and the simulation's content has no chunk tree. Chunk by chunk transfer, the walk of a file's tree in windows, damaged chunks and nodes, and repair are tested in `crates/mylla-core/src/chunk.rs`, `crates/mylla/tests/store.rs`, `crates/mylla/src/sync/fetch.rs` and `crates/mylla/tests/sync.rs`.
- **The watcher.** The simulation looks at random places, or at all of them. Missed and coalesced events are covered only by the full look every 10 minutes and the tests in `crates/mylla/tests/fs.rs`.
- **Ignored files and links** in the directory are tested in `crates/mylla/src/fs` and `crates/mylla/tests/fs.rs`, not in the simulation.
