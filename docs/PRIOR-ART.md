# Prior art: what we learn, and how Mylla does it better

Read on 2026-12-14. The aim is not to copy these tools but to keep what people love about them and avoid what hurt them. Each lesson points to a design decision (D1 to D20) in [PLAN.md](PLAN.md).

Claims come from the linked source. *Unverified* marks what we did not confirm in a primary source.

## magic-wormhole: two people, one short code

**Right.** A human can say the code out loud. SPAKE2 turns a weak code into a strong key, so a passive listener learns nothing and an active attacker gets one guess per code. The number in front (the nameplate) only routes; the words are the secret, and the server never sees them, not even hashed. The mailbox server introduces the peers, and bulk data goes directly or through a relay that only sees ciphertext.

**Bit them.** The default is 16 bits: one chance in 65,536 per attempt for someone who controls the network or the mailbox server. Nameplates can be reused at once, which makes a full man-in-the-middle easier. The shared mailbox server is a single point of failure that anyone can flood, and the author writes that he has no good mitigation. ([known vulnerabilities](https://magic-wormhole.readthedocs.io/en/latest/attacks.html), [server protocol](https://github.com/magic-wormhole/magic-wormhole-protocols/blob/main/server-protocol.md))

**Mylla.** Use the code once, to add a *device*, not once per file. After that, the devices know each other by key. Three words (24 bits), one try, ten minutes, and the member sees who is joining before saying yes. The meeting place is pluggable, so there is no one server to flood. (D16, D17)

## croc: the same idea, made effortless

**Right.** One command on each side, resume, and a relay that just works. It now also has a post-quantum hybrid PAKE and limits on handshakes and rooms per relay ([README](https://github.com/schollz/croc)).

**Bit them.** A [2023 audit of 9.6.5](https://www.openwall.com/lists/oss-security/2023/09/08/2) is the best checklist we found:

- The sender chose the path, so `../.ssh/authorized_keys` was possible ([#593](https://github.com/schollz/croc/issues/593)), and zip mode skipped the overwrite prompt ([#594](https://github.com/schollz/croc/issues/594)).
- File names with terminal escape codes could hide other files in the output ([#595](https://github.com/schollz/croc/issues/595)).
- The first characters of the secret were used as the room name ([#596](https://github.com/schollz/croc/issues/596)).
- Local IP addresses were sent before encryption started ([#597](https://github.com/schollz/croc/issues/597)).
- The code on the command line was visible to every local user in the process list ([#598](https://github.com/schollz/croc/issues/598), CVE-2023-43621).

All five issues are closed today. We did not check each fix.

**Mylla.** Peers' paths, names and lengths are hostile input from the first byte. The routing number and the secret words are generated separately. The code can be typed at a prompt instead of on the command line. (D12, D13, D17)

## Syncthing: the closest relative

**Right.** No central server, device keys as identity, an open protocol (BEP), temp file plus rename, delta index exchange, and blocks fetched from several devices. An index ID tells peers when a database was reset ([BEP](https://docs.syncthing.net/specs/bep-v1.html)).

**Bit them.**

- **The wall clock picks the loser.** The file with the older modification time becomes the `.sync-conflict` copy, so a wrong clock decides. That copy is then an ordinary file that syncs everywhere ([docs](https://docs.syncthing.net/users/syncing.html)). Clutter and duplicates follow ([#2619](https://github.com/syncthing/syncthing/issues/2619)), and the most wanted issue we found with "sync-conflict" in the title asks only to *see* how many there are ([#8114](https://github.com/syncthing/syncthing/issues/8114)).
- **History is off by default and one-sided.** Versioning keeps old copies only for changes from *other* devices. Your own overwrite is not saved ([docs](https://docs.syncthing.net/users/versioning.html)).
- **Deletes are forgotten** after fifteen months in 2.0 ([notes](https://github.com/syncthing/syncthing/blob/main/relnotes/v2.0.md)). A device that was away longer could bring files back (our inference).
- **Rolling weak hash.** It saved about 0.8% of transferred blocks, but needed a full read of the destination file before each sync. Removed in March 2025 ([PR #10005](https://github.com/syncthing/syncthing/pull/10005)). Our spec links #6674, an earlier proposal that was closed in 2020.
- **Metadata leaks.** Global discovery servers can map device IDs to IP addresses and see who talks to whom, and anyone may run a public relay ([security](https://docs.syncthing.net/users/security.html)).

**Mylla.** Order comes from signed causality, not clocks. Text merges first. What cannot merge is *shown* as a conflict copy but is not a new file, so it cannot multiply, and `mylla status` counts it. Every version from every writer is in history. Deletes are never forgotten. Content-defined chunks give the shifted-data benefit at write time, with no extra read when syncing. Syncthing's numbers are still a warning: expect the gain mainly in large files with inserts. (D4, D5, D8, D9, D11, D15, D18)

## iroh and sendme: the ground we stand on

**Right.** Dial a key, not an address. Hole punching with relay fallback, and BLAKE3-verified streaming with resume. sendme is the whole experience in two commands.

**Bit them, or will bite us.**

- Tickets are over 100 characters, and users ask for croc-sized codes ([sendme #80](https://github.com/n0-computer/sendme/issues/80)). Users also cannot tell whether a relay was used ([#112](https://github.com/n0-computer/sendme/issues/112)).
- A default `iroh-blobs` provider serves any blob to anyone who connects and knows the hash. Access control is the application's job (read in the 0.105 source, `EventMask::DEFAULT`).
- The `iroh-blobs` README says the current line is not yet production quality, and recent releases fixed garbage collection races that could remove live blobs ([changelog](https://github.com/n0-computer/iroh-blobs/blob/main/CHANGELOG.md)).
- Relays see IP addresses, timing and volume, never content. The public ones are for development only ([privacy](https://docs.iroh.computer/concepts/security-privacy)). By default, endpoints publish their id and home relay to n0's DNS server ([address lookup](https://docs.iroh.computer/concepts/address-lookup)).
- [iroh-docs](https://github.com/n0-computer/iroh-docs) keeps one entry per key and author, with a timestamp. That is a good primitive, but there is no history and no link from a version to the one it replaced.

**Mylla.** Short codes for people, tickets for scripts. Membership is checked before the first blob byte. Blobs sit behind one trait, and our own liveness check guards garbage collection. `mylla status` says direct or relayed for each peer. (D10, D11, D15, D16, D18, D19)

## BitTorrent v2 and IPFS: content that proves itself

**Right.** The hash is the name, so any peer can serve and nobody must be trusted. [BEP 52](https://www.bittorrent.org/beps/bep_0052.html) gives every file its own merkle root with 16 KiB leaves and aligns files to pieces, so the same file is the same file in every torrent.

**Bit them.**

- BitTorrent v1 packed files together without alignment. The hybrid path to v2 needs padding files and two hash checks of the same data.
- IPFS publishes who has what in a public DHT ([privacy](https://docs.ipfs.tech/concepts/privacy-and-encryption/)), and an attacker can cheaply censor chosen content there ([NDSS 2024](https://www.ndss-symposium.org/ndss-paper/content-censorship-in-the-interplanetary-file-system/)). Announcing large collections overwhelmed home connections until a redesign in [Kubo 0.39](https://github.com/ipfs/kubo/blob/master/docs/changelogs/v0.39.md).
- "Added to IPFS" does not mean "kept": unpinned data is garbage collected ([persistence](https://docs.ipfs.tech/concepts/persistence/)). Files are stored twice, and the no-copy filestore is still [experimental](https://github.com/ipfs/kubo/blob/master/docs/experimental-features.md).

**Mylla.** Same verification, no DHT, and a version number in every format from day one. What is kept follows from history and retention, not from pins. We also store content twice in v0. We say so, measure it, and keep the store replaceable. (D11, D15, D19)

## Dropbox: correctness is the product

**Right.** The [Nucleus rewrite](https://dropbox.tech/infrastructure/rewriting-the-heart-of-our-sync-engine) has a strict data model and one deterministic control thread. [Their testing](https://dropbox.tech/infrastructure/-testing-our-new-sync-engine) runs tens of millions of seeded simulations every night, and each failure can be replayed from its seed. Their rule is "design away invalid system states". [Streaming sync](https://dropbox.tech/infrastructure/streaming-file-synchronization) lets receivers fetch before the upload is committed.

**Bit them.**

- The old engine stored a move as a delete plus an add. If only the delete got through, the file was gone everywhere else.
- Its permissive model allowed so many odd states that tests could not say what was wrong.
- Simulation has limits that they name: it cannot prove that `fsync` is in the right place, and mocks drift from reality.
- Deduplication across users meant that knowing a hash could be enough to get the file ([USENIX Security 2011, §3.1](https://www.usenix.org/event/sec11/tech/full_papers/Mulazzani.pdf)). *Unverified*: we confirmed the section title and read a summary, not the full text.

**Mylla.** The engine does no I/O, so the simulation runs the same code as the daemon. A move is one signed op. A hash never opens another folder's data. We add a real crash test beside the simulation. (D1, D7, D10, D20)

## Where Mylla goes further than all of them

1. **Who and why.** None of these tools says which agent changed a file, for whom, and for what reason. In Mylla that is part of the signed change.
2. **Two agents can append to the same note.** A standard three-way merge calls that a conflict. We tested it with `similar` 3.3, and our spec was wrong to say that appends merge cleanly. Shared memory files need exactly this, so Mylla keeps both additions, in an order that every peer agrees on (D6).
3. **Nothing disappears quietly.** Not the losing edit, not your own overwrite, and not a write that lands while a remote change is being applied (D2, D3).
