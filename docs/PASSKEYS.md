# Passkeys and pairing

Written 2026-12-15 for the Passkeys phase. It says how Mylla lets a person vouch for a device, and how a new device joins with a short code. The spec puts native passkeys in v1 (§4.6, §8); Fredrik moved them into v0, and [OPEN-QUESTIONS.md](OPEN-QUESTIONS.md) lists that and the other deviations. Myllra's core is not changed: Mylla only uses its existing HTTPS API.

## What a passkey is for

Agents act through device keys, and a device key is in a file. Whoever can read that file, or talk to the daemon's socket, can act as the agent. A passkey is different: its private key stays in an authenticator (Touch ID, Windows Hello, a phone, a security key), and it signs only after the person has unlocked it (user verification). So Mylla uses it where only a person should act:

- **Presence.** A sign-in with a passkey, or a fresh sign-in to Myllra in the browser, makes the person *present* on this device for ten minutes. Registering a passkey does not. Inviting a device, registering a second passkey and removing one need presence. A stored key or token never counts. Presence is only as strong as the first passkey, though: see [What it does not prove](#what-it-does-not-prove).
- **Vouching for a device.** When a member invites a device of the same person, the passkey signs a certificate for that device, folder, agent, person and role. Every member checks it without the network, and `status` shows the device as vouched for by a passkey.

Mylla keeps only the public key, the credential id, the sign counter, a label and when it was added and used, in `passkeys.json` in the daemon's home (0600). Each home has its own passkeys; a synced passkey can be registered in several homes.

## The relying party

Mylla is its own WebAuthn relying party (`webauthn-rs` 0.6.3, `identity/passkey.rs`).

- **RP ID** `localhost`, **origin** `http://localhost:47913` (`passkey_port`). Browsers allow passkeys without https only on `localhost`, so `passkey_rp_id` takes nothing else: a name below it would be the page's host, and its origin would not be allowed. A passkey is bound to its RP ID for good, and `webauthn-rs` checks the origin too, so the port should not change.
- **The page** (`identity/page.rs`) runs only while a ceremony waits, and stops a minute after the last one. It listens on `127.0.0.1` and `::1` only, at the fixed port, and fails if the port is taken on either one instead of taking another one: a program that had `::1` would get the browser's requests for `localhost`, at the page's origin. Only a machine without IPv6 goes without `::1`. It checks the `Host` header of every request (no DNS rebinding) and the `Origin` of every answer, and sends a strict Content-Security-Policy, `frame-ancestors 'none'` and `no-store`. Each ceremony has a link with a 128-bit token that only the command that started it prints. A link works once, and for five minutes (`passkey_link_secs`); the challenge is good for exactly as long.
- **Registration and sign-in** go through `webauthn-rs`: it checks the origin, the RP ID hash, user presence and user verification (required), the signature and the counter. Mylla checks the counter again for every signature: if the stored or the new counter is not zero, the new one has to be larger, or the passkey may have been copied. Synced passkeys report zero and pass.
- **Algorithms.** A passkey is registered only if Mylla's own verifier can check it later: ES256, ES384, RS256 (2048 to 8192 bits) or Ed25519.

```
mylla passkey register [--label laptop]   # later ones need presence; the first, see below. Never signs in
mylla passkey login                        # presence for ten minutes
mylla passkey list
mylla passkey remove <label or id>         # needs presence; the last one only with --last or a yes
mylla login                                # presence through Myllra instead (below)
```

## Device certificates

```rust
struct DeviceCert { v: u8, folder: FolderId, device: DeviceId, agent: String, person: String,
                    role: Role, issued_ms: i64, nonce: [u8; 16] }
```

The canonical encoding is postcard, version 1; a decoder refuses any other version, and bytes that do not encode to the same bytes again. The WebAuthn challenge is `BLAKE3-derive_key("mylla 2026-12-15 device certificate", encoding)`. The passkey signs `authenticatorData || SHA-256(clientDataJSON)` as usual. A `PasskeyCert` carries the certificate's bytes, the credential id, the public key, the RP ID, the origin, and the authenticator data, client data and signature.

`webauthn-rs` always picks its own random challenge, so certificates have a verifier of their own (`identity/cert.rs`, with `ring`). A peer checks, without the network: the client data says `webauthn.get`; its challenge is that of the certificate; its origin is the certificate's origin and not cross-origin; the origin is one that a browser lets use the RP ID; the RP ID hash in the authenticator data is that of the RP ID; the user-present and user-verified flags are set; and the signature holds for the key. The device that made the certificate also checks that it came from its own page and that the counter went up.

**Whose key is it?** The certificate carries its public key. A peer trusts that key because a member that is a writer signed the invitation that carries the certificate, and that member's daemon checked the signature against a passkey registered there. The certificate proves that someone with user verification on that passkey vouched for this device in this folder; it is not a PKI. Membership does not depend on it.

## What it does not prove

- **The first passkey is whoever's comes first** on a device without a Myllra. Its registration needs nobody, as whoever can use the daemon's socket can use the device already. An agent that gets there before the person can register a software passkey, sign in with it, and then invite devices and have its passkey sign certificates. So register the first passkey right after the daemon is installed, and look at `mylla passkey list`. Where there is a Myllra to sign in to, the first registration needs a fresh `mylla login`. A registration checks again at its end that no passkey came meanwhile.
- **The same user is the device.** A program that runs as the same OS user can edit `passkeys.json` or read the device key. Passkeys stand between the person and agents that only have the socket, not code with the user's files.
- **"Vouched for by a passkey"** (`attested` in `status`) means that the inviting device's page got a signature with user verification from a passkey registered on that device, for this device, folder, names and role. Peers cannot tell whose passkey it is (OPEN-QUESTIONS Q35): they take the inviting device's word for that. A device shows as vouched for only if its inviter is of the same person; the owner counts as any person until its names are known. It shows that someone unlocked a passkey at the inviting device, and is as strong as that device's first passkey.
- **`mylla login`** asks Myllra for a sign-in now (`prompt=login`, `max_age=0`), not one that the browser remembers. Whether Myllra's broker, and Google behind it, do so has not been tried against a real server (Q9).

## Invitations

An invitation (`invite.rs`) is a member's signed word that a device may join:

```rust
struct Invitation { folder, device, agent, person, role, by: DeviceId, issued_ms,
                    claim: Vec<u8>, cert: Option<PasskeyCert> }
```

Encoded as `postcard((1u8, Invitation))` and signed by `by`'s device key over `mylla 2026-12-15 invitation`. The `claim` is the invited device's own signature over `postcard((1u8, folder, device, agent, person))` with the context `mylla 2026-12-15 device claim`, which it makes while pairing: the names are its own, and it is in no folder that it did not ask to join. Every member checks:

- the signature and the claim, the names, and the certificate if there is one, which has to say the same (one that does not hold makes the whole invitation void);
- that `by` is a writer of the folder now, and not the device itself;
- that the role is writer, or a reader that never wrote, and a reader only from the owner (spec §4.6);
- that a writer invites only devices of its own person; the owner invites anyone, as it says who is in its folder;
- that a device that is bound already would stay bound as it is. An invitation never changes a binding: one from another writer could otherwise make a reader of a writer, and so hide all that it wrote, or rename it. One that changes nothing counts, so that the same invitation can be taken again.

Then it binds the device. Whether a certificate vouches for the device is asked when `status` is, from the members as they are then, so that it does not depend on the order in which things came.

Invitations are passed from member to member with the folder's ops (`Msg::Records` in `mylla/0`), and kept in `invitations.json` in the folder's directory. After a restart they count again as they did, also if their inviter has been removed since. So a device that was paired with one member can talk to all of them, without a Myllra channel. One whose inviter is not known yet waits, for an hour at most and at most 256 of them, and is tried again every `poll_secs`; peers send it again later. One whose inviter is a reader, or was removed, never counts. Channel bindings still count as before; an invitation is a second way in.

## Pairing

A member shows a code; the new device types it (`pair/`):

```
member$ mylla pair --folder notes
  On the new device, run:  mylla pair 42-otter-pencil-violin
  alice-codex (alice) on build-2, device 3f9a... wants to join notes.
  Let it join? [y/N] y
  Vouch for it with your passkey: open  http://localhost:47913/c/...
  Paired. Your passkey vouched for the device.

new$ mylla pair 42-otter-pencil-violin ~/notes
  Joined notes in ~/notes, invited by device 9c1e..., vouched for by a passkey.
```

1. The member needs presence. The code is a number from 10 to 99, which the rendezvous sees, and three words from a list of 256 (24 bits), which it does not.
2. Both sides meet at a **rendezvous** (`pair/rendezvous.rs`): a Myllra channel, by default the person's own `own-<person>` (`pair_channel`). The member posts `mylla:pair v=1 n=<n> open`, and takes the first new device that speaks after it. Messages are lowercase base32 posts in parts of 8 KiB: base64url could look like a token, such as `ghp_` and 16 letters, and Myllra refuses posts with secrets. Each side hears only the agent whose message it took first, and the first whole message with each number. Nothing secret passes there, so the rendezvous needs no trust.
3. **SPAKE2** (Ed25519 group) with the code as the password, and identities that hold the protocol, the role and the number. The member uses the code up as soon as the first message comes, right or wrong.
4. **Key confirmation**, which SPAKE2 leaves to us: the new device shows first that it has the key, then the member. A wrong code fails here, on both sides.
5. From then on, every message is sealed with ChaCha20-Poly1305, with a key for each direction and a counter as the nonce. The member names the folder. The new device says no if it is in that folder already: as a reader, it would lose all that it wrote. Otherwise it sends its device id, agent, person and machine name, signed with its device key over the session's id, and its claim to those names in that folder. The member refuses a device that the folder knows already, and, unless it is the owner, a device of another person. Then it shows them and asks its person.
6. With yes, and a passkey, and the same person: the passkey signs a certificate on the page (5 minutes). Then the member signs an invitation, binds the device, and sends the ticket, the invitation and the members that it knows. The new device checks the invitation (for itself, this folder, its names, signed by its inviter) and joins as a member at once. The member has ten minutes from naming the folder for all of this; the new device waits a minute longer, so that an answer never goes to a device that has given up.

**Limits.** A code works for ten minutes (`pair_code_secs`) and once. After three codes that wrong tries used up within ten minutes, the daemon gives no codes for ten minutes. Each guess has one chance in 2^24, and an attacker gets three before a pause of ten minutes. A daemon has at most 16 pairings at once, counting those that ended in the last minute. The new device waits 20 s for the member to answer the PAKE, and eleven minutes for its answer.

Two devices of one person that offer the same number at the same time (one chance in 90) both hear the new device in their channel. It takes the first that answers; if that one has the other code, both codes are used up, as wrong tries.

Pairing on a local network (mDNS) is not built: without a Myllra, give the new device a ticket.

## Sign-in to Myllra instead

`mylla login` signs the person in to Myllra in the browser, where Google may use a passkey too. It is OAuth 2.1 with PKCE (S256) through Myllra's own broker (`identity/oauth.rs`): the daemon reads `/.well-known/oauth-authorization-server`, registers itself once as a public client with the way back `http://localhost:<port>/oauth/callback` (kept in `myllra-client.json`), and sends the browser to Myllra's `authorize` with `requested_agent`. It asks for a sign-in now (`prompt=login`, `max_age=0`), not one that the browser remembers. The way back comes to the same page, which checks the `state`. The daemon takes the code for a token, asks `GET /api/v1/me` who signed in, and forgets the token: it is never stored, printed or written to the Myllra command line's config. If the person is this device's person, they are present for ten minutes. The endpoints have to be on Myllra's own origin, over https (or http to this machine).

## Tests

- `identity/cert.rs`: a certificate signed by a software passkey is checked offline; a changed certificate, signature, authenticator data, key or extra bytes; another origin or RP ID; a signature for a relying party below the one it claims; no user verification; which origins fit an RP ID.
- `identity/passkey.rs`: registration and sign-in round trip, and the file has only public keys; wrong origin and another relying party at registration and sign-in; a reply used twice, or for another challenge; no user verification; certificates signed once.
- `identity/page.rs`: Host and Origin checks, one answer per link, a port taken on `127.0.0.1` or on `::1`. `identity/oauth.rs`: the sign-in against a mock broker, a wrong code, a refusal, endpoints elsewhere. `config.rs`: an RP ID other than `localhost` is refused.
- `invite.rs`: signatures, claims, tampered and unverified certificates, inviters that are not writers or not known yet; a writer that tries to make a reader of another writer, rename it or the owner, or bind another person's device; the same invitation taken again; whom a certificate vouches for. `mylla-core` `member.rs`: which bindings change nothing.
- `pair/`: codes, all numbers taken, the limiter, the right and a wrong code, a claim for another folder, a sealed message that was changed, rendezvous in memory and in a channel, a second member with the same number, a message whose base64url would look like a token. `sync/folder.rs`: records from peers over the limits are dropped.
- `tests/pair.rs`: daemons in one process: a passkey vouches for a paired device, which gets the files, invites a third, and the first learns of it through the second; after a restart, the members and what vouches for them are the same. A member that types a code again is refused before anything is signed, and stays a writer; a writer cannot invite another person's device or a reader; at most 16 pairings at once. A registration does not sign in; a second first registration that ends later needs the person; with a Myllra, the first needs `mylla login`. A link and its challenge run out; codes that run out, wrong codes on both sides, a code used once, and the pause after three wrong tries. `tests/cli.rs`: the commands, with a software passkey on the page and pairing through channels in a directory.
