# Passkeys and pairing

Written 2026-12-15 for the Passkeys phase. It says how Mylla lets a person vouch for a device, and how a new device joins with a short code. The spec puts native passkeys in v1 (§4.6, §8); Fredrik moved them into v0, and [OPEN-QUESTIONS.md](OPEN-QUESTIONS.md) lists that and the other deviations. Myllra's core is not changed: Mylla only uses its existing HTTPS API.

## What a passkey is for

Agents act through device keys, and a device key is in a file. Whoever can read that file, or talk to the daemon's socket, can act as the agent. A passkey is different: its private key stays in an authenticator (Touch ID, Windows Hello, a phone, a security key), and it signs only after the person has unlocked it (user verification). So Mylla uses it where only a person should act:

- **Presence.** A sign-in with a passkey, or a fresh sign-in to Myllra in the browser, makes the person *present* on this device for ten minutes. Inviting a device, registering a second passkey and removing one need presence. Agents never have it: a stored key or token never counts.
- **Vouching for a device.** When a member invites a device of the same person, the passkey signs a certificate for that device, folder, agent, person and role. Every member checks it without the network, and `status` shows the device as vouched for by a passkey.

Mylla keeps only the public key, the credential id, the sign counter, a label and when it was added and used, in `passkeys.json` in the daemon's home (0600). Each home has its own passkeys; a synced passkey can be registered in several homes.

## The relying party

Mylla is its own WebAuthn relying party (`webauthn-rs` 0.6.3, `identity/passkey.rs`).

- **RP ID** `localhost` (or a name below it, `passkey_rp_id`), **origin** `http://localhost:47913` (`passkey_port`). Browsers allow passkeys without https only on `localhost`. A passkey is bound to its RP ID for good, and `webauthn-rs` checks the origin too, so the port should not change.
- **The page** (`identity/page.rs`) runs only while a ceremony waits, and stops a minute after the last one. It listens on `127.0.0.1` and `::1` only, at the fixed port, and fails if the port is taken instead of taking another one. It checks the `Host` header of every request (no DNS rebinding) and the `Origin` of every answer, and sends a strict Content-Security-Policy, `frame-ancestors 'none'` and `no-store`. Each ceremony has a link with a 128-bit token that only the command that started it prints. A link works once, and for five minutes (`passkey_link_secs`); the challenge is good for exactly as long.
- **Registration and sign-in** go through `webauthn-rs`: it checks the origin, the RP ID hash, user presence and user verification (required), the signature and the counter. Mylla checks the counter again for every signature: if the stored or the new counter is not zero, the new one has to be larger, or the passkey may have been copied. Synced passkeys report zero and pass.
- **Algorithms.** A passkey is registered only if Mylla's own verifier can check it later: ES256, ES384, RS256 (2048 to 8192 bits) or Ed25519.

```
mylla passkey register [--label laptop]   # the first one needs no presence; later ones do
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

**Whose key is it?** The certificate carries its public key. A peer trusts that key because a member that is a writer signed the invitation that carries the certificate, and that member's daemon checked the signature against a passkey registered there. The certificate proves that a person with user verification on that passkey vouched for this device in this folder; it is not a PKI. Membership does not depend on it.

## Invitations

An invitation (`invite.rs`) is a member's signed word that a device may join:

```rust
struct Invitation { folder, device, agent, person, role, by: DeviceId, issued_ms,
                    cert: Option<PasskeyCert> }
```

Encoded as `postcard((1u8, Invitation))` and signed by `by`'s device key over `mylla 2026-12-15 invitation`. Every member checks it: the signature; the names; the certificate, if there is one, and that it says the same as the invitation (a certificate that does not hold makes the whole invitation void); that `by` is a writer of the folder now; that a device does not invite itself; that the role is writer or a reader that never wrote; and that a passkey vouches only for its own person's devices. Then it binds the device.

Invitations are passed from member to member with the folder's ops (`Msg::Records` in `mylla/0`), and kept in `invitations.json` in the folder's directory. So a device that was paired with one member can talk to all of them, without a Myllra channel. One that arrives before its inviter is a member waits, and is tried again (at most 256 wait). Channel bindings still count as before; an invitation is a second way in.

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
2. Both sides meet at a **rendezvous** (`pair/rendezvous.rs`): a Myllra channel, by default the person's own `own-<person>` (`pair_channel`). The member posts `mylla:pair v=1 n=<n> open`, and takes the first new device that speaks after it. Messages are base64url posts in parts of 8 KiB. Nothing secret passes there, so the rendezvous needs no trust.
3. **SPAKE2** (Ed25519 group) with the code as the password, and identities that hold the protocol, the role and the number. The member uses the code up as soon as the first message comes, right or wrong.
4. **Key confirmation**, which SPAKE2 leaves to us: the new device shows first that it has the key, then the member. A wrong code fails here, on both sides.
5. From then on, every message is sealed with ChaCha20-Poly1305, with a key for each direction and a counter as the nonce. The new device sends its device id, agent, person and machine name, signed with its device key over the session's id. The member shows them and asks its person.
6. With yes, and a passkey, and the same person: the passkey signs a certificate on the page (5 minutes). Then the member signs an invitation, binds the device, and sends the ticket, the invitation and the members that it knows. The new device checks the invitation (for itself, this folder, its names, signed by its inviter) and joins as a member at once.

**Limits.** A code works for ten minutes (`pair_code_secs`) and once. After three codes that wrong tries used up within ten minutes, the daemon gives no codes for ten minutes. Each guess has one chance in 2^24, and an attacker gets three before a pause of ten minutes. The new device waits 20 s for the member to answer the PAKE, and ten minutes for its person.

Pairing on a local network (mDNS) is not built: without a Myllra, give the new device a ticket.

## Sign-in to Myllra instead

`mylla login` signs the person in to Myllra in the browser, where Google may use a passkey too. It is OAuth 2.1 with PKCE (S256) through Myllra's own broker (`identity/oauth.rs`): the daemon reads `/.well-known/oauth-authorization-server`, registers itself once as a public client with the way back `http://localhost:<port>/oauth/callback` (kept in `myllra-client.json`), and sends the browser to Myllra's `authorize` with `requested_agent`. The way back comes to the same page, which checks the `state`. The daemon takes the code for a token, asks `GET /api/v1/me` who signed in, and forgets the token: it is never stored, printed or written to the Myllra command line's config. If the person is this device's person, they are present for ten minutes. The endpoints have to be on Myllra's own origin, over https (or http to this machine).

## Tests

- `identity/cert.rs`: a certificate signed by a software passkey is checked offline; a changed certificate, signature, authenticator data, key or extra bytes; another origin or RP ID; a signature for a relying party below the one it claims; no user verification; which origins fit an RP ID.
- `identity/passkey.rs`: registration and sign-in round trip, and the file has only public keys; wrong origin and another relying party at registration and sign-in; a reply used twice, or for another challenge; no user verification; certificates signed once.
- `identity/page.rs`: Host and Origin checks, one answer per link, a taken port. `identity/oauth.rs`: the sign-in against a mock broker, a wrong code, a refusal, endpoints elsewhere.
- `invite.rs`: signatures, tampered and unverified certificates, inviters that are not writers, other persons. `pair/`: codes, the limiter, the right and a wrong code, a sealed message that was changed, rendezvous in memory and in a channel.
- `tests/pair.rs`: daemons in one process: a passkey vouches for a paired device, which gets the files, invites a third, and the first learns of it through the second; a link and its challenge run out; codes that run out, wrong codes on both sides, a code used once, and the pause after three wrong tries. `tests/cli.rs`: the commands, with a software passkey on the page and pairing through channels in a directory.
