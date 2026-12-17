//! Invitations: a member's signed word that a device may join a folder, after pairing (decision
//! D16, D17). They need no Myllra channel: every member checks them on its own, and passes them on
//! to the others with the folder's ops.
//!
//! The names and the role in an invitation are the invited device's own: it signs them, with the
//! folder, in a [`claim`]. So a member can neither give a device names or a role that it did not
//! ask for, nor put it in a folder that it did not ask to join. Only the owner invites a device of
//! another person, or a reader.
//!
//! An invitation for a device that is bound already adds to what it is bound as, as a binding in
//! the channel does ([`MemberSet::bind`]): a reader stays one, and the greater names count. But an
//! invitation never makes a reader of a device that is bound as a writer: its claim as a reader can
//! only be from a pairing that it left before it joined, and would hide all that it wrote since.
//! Only the device can ask for anything else. An honest member passes on no invitation that would
//! change what it knows the device as, so every member ends with the same set, in whatever order
//! the invitations come (decision D9), unless two members let one device in as two roles at once
//! (OPEN-QUESTIONS Q39).
//!
//! An invitation may carry a certificate from the person's passkey ([`PasskeyCert`]). Then any peer
//! can check, without the network, that a human with that passkey vouched for the device, and not
//! only the inviting device. A certificate that does not hold makes the whole invitation void.
//!
//! The encoding is versioned: `postcard((1u8, Invitation))`, then the inviter's Ed25519 signature
//! over it with the context below. A body that does not encode to the same bytes again is refused,
//! so an invitation has one encoding and one id.

use bytes::Bytes;
use mylla_core::{
    id::{DeviceId, FolderId, Hash},
    member::{Member, MemberSet, Role},
    op::{DeviceKey, Genesis},
};
use serde::{Deserialize, Serialize};

use crate::{
    identity::cert::{Checked, PasskeyCert},
    myllra::record::is_handle,
};

const CONTEXT: &str = "mylla 2026-12-15 invitation";
const CLAIM: &str = "mylla 2026-12-15 device claim";
pub const VERSION: u8 = 1;
const SIG: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Invitation {
    pub folder: FolderId,
    /// The device that may join, and what it may do.
    pub device: DeviceId,
    pub agent: String,
    pub person: String,
    pub role: Role,
    /// The member that invites it, and signs this.
    pub by: DeviceId,
    pub issued_ms: i64,
    /// The invited device's signature over the folder, its names and the role: see [`claim`].
    pub claim: Vec<u8>,
    pub cert: Option<PasskeyCert>,
}

/// Why an invitation does not count.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("it is for another folder")]
    OtherFolder,
    /// It may count later: the inviter's binding has not come yet. Only this one waits.
    #[error("the inviting device is not known as a writer of the folder yet")]
    NotYet,
    #[error("the inviting device is a reader of the folder, or was removed from it")]
    NotAWriter,
    #[error("a device cannot invite itself")]
    Itself,
    #[error(
        "a new device can be a writer, or a reader that never wrote, and only the owner makes readers"
    )]
    Role,
    #[error("only the folder's owner can invite a device of another person")]
    OtherPerson,
}

/// What a device signs to ask the member `by` to let it join a folder under these names, in this
/// role. The member puts this in the invitation. Since it names the member, nobody else can use it
/// for an invitation of their own: a removed device cannot sign one for a device that never asked it
/// (OPEN-QUESTIONS Q47). The member keeps it also when the pairing fails, so once that member is
/// removed, it can still sign one with it, but that one counts for nothing.
pub fn claim(
    key: &DeviceKey,
    folder: FolderId,
    by: DeviceId,
    agent: &str,
    person: &str,
    role: Role,
) -> Vec<u8> {
    let claimed = claimed(folder, key.id(), by, agent, person, role);
    key.sign_record(CLAIM, &claimed).to_vec()
}

/// Whether `device` signed [`claim`] for this folder, this member, these names and this role.
pub fn claim_holds(
    device: DeviceId,
    folder: FolderId,
    by: DeviceId,
    agent: &str,
    person: &str,
    role: Role,
    sig: &[u8],
) -> bool {
    let Ok(sig) = <[u8; SIG]>::try_from(sig) else {
        return false;
    };
    let claimed = claimed(folder, device, by, agent, person, role);
    device.has_signed(CLAIM, &claimed, &sig)
}

fn claimed(
    folder: FolderId,
    device: DeviceId,
    by: DeviceId,
    agent: &str,
    person: &str,
    role: Role,
) -> Vec<u8> {
    let claimed = (VERSION, folder, device, by, agent, person, role);
    postcard::to_stdvec(&claimed).expect("writing to memory")
}

impl Invitation {
    /// The signed invitation, as it goes to peers.
    pub fn sign(&self, key: &DeviceKey) -> Bytes {
        let body = postcard::to_stdvec(&(VERSION, self)).expect("writing to memory");
        let sig = key.sign_record(CONTEXT, &body);
        [body.as_slice(), &sig].concat().into()
    }

    /// Reads a signed invitation. `None` if it is damaged, of another version, not signed by its
    /// `by`, its names and role not claimed by its device, names that cannot be in a binding, or
    /// its certificate does not hold or says something else than the invitation.
    pub fn open(bytes: &[u8]) -> Option<(Self, Option<Checked>)> {
        let at = bytes.len().checked_sub(SIG)?;
        let (body, sig) = bytes.split_at(at);
        let sig: [u8; SIG] = sig.try_into().ok()?;
        let (v, invitation): (u8, Self) = postcard::from_bytes(body).ok()?;
        let i = &invitation;
        let fits = v == VERSION
            && postcard::to_stdvec(&(v, i)).ok()? == body
            && is_handle(&i.agent)
            && is_handle(&i.person)
            && i.by.has_signed(CONTEXT, body, &sig)
            && claim_holds(
                i.device, i.folder, i.by, &i.agent, &i.person, i.role, &i.claim,
            );
        if !fits {
            return None;
        }
        let checked = match &invitation.cert {
            None => None,
            Some(cert) => {
                let checked = cert.check(None).ok()?;
                let c = &checked.cert;
                let same = c.folder == invitation.folder
                    && c.device == invitation.device
                    && c.agent == invitation.agent
                    && c.person == invitation.person
                    && c.role == invitation.role;
                Some(same.then_some(checked)?)
            }
        };
        Some((invitation, checked))
    }

    /// The id of a signed invitation.
    pub fn id(bytes: &[u8]) -> Hash {
        Hash::of_record(CONTEXT, bytes)
    }

    /// What the invitation binds the device as.
    pub fn member(&self) -> Member {
        Member {
            role: self.role,
            person: self.person.clone(),
            agent: self.agent.clone(),
        }
    }

    /// Whether the invitation counts in a folder with these members, and if so, what the device is
    /// bound as.
    ///
    /// - The inviter has to be a writer now: a device that was removed cannot let others in. For
    ///   one whose removal names which of its invitations count, see [`fits`](Self::fits).
    /// - Only the owner makes readers (spec §4.6), and invites devices of other persons. A writer
    ///   invites devices of its own person, so that it cannot bind a device as someone else's.
    ///
    /// A device that is bound already is bound as both, as [`MemberSet::bind`] says. That cannot
    /// rename it against its will: it signed the names itself. Nor does an invitation make a
    /// reader of a device that is bound as a writer, although it signed that role too: in a
    /// pairing that it left before it joined, as with an old claim. Whether a passkey vouched for
    /// the device does not matter here.
    pub fn admit(&self, genesis: &Genesis, members: &MemberSet) -> Result<Member, Refused> {
        self.check(genesis, members, true)
    }

    /// The same, but for whether the inviter is a writer now: it is known, with its names. For an
    /// invitation from a device whose removal says which of its invitations count.
    pub fn fits(&self, genesis: &Genesis, members: &MemberSet) -> Result<Member, Refused> {
        self.check(genesis, members, false)
    }

    /// Whether an invitation that does not count, from a device that was cut off, is kept all the
    /// same (OPEN-QUESTIONS Q47). It makes no device a member now, so only this is asked: that it
    /// is for this folder, from a device that is known, for another device than that one and the
    /// owner. If its inviter is let in later, it counts only if that inviter may give it, as
    /// [`admit`](Self::admit) asks: the members check that again whenever they work out which
    /// invitations count.
    pub fn fits_void(&self, genesis: &Genesis, members: &MemberSet) -> Result<(), Refused> {
        if self.folder != genesis.id() {
            return Err(Refused::OtherFolder);
        }
        if self.by == self.device {
            return Err(Refused::Itself);
        }
        // The owner is a member in its own right.
        if self.device == genesis.owner {
            return Err(Refused::NotAWriter);
        }
        match members.knows(self.by) {
            true => Ok(()),
            false => Err(Refused::NotYet),
        }
    }

    fn check(&self, genesis: &Genesis, members: &MemberSet, now: bool) -> Result<Member, Refused> {
        if self.folder != genesis.id() {
            return Err(Refused::OtherFolder);
        }
        if self.by == self.device {
            return Err(Refused::Itself);
        }
        let by_owner = self.by == genesis.owner;
        // A reader that never wrote: never a device that is bound as a writer, from an old claim,
        // as that would hide all that it wrote since.
        let is_writer = members
            .get(self.device)
            .is_some_and(|member| member.role == Role::Writer);
        match self.role {
            Role::Writer => {}
            Role::Reader(None) if by_owner && !is_writer => {}
            Role::Reader(_) => return Err(Refused::Role),
        }
        if now && !members.is_writer(self.by) || !members.knows(self.by) {
            return match members.knows(self.by) {
                true => Err(Refused::NotAWriter),
                false => Err(Refused::NotYet),
            };
        }
        if !by_owner {
            let inviter = members.get(self.by).map_or("", |m| m.person.as_str());
            // A writer whose names have not come yet, as this device sees itself before its
            // binding is read.
            if inviter.is_empty() {
                return Err(Refused::NotYet);
            }
            if inviter != self.person {
                return Err(Refused::OtherPerson);
            }
        }
        Ok(self.member())
    }
}

/// Whether a passkey's certificate vouches for a device: the invitation that carries it is from a
/// device of the same person. The owner has no names until its binding in a channel is read, and
/// without a channel never: until then, its passkey vouches for any person's device, as the owner
/// says who is in its folder. Asked with the members as they are now, so every device with the
/// same members says the same.
pub fn vouched(genesis: &Genesis, members: &MemberSet, by: DeviceId, person: &str) -> bool {
    match members.get(by) {
        Some(inviter) if !inviter.person.is_empty() => inviter.person == person,
        Some(_) => by == genesis.owner,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::cert::{
        DeviceCert, VERSION as CERT_VERSION,
        tests::{ORIGIN, RP, signed},
    };

    fn key(n: u8) -> DeviceKey {
        DeviceKey::from_bytes(&[n; 32])
    }

    /// Owned by device 1.
    fn genesis() -> Genesis {
        Genesis {
            v: 1,
            owner: key(1).id(),
            name: "team".into(),
            nonce: [0; 16],
        }
    }

    /// From `by` for `device`, claimed by the device as alice's.
    fn invitation(by: u8, device: u8) -> Invitation {
        named(by, device, "alice", "alice-codex", Role::Writer)
    }

    fn named(by: u8, device: u8, person: &str, agent: &str, role: Role) -> Invitation {
        let folder = genesis().id();
        Invitation {
            folder,
            device: key(device).id(),
            agent: agent.into(),
            person: person.into(),
            role,
            by: key(by).id(),
            issued_ms: 1,
            claim: claim(&key(device), folder, key(by).id(), agent, person, role),
            cert: None,
        }
    }

    fn member(role: Role, person: &str, agent: &str) -> Member {
        Member {
            role,
            person: person.into(),
            agent: agent.into(),
        }
    }

    fn cert_for(invitation: &Invitation) -> DeviceCert {
        DeviceCert {
            v: CERT_VERSION,
            folder: invitation.folder,
            device: invitation.device,
            agent: invitation.agent.clone(),
            person: invitation.person.clone(),
            role: invitation.role,
            issued_ms: invitation.issued_ms,
            nonce: [4; 16],
        }
    }

    #[test]
    fn an_invitation_is_signed_and_read_back() {
        let invitation = invitation(1, 2);
        let bytes = invitation.sign(&key(1));
        assert_eq!(Invitation::open(&bytes), Some((invitation.clone(), None)));
        // Any change, or another signer.
        for at in [0, 5, bytes.len() / 2, bytes.len() - 1] {
            let mut bad = bytes.to_vec();
            bad[at] ^= 1;
            assert_eq!(Invitation::open(&bad), None, "{at}");
        }
        let mut forged = invitation.clone();
        forged.by = key(3).id();
        assert_eq!(Invitation::open(&forged.sign(&key(1))), None);
        assert_eq!(Invitation::open(&bytes[..10]), None);
        assert_ne!(
            Invitation::id(&bytes),
            Invitation::id(&forged.sign(&key(3)))
        );
    }

    /// The names are the device's own: a member cannot choose them, nor use them in another
    /// folder.
    #[test]
    fn the_device_claims_its_names_and_the_folder() {
        let mut renamed = invitation(1, 2);
        renamed.person = "zz".into();
        assert_eq!(Invitation::open(&renamed.sign(&key(1))), None);
        let mut by_inviter = invitation(1, 2);
        let (folder, writer) = (by_inviter.folder, Role::Writer);
        by_inviter.claim = claim(&key(1), folder, key(1).id(), "alice-codex", "alice", writer);
        assert_eq!(Invitation::open(&by_inviter.sign(&key(1))), None);
        // A claim that the device made for another member, as a removed device could find in a
        // folder's invitations.
        let mut for_another = invitation(1, 2);
        for_another.by = key(3).id();
        assert_eq!(Invitation::open(&for_another.sign(&key(3))), None);
        // The role is claimed too.
        let mut reader = invitation(1, 2);
        reader.role = Role::Reader(None);
        assert_eq!(Invitation::open(&reader.sign(&key(1))), None);
        let mut elsewhere = invitation(1, 2);
        elsewhere.folder = FolderId(Hash([9; 32]));
        assert_eq!(Invitation::open(&elsewhere.sign(&key(1))), None);
        let mut short = invitation(1, 2);
        short.claim.pop();
        assert_eq!(Invitation::open(&short.sign(&key(1))), None);
    }

    #[test]
    fn a_passkey_certificate_has_to_hold_and_say_the_same() {
        let mut invitation = invitation(1, 2);
        invitation.cert = Some(signed(&cert_for(&invitation), RP, ORIGIN, true));
        let (opened, checked) = Invitation::open(&invitation.sign(&key(1))).unwrap();
        assert_eq!(opened, invitation);
        assert_eq!(checked.unwrap().cert, cert_for(&invitation));

        // The certificate of another device, put in this invitation.
        let mut other = named(1, 3, "alice", "alice-codex", Role::Writer);
        other.cert = invitation.cert.clone();
        assert_eq!(Invitation::open(&other.sign(&key(1))), None);
        // A certificate whose signature was changed.
        let mut tampered = invitation.clone();
        let cert = tampered.cert.as_mut().unwrap();
        *cert.signature.last_mut().unwrap() ^= 1;
        assert_eq!(Invitation::open(&tampered.sign(&key(1))), None);
        // Without user verification.
        let mut unverified = invitation.clone();
        unverified.cert = Some(signed(&cert_for(&invitation), RP, ORIGIN, false));
        assert_eq!(Invitation::open(&unverified.sign(&key(1))), None);
    }

    #[test]
    fn only_a_writer_invites_and_only_others() {
        let genesis = genesis();
        let mut members = MemberSet::new(&genesis);
        let member = invitation(1, 2).admit(&genesis, &members).unwrap();
        assert_eq!(member.agent, "alice-codex");
        // Not known yet: it may be later.
        assert_eq!(
            invitation(3, 2).admit(&genesis, &members),
            Err(Refused::NotYet)
        );
        assert_eq!(
            invitation(1, 1).admit(&genesis, &members),
            Err(Refused::Itself)
        );
        members.bind(key(3).id(), member_of(Role::Reader(None)));
        assert_eq!(
            invitation(3, 2).admit(&genesis, &members),
            Err(Refused::NotAWriter)
        );
        // Removed, never bound here: it never writes again either.
        members.remove(key(5).id(), None);
        assert_eq!(
            invitation(5, 2).admit(&genesis, &members),
            Err(Refused::NotAWriter)
        );
        let mut writer = invitation(1, 4);
        writer.role = Role::Reader(Some(mylla_core::op::Tip {
            seq: 1,
            op: mylla_core::id::OpId(Hash([0; 32])),
        }));
        assert_eq!(writer.admit(&genesis, &members), Err(Refused::Role));
        let mut elsewhere = invitation(1, 2);
        elsewhere.folder = FolderId(Hash([9; 32]));
        assert_eq!(
            elsewhere.admit(&genesis, &members),
            Err(Refused::OtherFolder)
        );
    }

    fn member_of(role: Role) -> Member {
        member(role, "alice", "alice-cursor")
    }

    /// The owner, and bob and carol, who are writers.
    fn team() -> (Genesis, MemberSet) {
        let genesis = genesis();
        let mut members = MemberSet::new(&genesis);
        members.bind(key(1).id(), member(Role::Writer, "alice", "alice-claude"));
        members.bind(key(2).id(), member(Role::Writer, "bob", "bob-claude"));
        members.bind(key(3).id(), member(Role::Writer, "carol", "carol-claude"));
        (genesis, members)
    }

    /// A writer cannot make a reader of another writer, and so hide all that it wrote, nor give
    /// it, or the owner, other names.
    #[test]
    fn a_writer_cannot_demote_or_rename_a_member() {
        let (genesis, members) = team();
        let carol = || member(Role::Writer, "carol", "carol-claude");
        // With carol's own claim, as from her pairing.
        let reader = named(2, 3, "carol", "carol-claude", Role::Reader(None));
        assert!(Invitation::open(&reader.sign(&key(2))).is_some());
        assert_eq!(reader.admit(&genesis, &members), Err(Refused::Role));
        let again = named(2, 3, "carol", "carol-claude", Role::Writer);
        assert_eq!(again.admit(&genesis, &members), Err(Refused::OtherPerson));
        // Names or a role that carol did not claim do not even open, also from the owner.
        let mut renamed = named(2, 3, "carol", "carol-claude", Role::Writer);
        renamed.person = "zz".into();
        renamed.agent = "zz-agent".into();
        assert_eq!(Invitation::open(&renamed.sign(&key(2))), None);
        let mut demoted = named(1, 3, "carol", "carol-claude", Role::Writer);
        demoted.role = Role::Reader(None);
        assert_eq!(Invitation::open(&demoted.sign(&key(1))), None);
        // The owner, under bob's own person, with a claim that the owner did not sign.
        let mut owner = named(2, 1, "bob", "zz-agent", Role::Writer);
        owner.claim = again.claim.clone();
        assert_eq!(Invitation::open(&owner.sign(&key(2))), None);
        let mut after = members.clone();
        for invitation in [reader, again] {
            if let Ok(member) = invitation.admit(&genesis, &after) {
                after.bind(invitation.device, member);
            }
        }
        assert_eq!(after, members);
        assert_eq!(after.get(key(3).id()), Some(&carol()));
        assert!(after.is_writer(key(3).id()));
    }

    /// The owner makes a reader of alice's phone, with the phone's claim. Her laptop, a writer,
    /// cannot turn that into a writer's invitation: the phone claimed the role too.
    #[test]
    fn a_claim_for_a_reader_does_not_make_a_writer() {
        let (genesis, mut members) = team();
        members.bind(key(4).id(), member(Role::Writer, "alice", "alice-codex"));
        let by_owner = named(1, 5, "alice", "alice-phone", Role::Reader(None));
        let bytes = by_owner.sign(&key(1));
        let (opened, _) = Invitation::open(&bytes).unwrap();
        assert_eq!(
            opened.admit(&genesis, &members),
            Ok(member(Role::Reader(None), "alice", "alice-phone"))
        );
        let mut forged = opened;
        forged.role = Role::Writer;
        forged.by = key(4).id();
        assert_eq!(Invitation::open(&forged.sign(&key(4))), None);
    }

    /// A device that claimed two roles, in two pairings one after the other, is a reader only if
    /// that came first: an old claim as a reader would hide all that the writer wrote since
    /// (OPEN-QUESTIONS Q39). The greater names count in any order.
    #[test]
    fn a_claim_as_a_reader_does_not_demote_a_writer() {
        let (genesis, mut members) = team();
        members.bind(key(4).id(), member(Role::Writer, "alice", "alice-codex"));
        let writer = named(4, 5, "alice", "alice-phone", Role::Writer);
        let reader = named(1, 5, "alice", "alice-phone", Role::Reader(None));
        let renamed = named(4, 5, "alice", "alice-zphone", Role::Writer);
        let phone = |order: &[&Invitation]| {
            let mut after = members.clone();
            for invitation in order {
                if let Ok(member) = invitation.admit(&genesis, &after) {
                    after.bind(invitation.device, member);
                }
            }
            after.get(key(5).id()).cloned().unwrap()
        };
        let as_writer = member(Role::Writer, "alice", "alice-zphone");
        assert_eq!(phone(&[&writer, &reader, &renamed]), as_writer);
        assert_eq!(phone(&[&renamed, &writer, &reader]), as_writer);
        let as_reader = member(Role::Reader(None), "alice", "alice-zphone");
        assert_eq!(phone(&[&reader, &renamed, &writer]), as_reader);
        let mut bound = members.clone();
        bound.bind(writer.device, writer.member());
        assert_eq!(reader.admit(&genesis, &bound), Err(Refused::Role));
        // Removed as a writer: still not a reader that never wrote.
        bound.remove(writer.device, None);
        assert_eq!(reader.admit(&genesis, &bound), Err(Refused::Role));
    }

    /// A writer cannot bind a new device as another person's agent; the owner can, as it says
    /// who is in its folder.
    #[test]
    fn a_writer_invites_only_devices_of_its_own_person() {
        let (genesis, members) = team();
        let alice = named(2, 4, "alice", "alice-claude", Role::Writer);
        assert_eq!(alice.admit(&genesis, &members), Err(Refused::OtherPerson));
        let bob = named(2, 4, "bob", "bob-codex", Role::Writer);
        assert_eq!(
            bob.admit(&genesis, &members),
            Ok(member(Role::Writer, "bob", "bob-codex"))
        );
        let dave = named(1, 4, "dave", "dave-claude", Role::Reader(None));
        assert!(dave.admit(&genesis, &members).is_ok());
        // A writer whose names have not come yet cannot be judged yet.
        let mut unnamed = members.clone();
        unnamed.bind(key(5).id(), member(Role::Writer, "", ""));
        let early = named(5, 4, "bob", "bob-codex", Role::Writer);
        assert_eq!(early.admit(&genesis, &unnamed), Err(Refused::NotYet));
    }

    /// An invitation that does not count makes no device a member, so neither the role nor the
    /// inviter's person matters, only that the inviter is known.
    #[test]
    fn an_invitation_that_does_not_count_needs_only_a_known_inviter() {
        let (genesis, mut members) = team();
        members.void(key(6).id());
        let reader = named(6, 4, "carol", "carol-claude", Role::Reader(None));
        assert_eq!(reader.fits_void(&genesis, &members), Ok(()));
        assert_eq!(reader.fits(&genesis, &members), Err(Refused::Role));
        let unknown = named(7, 4, "carol", "carol-claude", Role::Writer);
        assert_eq!(unknown.fits_void(&genesis, &members), Err(Refused::NotYet));
        let itself = named(6, 6, "carol", "carol-claude", Role::Writer);
        assert_eq!(itself.fits_void(&genesis, &members), Err(Refused::Itself));
        let owner = named(6, 1, "alice", "alice-claude", Role::Writer);
        assert_eq!(
            owner.fits_void(&genesis, &members),
            Err(Refused::NotAWriter)
        );
    }

    /// Taken again, as after a restart, an invitation changes nothing and counts.
    #[test]
    fn an_invitation_counts_again_where_it_changes_nothing() {
        let (genesis, mut members) = team();
        let bob = named(2, 4, "bob", "bob-codex", Role::Writer);
        let member = bob.admit(&genesis, &members).unwrap();
        members.bind(bob.device, member.clone());
        assert_eq!(bob.admit(&genesis, &members), Ok(member));
        // Removed since: its binding still counts for the ops before.
        members.remove(bob.device, None);
        assert!(bob.admit(&genesis, &members).is_ok());
    }

    #[test]
    fn a_passkey_vouches_only_through_a_device_of_its_own_person() {
        let (genesis, mut members) = team();
        assert!(vouched(&genesis, &members, key(2).id(), "bob"));
        assert!(!vouched(&genesis, &members, key(2).id(), "alice"));
        assert!(!vouched(&genesis, &members, key(9).id(), "bob"));
        members.bind(key(5).id(), member(Role::Writer, "", ""));
        assert!(!vouched(&genesis, &members, key(5).id(), "bob"));
        // The owner, before and after its names come.
        let unnamed = MemberSet::new(&genesis);
        assert!(vouched(&genesis, &unnamed, key(1).id(), "bob"));
        assert!(vouched(&genesis, &members, key(1).id(), "alice"));
        assert!(!vouched(&genesis, &members, key(1).id(), "bob"));
    }
}
