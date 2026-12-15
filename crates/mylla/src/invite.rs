//! Invitations: a member's signed word that a device may join a folder, after pairing (decision
//! D16, D17). They need no Myllra channel: every member checks them on its own, and passes them on
//! to the others with the folder's ops.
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
    pub cert: Option<PasskeyCert>,
}

/// Why an invitation does not count.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("it is for another folder")]
    OtherFolder,
    #[error("the inviting device is not a writer of the folder")]
    NotAWriter,
    #[error("a device cannot invite itself")]
    Itself,
    #[error("a new device can be a writer or a reader that never wrote")]
    Role,
    #[error("the passkey's person is not the person of the device")]
    OtherPerson,
}

impl Invitation {
    /// The signed invitation, as it goes to peers.
    pub fn sign(&self, key: &DeviceKey) -> Bytes {
        let body = postcard::to_stdvec(&(VERSION, self)).expect("writing to memory");
        let sig = key.sign_record(CONTEXT, &body);
        [body.as_slice(), &sig].concat().into()
    }

    /// Reads a signed invitation. `None` if it is damaged, of another version, not signed by its
    /// `by`, names that cannot be in a binding, or its certificate does not hold or says something
    /// else than the invitation.
    pub fn open(bytes: &[u8]) -> Option<(Self, Option<Checked>)> {
        let at = bytes.len().checked_sub(SIG)?;
        let (body, sig) = bytes.split_at(at);
        let sig: [u8; SIG] = sig.try_into().ok()?;
        let (v, invitation): (u8, Self) = postcard::from_bytes(body).ok()?;
        let fits = v == VERSION
            && postcard::to_stdvec(&(v, &invitation)).ok()? == body
            && is_handle(&invitation.agent)
            && is_handle(&invitation.person)
            && invitation.by.has_signed(CONTEXT, body, &sig);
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

    /// Whether the invitation counts in a folder with these members, and if so, what the device is
    /// bound as. The inviter has to be a writer now: a device that was removed cannot let others in.
    pub fn admit(&self, genesis: &Genesis, members: &MemberSet) -> Result<Member, Refused> {
        if self.folder != genesis.id() {
            return Err(Refused::OtherFolder);
        }
        if self.by == self.device {
            return Err(Refused::Itself);
        }
        if !members.is_writer(self.by) {
            return Err(Refused::NotAWriter);
        }
        if !matches!(self.role, Role::Writer | Role::Reader(None)) {
            return Err(Refused::Role);
        }
        // A passkey vouches for the devices of its own person, through a device of that person.
        if self.cert.is_some() {
            let inviter = members.get(self.by).map(|m| m.person.as_str());
            if inviter.is_some_and(|person| !person.is_empty() && person != self.person) {
                return Err(Refused::OtherPerson);
            }
        }
        Ok(Member {
            role: self.role,
            person: self.person.clone(),
            agent: self.agent.clone(),
        })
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

    fn genesis() -> Genesis {
        Genesis {
            v: 1,
            owner: key(1).id(),
            name: "team".into(),
            nonce: [0; 16],
        }
    }

    fn invitation(by: u8, device: u8) -> Invitation {
        Invitation {
            folder: genesis().id(),
            device: key(device).id(),
            agent: "alice-codex".into(),
            person: "alice".into(),
            role: Role::Writer,
            by: key(by).id(),
            issued_ms: 1,
            cert: None,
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

    #[test]
    fn a_passkey_certificate_has_to_hold_and_say_the_same() {
        let mut invitation = invitation(1, 2);
        invitation.cert = Some(signed(&cert_for(&invitation), RP, ORIGIN, true));
        let (opened, checked) = Invitation::open(&invitation.sign(&key(1))).unwrap();
        assert_eq!(opened, invitation);
        assert_eq!(checked.unwrap().cert, cert_for(&invitation));

        // The certificate of another device, put in this invitation.
        let mut other = invitation.clone();
        other.device = key(3).id();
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
        assert_eq!(
            invitation(3, 2).admit(&genesis, &members),
            Err(Refused::NotAWriter)
        );
        assert_eq!(
            invitation(1, 1).admit(&genesis, &members),
            Err(Refused::Itself)
        );
        let reader = Member {
            role: Role::Reader(None),
            person: "bob".into(),
            agent: "bob-claude".into(),
        };
        members.bind(key(3).id(), reader);
        assert_eq!(
            invitation(3, 2).admit(&genesis, &members),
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

    #[test]
    fn a_passkey_vouches_only_for_its_own_person() {
        let genesis = genesis();
        let mut members = MemberSet::new(&genesis);
        let bob = Member {
            role: Role::Writer,
            person: "bob".into(),
            agent: "bob-claude".into(),
        };
        members.bind(key(1).id(), bob);
        let mut invitation = invitation(1, 2);
        assert!(invitation.admit(&genesis, &members).is_ok());
        invitation.cert = Some(signed(&cert_for(&invitation), RP, ORIGIN, true));
        assert_eq!(
            invitation.admit(&genesis, &members),
            Err(Refused::OtherPerson)
        );
    }
}
