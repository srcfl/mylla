//! Removals: a signed word that a device is no longer a member of a folder, passed from member to
//! member as invitations are, without a Myllra channel (OPEN-QUESTIONS Q21).
//!
//! A removal names the device's last op that counts, as `mylla:unbind` does (decision D9): what it
//! wrote up to that op stays, and what it wrote after does not count on any device, also if it was
//! written before the removal and comes later. Nothing that it wrote is lost: it stays in the
//! history, and a file on disk that shows it is left as it is (`Engine::held`).
//!
//! Only the folder's owner, or the device itself, signs a removal that counts. Whether either may is
//! known from the keys alone, so every member that has the same removals has the same members,
//! in whatever order they came. A device of the same person, or the person's agent, removes a device
//! with `mylla:unbind` in the folder's channel, whose messages all members read in one order.
//!
//! The encoding is versioned: `postcard((1u8, Removal))`, then the signature of `by` over it with
//! the context below. A body that does not encode to the same bytes again is refused, so a removal
//! has one encoding and one id.

use bytes::Bytes;
use mylla_core::{
    id::{DeviceId, FolderId, Hash},
    member::MemberSet,
    op::{DeviceKey, Genesis, Tip},
};
use serde::{Deserialize, Serialize};

const CONTEXT: &str = "mylla 2026-12-15 removal";
pub const VERSION: u8 = 1;
const SIG: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Removal {
    pub folder: FolderId,
    /// The device that is removed.
    pub device: DeviceId,
    /// Its last op that counts. With `None`, none of them do.
    pub last: Option<Tip>,
    /// The device that signs this: the owner, or the device itself.
    pub by: DeviceId,
    pub issued_ms: i64,
}

/// Why a removal does not count.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("it is for another folder")]
    OtherFolder,
    #[error("the owner of a folder cannot be removed")]
    Owner,
    #[error(
        "only the folder's owner, or the device itself, removes a device without a channel; in a \
         channel, the device's person or agent can too"
    )]
    NotAllowed,
    /// It may count later: the device's binding or invitation has not come yet. Only this one
    /// waits.
    #[error("the device is not known in the folder yet")]
    NotYet,
}

impl Removal {
    /// The signed removal, as it goes to peers.
    pub fn sign(&self, key: &DeviceKey) -> Bytes {
        let body = postcard::to_stdvec(&(VERSION, self)).expect("writing to memory");
        let sig = key.sign_record(CONTEXT, &body);
        [body.as_slice(), &sig].concat().into()
    }

    /// Reads a signed removal. `None` if it is damaged, of another version, or not signed by its
    /// `by`.
    pub fn open(bytes: &[u8]) -> Option<Self> {
        let at = bytes.len().checked_sub(SIG)?;
        let (body, sig) = bytes.split_at(at);
        let sig: [u8; SIG] = sig.try_into().ok()?;
        let (v, removal): (u8, Self) = postcard::from_bytes(body).ok()?;
        let fits = v == VERSION
            && postcard::to_stdvec(&(v, &removal)).ok()? == body
            && removal.by.has_signed(CONTEXT, body, &sig);
        fits.then_some(removal)
    }

    /// The id of a signed removal.
    pub fn id(bytes: &[u8]) -> Hash {
        Hash::of_record(CONTEXT, bytes)
    }

    /// Whether the removal counts in a folder with these members. Who signed it is all that
    /// matters, and not whether that device is still a member: the owner always is, and a device
    /// may always leave. The device has to be known, so that nobody can fill the folder with
    /// removals of keys that never were members.
    pub fn counts(&self, genesis: &Genesis, members: &MemberSet) -> Result<(), Refused> {
        if self.folder != genesis.id() {
            return Err(Refused::OtherFolder);
        }
        if self.device == genesis.owner {
            return Err(Refused::Owner);
        }
        if self.by != genesis.owner && self.by != self.device {
            return Err(Refused::NotAllowed);
        }
        match members.knows(self.device) {
            true => Ok(()),
            false => Err(Refused::NotYet),
        }
    }

    /// Whether it would change what the members say: it removes the device, or names an earlier
    /// last op than the removal that counted so far.
    pub fn would_change(&self, members: &MemberSet) -> bool {
        let mut after = members.clone();
        after.remove(self.device, self.last);
        after != *members
    }
}

#[cfg(test)]
mod tests {
    use mylla_core::{
        id::OpId,
        member::{Member, Role},
    };

    use super::*;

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

    fn removal(by: u8, device: u8, last: Option<u64>) -> Removal {
        Removal {
            folder: genesis().id(),
            device: key(device).id(),
            last: last.map(|seq| Tip {
                seq,
                op: OpId(Hash([seq as u8; 32])),
            }),
            by: key(by).id(),
            issued_ms: 1,
        }
    }

    /// Devices 2 and 3 are alice's writers.
    fn members() -> MemberSet {
        let mut members = MemberSet::new(&genesis());
        for n in [2, 3] {
            let member = Member {
                role: Role::Writer,
                person: "alice".into(),
                agent: format!("alice-{n}"),
            };
            members.bind(key(n).id(), member);
        }
        members
    }

    #[test]
    fn a_removal_is_signed_and_read_back() {
        let removal = removal(1, 2, Some(4));
        let bytes = removal.sign(&key(1));
        assert_eq!(Removal::open(&bytes), Some(removal.clone()));
        for at in [0, 5, bytes.len() / 2, bytes.len() - 1] {
            let mut bad = bytes.to_vec();
            bad[at] ^= 1;
            assert_eq!(Removal::open(&bad), None, "{at}");
        }
        // Signed by another device than it names.
        assert_eq!(Removal::open(&removal.sign(&key(3))), None);
        assert_eq!(Removal::open(&bytes[..10]), None);
        // Not an invitation, and an invitation is not one.
        assert!(crate::invite::Invitation::open(&bytes).is_none());
    }

    /// The owner removes anyone but itself, and a device removes itself. Another device of the
    /// same person cannot without a channel, nor can anyone else.
    #[test]
    fn the_owner_or_the_device_itself_removes_it() {
        let (genesis, members) = (genesis(), members());
        assert_eq!(removal(1, 2, None).counts(&genesis, &members), Ok(()));
        assert_eq!(removal(2, 2, Some(3)).counts(&genesis, &members), Ok(()));
        let by_other = removal(3, 2, None).counts(&genesis, &members);
        assert_eq!(by_other, Err(Refused::NotAllowed));
        let owner = removal(1, 1, None).counts(&genesis, &members);
        assert_eq!(owner, Err(Refused::Owner));
        let owner = removal(2, 1, None).counts(&genesis, &members);
        assert_eq!(owner, Err(Refused::Owner));
        // A key that was never a member waits for its binding.
        let unknown = removal(9, 9, None).counts(&genesis, &members);
        assert_eq!(unknown, Err(Refused::NotYet));
        let mut elsewhere = removal(1, 2, None);
        elsewhere.folder = FolderId(Hash([9; 32]));
        assert_eq!(
            elsewhere.counts(&genesis, &members),
            Err(Refused::OtherFolder)
        );
    }

    /// A removed device can still sign: whether its removal of itself counts does not depend on
    /// whether it is a member, so that the order in which removals come does not matter.
    #[test]
    fn removals_count_in_any_order() {
        let genesis = genesis();
        let all = [
            removal(1, 2, Some(5)),
            removal(2, 2, Some(3)),
            removal(1, 3, None),
            removal(3, 3, Some(1)),
        ];
        let mut ends = Vec::new();
        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2]] {
            let mut members = members();
            for at in order {
                let removal = &all[at];
                assert_eq!(removal.counts(&genesis, &members), Ok(()));
                members.remove(removal.device, removal.last);
            }
            ends.push(members);
        }
        assert!(ends.windows(2).all(|two| two[0] == two[1]));
        let members = &ends[0];
        assert!(!members.is_member(key(2).id()) && !members.is_member(key(3).id()));
        // The earliest last op counts; a later one changes nothing.
        assert!(!removal(1, 2, Some(4)).would_change(members));
        assert!(removal(1, 2, Some(2)).would_change(members));
    }
}
