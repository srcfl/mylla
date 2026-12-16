//! Removals: the folder owner's signed word that a device is no longer a member of the folder,
//! passed from member to member as invitations are, without a Myllra channel (OPEN-QUESTIONS Q21).
//!
//! A removal names the device's last op that counts, as `mylla:unbind` does (decision D9): what it
//! wrote up to that op stays, and what it wrote after does not count on any device, also if it was
//! written before the removal and comes later. Nothing that it wrote is lost: it stays in the
//! history, and a file on disk that shows it is left as it is (`Engine::held`).
//!
//! It names the devices that the removed device invited, as the owner knows them, in the same way:
//! their invitations still count, and any other invitation from it never does, also one that a
//! member took before it heard of the removal (OPEN-QUESTIONS Q47). A device whose invitations all
//! do not count is out, with none of its ops counting; one that is a member otherwise loses
//! nothing by such an invitation (`daemon/records.rs`).
//!
//! Only the folder's owner signs a removal that counts, so every member that has the same removals
//! has the same members, in whatever order they came, and a removed device cannot change what its
//! removal says. A device itself, or a device of its person or agent, removes it with
//! `mylla:unbind` in the folder's channel, whose messages all members read in one order.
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

/// The most devices that a removal names as invited by the removed device: a device other than the
/// owner invites only devices of its own person, and a folder keeps at most this many invitations
/// for one person (decision D13).
pub const MAX_INVITED: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Removal {
    pub folder: FolderId,
    /// The device that is removed.
    pub device: DeviceId,
    /// Its last op that counts. With `None`, none of them do.
    pub last: Option<Tip>,
    /// The devices that it invited whose invitations still count, sorted. No other invitation of
    /// it does.
    pub invited: Vec<DeviceId>,
    /// The device that signs this: the owner.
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
        "only the folder's owner removes a device without a channel; in a channel, the device, its \
         person or its agent can too"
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

    /// Reads a signed removal. `None` if it is damaged, of another version, not signed by its
    /// `by`, or names too many invited devices, or not in order.
    pub fn open(bytes: &[u8]) -> Option<Self> {
        let at = bytes.len().checked_sub(SIG)?;
        let (body, sig) = bytes.split_at(at);
        let sig: [u8; SIG] = sig.try_into().ok()?;
        let (v, removal): (u8, Self) = postcard::from_bytes(body).ok()?;
        let invited = &removal.invited;
        let fits = v == VERSION
            && invited.len() <= MAX_INVITED
            && invited.is_sorted_by(|a, b| a < b)
            && postcard::to_stdvec(&(v, &removal)).ok()? == body
            && removal.by.has_signed(CONTEXT, body, &sig);
        fits.then_some(removal)
    }

    /// The id of a signed removal.
    pub fn id(bytes: &[u8]) -> Hash {
        Hash::of_record(CONTEXT, bytes)
    }

    /// Whether the removal counts in a folder with these members: the owner signed it. The device
    /// has to be known, so that nobody can fill the folder with removals of keys that never were
    /// members.
    ///
    /// A device does not remove itself so: what it says about itself would then count also when
    /// someone else has its key, and, signed after the owner's removal, could take back what the
    /// owner kept. Nor could it tell anyone once it has left, if no member was there.
    pub fn counts(&self, genesis: &Genesis, members: &MemberSet) -> Result<(), Refused> {
        if self.folder != genesis.id() {
            return Err(Refused::OtherFolder);
        }
        if self.device == genesis.owner {
            return Err(Refused::Owner);
        }
        if self.by != genesis.owner {
            return Err(Refused::NotAllowed);
        }
        match members.knows(self.device) {
            true => Ok(()),
            false => Err(Refused::NotYet),
        }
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
            invited: Vec::new(),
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
        // The devices that it invited, in order, and not too many.
        let mut invited = removal.clone();
        invited.invited = vec![key(4).id(), key(3).id()];
        invited.invited.sort();
        assert_eq!(Removal::open(&invited.sign(&key(1))), Some(invited.clone()));
        invited.invited.reverse();
        assert_eq!(Removal::open(&invited.sign(&key(1))), None);
        invited.invited = vec![key(3).id(); 2];
        assert_eq!(Removal::open(&invited.sign(&key(1))), None);
        invited.invited = (0..=MAX_INVITED as u32)
            .map(|n| {
                let mut id = [0; 32];
                id[..4].copy_from_slice(&n.to_be_bytes());
                DeviceId(id)
            })
            .collect();
        assert_eq!(Removal::open(&invited.sign(&key(1))), None);
        invited.invited.pop();
        assert!(Removal::open(&invited.sign(&key(1))).is_some());
        // Not an invitation, and an invitation is not one.
        assert!(crate::invite::Invitation::open(&bytes).is_none());
    }

    /// The owner removes anyone but itself. Without a channel, nobody else removes a device: not
    /// another device of the same person, nor the device itself, as a thief with its key could
    /// then take back what the owner's removal kept.
    #[test]
    fn only_the_owner_removes_a_device() {
        let (genesis, members) = (genesis(), members());
        assert_eq!(removal(1, 2, None).counts(&genesis, &members), Ok(()));
        let itself = removal(2, 2, Some(3)).counts(&genesis, &members);
        assert_eq!(itself, Err(Refused::NotAllowed));
        let by_other = removal(3, 2, None).counts(&genesis, &members);
        assert_eq!(by_other, Err(Refused::NotAllowed));
        let owner = removal(1, 1, None).counts(&genesis, &members);
        assert_eq!(owner, Err(Refused::Owner));
        let owner = removal(2, 1, None).counts(&genesis, &members);
        assert_eq!(owner, Err(Refused::Owner));
        // A key that was never a member waits for its binding.
        let unknown = removal(1, 9, None).counts(&genesis, &members);
        assert_eq!(unknown, Err(Refused::NotYet));
        let mut elsewhere = removal(1, 2, None);
        elsewhere.folder = FolderId(Hash([9; 32]));
        assert_eq!(
            elsewhere.counts(&genesis, &members),
            Err(Refused::OtherFolder)
        );
    }

    /// Whether a removal counts depends on its signer alone, so the order in which they come does
    /// not matter.
    #[test]
    fn removals_count_in_any_order() {
        let genesis = genesis();
        let all = [
            removal(1, 2, Some(5)),
            removal(1, 2, Some(3)),
            removal(1, 3, None),
            removal(1, 3, Some(1)),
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
    }
}
