//! Who may write to a folder.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{
    id::DeviceId,
    op::{Author, Genesis, Tip},
};

/// What a device was bound as. It is bound once: a device that comes back gets a new key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Member {
    pub role: Role,
    pub person: String,
    pub agent: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Role {
    Reader,
    Writer,
}

/// The devices that were ever bound to a folder or removed from it.
///
/// It only grows, and the order in which it learns things does not matter, so all peers end up with
/// the same set (decision D9). Whether a device may be bound or removed at all is for the caller to
/// check.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberSet {
    bound: BTreeMap<DeviceId, Member>,
    /// The last op that counts, for devices that were removed.
    removed: BTreeMap<DeviceId, Option<Tip>>,
}

impl MemberSet {
    /// The owner may always write. Their names come with a [`bind`](Self::bind).
    pub fn new(genesis: &Genesis) -> Self {
        let owner = Member {
            role: Role::Writer,
            person: String::new(),
            agent: String::new(),
        };
        Self {
            bound: BTreeMap::from([(genesis.owner, owner)]),
            removed: BTreeMap::new(),
        }
    }

    /// If a device is bound twice, the greater [`Member`] counts. That is arbitrary, but the same
    /// for everyone.
    pub fn bind(&mut self, device: DeviceId, member: Member) {
        let bound = self.bound.entry(device).or_insert_with(|| member.clone());
        *bound = member.max(bound.clone());
    }

    /// Removes a device for good. Its ops up to and including `last` still count, or none of them
    /// if it is `None`. If a device is removed twice, the earlier op counts.
    pub fn remove(&mut self, device: DeviceId, last: Option<Tip>) {
        let removed = self.removed.entry(device).or_insert(last);
        *removed = last.min(*removed);
    }

    /// The device as it was bound, also after it was removed.
    pub fn get(&self, device: DeviceId) -> Option<&Member> {
        self.bound.get(&device)
    }

    /// Whether the device is a member now, so that we may talk to it.
    pub fn is_member(&self, device: DeviceId) -> bool {
        self.bound.contains_key(&device) && !self.removed.contains_key(&device)
    }

    /// Whether the device is or was a writer.
    pub fn is_writer(&self, device: DeviceId) -> bool {
        self.get(device)
            .is_some_and(|member| member.role == Role::Writer)
    }

    /// The last op that counts, if the device was removed.
    pub(crate) fn removed(&self, device: DeviceId) -> Option<Option<Tip>> {
        self.removed.get(&device).copied()
    }

    /// Whether `author` is the person and agent that the device was bound to.
    pub(crate) fn vouches_for(&self, device: DeviceId, author: &Author) -> bool {
        self.get(device)
            .is_some_and(|m| m.person == author.person && m.agent == author.agent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{Hash, OpId};

    fn member(role: Role, agent: &str) -> Member {
        Member {
            role,
            person: "alice".into(),
            agent: agent.into(),
        }
    }

    fn tip(seq: u64) -> Tip {
        Tip {
            seq,
            op: OpId(Hash([seq as u8; 32])),
        }
    }

    fn set() -> MemberSet {
        MemberSet::new(&Genesis {
            v: 1,
            owner: DeviceId([1; 32]),
            name: "notes".into(),
            nonce: [0; 16],
        })
    }

    #[test]
    fn the_owner_is_a_writer_and_gets_a_name_later() {
        let (mut set, owner) = (set(), DeviceId([1; 32]));
        assert!(set.is_member(owner) && set.is_writer(owner));
        set.bind(owner, member(Role::Writer, "alice-claude"));
        assert_eq!(set.get(owner).unwrap().agent, "alice-claude");
        set.bind(owner, member(Role::Reader, "alice-claude"));
        assert!(set.is_writer(owner));
    }

    #[test]
    fn readers_and_strangers_do_not_write() {
        let (mut set, device) = (set(), DeviceId([2; 32]));
        assert!(!set.is_member(device) && !set.is_writer(device));
        set.bind(device, member(Role::Reader, "bob"));
        assert!(set.is_member(device) && !set.is_writer(device));
    }

    #[test]
    fn order_does_not_matter() {
        let device = DeviceId([2; 32]);
        let steps: [fn(&mut MemberSet, DeviceId); 5] = [
            |set, d| set.bind(d, member(Role::Writer, "bob")),
            |set, d| set.bind(d, member(Role::Reader, "carol")),
            |set, d| set.remove(d, Some(tip(7))),
            |set, d| set.remove(d, Some(tip(4))),
            |set, d| set.remove(d, Some(tip(9))),
        ];
        let after = |order: &[usize]| {
            let mut set = set();
            order.iter().for_each(|&i| steps[i](&mut set, device));
            set
        };
        let expected = after(&[0, 1, 2, 3, 4]);
        assert_eq!(expected.removed(device), Some(Some(tip(4))));
        assert!(expected.is_writer(device) && !expected.is_member(device));
        for order in [[4, 3, 2, 1, 0], [2, 0, 4, 1, 3], [3, 1, 0, 4, 2]] {
            assert_eq!(after(&order), expected);
        }
    }

    #[test]
    fn a_device_can_be_removed_with_all_its_ops() {
        let (mut set, device) = (set(), DeviceId([2; 32]));
        set.remove(device, Some(tip(4)));
        set.remove(device, None);
        assert_eq!(set.removed(device), Some(None));
    }
}
