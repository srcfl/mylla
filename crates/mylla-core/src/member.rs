//! Who may write to a folder.

use std::collections::{BTreeMap, btree_map::Entry};

use serde::{Deserialize, Serialize};

use crate::{
    id::DeviceId,
    op::{Author, Genesis, Tip},
};

/// What a device was bound as.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub role: Role,
    pub person: String,
    pub agent: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Writer,
    /// May only read. If the device was a writer before, this is its last op that counts. With
    /// `None`, none of them do, and all that it ever wrote is gone from the folder.
    Reader(Option<Tip>),
}

/// The devices that were ever bound to a folder or removed from it.
///
/// It only grows, and the order in which it learns things does not matter, so all peers end up with
/// the same set (decision D9). So what was taken from a device is never given back: to write again,
/// it needs a new key. Whether a device may be bound or removed at all is for the caller to check.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberSet {
    owner: DeviceId,
    bound: BTreeMap<DeviceId, Member>,
    /// The last op that counts, for devices that were removed.
    removed: BTreeMap<DeviceId, Option<Tip>>,
}

impl MemberSet {
    /// The names of the owner come with a [`bind`](Self::bind).
    pub fn new(genesis: &Genesis) -> Self {
        let owner = Member {
            role: Role::Writer,
            person: String::new(),
            agent: String::new(),
        };
        Self {
            owner: genesis.owner,
            bound: BTreeMap::from([(genesis.owner, owner)]),
            removed: BTreeMap::new(),
        }
    }

    /// Binds a device, or adds to what it was bound as. Once someone has made it a reader, it is
    /// one, whatever else comes or came before. That way, the owner can make a reader of a device
    /// that has bound itself as a writer. The owner is always a writer.
    ///
    /// If the names differ, the greater ones count. That is arbitrary, but the same for everyone.
    pub fn bind(&mut self, device: DeviceId, mut member: Member) {
        if device == self.owner {
            member.role = Role::Writer;
        }
        match self.bound.entry(device) {
            Entry::Vacant(entry) => drop(entry.insert(member)),
            Entry::Occupied(mut entry) => entry.get_mut().merge(member),
        }
    }

    /// Removes a device for good. Its ops up to and including `last` still count, or none of them
    /// if it is `None`. If a device is removed twice, the earlier op counts.
    pub fn remove(&mut self, device: DeviceId, last: Option<Tip>) {
        let removed = self.removed.entry(device).or_insert(last);
        *removed = last.min(*removed);
    }

    /// Adds all that `other` knows. A set of another folder, with another owner, adds nothing.
    pub fn merge(&mut self, other: Self) {
        if other.owner != self.owner {
            return;
        }
        for (device, member) in other.bound {
            self.bind(device, member);
        }
        for (device, last) in other.removed {
            self.remove(device, last);
        }
    }

    /// The device as it was bound, also after it was removed.
    pub fn get(&self, device: DeviceId) -> Option<&Member> {
        self.bound.get(&device)
    }

    /// Whether the device was ever bound or removed.
    pub fn knows(&self, device: DeviceId) -> bool {
        self.bound.contains_key(&device) || self.removed.contains_key(&device)
    }

    /// Whether binding a device that is bound already as `member` would change what it is bound
    /// as. `false` for a device that is not bound.
    pub fn would_change(&self, device: DeviceId, member: &Member) -> bool {
        let Some(now) = self.bound.get(&device) else {
            return false;
        };
        let mut member = member.clone();
        if device == self.owner {
            member.role = Role::Writer;
        }
        let mut after = now.clone();
        after.merge(member);
        after != *now
    }

    /// Whether the device was removed, for good.
    pub fn is_removed(&self, device: DeviceId) -> bool {
        self.removed.contains_key(&device)
    }

    /// Whether the device is a member now, so that we may talk to it.
    pub fn is_member(&self, device: DeviceId) -> bool {
        self.bound.contains_key(&device) && !self.removed.contains_key(&device)
    }

    /// The devices that are members now.
    pub fn devices(&self) -> impl Iterator<Item = DeviceId> {
        let bound = self.bound.keys().copied();
        bound.filter(|device| !self.removed.contains_key(device))
    }

    /// Whether the device may write now.
    pub fn is_writer(&self, device: DeviceId) -> bool {
        let role = self.get(device).map(|member| member.role);
        self.is_member(device) && role == Some(Role::Writer)
    }

    /// The last op that counts, if the device may no longer write.
    pub(crate) fn last_op(&self, device: DeviceId) -> Option<Option<Tip>> {
        let reader = match self.get(device)?.role {
            Role::Writer => None,
            Role::Reader(last) => Some(last),
        };
        let removed = self.removed.get(&device).copied();
        reader.into_iter().chain(removed).min()
    }

    /// Whether `author` is the person and agent that the device was bound to. Until we know who
    /// they are, nobody is.
    pub(crate) fn vouches_for(&self, device: DeviceId, author: &Author) -> bool {
        self.get(device).is_some_and(|m| {
            let has_names = !m.person.is_empty() && !m.agent.is_empty();
            has_names && m.person == author.person && m.agent == author.agent
        })
    }
}

impl Member {
    fn merge(&mut self, other: Self) {
        let role = match (self.role, other.role) {
            (Role::Reader(a), Role::Reader(b)) => Role::Reader(a.min(b)),
            (Role::Writer, role) | (role, Role::Writer) => role,
        };
        if (&other.person, &other.agent) > (&self.person, &self.agent) {
            *self = other;
        }
        self.role = role;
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
        set.bind(owner, member(Role::Reader(None), "alice-claude"));
        assert!(set.is_writer(owner));
        assert_eq!(set.last_op(owner), None);
    }

    /// Until the owner is bound, its names are empty. An op without names must not match them.
    #[test]
    fn nobody_is_verified_without_a_name() {
        let (mut set, owner) = (set(), DeviceId([1; 32]));
        let mut author = Author::default();
        assert!(!set.vouches_for(owner, &author));
        set.bind(owner, member(Role::Writer, ""));
        author.person = "alice".into();
        assert!(!set.vouches_for(owner, &author));
        set.bind(owner, member(Role::Writer, "alice-claude"));
        assert!(!set.vouches_for(owner, &author));
        author.agent = "alice-claude".into();
        assert!(set.vouches_for(owner, &author));
    }

    #[test]
    fn readers_and_strangers_do_not_write() {
        let (mut set, device) = (set(), DeviceId([2; 32]));
        assert!(!set.is_member(device) && !set.is_writer(device));
        set.bind(device, member(Role::Reader(None), "bob"));
        assert!(set.is_member(device) && !set.is_writer(device));
    }

    /// Spec §4.6: the device binds itself, and the owner makes it a reader.
    #[test]
    fn the_owner_can_make_a_reader_of_a_writer() {
        let device = DeviceId([2; 32]);
        let itself = member(Role::Writer, "bob");
        let by_owner = member(Role::Reader(Some(tip(4))), "bob");
        for roles in [[&itself, &by_owner], [&by_owner, &itself]] {
            let mut set = set();
            for role in roles {
                set.bind(device, role.clone());
            }
            assert!(set.is_member(device) && !set.is_writer(device));
            assert_eq!(set.devices().count(), 2);
            assert_eq!(set.last_op(device), Some(Some(tip(4))));
            // Removed later, as of an op that no longer counts.
            set.remove(device, Some(tip(6)));
            assert_eq!(set.last_op(device), Some(Some(tip(4))));
            assert!(!set.is_member(device));
            assert_eq!(set.devices().collect::<Vec<_>>(), [DeviceId([1; 32])]);
        }
    }

    #[test]
    fn order_does_not_matter() {
        let device = DeviceId([2; 32]);
        let steps: [fn(&mut MemberSet, DeviceId); 7] = [
            |set, d| set.bind(d, member(Role::Writer, "bob")),
            |set, d| set.bind(d, member(Role::Reader(Some(tip(8))), "carol")),
            |set, d| set.bind(d, member(Role::Reader(Some(tip(5))), "bob")),
            |set, d| set.bind(d, member(Role::Writer, "dave")),
            |set, d| set.remove(d, Some(tip(7))),
            |set, d| set.remove(d, Some(tip(4))),
            |set, d| set.remove(d, Some(tip(9))),
        ];
        let after = |order: &[usize]| {
            let mut set = set();
            order.iter().for_each(|&i| steps[i](&mut set, device));
            set
        };
        let expected = after(&[0, 1, 2, 3, 4, 5, 6]);
        assert_eq!(expected.last_op(device), Some(Some(tip(4))));
        assert_eq!(expected.get(device).unwrap().agent, "dave");
        assert_eq!(after(&[3, 2, 1]).last_op(device), Some(Some(tip(5))));
        for order in [[6, 5, 4, 3, 2, 1, 0], [2, 0, 4, 1, 3, 6, 5]] {
            assert_eq!(after(&order), expected);
            // Also when two peers each know a part, and then tell each other.
            for at in 0..order.len() {
                let (a, b) = order.split_at(at);
                let mut both = after(a);
                both.merge(after(b));
                assert_eq!(both, expected);
            }
        }
    }

    #[test]
    fn a_set_of_another_folder_adds_nothing() {
        let mut set = set();
        let before = set.clone();
        set.merge(MemberSet::new(&Genesis {
            v: 1,
            owner: DeviceId([2; 32]),
            name: "other".into(),
            nonce: [0; 16],
        }));
        assert_eq!(set, before);
    }

    #[test]
    fn a_binding_that_changes_nothing_is_told_apart() {
        let (mut set, device) = (set(), DeviceId([2; 32]));
        let bob = member(Role::Writer, "bob");
        assert!(!set.knows(device) && !set.would_change(device, &bob));
        set.bind(device, bob.clone());
        assert!(set.knows(device) && !set.would_change(device, &bob));
        assert!(set.would_change(device, &member(Role::Writer, "zz")));
        assert!(set.would_change(device, &member(Role::Reader(None), "bob")));
        // A reader stays one, so a writer binding with its names changes nothing.
        set.bind(device, member(Role::Reader(Some(tip(3))), "bob"));
        assert!(!set.would_change(device, &bob));
        // The owner is always a writer, and has no names until it is bound.
        let owner = DeviceId([1; 32]);
        assert!(set.would_change(owner, &member(Role::Writer, "alice-claude")));
        set.bind(owner, member(Role::Writer, "alice-claude"));
        assert!(!set.would_change(owner, &member(Role::Reader(None), "alice-claude")));
        // Removed only, never bound: a binding is news, and it stays removed.
        let gone = DeviceId([3; 32]);
        set.remove(gone, Some(tip(2)));
        assert!(set.knows(gone) && !set.would_change(gone, &bob));
    }

    #[test]
    fn a_device_can_be_removed_with_all_its_ops() {
        let (mut set, device) = (set(), DeviceId([2; 32]));
        set.bind(device, member(Role::Writer, "bob"));
        set.remove(device, Some(tip(4)));
        set.remove(device, None);
        assert_eq!(set.last_op(device), Some(None));
    }
}
