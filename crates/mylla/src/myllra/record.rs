//! The messages in a folder's channel that bind devices to the folder and unbind them (spec §4.6).
//!
//! ~~~text
//! mylla:bind v=1 folder=<id> device=<id> agent=<handle> person=<handle> role=writer by=<id> sig=<sig>
//! mylla:bind v=1 folder=<id> device=<id> agent=<handle> person=<handle> role=reader last=<seq>:<op>|none by=<id> sig=<sig>
//! mylla:unbind v=1 folder=<id> device=<id> last=<seq>:<op>|none by=<id> sig=<sig>
//! ~~~
//!
//! `by` signs everything before ` sig=`. Myllra has checked who posted the message, and the
//! signature shows that the poster has the key of `by`. Since only members of the channel can read
//! it, channel membership is folder membership. Every member reads the same messages in the same
//! order, and a device's own set holds no names for it but those from the channel, so all come to
//! the same set of members. Except for a message that is redacted: a device that read it before
//! keeps what it said, and one that reads the channel later never sees it (OPEN-QUESTIONS Q31).

use data_encoding::HEXLOWER;
use mylla_core::{
    id::{DeviceId, FolderId, Hash, OpId},
    member::{Member, MemberSet, Role},
    op::{DeviceKey, Genesis, Tip},
};

use super::Identity;

const CONTEXT: &str = "mylla 2026-12-15 member record";
const VERSION: &str = "1";
const MAX_HANDLE: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    /// A device joins, as a writer or a reader.
    Bind {
        device: DeviceId,
        agent: String,
        person: String,
        role: Role,
    },
    /// A device leaves for good. Its ops up to `last` still count.
    Unbind { device: DeviceId, last: Option<Tip> },
}

/// A record that was signed by `by`. The signature has been checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Signed {
    pub folder: FolderId,
    pub record: Record,
    pub by: DeviceId,
}

/// Why a record does not count.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("not posted by an agent")]
    NoAuthor,
    #[error("posted by another agent or person than it names")]
    OtherAuthor,
    #[error("signed by a device that may not do this")]
    NotAllowed,
    #[error("the owner of a folder cannot be removed")]
    Owner,
}

impl Record {
    fn device(&self) -> DeviceId {
        match self {
            Self::Bind { device, .. } | Self::Unbind { device, .. } => *device,
        }
    }

    /// The text of the message, signed with `key`. `None` if a name cannot go in one.
    pub fn sign(&self, folder: FolderId, key: &DeviceKey) -> Option<String> {
        let mut text = match self {
            Self::Bind {
                device,
                agent,
                person,
                role,
            } => {
                if !is_handle(agent) || !is_handle(person) {
                    return None;
                }
                let role = match role {
                    Role::Writer => "writer".to_owned(),
                    Role::Reader(last) => format!("reader last={}", tip(last)),
                };
                format!(
                    "mylla:bind v={VERSION} folder={folder} device={device} agent={agent} \
                     person={person} role={role}"
                )
            }
            Self::Unbind { device, last } => {
                format!(
                    "mylla:unbind v={VERSION} folder={folder} device={device} last={}",
                    tip(last)
                )
            }
        };
        text.push_str(&format!(" by={}", key.id()));
        let sig = key.sign_record(CONTEXT, text.as_bytes());
        Some(format!("{text} sig={}", HEXLOWER.encode(&sig)))
    }
}

fn tip(tip: &Option<Tip>) -> String {
    match tip {
        Some(Tip { seq, op }) => format!("{seq}:{op}"),
        None => "none".into(),
    }
}

/// Whether a name can be in a record.
pub(crate) fn is_handle(name: &str) -> bool {
    let safe = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
    !name.is_empty() && name.len() <= MAX_HANDLE && name.chars().all(safe)
}

/// Reads a message. `None` if it is no record, has a field that is wrong or out of order, or a bad
/// signature.
pub fn parse(text: &str) -> Option<Signed> {
    let (signed, sig) = text.rsplit_once(" sig=")?;
    let sig: [u8; 64] = HEXLOWER.decode(sig.as_bytes()).ok()?.try_into().ok()?;
    let mut words = signed.split(' ');
    let kind = words.next()?;
    let mut field = |name: &str| {
        let word = words.next()?;
        let value = word.strip_prefix(name)?.strip_prefix('=')?;
        Some(value.to_owned())
    };
    (field("v")? == VERSION).then_some(())?;
    let folder = FolderId(Hash(id(&field("folder")?)?));
    let device = DeviceId(id(&field("device")?)?);
    let record = match kind {
        "mylla:bind" => {
            let agent = field("agent").filter(|name| is_handle(name))?;
            let person = field("person").filter(|name| is_handle(name))?;
            let role = match field("role")?.as_str() {
                "writer" => Role::Writer,
                "reader" => Role::Reader(read_tip(&field("last")?)?),
                _ => return None,
            };
            Record::Bind {
                device,
                agent,
                person,
                role,
            }
        }
        "mylla:unbind" => Record::Unbind {
            device,
            last: read_tip(&field("last")?)?,
        },
        _ => return None,
    };
    let by = DeviceId(id(&field("by")?)?);
    if words.next().is_some() || !by.has_signed(CONTEXT, signed.as_bytes(), &sig) {
        return None;
    }
    Some(Signed { folder, record, by })
}

fn id(hex: &str) -> Option<[u8; 32]> {
    HEXLOWER.decode(hex.as_bytes()).ok()?.try_into().ok()
}

fn read_tip(text: &str) -> Option<Option<Tip>> {
    if text == "none" {
        return Some(None);
    }
    let (digits, op) = text.split_once(':')?;
    let seq: u64 = digits.parse().ok().filter(|seq| *seq > 0)?;
    // Only the plain form, so that one record has one text.
    if seq.to_string() != digits {
        return None;
    }
    Some(Some(Tip {
        seq,
        op: OpId(Hash(id(op)?)),
    }))
}

/// Adds what a record says to `members`, if the one who posted and signed it may say it.
///
/// - A device binds itself, with the agent that posted the message and that agent's person.
/// - The owner makes a device a reader. That adds the role alone: the names in such a binding do
///   not count, since nobody but the device can say whose agent it is.
/// - A device is unbound by itself, by the owner, or by a message from the agent or the person it
///   was bound to, as for a device that is lost.
pub fn apply(
    members: &mut MemberSet,
    genesis: &Genesis,
    author: Option<&Identity>,
    signed: &Signed,
) -> Result<(), Refused> {
    let author = author.ok_or(Refused::NoAuthor)?;
    let device = signed.record.device();
    match &signed.record {
        Record::Bind {
            agent,
            person,
            role,
            ..
        } => {
            let is_self = signed.by == device;
            if is_self && (author.agent != *agent || author.person != *person) {
                return Err(Refused::OtherAuthor);
            }
            let by_owner = signed.by == genesis.owner && matches!(role, Role::Reader(_));
            if !is_self && !by_owner {
                return Err(Refused::NotAllowed);
            }
            // Names come only from the device's own binding, whose author Myllra names. The
            // owner's adds the role alone: empty names never win over others (`MemberSet::bind`),
            // so it can neither pass a key of its own off as someone else's agent, nor rename one.
            let (person, agent) = match is_self {
                true => (person.clone(), agent.clone()),
                false => (String::new(), String::new()),
            };
            let member = Member {
                role: *role,
                person,
                agent,
            };
            members.bind(device, member);
            // A member in its own right, whatever its invitations say (OPEN-QUESTIONS Q47).
            members.root(device);
        }
        Record::Unbind { last, .. } => {
            if device == genesis.owner {
                return Err(Refused::Owner);
            }
            let bound = members.get(device);
            let is_theirs = bound.is_some_and(|member| {
                let same = |ours: &str, theirs: &str| !ours.is_empty() && ours == theirs;
                same(&member.agent, &author.agent) || same(&member.person, &author.person)
            });
            if signed.by != device && signed.by != genesis.owner && !is_theirs {
                return Err(Refused::NotAllowed);
            }
            members.remove(device, *last);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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

    fn who(agent: &str, person: &str) -> Identity {
        Identity {
            agent: agent.into(),
            person: person.into(),
        }
    }

    fn bind(n: u8, agent: &str, person: &str, role: Role) -> Record {
        Record::Bind {
            device: key(n).id(),
            agent: agent.into(),
            person: person.into(),
            role,
        }
    }

    #[test]
    fn a_record_goes_through_text_and_its_signature_is_checked() {
        let folder = genesis().id();
        let record = bind(2, "bob-claude", "bob", Role::Writer);
        let text = record.sign(folder, &key(2)).unwrap();
        assert!(text.starts_with("mylla:bind v=1 folder="), "{text}");
        let signed = parse(&text).unwrap();
        assert_eq!(
            signed,
            Signed {
                folder,
                record: record.clone(),
                by: key(2).id()
            }
        );

        let last = Some(Tip {
            seq: 3,
            op: OpId(Hash([9; 32])),
        });
        for record in [
            bind(2, "a", "b", Role::Reader(last)),
            bind(2, "a", "b", Role::Reader(None)),
            Record::Unbind {
                device: key(2).id(),
                last,
            },
        ] {
            let text = record.sign(folder, &key(1)).unwrap();
            assert_eq!(parse(&text).unwrap().record, record, "{text}");
        }

        // Any change breaks the signature.
        let other = text.replace("bob-claude", "eve-claude");
        assert_eq!(parse(&other), None);
        let forged = text.replace(&key(2).id().to_string(), &key(3).id().to_string());
        assert_eq!(parse(&forged), None);
        assert_eq!(parse(&format!("{text} more")), None);
        assert_eq!(parse(&text.replace("v=1", "v=2")), None);
        assert_eq!(parse("mylla:bind"), None);
        assert_eq!(parse("hello"), None);
    }

    #[test]
    fn names_that_cannot_be_in_a_record_are_refused() {
        let folder = genesis().id();
        for name in ["", "a b", "a\nb", "@all", &"a".repeat(129)] {
            let record = bind(2, name, "bob", Role::Writer);
            assert_eq!(record.sign(folder, &key(2)), None, "{name:?}");
        }
    }

    #[test]
    fn a_device_binds_itself_as_the_agent_that_posted() {
        let genesis = genesis();
        let mut members = MemberSet::new(&genesis);
        let text = bind(2, "bob-claude", "bob", Role::Writer)
            .sign(genesis.id(), &key(2))
            .unwrap();
        let signed = parse(&text).unwrap();
        let eve = who("eve-claude", "eve");
        assert_eq!(
            apply(&mut members, &genesis, Some(&eve), &signed),
            Err(Refused::OtherAuthor)
        );
        assert_eq!(
            apply(&mut members, &genesis, None, &signed),
            Err(Refused::NoAuthor)
        );
        assert!(!members.is_member(key(2).id()) && !members.is_rooted(key(2).id()));
        let bob = who("bob-claude", "bob");
        apply(&mut members, &genesis, Some(&bob), &signed).unwrap();
        assert!(members.is_writer(key(2).id()));
        assert_eq!(members.get(key(2).id()).unwrap().agent, "bob-claude");
        // A member in its own right, whatever its invitations say.
        assert!(members.is_rooted(key(2).id()));
    }

    #[test]
    fn nobody_binds_another_device_as_a_writer() {
        let genesis = genesis();
        let mut members = MemberSet::new(&genesis);
        // Not even the owner: a device has to show that it has its key.
        let text = bind(2, "bob-claude", "bob", Role::Writer)
            .sign(genesis.id(), &key(1))
            .unwrap();
        let bob = who("bob-claude", "bob");
        let signed = parse(&text).unwrap();
        assert_eq!(
            apply(&mut members, &genesis, Some(&bob), &signed),
            Err(Refused::NotAllowed)
        );
    }

    #[test]
    fn the_owner_makes_readers_and_removes_devices() {
        let genesis = genesis();
        let mut members = MemberSet::new(&genesis);
        let bob = who("bob-claude", "bob");
        let alice = who("alice-claude", "alice");
        let own = bind(2, "bob-claude", "bob", Role::Writer).sign(genesis.id(), &key(2));
        apply(
            &mut members,
            &genesis,
            Some(&bob),
            &parse(&own.unwrap()).unwrap(),
        )
        .unwrap();
        let reader = bind(2, "bob-claude", "bob", Role::Reader(None)).sign(genesis.id(), &key(1));
        let signed = parse(&reader.unwrap()).unwrap();
        apply(&mut members, &genesis, Some(&alice), &signed).unwrap();
        assert!(members.is_member(key(2).id()) && !members.is_writer(key(2).id()));

        // Another member may not.
        let reader = bind(3, "c", "c", Role::Reader(None)).sign(genesis.id(), &key(2));
        let signed = parse(&reader.unwrap()).unwrap();
        assert_eq!(
            apply(&mut members, &genesis, Some(&bob), &signed),
            Err(Refused::NotAllowed)
        );

        let unbind = Record::Unbind {
            device: key(2).id(),
            last: None,
        };
        let signed = parse(&unbind.sign(genesis.id(), &key(1)).unwrap()).unwrap();
        apply(&mut members, &genesis, Some(&alice), &signed).unwrap();
        assert!(!members.is_member(key(2).id()));

        let owner = Record::Unbind {
            device: key(1).id(),
            last: None,
        };
        let signed = parse(&owner.sign(genesis.id(), &key(1)).unwrap()).unwrap();
        assert_eq!(
            apply(&mut members, &genesis, Some(&alice), &signed),
            Err(Refused::Owner)
        );
    }

    /// Names come only from the device's own binding, which Myllra says who posted. The owner's
    /// binding of another device adds the role alone: it can neither make a key of its own pass for
    /// carol's, nor give bob's device other names, in whatever order the bindings come.
    #[test]
    fn the_owner_gives_no_names() {
        let genesis = genesis();
        let alice = who("alice-claude", "alice");
        let owners = |n: u8, agent: &str, person: &str, role: Role| {
            let text = bind(n, agent, person, role).sign(genesis.id(), &key(1));
            parse(&text.unwrap()).unwrap()
        };
        // A key that only the owner holds, bound as carol's reader with ops that count.
        let mut members = MemberSet::new(&genesis);
        let last = Some(Tip {
            seq: 2,
            op: OpId(Hash([9; 32])),
        });
        let fake = owners(3, "carol-claude", "carol", Role::Reader(last));
        apply(&mut members, &genesis, Some(&alice), &fake).unwrap();
        let bound = members.get(key(3).id()).unwrap();
        assert_eq!(
            (bound.role, bound.person.as_str()),
            (Role::Reader(last), "")
        );
        assert_eq!(bound.agent, "");

        // Bob's device, made a reader under names that would win.
        let bob = who("bob-claude", "bob");
        let own = bind(2, "bob-claude", "bob", Role::Writer).sign(genesis.id(), &key(2));
        let own = parse(&own.unwrap()).unwrap();
        let renamed = owners(2, "zed-claude", "zed", Role::Reader(None));
        for order in [[&own, &renamed], [&renamed, &own]] {
            let mut members = MemberSet::new(&genesis);
            for signed in order {
                let author = if signed.by == key(2).id() {
                    &bob
                } else {
                    &alice
                };
                apply(&mut members, &genesis, Some(author), signed).unwrap();
            }
            let bound = members.get(key(2).id()).unwrap();
            assert_eq!(bound.role, Role::Reader(None));
            assert_eq!(
                (bound.person.as_str(), bound.agent.as_str()),
                ("bob", "bob-claude")
            );
            // So zed's agents cannot unbind it.
            let unbind = Record::Unbind {
                device: key(2).id(),
                last: None,
            };
            let signed = parse(&unbind.sign(genesis.id(), &key(5)).unwrap()).unwrap();
            let zed = who("zed-claude", "zed");
            assert_eq!(
                apply(&mut members, &genesis, Some(&zed), &signed),
                Err(Refused::NotAllowed)
            );
        }
        // Nor can someone without names unbind a device that has none.
        let unbind = Record::Unbind {
            device: key(3).id(),
            last: None,
        };
        let signed = parse(&unbind.sign(genesis.id(), &key(5)).unwrap()).unwrap();
        let nobody = who("", "");
        assert_eq!(
            apply(&mut members, &genesis, Some(&nobody), &signed),
            Err(Refused::NotAllowed)
        );
    }

    /// For a device that is lost, with its key.
    #[test]
    fn the_person_of_a_device_unbinds_it_from_another_device() {
        let genesis = genesis();
        let mut members = MemberSet::new(&genesis);
        let bob = who("bob-claude", "bob");
        let own = bind(2, "bob-claude", "bob", Role::Writer).sign(genesis.id(), &key(2));
        apply(
            &mut members,
            &genesis,
            Some(&bob),
            &parse(&own.unwrap()).unwrap(),
        )
        .unwrap();
        let unbind = Record::Unbind {
            device: key(2).id(),
            last: None,
        };
        let signed = parse(&unbind.sign(genesis.id(), &key(5)).unwrap()).unwrap();
        let eve = who("eve-claude", "eve");
        assert_eq!(
            apply(&mut members, &genesis, Some(&eve), &signed),
            Err(Refused::NotAllowed)
        );
        let bobs_other = who("bob-codex", "bob");
        apply(&mut members, &genesis, Some(&bobs_other), &signed).unwrap();
        assert!(!members.is_member(key(2).id()));
    }
}
