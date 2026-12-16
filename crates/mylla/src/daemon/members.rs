//! Removing devices from a folder (OPEN-QUESTIONS Q21).
//!
//! The owner removes any device but itself with a signed removal that goes from member to member
//! ([`Removal`]). It names the devices that the removed one invited, as the owner knows them: only
//! their invitations still count. The device itself, or a device of the same person or agent,
//! removes one in the folder's channel with `mylla:unbind`, as spec §4.6 says. Either names the
//! device's last op that counts: its newest op here whose content is here too.

use mylla_core::{
    id::{DeviceId, Hash},
    member::{Member, MemberSet},
    op::Tip,
};
use tracing::info;

use super::{ApiError, Daemon, Open, keys::now_ms, lock, records::Source};
use crate::{
    api::types::{MemberRemoveReply, MemberRemoveRequest, Removed},
    myllra::record::Record,
    removal::Removal,
};

/// The shortest start of a device's id that names it.
const MIN_PREFIX: usize = 4;

impl Daemon {
    /// Removes a device for good, or all devices of an agent or a person.
    pub async fn remove_member(
        &self,
        request: MemberRemoveRequest,
    ) -> Result<MemberRemoveReply, ApiError> {
        self.need_presence("removing a device")?;
        let open = self.folder_named(request.folder)?;
        let (me, owner) = (self.device(), open.genesis.owner);
        let members = open.folder.view(|e| e.state().members().clone()).await?;
        if !members.is_member(me) {
            return Err(ApiError::new(
                "forbidden",
                "this device is not a member of the folder, so it cannot remove one",
            ));
        }
        let devices = named(&members, request.who.trim(), me, owner)?;
        let heard = open.folder.view(|e| e.has_heard_from_another()).await?;
        let mut removed = Vec::new();
        for device in devices {
            let last = open.folder.view(move |e| e.last_here(device)).await?;
            let (via, kept) = self.remove(&open, &members, device, last).await?;
            let member = members.get(device);
            let names = member.map(|m| (m.agent.clone(), m.person.clone()));
            let (agent, person) = names.unwrap_or_default();
            info!(folder = %open.id(), %device, via, "removing a device");
            removed.push(Removed {
                device: device.to_string(),
                agent,
                person,
                last_op: last.map(|tip| tip.seq),
                via: via.into(),
                kept: kept.iter().map(ToString::to_string).collect(),
            });
        }
        let by_members = removed.iter().any(|removed| removed.via == "members");
        let warning = (by_members && !heard).then(|| {
            "this device has heard from no other member since it started, so it may not know \
             every device that the removed one invited: those that it does not name are out \
             everywhere, and their changes do not count; they pair again, with a new key"
                .to_owned()
        });
        Ok(MemberRemoveReply {
            folder: open.genesis.name.clone(),
            removed,
            warning,
        })
    }

    /// Removes one device: from member to member if this device is the owner, or else in the
    /// channel. With the first, also gives the devices that it invited and that stay.
    async fn remove(
        &self,
        open: &Open,
        members: &MemberSet,
        device: DeviceId,
        last: Option<Tip>,
    ) -> Result<(&'static str, Vec<DeviceId>), ApiError> {
        let me = self.device();
        if me == open.genesis.owner {
            let invited = lock(&open.records).invited_by(device);
            let removal = Removal {
                folder: open.id(),
                device,
                last,
                invited: invited.clone(),
                by: me,
                issued_ms: now_ms(),
            };
            let signed = removal.sign(&self.0.key);
            self.take_removals(open, vec![signed], Source::Paired)
                .await?;
            return Ok(("members", invited));
        }
        let who = self.me();
        let theirs = device == me
            || members.get(device).is_some_and(|member| {
                let same = |ours: &str, theirs: &str| !ours.is_empty() && ours == theirs;
                same(&who.agent, &member.agent) || same(&who.person, &member.person)
            });
        let (Some(channel), Some(myllra), true) = (open.meta().channel, &self.0.myllra, theirs)
        else {
            return Err(ApiError::new(
                "forbidden",
                format!(
                    "without the folder's channel, only the folder's owner removes a device, this \
                     one too: ask the owner to run `mylla member remove {device}`, or remove it \
                     from a device of the same person in a folder that has a channel"
                ),
            ));
        };
        if !self.is_known() {
            return Err(ApiError::new("forbidden", self.not_known()));
        }
        let record = Record::Unbind { device, last };
        let text = record.sign(open.id(), &self.0.key).ok_or_else(|| {
            ApiError::internal("an unbinding has no names, so it can always be written")
        })?;
        let id = Hash::of(format!("{}{device}{}", open.id(), text).as_bytes());
        let client_id = format!("mylla-unbind-{}", &id.to_string()[..32]);
        myllra
            .post(&channel, &text, &client_id)
            .await
            .map_err(|error| ApiError::new("myllra", error.to_string()))?;
        Ok(("channel", Vec::new()))
    }
}

/// The members that `who` names: one device by its id or the start of it, or else every device of
/// the agent or the person with that handle, but for the owner and this device.
fn named(
    members: &MemberSet,
    who: &str,
    me: DeviceId,
    owner: DeviceId,
) -> Result<Vec<DeviceId>, ApiError> {
    if who.is_empty() {
        return Err(ApiError::invalid("say which device, agent or person"));
    }
    let all: Vec<DeviceId> = members.devices().collect();
    let by_id: Vec<_> = all
        .iter()
        .copied()
        .filter(|device| who.len() >= MIN_PREFIX && device.to_string().starts_with(who))
        .collect();
    let devices = match by_id.as_slice() {
        [device] => vec![*device],
        [_, _, ..] => {
            return Err(ApiError::invalid(format!(
                "{who} is the start of the ids of {} devices; give more of it",
                by_id.len()
            )));
        }
        [] => {
            let others = all.iter().copied().filter(|d| *d != me && *d != owner);
            let of = |pick: fn(&Member) -> &str| -> Vec<DeviceId> {
                let named = others
                    .clone()
                    .filter(|d| members.get(*d).map(pick) == Some(who));
                named.collect()
            };
            let agents = of(|member| &member.agent);
            match agents.is_empty() {
                false => agents,
                true => of(|member| &member.person),
            }
        }
    };
    if devices.contains(&owner) {
        return Err(ApiError::conflict(
            "the owner of a folder cannot be removed",
        ));
    }
    if devices.is_empty() {
        return Err(ApiError::not_found(format!(
            "no member of the folder but the owner and this device is {who}, or has an id that \
             starts with it"
        )));
    }
    Ok(devices)
}

#[cfg(test)]
mod tests {
    use mylla_core::{
        member::Role,
        op::{DeviceKey, Genesis},
    };

    use super::*;

    fn key(n: u8) -> DeviceKey {
        DeviceKey::from_bytes(&[n; 32])
    }

    /// Device 1 owns it, as alice's claude. 2 is alice's codex, 3 and 4 are bob's claude.
    fn members() -> MemberSet {
        let genesis = Genesis {
            v: 1,
            owner: key(1).id(),
            name: "team".into(),
            nonce: [0; 16],
        };
        let mut members = MemberSet::new(&genesis);
        for (n, person, agent) in [
            (1, "alice", "alice-claude"),
            (2, "alice", "alice-codex"),
            (3, "bob", "bob-claude"),
            (4, "bob", "bob-claude"),
        ] {
            let member = Member {
                role: Role::Writer,
                person: person.into(),
                agent: agent.into(),
            };
            members.bind(key(n).id(), member);
        }
        members
    }

    #[test]
    fn a_device_an_agent_or_a_person() {
        let (members, me, owner) = (members(), key(2).id(), key(1).id());
        let id = key(3).id().to_string();
        assert_eq!(named(&members, &id, me, owner).unwrap(), [key(3).id()]);
        assert_eq!(named(&members, &id[..6], me, owner).unwrap(), [key(3).id()]);
        let bob = [key(3).id(), key(4).id()];
        let mut by_agent = named(&members, "bob-claude", me, owner).unwrap();
        by_agent.sort();
        let mut sorted = bob;
        sorted.sort();
        assert_eq!(by_agent, sorted);
        let mut by_person = named(&members, "bob", me, owner).unwrap();
        by_person.sort();
        assert_eq!(by_person, sorted);
        // This device by its id, but not as one of its person's.
        let mine = me.to_string();
        assert_eq!(named(&members, &mine, me, owner).unwrap(), [me]);
        assert!(named(&members, "alice", me, owner).is_err());
        assert!(named(&members, "alice-codex", me, owner).is_err());
        // Never the owner.
        let theirs = owner.to_string();
        assert_eq!(
            named(&members, &theirs, me, owner).unwrap_err().code,
            "conflict"
        );
        assert!(named(&members, "carol", me, owner).is_err());
        assert!(named(&members, "", me, owner).is_err());
    }
}
