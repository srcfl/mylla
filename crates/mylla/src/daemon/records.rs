//! The invitations of a folder (decision D17), and its removals (OPEN-QUESTIONS Q21): kept in
//! `invitations.json` in its directory, checked against the members, applied to them, and passed on
//! to every peer of the folder, so that a device that was paired with one member can talk to all of
//! them, and one that was removed is removed everywhere.
//!
//! An invitation counts once its inviter is a writer. One that comes before its inviter's own
//! invitation or binding waits, and is tried again when the members change, for an hour at most:
//! peers send it again. One whose inviter is a reader, or was removed, never counts.
//!
//! A folder keeps at most [`MAX_KEPT`] invitations, and at most [`MAX_PER_PERSON`] for devices of
//! one person. A writer invites only devices of its own person, so one that mints invitations for
//! keys of its own fills only its own person's part.
//!
//! A removal counts if the owner or the device itself signed it ([`Removal::counts`]), once the
//! device is known; until then it waits, as an invitation does. Of the removals of one device, only
//! the one with the earliest last op counts, and only it is kept.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use data_encoding::BASE64URL_NOPAD;
use mylla_core::{
    id::{DeviceId, Hash},
    member::{Member, MemberSet, Role},
};
use serde::{Deserialize, Serialize};
use tokio::{
    select,
    time::{Instant, sleep},
};
use tracing::{debug, info, warn};

use super::{ApiError, Daemon, Open, lock};
use crate::{
    invite::{Invitation, Refused},
    removal::{self, Removal},
};

const FILE: &str = "invitations.json";
/// The most invitations that a folder keeps, for one person, and that wait for their inviter
/// (decision D13).
const MAX_KEPT: usize = 4096;
const MAX_PER_PERSON: usize = 256;
const MAX_WAITING: usize = 256;
/// How long an invitation waits for its inviter.
const WAIT: Duration = Duration::from_secs(3600);

#[derive(Default)]
pub(super) struct Records {
    /// The invitations that count, in the order they came.
    kept: Vec<Bytes>,
    ids: BTreeSet<Hash>,
    /// How many of them invite a device of each person.
    persons: BTreeMap<String, usize>,
    /// Those whose inviter is not known as a writer yet.
    waiting: BTreeMap<Hash, Candidate>,
    /// The removal that counts for each device that was removed: the one with the earliest last
    /// op. Others change nothing, and are not kept, so a device cannot fill the folder with
    /// removals of itself.
    removed: BTreeMap<DeviceId, (Bytes, Removal)>,
    /// The removals that were looked at.
    removal_ids: BTreeSet<Hash>,
    /// Those whose device is not known yet.
    waiting_removals: BTreeMap<Hash, (Bytes, Removal, Instant)>,
    /// All records that count, as they go to peers: invitations and removals, in the order they
    /// came.
    all: Vec<Bytes>,
    /// The devices whose invitations carry a passkey's certificate that holds, with each
    /// inviter and person. Whether one vouches for them depends on the inviter's person
    /// ([`vouched`](crate::invite::vouched)). All of them are kept, so that every device with the
    /// same invitations says the same.
    pub(super) certified: BTreeMap<DeviceId, BTreeSet<(DeviceId, String)>>,
}

impl Records {
    /// Whether an invitation has been taken here.
    pub(super) fn has(&self, id: &Hash) -> bool {
        self.ids.contains(id)
    }

    fn has_waiting(&self) -> bool {
        !self.waiting.is_empty() || !self.waiting_removals.is_empty()
    }

    /// Keeps what counts in the folder's directory, and passes it on.
    fn publish(&self, open: &Open) {
        let removals: Vec<_> = self
            .removed
            .values()
            .map(|(bytes, _)| bytes.clone())
            .collect();
        if let Err(error) = save(&open.dir, &self.kept, &removals) {
            warn!(folder = %open.id(), %error, "cannot keep the records; peers send them again");
        }
        open.folder.set_records(self.all.clone());
        let told = self
            .removed
            .iter()
            .map(|(device, (bytes, _))| (*device, vec![bytes.clone()]));
        open.folder.set_removals(told.collect());
    }
}

/// Where invitations come from.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Source {
    /// This folder's own, from its directory: each counts again as it did when it came, also if
    /// its inviter has been removed since.
    Kept,
    /// From peers. One whose inviter is not known yet waits.
    Peers,
    /// From a pairing on this device: it counts now, or never.
    Paired,
}

/// An invitation that holds, as it was opened.
#[derive(Clone)]
struct Candidate {
    bytes: Bytes,
    invitation: Invitation,
    certified: bool,
    source: Source,
    since: Instant,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    v: u8,
    invitations: Vec<String>,
    #[serde(default)]
    removals: Vec<String>,
}

/// The invitations and removals in a folder's directory. Ones that cannot be read are left out.
pub(super) fn load(dir: &std::path::Path) -> Vec<Bytes> {
    let text = match fs::read(dir.join(FILE)) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => {
            warn!(dir = %dir.display(), %error, "cannot read the invitations");
            return Vec::new();
        }
    };
    let Ok(stored) = serde_json::from_slice::<Stored>(&text) else {
        warn!(dir = %dir.display(), "the invitations are damaged; peers send them again");
        return Vec::new();
    };
    let decoded = stored.invitations.iter().chain(&stored.removals);
    let decoded = decoded.filter_map(|text| BASE64URL_NOPAD.decode(text.as_bytes()).ok());
    decoded.map(Bytes::from).collect()
}

fn save(dir: &std::path::Path, kept: &[Bytes], removals: &[Bytes]) -> io::Result<()> {
    let encoded = |list: &[Bytes]| list.iter().map(|b| BASE64URL_NOPAD.encode(b)).collect();
    let stored = Stored {
        v: 1,
        invitations: encoded(kept),
        removals: encoded(removals),
    };
    let text = serde_json::to_vec(&stored).map_err(io::Error::other)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    io::Write::write_all(&mut file, &text)?;
    file.as_file().sync_all()?;
    file.persist(dir.join(FILE))?;
    Ok(())
}

impl Daemon {
    /// Takes the records that came from wherever: invitations first, since a removal waits for
    /// the device that it removes to be known. Returns the devices that were bound, and those that
    /// were removed.
    pub(super) async fn take_records(
        &self,
        open: &Open,
        found: Vec<Bytes>,
        source: Source,
    ) -> Result<(Vec<DeviceId>, Vec<DeviceId>), ApiError> {
        let (removals, invitations) = found
            .into_iter()
            .partition(|bytes| Removal::open(bytes).is_some());
        let bound = self.take_invitations(open, invitations, source).await?;
        let removed = self.take_removals(open, removals, source).await?;
        Ok((bound, removed))
    }

    /// Takes removals: checks them, removes the devices, keeps them, and passes them on. Returns
    /// the devices that were removed, or whose last op that counts is earlier now.
    pub(super) async fn take_removals(
        &self,
        open: &Open,
        found: Vec<Bytes>,
        source: Source,
    ) -> Result<Vec<DeviceId>, ApiError> {
        let _taking = open.taking.lock().await;
        let mut members = open.folder.view(|e| e.state().members().clone()).await?;
        let now = Instant::now();
        let mut added = MemberSet::new(&open.genesis);
        let mut devices = Vec::new();
        {
            let mut records = lock(&open.records);
            records
                .waiting_removals
                .retain(|_, (_, _, since)| now.duration_since(*since) < WAIT);
            let mut candidates: BTreeMap<Hash, (Bytes, Removal, Instant)> = BTreeMap::new();
            for bytes in found {
                let id = Removal::id(&bytes);
                if records.removal_ids.contains(&id) || records.waiting_removals.contains_key(&id) {
                    continue;
                }
                match Removal::open(&bytes) {
                    Some(removal) if removal.folder == open.id() => {
                        candidates.insert(id, (bytes, removal, now));
                    }
                    _ => debug!(folder = %open.id(), "a removal does not hold"),
                }
            }
            candidates.append(&mut records.waiting_removals);
            for (id, (bytes, removal, since)) in candidates {
                match removal.counts(&open.genesis, &members) {
                    Ok(()) => {}
                    Err(removal::Refused::NotYet) if source == Source::Peers => {
                        if records.waiting_removals.len() < MAX_WAITING {
                            records.waiting_removals.insert(id, (bytes, removal, since));
                        }
                        continue;
                    }
                    Err(why) => {
                        debug!(folder = %open.id(), %why, "a removal does not count");
                        continue;
                    }
                }
                records.removal_ids.insert(id);
                // Of the removals of one device, only the one with the earliest last op counts,
                // and only it is kept: one that names an earlier op replaces it.
                let kept = records.removed.get(&removal.device);
                if kept.is_some_and(|(_, kept)| kept.last <= removal.last) {
                    continue;
                }
                let before = kept.map(|(bytes, _)| bytes.clone());
                if before.is_none() && records.removed.len() >= MAX_KEPT {
                    warn!(folder = %open.id(), "too many removals; more do not count here");
                    continue;
                }
                match before.and_then(|before| records.all.iter().position(|b| *b == before)) {
                    Some(at) => records.all[at] = bytes.clone(),
                    None => records.all.push(bytes.clone()),
                }
                members.remove(removal.device, removal.last);
                added.remove(removal.device, removal.last);
                devices.push(removal.device);
                records.removed.insert(removal.device, (bytes, removal));
            }
            if devices.is_empty() {
                return Ok(devices);
            }
            records.publish(open);
        }
        open.folder.add_members(added).await?;
        if source != Source::Kept {
            for device in &devices {
                info!(folder = %open.id(), %device, "a device was removed");
            }
        }
        Ok(devices)
    }

    /// Takes invitations from wherever they came: checks them, binds the devices they invite, keeps
    /// them, and passes them on. Returns the devices that were bound.
    pub(super) async fn take_invitations(
        &self,
        open: &Open,
        found: Vec<Bytes>,
        source: Source,
    ) -> Result<Vec<DeviceId>, ApiError> {
        let _taking = open.taking.lock().await;
        let mut members = open.folder.view(|e| e.state().members().clone()).await?;
        let now = Instant::now();
        let mut candidates: BTreeMap<Hash, Candidate> = BTreeMap::new();
        let (room, mut persons) = {
            let mut records = lock(&open.records);
            records
                .waiting
                .retain(|_, waiting| now.duration_since(waiting.since) < WAIT);
            for bytes in found {
                let id = Invitation::id(&bytes);
                let known = records.ids.contains(&id) || records.waiting.contains_key(&id);
                if known || candidates.contains_key(&id) {
                    continue;
                }
                match Invitation::open(&bytes) {
                    Some((invitation, checked)) if invitation.folder == open.id() => {
                        let certified = checked.is_some();
                        let candidate = Candidate {
                            bytes,
                            invitation,
                            certified,
                            source,
                            since: now,
                        };
                        candidates.insert(id, candidate);
                    }
                    _ => debug!(folder = %open.id(), "an invitation does not hold"),
                }
            }
            let waiting = records.waiting.iter();
            candidates.extend(waiting.map(|(id, waiting)| (*id, waiting.clone())));
            let room = MAX_KEPT.saturating_sub(records.kept.len());
            (room, records.persons.clone())
        };
        // In rounds, since one may invite the inviter of another. Writers first: an invitation
        // makes no reader of a writer, so of two for one device, the writer's counts here as
        // where it came first (OPEN-QUESTIONS Q39).
        let mut order: Vec<_> = candidates.iter().collect();
        order.sort_by_key(|(_, candidate)| candidate.invitation.role != Role::Writer);
        let mut admitted: Vec<Hash> = Vec::new();
        let mut added = MemberSet::new(&open.genesis);
        'rounds: loop {
            let mut progress = false;
            for &(id, candidate) in &order {
                if admitted.contains(id) {
                    continue;
                }
                let invitation = &candidate.invitation;
                let result = match candidate.source {
                    Source::Kept => Ok(invitation.member()),
                    Source::Peers | Source::Paired => invitation.admit(&open.genesis, &members),
                };
                let member = match result {
                    Ok(member) => member,
                    Err(Refused::NotYet) => continue,
                    Err(why) => {
                        debug!(folder = %open.id(), %why, "an invitation does not count");
                        continue;
                    }
                };
                if admitted.len() >= room {
                    warn!(folder = %open.id(), "too many invitations; more do not count here");
                    break 'rounds;
                }
                let count = persons.entry(invitation.person.clone()).or_default();
                if *count >= MAX_PER_PERSON {
                    debug!(folder = %open.id(), "too many invitations for one person");
                    continue;
                }
                *count += 1;
                members.bind(invitation.device, member.clone());
                added.bind(invitation.device, member);
                admitted.push(*id);
                progress = true;
            }
            if !progress {
                break;
            }
        }
        let mut devices = Vec::new();
        {
            let mut records = lock(&open.records);
            for (id, candidate) in &candidates {
                let refused = candidate.invitation.admit(&open.genesis, &members).err();
                let waits = candidate.source == Source::Peers
                    && !admitted.contains(id)
                    && refused == Some(Refused::NotYet);
                if waits
                    && (records.waiting.contains_key(id) || records.waiting.len() < MAX_WAITING)
                {
                    records.waiting.insert(*id, candidate.clone());
                } else {
                    records.waiting.remove(id);
                }
            }
            if admitted.is_empty() {
                return Ok(Vec::new());
            }
            for id in &admitted {
                let Some(candidate) = candidates.remove(id) else {
                    continue;
                };
                let invitation = candidate.invitation;
                devices.push(invitation.device);
                records.ids.insert(*id);
                records.all.push(candidate.bytes.clone());
                records.kept.push(candidate.bytes);
                *records
                    .persons
                    .entry(invitation.person.clone())
                    .or_default() += 1;
                if candidate.certified {
                    let by = (invitation.by, invitation.person);
                    records
                        .certified
                        .entry(invitation.device)
                        .or_default()
                        .insert(by);
                }
            }
            records.publish(open);
        }
        open.folder.add_members(added).await?;
        if source != Source::Kept {
            for device in &devices {
                info!(folder = %open.id(), %device, "a device was invited");
            }
        }
        Ok(devices)
    }

    /// Whether an invitation from this device would count now, as it would be taken: before it is
    /// given to the device that it invites.
    pub(super) async fn may_invite(
        &self,
        open: &Open,
        invitation: &Invitation,
    ) -> Result<(), String> {
        let members = open.folder.view(|e| e.state().members().clone()).await;
        let members = members.map_err(|error| error.to_string())?;
        if known_otherwise(&members, invitation.device, &invitation.member()) {
            return Err("the folder knows the device as something else by now".into());
        }
        invitation
            .admit(&open.genesis, &members)
            .map_err(|why| why.to_string())?;
        let records = lock(&open.records);
        let person = records.persons.get(&invitation.person).copied();
        if records.kept.len() >= MAX_KEPT || person.unwrap_or(0) >= MAX_PER_PERSON {
            return Err("the folder has as many invitations as it keeps".into());
        }
        Ok(())
    }
}

/// Whether the folder knows a device as other than `member`: then an invitation for it would
/// demote or rename it, which could hide all that it wrote, or let a removed device back in. A
/// device that is bound as the same can be invited again, as after a pairing that it left.
pub(super) fn known_otherwise(members: &MemberSet, device: DeviceId, member: &Member) -> bool {
    let as_before = members.is_member(device) && !members.would_change(device, member);
    members.knows(device) && !as_before
}

/// Takes what peers send until the daemon stops, and tries waiting invitations again now and
/// then, since their inviter may have been bound in the channel since.
pub(super) async fn run(daemon: Daemon, open: Arc<Open>) {
    let Some(mut found) = open.folder.found_records() else {
        return;
    };
    let every = daemon.0.settings.poll();
    loop {
        let batch = select! {
            batch = found.recv() => match batch {
                Some((_, batch)) => batch,
                None => return,
            },
            () = sleep(every) => {
                if !lock(&open.records).has_waiting() {
                    continue;
                }
                Vec::new()
            }
        };
        if let Err(error) = daemon.take_records(&open, batch, Source::Peers).await {
            debug!(folder = %open.id(), %error, "cannot take records");
        }
    }
}

#[cfg(test)]
mod tests {
    use mylla_core::{id::FolderId, member::Role, op::DeviceKey};

    use super::*;
    use crate::{daemon::Options, invite::claim};

    fn invitation(by: &DeviceKey, folder: FolderId, device: &DeviceKey, person: &str) -> Bytes {
        as_role(by, folder, device, person, Role::Writer)
    }

    fn as_role(
        by: &DeviceKey,
        folder: FolderId,
        device: &DeviceKey,
        person: &str,
        role: Role,
    ) -> Bytes {
        let agent = format!("{person}-claude");
        Invitation {
            folder,
            device: device.id(),
            agent: agent.clone(),
            person: person.into(),
            role,
            by: by.id(),
            issued_ms: 1,
            claim: claim(device, folder, &agent, person, role),
            cert: None,
        }
        .sign(by)
    }

    async fn alone() -> (tempfile::TempDir, Daemon) {
        let dir = tempfile::tempdir().unwrap();
        let (home, files) = (dir.path().join("home"), dir.path().join("files"));
        for dir in [&home, &files] {
            fs::create_dir(dir).unwrap();
        }
        let config = "agent = \"alice-claude\"\nperson = \"alice\"\nrelay = \"off\"\n\
                      lookup = \"off\"\nlisten = \"127.0.0.1:0\"\nmyllra = \"off\"\n";
        fs::write(home.join("config.toml"), config).unwrap();
        let daemon = Daemon::start(&home, Options::default()).await.unwrap();
        daemon.share(&files, None).await.unwrap();
        (dir, daemon)
    }

    fn key(n: u32) -> DeviceKey {
        let mut seed = [7; 32];
        seed[..4].copy_from_slice(&n.to_le_bytes());
        DeviceKey::from_bytes(&seed)
    }

    /// A device that claimed both roles, with an invitation for each: a peer that gets both at
    /// once counts it as a writer, as one that got the writer's first does. Taken at once, they are
    /// looked at in the order of their ids, which differs with each folder.
    #[tokio::test(flavor = "multi_thread")]
    async fn of_two_roles_at_once_the_writer_counts() {
        for reader_first in [true, false, true, false] {
            let (_dir, daemon) = alone().await;
            let open = daemon.folders().pop().unwrap();
            let (folder, owner, phone) = (open.id(), &daemon.0.key, key(1));
            let mut both = vec![
                as_role(owner, folder, &phone, "alice", Role::Reader(None)),
                as_role(owner, folder, &phone, "alice", Role::Writer),
            ];
            if !reader_first {
                both.reverse();
            }
            let bound = daemon.take_invitations(&open, both, Source::Peers).await;
            assert_eq!(bound.unwrap(), [phone.id()]);
            let members = open.folder.view(|e| e.state().members().clone()).await;
            assert!(members.unwrap().is_writer(phone.id()));
            daemon.close().await;
        }
    }

    fn removal(by: &DeviceKey, folder: FolderId, device: &DeviceKey, last: u64) -> Bytes {
        let last = (last > 0).then_some(mylla_core::op::Tip {
            seq: last,
            op: mylla_core::id::OpId(Hash([last as u8; 32])),
        });
        Removal {
            folder,
            device: device.id(),
            last,
            by: by.id(),
            issued_ms: 1,
        }
        .sign(by)
    }

    /// A removal of a device that is not known yet waits for it. Of the removals of one device,
    /// only the one with the earliest last op is kept, so that a device cannot fill the folder
    /// with removals of itself, and it is kept across a restart.
    #[tokio::test(flavor = "multi_thread")]
    async fn one_removal_counts_for_each_device() {
        let (dir, daemon) = alone().await;
        let open = daemon.folders().pop().unwrap();
        let (folder, owner, phone) = (open.id(), daemon.0.key.clone(), key(1));
        let owner = &owner;
        let early = removal(owner, folder, &phone, 3);
        let taken = daemon.take_records(&open, vec![early.clone()], Source::Peers);
        assert_eq!(taken.await.unwrap(), (vec![], vec![]));
        let invited = invitation(owner, folder, &phone, "alice");
        let taken = daemon.take_records(&open, vec![invited], Source::Peers);
        assert_eq!(taken.await.unwrap(), (vec![phone.id()], vec![phone.id()]));
        // Its own removals of itself: only an earlier one counts, and replaces the one before.
        let own: Vec<_> = (1..60)
            .rev()
            .map(|n| removal(&phone, folder, &phone, n))
            .collect();
        let taken = daemon
            .take_records(&open, own, Source::Peers)
            .await
            .unwrap();
        assert!(!taken.1.is_empty() && taken.1.iter().all(|d| *d == phone.id()));
        let all = lock(&open.records).all.clone();
        assert_eq!(all.len(), 2);
        let last = Removal::open(&all[1]).unwrap().last.unwrap();
        assert_eq!(last.seq, 1);
        let members = open.folder.view(|e| e.state().members().clone()).await;
        assert!(!members.unwrap().is_member(phone.id()));
        // Not the owner, and not by another device.
        let carol = key(2);
        let refused = vec![
            removal(owner, folder, owner, 0),
            removal(&carol, folder, &phone, 0),
        ];
        let taken = daemon
            .take_records(&open, refused, Source::Peers)
            .await
            .unwrap();
        assert_eq!(taken, (vec![], vec![]));

        daemon.close().await;
        drop((open, daemon));
        let home = dir.path().join("home");
        let daemon = Daemon::start(&home, Options::default()).await.unwrap();
        let open = daemon.folders().pop().unwrap();
        assert_eq!(lock(&open.records).all, all);
        let members = open.folder.view(|e| e.state().members().clone()).await;
        assert!(!members.unwrap().is_member(phone.id()));
        daemon.close().await;
    }

    /// A writer that mints invitations for keys of its own fills only its own person's part of
    /// the invitations that a folder keeps.
    #[tokio::test(flavor = "multi_thread")]
    async fn one_person_fills_only_its_own_part() {
        let (_dir, daemon) = alone().await;
        let open = daemon.folders().pop().unwrap();
        let (folder, owner) = (open.id(), &daemon.0.key);

        let mallory = key(0);
        let first = invitation(owner, folder, &mallory, "mallory");
        let bound = daemon.take_invitations(&open, vec![first], Source::Peers);
        assert_eq!(bound.await.unwrap(), [mallory.id()]);
        let minted = (1..MAX_PER_PERSON as u32 + 10)
            .map(|n| invitation(&mallory, folder, &key(n), "mallory"));
        let bound = daemon.take_invitations(&open, minted.collect(), Source::Peers);
        assert_eq!(bound.await.unwrap().len(), MAX_PER_PERSON - 1);
        let more = invitation(&mallory, folder, &key(9999), "mallory");
        let refused = daemon
            .may_invite(&open, &Invitation::open(&more).unwrap().0)
            .await;
        assert!(refused.is_err());

        let carol = key(10_000);
        let invited = invitation(owner, folder, &carol, "carol");
        let bound = daemon.take_invitations(&open, vec![invited], Source::Peers);
        assert_eq!(bound.await.unwrap(), [carol.id()]);
        daemon.close().await;
    }
}
