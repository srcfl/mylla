//! The invitations of a folder (decision D17), and its removals (OPEN-QUESTIONS Q21): kept in
//! `invitations.json` in its directory, checked against the members, applied to them, and passed on
//! to every peer of the folder, so that a device that was paired with one member can talk to all of
//! them, and one that was removed is removed everywhere.
//!
//! An invitation counts once its inviter is a writer. One that comes before its inviter's own
//! invitation or binding waits, and is tried again when the members change, for an hour at most:
//! peers send it again. One whose inviter is a reader, or was removed in the channel, never counts.
//!
//! A folder keeps at most [`MAX_KEPT`] invitations, and at most [`MAX_PER_PERSON`] for devices of
//! one person. A writer invites only devices of its own person, so one that mints invitations for
//! keys of its own fills only its own person's part.
//!
//! A removal counts if the owner signed it ([`Removal::counts`]), once the device is known; until
//! then it waits, as an invitation does. It cuts the device off: of its invitations, only those of
//! the devices that the removal names count, whenever they come (OPEN-QUESTIONS Q47). The device of
//! any other is bound as removed, with none of its ops counting, and is cut off in turn, with none
//! of its own invitations counting. So every member with the same records has the same members, in
//! whatever order they came: also one that took such an invitation before it heard of the removal.
//! The device is bound all the same, so that ops that a member built on its ops still come. At most
//! [`MAX_VOID`] invitations that do not count are kept, as a removed device can sign any number.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use data_encoding::BASE64URL_NOPAD;
use mylla_core::{
    id::{DeviceId, Hash},
    member::{Member, MemberSet, Role},
    op::Genesis,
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
    removal::{self, MAX_INVITED, Removal},
};

const FILE: &str = "invitations.json";
/// The most invitations that a folder keeps, for one person, that do not count, and that wait for
/// their inviter (decision D13).
const MAX_KEPT: usize = 4096;
const MAX_PER_PERSON: usize = MAX_INVITED;
const MAX_VOID: usize = 256;
const MAX_WAITING: usize = 256;
/// How long an invitation waits for its inviter.
const WAIT: Duration = Duration::from_secs(3600);
/// The most records that tell a device that it was removed: past that, it is not told.
const MAX_TOLD: usize = 16;

#[derive(Default)]
pub(super) struct Records {
    /// The invitations that were taken, in the order they came, and who each invites.
    kept: Vec<(Bytes, Taken)>,
    ids: BTreeSet<Hash>,
    /// Those whose inviter is not known as a writer yet.
    waiting: BTreeMap<Hash, Candidate>,
    /// The removals that count, in the order they came.
    removals: Vec<(Bytes, Removal)>,
    /// The removals that were looked at.
    removal_ids: BTreeSet<Hash>,
    /// Those whose device is not known yet.
    waiting_removals: BTreeMap<Hash, (Bytes, Removal, Instant)>,
    /// The devices that were cut off, each with the devices whose invitations from it still count.
    cut: BTreeMap<DeviceId, BTreeSet<DeviceId>>,
    /// What tells each device that was removed that it was: its removals, or else the records that
    /// show that its invitation does not count.
    told: BTreeMap<DeviceId, Vec<Bytes>>,
    /// All records that count, as they go to peers: invitations and removals, in the order they
    /// came.
    all: Vec<Bytes>,
    /// The devices whose invitations carry a passkey's certificate that holds, with each
    /// inviter and person. Whether one vouches for them depends on the inviter's person
    /// ([`vouched`](crate::invite::vouched)). All of them are kept, so that every device with the
    /// same invitations says the same.
    pub(super) certified: BTreeMap<DeviceId, BTreeSet<(DeviceId, String)>>,
}

/// Who an invitation that was taken invites, and as whose.
#[derive(Clone)]
struct Taken {
    by: DeviceId,
    device: DeviceId,
    person: String,
}

impl Records {
    /// Whether an invitation has been taken here.
    pub(super) fn has(&self, id: &Hash) -> bool {
        self.ids.contains(id)
    }

    fn has_waiting(&self) -> bool {
        !self.waiting.is_empty() || !self.waiting_removals.is_empty()
    }

    /// Whether an invitation from `by` for `device` counts, as far as removals say.
    fn counts(
        cut: &BTreeMap<DeviceId, BTreeSet<DeviceId>>,
        by: DeviceId,
        device: DeviceId,
    ) -> bool {
        cut.get(&by).is_none_or(|invited| invited.contains(&device))
    }

    /// How many of the invitations that were taken count for each person, and how many do not.
    fn tally(&self) -> (BTreeMap<String, usize>, usize) {
        let (mut persons, mut void) = (BTreeMap::<String, usize>::new(), 0);
        for (_, taken) in &self.kept {
            match Self::counts(&self.cut, taken.by, taken.device) {
                true => *persons.entry(taken.person.clone()).or_default() += 1,
                false => void += 1,
            }
        }
        (persons, void)
    }

    /// The devices that `by` invited, for a removal of it: those whose invitations count now.
    pub(super) fn invited_by(&self, by: DeviceId) -> Vec<DeviceId> {
        let kept = self.kept.iter().map(|(_, taken)| taken);
        let invited =
            kept.filter(|taken| taken.by == by && Self::counts(&self.cut, by, taken.device));
        let invited: BTreeSet<_> = invited.map(|taken| taken.device).collect();
        invited.into_iter().take(MAX_INVITED).collect()
    }

    /// Cuts a device off: of its invitations, only those of the devices in `invited` count, or of
    /// fewer if it was cut off before. The device of every other is removed, with none of its ops
    /// counting, and cut off in turn, with none. `told` is what tells the device that it was
    /// removed, if it is not too long. Returns the devices that were removed so.
    fn cut_off(
        &mut self,
        genesis: &Genesis,
        device: DeviceId,
        invited: BTreeSet<DeviceId>,
        told: Option<Vec<Bytes>>,
        members: &mut [&mut MemberSet],
    ) -> Vec<DeviceId> {
        let mut removed = Vec::new();
        let mut next = vec![(device, invited, told)];
        while let Some((device, invited, told)) = next.pop() {
            let told = told.filter(|told| told.len() <= MAX_TOLD);
            if let Some(told) = &told {
                self.told.entry(device).or_insert_with(|| told.clone());
            }
            let before = self.cut.get(&device);
            let now: BTreeSet<_> = match before {
                Some(before) => before.intersection(&invited).copied().collect(),
                None => invited,
            };
            if before == Some(&now) {
                continue;
            }
            let newly = self.kept.iter().filter(|(_, taken)| {
                taken.by == device
                    && taken.device != genesis.owner
                    && !now.contains(&taken.device)
                    && before.is_none_or(|before| before.contains(&taken.device))
            });
            let newly: Vec<_> = newly
                .map(|(bytes, taken)| (taken.device, bytes.clone()))
                .collect();
            self.cut.insert(device, now);
            for (invited, bytes) in newly {
                for members in members.iter_mut() {
                    members.remove(invited, None);
                }
                removed.push(invited);
                let told = told
                    .as_ref()
                    .map(|told| [told.as_slice(), &[bytes]].concat());
                next.push((invited, BTreeSet::new(), told));
            }
        }
        removed
    }

    /// Passes what counts on, and returns what to keep in the folder's directory.
    fn publish(&self, open: &Open) -> Saving {
        open.folder.set_records(self.all.clone());
        open.folder.set_removals(self.told.clone());
        Saving {
            dir: open.dir.clone(),
            kept: self.kept.iter().map(|(bytes, _)| bytes.clone()).collect(),
            removals: self
                .removals
                .iter()
                .map(|(bytes, _)| bytes.clone())
                .collect(),
        }
    }
}

/// What a folder keeps in its directory, to be written once the records are no longer locked.
struct Saving {
    dir: PathBuf,
    kept: Vec<Bytes>,
    removals: Vec<Bytes>,
}

impl Saving {
    async fn save(self, open: &Open) {
        let saved =
            tokio::task::spawn_blocking(move || save(&self.dir, &self.kept, &self.removals));
        let error = match saved.await {
            Ok(Ok(())) => return,
            Ok(Err(error)) => error.to_string(),
            Err(error) => error.to_string(),
        };
        warn!(folder = %open.id(), %error, "cannot keep the records; peers send them again");
    }
}

/// Where invitations come from.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Source {
    /// This folder's own, from its directory: each counts again as it did when it came, also if
    /// its inviter has been removed since. The removals that come after then say what counts.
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

impl Candidate {
    /// What the invitation binds its device as, and whether that counts: an invitation from a
    /// device that was cut off counts only for a device that its removal names. Else the device is
    /// bound as removed.
    fn judge(
        &self,
        genesis: &Genesis,
        members: &MemberSet,
        cut: &BTreeMap<DeviceId, BTreeSet<DeviceId>>,
    ) -> Result<(Member, bool), Refused> {
        let invitation = &self.invitation;
        let counts = Records::counts(cut, invitation.by, invitation.device);
        match (self.source, cut.contains_key(&invitation.by)) {
            (Source::Kept, _) => Ok((invitation.member(), counts)),
            (_, false) => Ok((invitation.admit(genesis, members)?, true)),
            (Source::Paired, true) => Err(Refused::NotAWriter),
            (Source::Peers, true) => {
                let member = invitation.fits(genesis, members)?;
                // The owner is never removed so.
                match counts || invitation.device != genesis.owner {
                    true => Ok((member, counts)),
                    false => Err(Refused::NotAWriter),
                }
            }
        }
    }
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

    /// Takes removals: checks them, removes the devices, cuts them off, keeps the removals, and
    /// passes them on. Returns the devices that were removed, or whose last op that counts is
    /// earlier now.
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
        let saving = {
            let mut records = lock(&open.records);
            records
                .waiting_removals
                .retain(|_, (_, _, since)| now.duration_since(*since) < WAIT);
            // Whether each may wait: those from peers, and those that waited already, whatever
            // brought them here now.
            let mut candidates: BTreeMap<Hash, (Bytes, Removal, Instant, bool)> = BTreeMap::new();
            for bytes in found {
                let id = Removal::id(&bytes);
                if records.removal_ids.contains(&id) || records.waiting_removals.contains_key(&id) {
                    continue;
                }
                match Removal::open(&bytes) {
                    Some(removal) if removal.folder == open.id() => {
                        // Those from the directory counted before: their device is known by now,
                        // or will be once its invitation is taken again.
                        let waits = source != Source::Paired;
                        candidates.insert(id, (bytes, removal, now, waits));
                    }
                    _ => debug!(folder = %open.id(), "a removal does not hold"),
                }
            }
            let waiting = std::mem::take(&mut records.waiting_removals);
            let waiting = waiting.into_iter();
            candidates
                .extend(waiting.map(|(id, (b, removal, since))| (id, (b, removal, since, true))));
            for (id, (bytes, removal, since, waits)) in candidates {
                match removal.counts(&open.genesis, &members) {
                    Ok(()) => {}
                    Err(removal::Refused::NotYet) if waits => {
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
                if records.removals.len() >= MAX_KEPT {
                    warn!(folder = %open.id(), "too many removals; more do not count here");
                    continue;
                }
                let device = removal.device;
                records.all.push(bytes.clone());
                records.removals.push((bytes, removal.clone()));
                members.remove(device, removal.last);
                added.remove(device, removal.last);
                devices.push(device);
                let of_it = records.removals.iter().filter(|(_, r)| r.device == device);
                // Any one of them tells it.
                let told: Vec<_> = of_it
                    .take(MAX_TOLD)
                    .map(|(bytes, _)| bytes.clone())
                    .collect();
                records.told.insert(device, told.clone());
                let invited = removal.invited.iter().copied().collect();
                let both = &mut [&mut members, &mut added];
                let cut = records.cut_off(&open.genesis, device, invited, Some(told), both);
                devices.extend(cut);
            }
            if devices.is_empty() {
                return Ok(devices);
            }
            records.publish(open)
        };
        saving.save(open).await;
        open.folder.add_members(added).await?;
        if source != Source::Kept {
            for device in &devices {
                info!(folder = %open.id(), %device, "a device was removed");
            }
        }
        Ok(devices)
    }

    /// Takes invitations from wherever they came: checks them, binds the devices they invite, keeps
    /// them, and passes them on. Returns the devices that were bound, and count.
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
        let (room, mut persons, mut void, mut cut) = {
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
            let (persons, void) = records.tally();
            (room, persons, void, records.cut.clone())
        };
        // In rounds, since one may invite the inviter of another. Writers first: an invitation
        // makes no reader of a writer, so of two for one device, the writer's counts here as
        // where it came first (OPEN-QUESTIONS Q39).
        let mut order: Vec<_> = candidates.iter().collect();
        order.sort_by_key(|(_, candidate)| candidate.invitation.role != Role::Writer);
        let mut admitted: Vec<Hash> = Vec::new();
        // The devices that were bound as removed, with the invitation that did it.
        let mut voided: Vec<(DeviceId, DeviceId, Bytes)> = Vec::new();
        let mut added = MemberSet::new(&open.genesis);
        'rounds: loop {
            let mut progress = false;
            for &(id, candidate) in &order {
                if admitted.contains(id) {
                    continue;
                }
                let invitation = &candidate.invitation;
                let (member, counts) = match candidate.judge(&open.genesis, &members, &cut) {
                    Ok(judged) => judged,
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
                // Those from the directory were within bounds when they came.
                let bounded = candidate.source != Source::Kept;
                if counts {
                    let count = persons.entry(invitation.person.clone()).or_default();
                    if bounded && *count >= MAX_PER_PERSON {
                        debug!(folder = %open.id(), "too many invitations for one person");
                        continue;
                    }
                    *count += 1;
                } else {
                    if bounded && void >= MAX_VOID {
                        debug!(folder = %open.id(), "too many invitations that do not count");
                        continue;
                    }
                    void += 1;
                }
                let device = invitation.device;
                members.bind(device, member.clone());
                added.bind(device, member);
                if !counts {
                    members.remove(device, None);
                    added.remove(device, None);
                    cut.insert(device, BTreeSet::new());
                    voided.push((device, invitation.by, candidate.bytes.clone()));
                }
                admitted.push(*id);
                progress = true;
            }
            if !progress {
                break;
            }
        }
        let mut devices = Vec::new();
        let saving = {
            let mut records = lock(&open.records);
            for (id, candidate) in &candidates {
                let refused = candidate.judge(&open.genesis, &members, &cut).err();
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
                if Records::counts(&cut, invitation.by, invitation.device) {
                    devices.push(invitation.device);
                }
                records.ids.insert(*id);
                records.all.push(candidate.bytes.clone());
                let taken = Taken {
                    by: invitation.by,
                    device: invitation.device,
                    person: invitation.person.clone(),
                };
                records.kept.push((candidate.bytes, taken));
                if candidate.certified {
                    let by = (invitation.by, invitation.person);
                    records
                        .certified
                        .entry(invitation.device)
                        .or_default()
                        .insert(by);
                }
            }
            // What a device that was bound as removed had invited before is cut off too.
            for (device, by, bytes) in voided {
                let told = records.told.get(&by);
                let told = told.map(|told| [told.as_slice(), &[bytes]].concat());
                let both = &mut [&mut members, &mut added];
                records.cut_off(&open.genesis, device, BTreeSet::new(), told, both);
            }
            records.publish(open)
        };
        saving.save(open).await;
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
        let (persons, _) = records.tally();
        let person = persons.get(&invitation.person).copied();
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
            claim: claim(device, folder, by.id(), &agent, person, role),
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

    fn removal(
        by: &DeviceKey,
        folder: FolderId,
        device: &DeviceKey,
        last: u64,
        invited: &[&DeviceKey],
    ) -> Bytes {
        let last = (last > 0).then_some(mylla_core::op::Tip {
            seq: last,
            op: mylla_core::id::OpId(Hash([last as u8; 32])),
        });
        let mut invited: Vec<_> = invited.iter().map(|key| key.id()).collect();
        invited.sort();
        Removal {
            folder,
            device: device.id(),
            last,
            invited,
            by: by.id(),
            issued_ms: 1,
        }
        .sign(by)
    }

    async fn members_of(open: &Open) -> MemberSet {
        open.folder
            .view(|e| e.state().members().clone())
            .await
            .unwrap()
    }

    /// A removal of a device that is not known yet waits for it, also while this device removes
    /// another one. Only the owner's removal counts: not one by the device itself, nor by
    /// another. All are kept across a restart.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removal_waits_for_its_device_and_is_kept() {
        let (dir, daemon) = alone().await;
        let open = daemon.folders().pop().unwrap();
        let (folder, owner, phone, tablet) = (open.id(), daemon.0.key.clone(), key(1), key(3));
        let owner = &owner;
        let early = removal(owner, folder, &phone, 3, &[]);
        let taken = daemon.take_records(&open, vec![early], Source::Peers);
        assert_eq!(taken.await.unwrap(), (vec![], vec![]));
        // This device removes another one meanwhile: the first still waits.
        let invited = invitation(owner, folder, &tablet, "alice");
        let taken = daemon.take_records(&open, vec![invited], Source::Peers);
        assert_eq!(taken.await.unwrap(), (vec![tablet.id()], vec![]));
        let own = removal(owner, folder, &tablet, 0, &[]);
        let taken = daemon.take_removals(&open, vec![own], Source::Paired);
        assert_eq!(taken.await.unwrap(), [tablet.id()]);
        let invited = invitation(owner, folder, &phone, "alice");
        let taken = daemon.take_records(&open, vec![invited], Source::Peers);
        assert_eq!(taken.await.unwrap(), (vec![phone.id()], vec![phone.id()]));
        let members = members_of(&open).await;
        assert!(!members.is_member(phone.id()) && !members.is_member(tablet.id()));
        // Its own removal of itself, and one by another device, do not count, and are not kept.
        let carol = key(2);
        let refused = vec![
            removal(&phone, folder, &phone, 1, &[]),
            removal(owner, folder, owner, 0, &[]),
            removal(&carol, folder, &tablet, 0, &[]),
        ];
        let taken = daemon.take_records(&open, refused, Source::Peers);
        assert_eq!(taken.await.unwrap(), (vec![], vec![]));
        let mut all = lock(&open.records).all.clone();
        assert_eq!(all.len(), 4);
        let last = Removal::open(&all[3]).unwrap().last.unwrap();
        assert_eq!(last.seq, 3);
        all.sort();

        daemon.close().await;
        drop((open, daemon));
        let home = dir.path().join("home");
        let daemon = Daemon::start(&home, Options::default()).await.unwrap();
        let open = daemon.folders().pop().unwrap();
        let mut again = lock(&open.records).all.clone();
        again.sort();
        assert_eq!(again, all);
        let members = members_of(&open).await;
        assert!(!members.is_member(phone.id()) && !members.is_member(tablet.id()));
        daemon.close().await;
    }

    /// The owner removes alice's laptop, which had invited her phone and her tablet, and the
    /// tablet had invited a watch. The owner knew only of the phone, so the removal names that
    /// one. Whatever came first, the removal or the invitations, every member ends with the same
    /// members: the phone stays a writer, and the tablet and the watch are bound as removed, none
    /// of their ops counting. So is a device that the laptop invites after its removal. Each is
    /// told how (OPEN-QUESTIONS Q47).
    #[tokio::test(flavor = "multi_thread")]
    async fn invitations_of_a_removed_device_count_as_its_removal_says() {
        let (laptop, phone, tablet, watch, later) = (key(1), key(2), key(3), key(4), key(5));
        let all = [&laptop, &phone, &tablet, &watch, &later];
        let mut ends = Vec::new();
        for order in 0..4 {
            let (_dir, daemon) = alone().await;
            let open = daemon.folders().pop().unwrap();
            let (folder, owner) = (open.id(), &daemon.0.key);
            let first = vec![invitation(owner, folder, &laptop, "alice")];
            let invitations = vec![
                invitation(&laptop, folder, &phone, "alice"),
                invitation(&laptop, folder, &tablet, "alice"),
                invitation(&tablet, folder, &watch, "alice"),
            ];
            let removed = vec![removal(owner, folder, &laptop, 2, &[&phone])];
            let after = vec![invitation(&laptop, folder, &later, "alice")];
            let batches = match order {
                // As on a member that took the invitations before it heard of the removal.
                0 => vec![first, invitations, removed, after],
                // As on the owner, that heard of the removal first.
                1 => vec![first, removed, invitations, after],
                // The watch's invitation came first, and waited for the tablet.
                2 => {
                    let mut invitations = invitations;
                    let watch = vec![invitations.pop().unwrap()];
                    vec![first, watch, removed, invitations, after]
                }
                _ => vec![[first, invitations, removed, after].concat()],
            };
            for batch in batches {
                daemon
                    .take_records(&open, batch, Source::Peers)
                    .await
                    .unwrap();
            }
            let members = members_of(&open).await;
            let status: Vec<_> = all
                .iter()
                .map(|key| {
                    let device = key.id();
                    let role = members.get(device).map(|member| member.role);
                    (role, members.is_writer(device), members.is_removed(device))
                })
                .collect();
            let (told, kept) = {
                let records = lock(&open.records);
                let told = all
                    .iter()
                    .map(|key| records.told.get(&key.id()).map(Vec::len));
                (told.collect::<Vec<_>>(), records.all.len())
            };
            ends.push((status, told, kept));
            daemon.close().await;
        }
        let (status, told, kept) = &ends[0];
        assert!(ends.iter().all(|end| end == &ends[0]), "{ends:?}");
        let writer = Some(Role::Writer);
        assert_eq!(
            status,
            &[
                (writer, false, true),
                (writer, true, false),
                (writer, false, true),
                (writer, false, true),
                (writer, false, true),
            ]
        );
        // The laptop by its removal; the tablet by that and its invitation; the watch by both
        // of those and its own; the device invited later by the removal and its invitation.
        assert_eq!(told, &[Some(1), None, Some(2), Some(3), Some(2)]);
        assert_eq!(*kept, 6);
    }

    /// A removed device can sign any number of invitations of keys of its own: they are bound as
    /// removed, at most so many, and do not fill its person's part.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_device_cannot_fill_the_folder() {
        let (_dir, daemon) = alone().await;
        let open = daemon.folders().pop().unwrap();
        let (folder, owner, laptop) = (open.id(), daemon.0.key.clone(), key(0));
        let first = invitation(&owner, folder, &laptop, "alice");
        daemon
            .take_records(&open, vec![first], Source::Peers)
            .await
            .unwrap();
        let removed = removal(&owner, folder, &laptop, 0, &[]);
        daemon
            .take_records(&open, vec![removed], Source::Peers)
            .await
            .unwrap();
        let minted =
            (1..MAX_VOID as u32 + 10).map(|n| invitation(&laptop, folder, &key(n), "alice"));
        let bound = daemon
            .take_records(&open, minted.collect(), Source::Peers)
            .await;
        assert_eq!(bound.unwrap(), (vec![], vec![]));
        // Alice's part holds the laptop alone.
        let (persons, void) = lock(&open.records).tally();
        assert_eq!((persons.get("alice"), void), (Some(&1), MAX_VOID));
        let members = members_of(&open).await;
        assert!(!members.is_member(key(1).id()) && members.knows(key(1).id()));
        let phone = invitation(&owner, folder, &key(10_000), "alice");
        let bound = daemon.take_records(&open, vec![phone], Source::Peers).await;
        assert_eq!(bound.unwrap().0, [key(10_000).id()]);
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
