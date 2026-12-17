//! The invitations of a folder (decision D17), and its removals (OPEN-QUESTIONS Q21): kept in
//! `invitations.json` in its directory, checked against the members, applied to them, and passed on
//! to every peer of the folder, so that a device that was paired with one member can talk to all of
//! them, and one that was removed is removed everywhere.
//!
//! An invitation is taken once its inviter is a writer. One that comes before its inviter's own
//! invitation or binding waits, and is tried again when the members change, for an hour at most:
//! peers send it again. One whose inviter is a reader, or was removed in the channel, is not taken.
//!
//! A folder keeps at most [`MAX_KEPT`] invitations, and at most [`MAX_PER_PERSON`] for devices of
//! one person. A writer invites only devices of its own person, so one that mints invitations for
//! keys of its own fills only its own person's part.
//!
//! A removal counts if the owner signed it ([`Removal::counts`]), once the device is known; until
//! then it waits, as an invitation does. Of the removed device's invitations, only those of the
//! devices that the removal names count, whenever they come (OPEN-QUESTIONS Q47). It can sign
//! others: they are kept, at most [`MAX_VOID`] of them, and count for nothing.
//!
//! Which invitations count follows from all the records at once ([`Records::settle`]). The owner
//! is a member in its own right, and so is a device bound in the folder's channel, or bound here
//! without an invitation, as by the member that this device paired with. So is a device invited by
//! one of those, as far as the owner's removals of that one allow, and so on, but only with an
//! invitation that its inviter may give: only the owner makes readers and lets in devices of other
//! persons, and a reader that the owner made lets in nobody. That is asked again there, since an
//! invitation that was kept while its inviter was out comes to count once the inviter is let in.
//! A device whose invitations all do not count is out: none of its ops count, nor any of its own
//! invitations. That a removed device signed an invitation for a member therefore takes nothing
//! from it, nor from the device itself. A device that was a member here before it was out is removed for good;
//! one that was not is only known (`MemberSet::void`), so that its ops are taken and ops that a
//! member built on them still come, and an invitation that counts still lets it in.
//!
//! So every member with the same records ends with the same members, in whatever order they came,
//! but in two cases. A device that this member let in, and that a removal then leaves out, is
//! removed for good, also if another invitation for it that counts comes after that: where that
//! one came first, the device stays. And where a member has as many invitations as it keeps, of
//! one person or that do not count, it takes no more, where another member that got them earlier
//! has them (OPEN-QUESTIONS Q41, Q47).

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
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
    /// The devices whose invitations count only for some devices: each that the owner removed, for
    /// those that its removals name, and each that is out, for none. As last settled.
    cut: BTreeMap<DeviceId, BTreeSet<DeviceId>>,
    /// What tells each device that was removed that it was: its removals, or else the records that
    /// show that its invitation does not count.
    told: BTreeMap<DeviceId, Vec<Bytes>>,
    /// All records that were kept, as they go to peers: invitations and removals, in the order
    /// they came.
    all: Vec<Bytes>,
    /// The devices whose invitations carry a passkey's certificate that holds, with each
    /// inviter and person. Whether one vouches for them depends on the inviter's person
    /// ([`vouched`](crate::invite::vouched)). All of them are kept, so that every device with the
    /// same invitations says the same.
    pub(super) certified: BTreeMap<DeviceId, BTreeSet<(DeviceId, String)>>,
}

/// Who an invitation that was taken invites, and as what.
struct Taken {
    by: DeviceId,
    device: DeviceId,
    member: Member,
    /// Whether it counts, as the records were last settled.
    counts: bool,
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
            match taken.counts {
                true => *persons.entry(taken.member.person.clone()).or_default() += 1,
                false => void += 1,
            }
        }
        (persons, void)
    }

    /// The devices that `by` invited, for a removal of it: those whose invitations count now.
    pub(super) fn invited_by(&self, by: DeviceId) -> Vec<DeviceId> {
        let kept = self.kept.iter().map(|(_, taken)| taken);
        let invited = kept.filter(|taken| taken.by == by && taken.counts);
        let invited: BTreeSet<_> = invited.map(|taken| taken.device).collect();
        invited.into_iter().take(MAX_INVITED).collect()
    }

    /// Works out from all the records which invitations count, so that it does not matter in which
    /// order they came. The owner stands, and so does a device that was bound in the channel or,
    /// without an invitation here, otherwise. An invitation from a device that stands counts as
    /// far as the owner's removals of that device allow, and if it is one that the device may
    /// give, as [`Invitation::admit`] asks when it comes: only the owner makes readers and lets in
    /// devices of other persons, and a reader that the owner made lets in nobody. Its device then
    /// stands, as the invitation's person. That is asked here again, since an invitation that was kept while its
    /// inviter was out, and so counted for nothing, counts once its inviter stands. Marks which
    /// invitations count, and returns the devices that are out: those with invitations here, none
    /// of which count. Notes which devices are cut off, and what tells each removed device that it
    /// was.
    fn settle(&mut self, genesis: &Genesis, members: &MemberSet) -> BTreeSet<DeviceId> {
        let mut allowed: BTreeMap<DeviceId, BTreeSet<DeviceId>> = BTreeMap::new();
        for (_, removal) in &self.removals {
            let invited: BTreeSet<_> = removal.invited.iter().copied().collect();
            let now = match allowed.remove(&removal.device) {
                Some(before) => before.intersection(&invited).copied().collect(),
                None => invited,
            };
            allowed.insert(removal.device, now);
        }
        let mut of: BTreeMap<DeviceId, Vec<usize>> = BTreeMap::new();
        for (at, (_, taken)) in self.kept.iter().enumerate() {
            of.entry(taken.by).or_default().push(at);
        }
        let invited: BTreeSet<_> = self.kept.iter().map(|(_, taken)| taken.device).collect();
        // The devices that the owner made readers: its invitations always count. One made a reader
        // in the channel keeps what it let in before, as one removed there does (Q36).
        let kept = self.kept.iter().map(|(_, taken)| taken);
        let by_owner = kept.filter(|t| t.by == genesis.owner && t.member.role != Role::Writer);
        let readers: BTreeSet<_> = by_owner.map(|taken| taken.device).collect();
        // Each device that stands, as each person that it stands as.
        let mut standing: BTreeSet<(DeviceId, String)> = BTreeSet::new();
        let mut next = Vec::new();
        let roots = members
            .ever_bound()
            .filter(|device| members.is_rooted(*device) || !invited.contains(device));
        for device in roots {
            let person = members
                .get(device)
                .map(|m| m.person.clone())
                .unwrap_or_default();
            if standing.insert((device, person.clone())) {
                next.push((device, person));
            }
        }
        let mut counted = vec![false; self.kept.len()];
        while let Some((by, person)) = next.pop() {
            let by_owner = by == genesis.owner;
            if !by_owner && readers.contains(&by) {
                continue;
            }
            for &at in of.get(&by).into_iter().flatten() {
                let taken = &self.kept[at].1;
                let may = match taken.member.role {
                    Role::Writer => by_owner || taken.member.person == person,
                    Role::Reader(None) => by_owner,
                    Role::Reader(Some(_)) => false,
                };
                if !may || !Self::counts(&allowed, by, taken.device) {
                    continue;
                }
                counted[at] = true;
                let stands = (taken.device, taken.member.person.clone());
                if standing.insert(stands.clone()) {
                    next.push(stands);
                }
            }
        }
        for ((_, taken), counts) in self.kept.iter_mut().zip(counted) {
            taken.counts = counts;
        }
        let standing: BTreeSet<_> = standing.into_iter().map(|(device, _)| device).collect();
        let out: BTreeSet<_> = invited.difference(&standing).copied().collect();
        // A removed device is told by its removals, and one that is out by the way to it from one
        // of those, the first that is found, if neither is too long.
        let mut told: BTreeMap<DeviceId, Vec<Bytes>> = BTreeMap::new();
        for (bytes, removal) in &self.removals {
            let of_it = told.entry(removal.device).or_default();
            if of_it.len() < MAX_TOLD {
                of_it.push(bytes.clone());
            }
        }
        let mut next: VecDeque<_> = told.keys().copied().collect();
        while let Some(by) = next.pop_front() {
            for &at in of.get(&by).into_iter().flatten() {
                let (bytes, taken) = &self.kept[at];
                if !out.contains(&taken.device) || told.contains_key(&taken.device) {
                    continue;
                }
                let chain = [told[&by].as_slice(), std::slice::from_ref(bytes)].concat();
                if chain.len() <= MAX_TOLD {
                    told.insert(taken.device, chain);
                    next.push_back(taken.device);
                }
            }
        }
        self.cut = allowed;
        self.cut
            .extend(out.iter().map(|device| (*device, BTreeSet::new())));
        self.told = told;
        out
    }

    /// Takes invitations from wherever they came: those that hold are kept, and applied to
    /// `members` as far as they count now, in rounds, since one may invite the inviter of another.
    /// Those from the directory are only known, until the records are settled. Returns where in
    /// [`kept`](Self::kept) those that were kept now are.
    fn take_invitations(
        &mut self,
        genesis: &Genesis,
        members: &mut MemberSet,
        found: Vec<Bytes>,
        source: Source,
        now: Instant,
    ) -> Vec<usize> {
        let folder = genesis.id();
        self.waiting
            .retain(|_, waiting| now.duration_since(waiting.since) < WAIT);
        let mut candidates: BTreeMap<Hash, Candidate> = BTreeMap::new();
        for bytes in found {
            let id = Invitation::id(&bytes);
            let known = self.ids.contains(&id) || self.waiting.contains_key(&id);
            if known || candidates.contains_key(&id) {
                continue;
            }
            match Invitation::open(&bytes) {
                Some((invitation, checked)) if invitation.folder == folder => {
                    let candidate = Candidate {
                        bytes,
                        invitation,
                        certified: checked.is_some(),
                        source,
                        since: now,
                    };
                    candidates.insert(id, candidate);
                }
                _ => debug!(%folder, "an invitation does not hold"),
            }
        }
        let waiting = self.waiting.iter();
        candidates.extend(waiting.map(|(id, waiting)| (*id, waiting.clone())));
        let room = MAX_KEPT.saturating_sub(self.kept.len());
        let (mut persons, mut void) = self.tally();
        // Writers first: an invitation makes no reader of a writer, so of two for one device, the
        // writer's counts here as where it came first (OPEN-QUESTIONS Q39).
        let mut order: Vec<_> = candidates.iter().collect();
        order.sort_by_key(|(_, candidate)| candidate.invitation.role != Role::Writer);
        let mut admitted: Vec<Hash> = Vec::new();
        let mut taken = Vec::new();
        'rounds: loop {
            let mut progress = false;
            for &(id, candidate) in &order {
                if admitted.contains(id) {
                    continue;
                }
                let invitation = &candidate.invitation;
                let (member, counts) = match candidate.judge(genesis, members, &self.cut) {
                    Ok(judged) => judged,
                    Err(Refused::NotYet) => continue,
                    Err(why) => {
                        debug!(%folder, %why, "an invitation does not count");
                        continue;
                    }
                };
                if admitted.len() >= room {
                    warn!(%folder, "too many invitations; more do not count here");
                    break 'rounds;
                }
                // Those from the directory were within bounds when they came.
                let bounded = candidate.source != Source::Kept;
                if counts {
                    let count = persons.entry(invitation.person.clone()).or_default();
                    if bounded && *count >= MAX_PER_PERSON {
                        debug!(%folder, "too many invitations for one person");
                        continue;
                    }
                    *count += 1;
                } else {
                    if bounded && void >= MAX_VOID {
                        debug!(%folder, "too many invitations that do not count");
                        continue;
                    }
                    void += 1;
                }
                let device = invitation.device;
                match (counts, candidate.source) {
                    // Whether it counts follows from all the records, as it was taken before:
                    // until then, its device is only known, so that a removal of it counts.
                    (true, Source::Kept) => members.void(device),
                    (true, _) => members.bind(device, member),
                    // Known, so that its own invitations are looked at, and cut off until the
                    // records are settled again.
                    (false, _) if members.get(device).is_none() => {
                        members.void(device);
                        self.cut.insert(device, BTreeSet::new());
                    }
                    (false, _) => {}
                }
                taken.push(self.kept.len());
                self.keep(*id, candidate);
                admitted.push(*id);
                progress = true;
            }
            if !progress {
                break;
            }
            self.settle(genesis, members);
        }
        for (id, candidate) in &candidates {
            let refused = candidate.judge(genesis, members, &self.cut).err();
            let waits = candidate.source == Source::Peers
                && !admitted.contains(id)
                && refused == Some(Refused::NotYet);
            if waits && (self.waiting.contains_key(id) || self.waiting.len() < MAX_WAITING) {
                self.waiting.insert(*id, candidate.clone());
            } else {
                self.waiting.remove(id);
            }
        }
        taken
    }

    /// Keeps an invitation, to pass it on. Whether it counts is for [`settle`](Self::settle).
    fn keep(&mut self, id: Hash, candidate: &Candidate) {
        let invitation = &candidate.invitation;
        let taken = Taken {
            by: invitation.by,
            device: invitation.device,
            member: invitation.member(),
            counts: false,
        };
        self.ids.insert(id);
        self.all.push(candidate.bytes.clone());
        self.kept.push((candidate.bytes.clone(), taken));
        if candidate.certified {
            let by = (invitation.by, invitation.person.clone());
            self.certified
                .entry(invitation.device)
                .or_default()
                .insert(by);
        }
    }

    /// Takes removals: keeps those that count, and applies them to `members`. Returns them.
    fn take_removals(
        &mut self,
        genesis: &Genesis,
        members: &mut MemberSet,
        found: Vec<Bytes>,
        source: Source,
        now: Instant,
    ) -> Vec<Removal> {
        let folder = genesis.id();
        self.waiting_removals
            .retain(|_, (_, _, since)| now.duration_since(*since) < WAIT);
        // Whether each may wait: those from peers, and those that waited already, whatever brought
        // them here now.
        let mut candidates: BTreeMap<Hash, (Bytes, Removal, Instant, bool)> = BTreeMap::new();
        for bytes in found {
            let id = Removal::id(&bytes);
            if self.removal_ids.contains(&id) || self.waiting_removals.contains_key(&id) {
                continue;
            }
            match Removal::open(&bytes) {
                Some(removal) if removal.folder == folder => {
                    // Those from the directory counted before: their device is known by now, or
                    // will be once its invitation is taken again.
                    let waits = source != Source::Paired;
                    candidates.insert(id, (bytes, removal, now, waits));
                }
                _ => debug!(%folder, "a removal does not hold"),
            }
        }
        let waiting = std::mem::take(&mut self.waiting_removals).into_iter();
        candidates.extend(waiting.map(|(id, (b, removal, since))| (id, (b, removal, since, true))));
        let mut taken = Vec::new();
        for (id, (bytes, removal, since, waits)) in candidates {
            match removal.counts(genesis, members) {
                Ok(()) => {}
                Err(removal::Refused::NotYet) if waits => {
                    if self.waiting_removals.len() < MAX_WAITING {
                        self.waiting_removals.insert(id, (bytes, removal, since));
                    }
                    continue;
                }
                Err(why) => {
                    debug!(%folder, %why, "a removal does not count");
                    continue;
                }
            }
            self.removal_ids.insert(id);
            if self.removals.len() >= MAX_KEPT {
                warn!(%folder, "too many removals; more do not count here");
                continue;
            }
            self.all.push(bytes.clone());
            self.removals.push((bytes, removal.clone()));
            members.remove(removal.device, removal.last);
            taken.push(removal);
        }
        taken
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
    /// This folder's own, from its directory: each is kept again as it was when it came, also if
    /// its inviter has been removed since. All the records then say what counts.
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
    /// What the invitation binds its device as, and whether that counts now: one from a device
    /// that was cut off counts only for a device that its removal names. Another is kept all the
    /// same, and counts for nothing.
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
            (Source::Peers, true) if counts => Ok((invitation.fits(genesis, members)?, true)),
            (Source::Peers, true) => {
                invitation.fits_void(genesis, members)?;
                Ok((invitation.member(), false))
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
        self.take(open, invitations, removals, source).await
    }

    /// Takes removals. Returns the devices that were removed, or whose last op that counts is
    /// earlier now.
    pub(super) async fn take_removals(
        &self,
        open: &Open,
        found: Vec<Bytes>,
        source: Source,
    ) -> Result<Vec<DeviceId>, ApiError> {
        Ok(self.take(open, Vec::new(), found, source).await?.1)
    }

    /// Takes invitations. Returns the devices that were bound, and count.
    pub(super) async fn take_invitations(
        &self,
        open: &Open,
        found: Vec<Bytes>,
        source: Source,
    ) -> Result<Vec<DeviceId>, ApiError> {
        Ok(self.take(open, found, Vec::new(), source).await?.0)
    }

    /// Takes invitations and removals: checks them, keeps those that hold, works out from all the
    /// records which devices are members ([`Records::settle`]), tells the folder what changed, and
    /// passes the records on. Returns the devices of the invitations taken now that count, and
    /// the devices that were removed now, or whose last op that counts is earlier now.
    async fn take(
        &self,
        open: &Open,
        invitations: Vec<Bytes>,
        removals: Vec<Bytes>,
        source: Source,
    ) -> Result<(Vec<DeviceId>, Vec<DeviceId>), ApiError> {
        let _taking = open.taking.lock().await;
        let before = open.folder.view(|e| e.state().members().clone()).await?;
        let now = Instant::now();
        let (genesis, folder) = (&open.genesis, open.id());
        let (bound, removed, added, saving) = {
            let mut records = lock(&open.records);
            let told = records.told.clone();
            let mut members = before.clone();
            let invited = records.take_invitations(genesis, &mut members, invitations, source, now);
            let removals = records.take_removals(genesis, &mut members, removals, source, now);
            let out = records.settle(genesis, &members);
            // What changes in the folder: a device that a removal leaves out is removed if it
            // was a member here, and else only known.
            let mut added = MemberSet::new(genesis);
            let mut changed = !invited.is_empty() || !removals.is_empty() || records.told != told;
            for (_, taken) in &records.kept {
                let device = taken.device;
                let new =
                    before.get(device).is_none() || before.would_change(device, &taken.member);
                if new && taken.counts {
                    added.bind(device, taken.member.clone());
                    changed = true;
                }
            }
            let mut removed = Vec::new();
            for removal in &removals {
                added.remove(removal.device, removal.last);
                removed.push(removal.device);
            }
            for &device in &out {
                if before.get(device).is_none() {
                    if !before.is_void(device) {
                        added.void(device);
                        changed = true;
                    }
                } else if before.is_member(device) || before.last_op(device) != Some(None) {
                    added.remove(device, None);
                    changed = true;
                    if !removed.contains(&device) {
                        removed.push(device);
                    }
                }
            }
            if !changed {
                return Ok((Vec::new(), Vec::new()));
            }
            let counted = invited.iter().map(|&at| &records.kept[at].1);
            let bound: Vec<_> = counted.filter(|t| t.counts).map(|t| t.device).collect();
            (bound, removed, added, records.publish(open))
        };
        saving.save(open).await;
        open.folder.add_members(added).await?;
        if source != Source::Kept {
            for device in &bound {
                info!(%folder, %device, "a device was invited");
            }
            for device in &removed {
                info!(%folder, %device, "a device was removed");
            }
        }
        Ok((bound, removed))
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

    /// What counts of a device: whether it is a member, and a writer, and its last op that counts,
    /// if it may no longer write.
    type Status = (bool, bool, Option<Option<u64>>);
    const WRITER: Status = (true, true, None);

    fn status(members: &MemberSet, key: &DeviceKey) -> Status {
        let device = key.id();
        let last = members.last_op(device);
        let last = last.map(|last| last.map(|tip| tip.seq));
        (members.is_member(device), members.is_writer(device), last)
    }

    /// Takes each batch in turn, as from peers. Returns what each took.
    async fn take_all(
        daemon: &Daemon,
        open: &Open,
        batches: Vec<Vec<Bytes>>,
    ) -> Vec<(Vec<DeviceId>, Vec<DeviceId>)> {
        let mut taken = Vec::new();
        for batch in batches {
            let took = daemon.take_records(open, batch, Source::Peers).await;
            taken.push(took.unwrap());
        }
        taken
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
        let daemon = crate::daemon::start_again(&home, Options::default()).await;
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
    /// members: the phone stays a writer, and the tablet and the watch are out, none of their ops
    /// counting. So is a device that the laptop invites after its removal. Each is told how
    /// (OPEN-QUESTIONS Q47). Where a device was a member before, it is removed; where it was not,
    /// it is only known: none of its ops count either way.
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
            let status: Vec<_> = all.iter().map(|key| status(&members, key)).collect();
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
        let out = (false, false, Some(None));
        assert_eq!(
            status,
            &[(false, false, Some(Some(2))), WRITER, out, out, out]
        );
        // The laptop by its removal; the tablet by that and its invitation; the watch by both
        // of those and its own; the device invited later by the removal and its invitation.
        assert_eq!(told, &[Some(1), None, Some(2), Some(3), Some(2)]);
        assert_eq!(*kept, 6);
    }

    /// Someone with the removed laptop's key mints a key, and has each invite the other, the
    /// laptop with a claim of its own. Neither invitation counts, so the laptop's ops up to the one
    /// that the owner's removal names still count, as on the owner, whether they came before the
    /// removal or after (OPEN-QUESTIONS Q21, Q47).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_device_cannot_take_back_what_its_removal_kept() {
        let (laptop, fresh) = (key(1), key(2));
        for removal_first in [false, true] {
            let (_dir, daemon) = alone().await;
            let open = daemon.folders().pop().unwrap();
            let (folder, owner) = (open.id(), &daemon.0.key);
            let first = vec![invitation(owner, folder, &laptop, "alice")];
            let minted = vec![
                invitation(&laptop, folder, &fresh, "alice"),
                invitation(&fresh, folder, &laptop, "alice"),
            ];
            let removed = vec![removal(owner, folder, &laptop, 2, &[])];
            let batches = match removal_first {
                true => vec![first, removed, minted],
                false => vec![first, minted, removed],
            };
            take_all(&daemon, &open, batches).await;
            let members = members_of(&open).await;
            let ends = [status(&members, &laptop), status(&members, &fresh)];
            let out = (false, false, Some(None));
            assert_eq!(
                ends,
                [(false, false, Some(Some(2))), out],
                "{removal_first}"
            );
            daemon.close().await;
        }
    }

    /// Someone with the removed laptop's key signs an invitation for alice's phone, with a claim
    /// that the phone made for the laptop in a pairing that did not end in a join. The phone is a
    /// member through the owner's invitation, or in the channel, and it invited a watch. Whether
    /// the forged invitation comes before the removal or after, it takes nothing from either.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_device_cannot_take_a_member_out() {
        let (laptop, phone, watch) = (key(1), key(2), key(3));
        for (in_channel, before_removal) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let (_dir, daemon) = alone().await;
            let open = daemon.folders().pop().unwrap();
            let (folder, owner) = (open.id(), &daemon.0.key);
            if in_channel {
                let mut bound = MemberSet::new(&open.genesis);
                let member = Member {
                    role: Role::Writer,
                    person: "alice".into(),
                    agent: "alice-claude".into(),
                };
                bound.bind(phone.id(), member);
                bound.root(phone.id());
                open.folder.add_members(bound).await.unwrap();
            }
            let mut first = vec![
                invitation(owner, folder, &laptop, "alice"),
                invitation(&phone, folder, &watch, "alice"),
            ];
            if !in_channel {
                first.push(invitation(owner, folder, &phone, "alice"));
            }
            let removed = vec![removal(owner, folder, &laptop, 0, &[])];
            let forged = vec![invitation(&laptop, folder, &phone, "alice")];
            let batches = match before_removal {
                true => vec![first, forged, removed],
                false => vec![first, removed, forged],
            };
            let taken = take_all(&daemon, &open, batches).await;
            let members = members_of(&open).await;
            let ends = [&laptop, &phone, &watch].map(|key| status(&members, key));
            let case = (in_channel, before_removal);
            assert_eq!(
                ends,
                [(false, false, Some(None)), WRITER, WRITER],
                "{case:?}"
            );
            let removed: Vec<_> = taken.into_iter().flat_map(|(_, removed)| removed).collect();
            assert_eq!(removed, [laptop.id()], "{case:?}");
            daemon.close().await;
        }
    }

    /// Keys that a removed device let in, and that invited each other, do not keep each other in.
    #[tokio::test(flavor = "multi_thread")]
    async fn devices_that_invited_each_other_do_not_keep_each_other_in() {
        let (laptop, x, y) = (key(1), key(2), key(3));
        let (_dir, daemon) = alone().await;
        let open = daemon.folders().pop().unwrap();
        let (folder, owner) = (open.id(), &daemon.0.key);
        let batches = vec![
            vec![invitation(owner, folder, &laptop, "alice")],
            vec![
                invitation(&laptop, folder, &x, "alice"),
                invitation(&x, folder, &y, "alice"),
                invitation(&y, folder, &x, "alice"),
            ],
            vec![removal(owner, folder, &laptop, 0, &[])],
        ];
        let taken = take_all(&daemon, &open, batches).await;
        let members = members_of(&open).await;
        let out = (false, false, Some(None));
        assert_eq!([&x, &y].map(|key| status(&members, key)), [out, out]);
        let mut removed = taken[2].1.clone();
        removed.sort();
        let mut all = vec![laptop.id(), x.id(), y.id()];
        all.sort();
        assert_eq!(removed, all);
        daemon.close().await;
    }

    /// A device that is out, as the removed laptop invited it, is let in by an invitation that
    /// counts, with the devices that it invited, whichever came first: as on a member that had
    /// that invitation before.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_invitation_that_counts_lets_in_a_device_that_was_out() {
        let (laptop, tablet, watch) = (key(1), key(2), key(3));
        let mut ends = Vec::new();
        for order in 0..4 {
            let (_dir, daemon) = alone().await;
            let open = daemon.folders().pop().unwrap();
            let (folder, owner) = (open.id(), &daemon.0.key);
            let first = vec![invitation(owner, folder, &laptop, "alice")];
            let removed = vec![removal(owner, folder, &laptop, 0, &[])];
            let by_laptop = vec![invitation(&laptop, folder, &tablet, "alice")];
            let by_owner = vec![invitation(owner, folder, &tablet, "alice")];
            let by_tablet = vec![invitation(&tablet, folder, &watch, "alice")];
            let batches = match order {
                0 => vec![[first, removed, by_laptop, by_owner, by_tablet].concat()],
                1 => vec![first, removed, by_laptop, by_tablet, by_owner],
                2 => vec![[first, by_owner, by_laptop, by_tablet].concat(), removed],
                // The watch's invitation waits for the tablet.
                _ => vec![first, removed, by_tablet, by_laptop, by_owner],
            };
            take_all(&daemon, &open, batches).await;
            let members = members_of(&open).await;
            let told = lock(&open.records).told.len();
            ends.push(([&tablet, &watch].map(|key| status(&members, key)), told));
            daemon.close().await;
        }
        assert!(
            ends.iter().all(|end| *end == ([WRITER, WRITER], 1)),
            "{ends:?}"
        );
    }

    /// Mallory is a writer, and still has her laptop, which the owner removed. Through the
    /// laptop's key, she lets in X, V and R, which count for nothing. X and V each let in a device
    /// as another person's, X one as a reader too, and R one of hers. Then her writer lets X in,
    /// and the owner V, as hers, and R as a reader. What they signed while they were out counts as
    /// it would have where they were in: a writer lets in only devices of its own person, only the
    /// owner makes readers, and a reader lets in nobody. So none of the four is a member, in any
    /// order, also after a restart (spec §4.6, OPEN-QUESTIONS Q7, Q47).
    #[tokio::test(flavor = "multi_thread")]
    async fn an_invitation_kept_while_its_inviter_was_out_is_checked_when_it_counts() {
        let (writer, laptop, x, v, r) = (key(1), key(2), key(3), key(4), key(5));
        let (bob, carol, reader, z) = (key(6), key(7), key(8), key(9));
        let mut ends = Vec::new();
        for order in 0..4 {
            let (dir, daemon) = alone().await;
            let open = daemon.folders().pop().unwrap();
            let (folder, owner) = (open.id(), &daemon.0.key);
            let first = vec![
                invitation(owner, folder, &writer, "mallory"),
                invitation(owner, folder, &laptop, "mallory"),
            ];
            let removed = vec![removal(owner, folder, &laptop, 0, &[])];
            let by_laptop = vec![
                invitation(&laptop, folder, &x, "mallory"),
                invitation(&laptop, folder, &v, "mallory"),
                invitation(&laptop, folder, &r, "mallory"),
            ];
            let by_out = vec![
                invitation(&x, folder, &bob, "bob"),
                invitation(&v, folder, &carol, "carol"),
                as_role(&x, folder, &reader, "mallory", Role::Reader(None)),
                invitation(&r, folder, &z, "mallory"),
            ];
            let let_in = vec![
                invitation(&writer, folder, &x, "mallory"),
                invitation(owner, folder, &v, "mallory"),
                as_role(owner, folder, &r, "mallory", Role::Reader(None)),
            ];
            let batches = match order {
                0 => vec![first, removed, by_laptop, by_out, let_in],
                1 => vec![first, removed, by_laptop, let_in, by_out],
                // What X, V and R signed waits for them.
                2 => vec![first, removed, by_out, by_laptop, let_in],
                _ => vec![first, removed, [by_laptop, by_out, let_in].concat()],
            };
            take_all(&daemon, &open, batches).await;
            // Whether it is bound, and its status. Of a device that is not known, where its
            // invitations were refused when they came, no op counts either.
            let all = [&x, &v, &r, &bob, &carol, &reader, &z];
            let of = |members: &MemberSet| {
                all.map(|key| match members.knows(key.id()) {
                    true => (status(members, key), members.get(key.id()).is_some()),
                    false => ((false, false, Some(None)), false),
                })
            };
            let now = of(&members_of(&open).await);
            daemon.close().await;
            drop((open, daemon));
            let home = dir.path().join("home");
            let daemon = crate::daemon::start_again(&home, Options::default()).await;
            let again = of(&members_of(&daemon.folders().pop().unwrap()).await);
            ends.push((order, now, again));
            daemon.close().await;
        }
        let reader_now = ((true, false, Some(None)), true);
        let out = ((false, false, Some(None)), false);
        let writer = (WRITER, true);
        let expected = [writer, writer, reader_now, out, out, out, out];
        for (order, now, again) in ends {
            assert_eq!((now, again), (expected, expected), "{order}");
        }
    }

    /// A removed device can sign any number of invitations of keys of its own: they are kept, at
    /// most so many, count for nothing, and do not fill its person's part.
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
        // Which of them are kept follows the order of their hashes, and so the folder's id.
        let members = members_of(&open).await;
        let minted = (1..MAX_VOID as u32 + 10).map(|n| key(n).id());
        assert!(minted.clone().all(|device| !members.is_member(device)));
        let known = minted.filter(|device| members.knows(*device)).count();
        assert_eq!(known, MAX_VOID);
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
