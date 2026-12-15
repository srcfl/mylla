//! The invitations of a folder (decision D17): kept in `invitations.json` in its directory, checked
//! against the members, applied to them, and passed on to every peer of the folder, so that a
//! device that was paired with one member can talk to all of them.
//!
//! An invitation counts once its inviter is a writer. One that comes before its inviter's own
//! invitation or binding waits, and is tried again when the members change, for an hour at most:
//! peers send it again. One whose inviter is a reader, or was removed, never counts.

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
    member::MemberSet,
};
use serde::{Deserialize, Serialize};
use tokio::{
    select,
    time::{Instant, sleep},
};
use tracing::{debug, info, warn};

use super::{ApiError, Daemon, Open, lock};
use crate::invite::{Invitation, Refused};

const FILE: &str = "invitations.json";
/// The most invitations that a folder keeps, and that wait for their inviter (decision D13).
const MAX_KEPT: usize = 4096;
const MAX_WAITING: usize = 256;
/// How long an invitation waits for its inviter.
const WAIT: Duration = Duration::from_secs(3600);

#[derive(Default)]
pub(super) struct Records {
    /// The invitations that count, in the order they came.
    kept: Vec<Bytes>,
    ids: BTreeSet<Hash>,
    /// Those whose inviter is not known as a writer yet.
    waiting: BTreeMap<Hash, Candidate>,
    /// The devices whose invitation carries a passkey's certificate that holds, with the inviter
    /// and the person. Whether it vouches for them depends on the inviter's person
    /// ([`vouched`](crate::invite::vouched)).
    pub(super) certified: BTreeMap<DeviceId, (DeviceId, String)>,
}

/// An invitation that holds, as it was opened.
#[derive(Clone)]
struct Candidate {
    bytes: Bytes,
    invitation: Invitation,
    certified: bool,
    since: Instant,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    v: u8,
    invitations: Vec<String>,
}

/// The invitations in a folder's directory. Ones that cannot be read are left out.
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
    let decoded = stored.invitations.iter();
    let decoded = decoded.filter_map(|text| BASE64URL_NOPAD.decode(text.as_bytes()).ok());
    decoded.map(Bytes::from).collect()
}

fn save(dir: &std::path::Path, kept: &[Bytes]) -> io::Result<()> {
    let stored = Stored {
        v: 1,
        invitations: kept.iter().map(|b| BASE64URL_NOPAD.encode(b)).collect(),
    };
    let text = serde_json::to_vec(&stored).map_err(io::Error::other)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    io::Write::write_all(&mut file, &text)?;
    file.as_file().sync_all()?;
    file.persist(dir.join(FILE))?;
    Ok(())
}

impl Daemon {
    /// Takes invitations from wherever they came: checks them, binds the devices they invite, keeps
    /// them, and passes them on. Returns the devices that were bound.
    ///
    /// With `restoring`, they are this folder's own, from its directory: one that binds its device
    /// as it is bound already counts again, whoever invited it. It was checked when it came, and
    /// its inviter may have been removed since.
    pub(super) async fn take_invitations(
        &self,
        open: &Open,
        found: Vec<Bytes>,
        restoring: bool,
    ) -> Result<Vec<DeviceId>, ApiError> {
        let _taking = open.taking.lock().await;
        let mut members = open.folder.view(|e| e.state().members().clone()).await?;
        let now = Instant::now();
        let mut candidates: BTreeMap<Hash, Candidate> = BTreeMap::new();
        let room = {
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
                            since: now,
                        };
                        candidates.insert(id, candidate);
                    }
                    _ => debug!(folder = %open.id(), "an invitation does not hold"),
                }
            }
            let waiting = records.waiting.iter();
            candidates.extend(waiting.map(|(id, waiting)| (*id, waiting.clone())));
            MAX_KEPT.saturating_sub(records.kept.len())
        };
        // In rounds, since one may invite the inviter of another.
        let mut admitted: Vec<Hash> = Vec::new();
        let mut added = MemberSet::new(&open.genesis);
        loop {
            let mut progress = false;
            for (id, candidate) in &candidates {
                if admitted.contains(id) {
                    continue;
                }
                if admitted.len() >= room {
                    warn!(folder = %open.id(), "too many invitations; more do not count here");
                    break;
                }
                let invitation = &candidate.invitation;
                let member = invitation.member();
                let is_bound = members.get(invitation.device).is_some();
                let result = match restoring && is_bound {
                    true if !members.would_change(invitation.device, &member) => Ok(member),
                    _ => invitation.admit(&open.genesis, &members),
                };
                match result {
                    Ok(member) => {
                        members.bind(invitation.device, member.clone());
                        added.bind(invitation.device, member);
                        admitted.push(*id);
                        progress = true;
                    }
                    Err(Refused::NotYet) => {}
                    Err(why) => debug!(folder = %open.id(), %why, "an invitation does not count"),
                }
            }
            if !progress {
                break;
            }
        }
        let mut devices = Vec::new();
        let kept = {
            let mut records = lock(&open.records);
            for (id, candidate) in &candidates {
                let refused = candidate.invitation.admit(&open.genesis, &members).err();
                let waits = !admitted.contains(id) && refused == Some(Refused::NotYet);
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
                records.kept.push(candidate.bytes);
                if candidate.certified {
                    let by = (invitation.by, invitation.person);
                    records.certified.entry(invitation.device).or_insert(by);
                }
            }
            records.kept.clone()
        };
        open.folder.add_members(added).await?;
        if let Err(error) = save(&open.dir, &kept) {
            warn!(folder = %open.id(), %error, "cannot keep the invitations; peers send them again");
        }
        open.folder.set_records(kept);
        if !restoring {
            for device in &devices {
                info!(folder = %open.id(), %device, "a device was invited");
            }
        }
        Ok(devices)
    }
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
                if lock(&open.records).waiting.is_empty() {
                    continue;
                }
                Vec::new()
            }
        };
        if let Err(error) = daemon.take_invitations(&open, batch, false).await {
            debug!(folder = %open.id(), %error, "cannot take invitations");
        }
    }
}
