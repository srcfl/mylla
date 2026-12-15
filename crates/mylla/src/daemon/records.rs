//! The invitations of a folder (decision D17): kept in `invitations.json` in its directory, checked
//! against the members, applied to them, and passed on to every peer of the folder, so that a
//! device that was paired with one member can talk to all of them.
//!
//! An invitation counts once its inviter is a writer. One that comes before its inviter's own
//! invitation or binding waits, and is tried again when the members change.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    sync::Arc,
};

use bytes::Bytes;
use data_encoding::BASE64URL_NOPAD;
use mylla_core::{
    id::{DeviceId, Hash},
    member::MemberSet,
};
use serde::{Deserialize, Serialize};
use tokio::{select, time::sleep};
use tracing::{debug, info, warn};

use super::{ApiError, Daemon, Open, lock};
use crate::invite::{Invitation, Refused};

const FILE: &str = "invitations.json";
/// The most invitations that a folder keeps, and that wait for their inviter.
const MAX_KEPT: usize = 4096;
const MAX_WAITING: usize = 256;

#[derive(Default)]
pub(super) struct Records {
    /// The invitations that count, in the order they came.
    kept: Vec<Bytes>,
    ids: BTreeSet<Hash>,
    /// Those whose inviter is not a writer yet.
    waiting: BTreeMap<Hash, Bytes>,
    /// The devices that a passkey vouched for.
    pub(super) attested: BTreeSet<DeviceId>,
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
    pub(super) async fn take_invitations(
        &self,
        open: &Open,
        found: Vec<Bytes>,
    ) -> Result<Vec<DeviceId>, ApiError> {
        let _taking = open.taking.lock().await;
        let mut members = open.folder.view(|e| e.state().members().clone()).await?;
        let mut candidates: BTreeMap<Hash, (Bytes, Invitation, bool)> = BTreeMap::new();
        {
            let records = lock(&open.records);
            for bytes in found.into_iter().chain(records.waiting.values().cloned()) {
                let id = Invitation::id(&bytes);
                if records.ids.contains(&id) || candidates.contains_key(&id) {
                    continue;
                }
                match Invitation::open(&bytes) {
                    Some((invitation, checked)) if invitation.folder == open.id() => {
                        candidates.insert(id, (bytes, invitation, checked.is_some()));
                    }
                    _ => debug!(folder = %open.id(), "an invitation does not hold"),
                }
            }
        }
        // In rounds, since one may invite the inviter of another.
        let mut admitted: Vec<(Hash, Bytes, DeviceId, bool)> = Vec::new();
        let mut added = MemberSet::new(&open.genesis);
        loop {
            let mut progress = false;
            for (id, (bytes, invitation, attested)) in &candidates {
                if admitted.iter().any(|(a, ..)| a == id) {
                    continue;
                }
                match invitation.admit(&open.genesis, &members) {
                    Ok(member) => {
                        members.bind(invitation.device, member.clone());
                        added.bind(invitation.device, member);
                        admitted.push((*id, bytes.clone(), invitation.device, *attested));
                        progress = true;
                    }
                    Err(Refused::NotAWriter) => {}
                    Err(why) => debug!(folder = %open.id(), %why, "an invitation does not count"),
                }
            }
            if !progress {
                break;
            }
        }
        let devices: Vec<DeviceId> = admitted.iter().map(|(_, _, device, _)| *device).collect();
        let kept = {
            let mut records = lock(&open.records);
            for (id, (bytes, invitation, _)) in &candidates {
                let is_admitted = admitted.iter().any(|(a, ..)| a == id);
                let refused = invitation.admit(&open.genesis, &members).err();
                if !is_admitted
                    && refused == Some(Refused::NotAWriter)
                    && records.waiting.len() < MAX_WAITING
                {
                    records.waiting.insert(*id, bytes.clone());
                } else {
                    records.waiting.remove(id);
                }
            }
            if admitted.is_empty() {
                return Ok(devices);
            }
            for (id, bytes, device, attested) in admitted {
                if records.kept.len() >= MAX_KEPT {
                    warn!(folder = %open.id(), "too many invitations; more are not kept");
                    break;
                }
                records.ids.insert(id);
                records.kept.push(bytes);
                if attested {
                    records.attested.insert(device);
                }
            }
            records.kept.clone()
        };
        open.folder.add_members(added).await?;
        if let Err(error) = save(&open.dir, &kept) {
            warn!(folder = %open.id(), %error, "cannot keep the invitations; peers send them again");
        }
        open.folder.set_records(kept);
        for device in &devices {
            info!(folder = %open.id(), %device, "a device was invited");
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
        if let Err(error) = daemon.take_invitations(&open, batch).await {
            debug!(folder = %open.id(), %error, "cannot take invitations");
        }
    }
}
