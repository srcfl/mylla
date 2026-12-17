//! The connections to other devices.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use iroh::endpoint::{Connection, VarInt};
use mylla_core::id::DeviceId;

use super::fetch::Requests;

/// Why a connection or a stream ends. A device that is not a member is told the same as if there
/// were no such folder (decision D10).
pub(super) const DONE: VarInt = VarInt::from_u32(0);
pub(super) const REFUSED: VarInt = VarInt::from_u32(1);
/// The device speaks an older version of the protocol. The reason says which one it needs.
pub(super) const OLD: VarInt = VarInt::from_u32(2);
pub(super) const OLD_REASON: &[u8] = b"update Mylla: this device speaks mylla/1";

/// The most connections to one device. There is more than one if both devices connect at once, or
/// if it has lost one that we dialed before we noticed.
const MAX_PER_DEVICE: usize = 4;

pub(super) struct Peers {
    me: DeviceId,
    devices: Mutex<BTreeMap<DeviceId, Device>>,
}

#[derive(Default)]
struct Device {
    peers: Vec<Peer>,
    requests: Arc<Requests>,
}

struct Peer {
    connection: Connection,
    is_dialed: bool,
}

impl Peer {
    fn is_open(&self) -> bool {
        self.connection.close_reason().is_none()
    }
}

impl Device {
    /// The newest connection. An older one may be dead without our knowledge.
    fn connection(&self) -> Option<Connection> {
        let peer = self.peers.iter().rev().find(|peer| peer.is_open());
        peer.map(|peer| peer.connection.clone())
    }
}

pub(super) fn device(connection: &Connection) -> DeviceId {
    DeviceId(*connection.remote_id().as_bytes())
}

impl Peers {
    pub(super) fn new(me: DeviceId) -> Self {
        Self {
            me,
            devices: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<DeviceId, Device>> {
        self.devices.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn add(&self, connection: Connection, is_dialed: bool) {
        let device = device(&connection);
        let mut devices = self.lock();
        let peers = &mut devices.entry(device).or_default().peers;
        // A device dials only when it has no open connection to us, as after a restart. So one that
        // it dialed before is gone at its end, whether we have noticed or not, and what we asked for
        // on it would wait until that is given up on.
        if !is_dialed {
            for peer in peers.iter().filter(|peer| !peer.is_dialed) {
                peer.connection.close(DONE, b"");
            }
        }
        peers.push(Peer {
            connection,
            is_dialed,
        });
        // When two devices connect to each other at once, one connection is enough. So that they
        // keep the same one, only one of them decides.
        let is_enough = peers.iter().any(|peer| !peer.is_dialed && peer.is_open());
        if self.me > device && is_enough {
            for peer in peers.iter().filter(|peer| peer.is_dialed) {
                peer.connection.close(DONE, b"");
            }
        }
        while peers.len() > MAX_PER_DEVICE {
            peers.remove(0).connection.close(DONE, b"");
        }
    }

    pub(super) fn remove(&self, connection: &Connection) {
        let device = device(connection);
        let mut devices = self.lock();
        if let Some(Device { peers, .. }) = devices.get_mut(&device) {
            peers.retain(|peer| peer.connection.stable_id() != connection.stable_id());
            if peers.is_empty() {
                devices.remove(&device);
            }
        }
    }

    pub(super) fn get(&self, device: DeviceId) -> Option<Connection> {
        self.lock().get(&device)?.connection()
    }

    /// What we are asking a connected device for.
    pub(super) fn requests(&self, device: DeviceId) -> Option<Arc<Requests>> {
        Some(self.lock().get(&device)?.requests.clone())
    }

    pub(super) fn devices(&self) -> Vec<DeviceId> {
        self.lock().keys().copied().collect()
    }
}
