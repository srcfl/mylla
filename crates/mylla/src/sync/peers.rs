//! The connections to other devices.

use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard, PoisonError},
};

use iroh::endpoint::{Connection, VarInt};
use mylla_core::id::DeviceId;

/// Why a connection or a stream ends. A device that is not a member is told the same as if there
/// were no such folder (decision D10).
pub(super) const DONE: VarInt = VarInt::from_u32(0);
pub(super) const REFUSED: VarInt = VarInt::from_u32(1);

/// The most connections to one device. There is more than one if it has lost the old one before we
/// noticed, or if both devices connect at once.
const MAX_PER_DEVICE: usize = 4;

pub(super) struct Peers {
    me: DeviceId,
    connections: Mutex<BTreeMap<DeviceId, Vec<Peer>>>,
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

pub(super) fn device(connection: &Connection) -> DeviceId {
    DeviceId(*connection.remote_id().as_bytes())
}

impl Peers {
    pub(super) fn new(me: DeviceId) -> Self {
        Self {
            me,
            connections: Mutex::default(),
        }
    }

    pub(super) fn me(&self) -> DeviceId {
        self.me
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<DeviceId, Vec<Peer>>> {
        self.connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn add(&self, connection: Connection, is_dialed: bool) {
        let device = device(&connection);
        let mut connections = self.lock();
        let peers = connections.entry(device).or_default();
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
        let mut connections = self.lock();
        if let Some(peers) = connections.get_mut(&device) {
            peers.retain(|peer| peer.connection.stable_id() != connection.stable_id());
            if peers.is_empty() {
                connections.remove(&device);
            }
        }
    }

    /// The newest connection to a device. An older one may be dead without our knowledge.
    pub(super) fn get(&self, device: DeviceId) -> Option<Connection> {
        let connections = self.lock();
        let mut peers = connections.get(&device)?.iter().rev();
        let peer = peers.find(|peer| peer.is_open());
        peer.map(|peer| peer.connection.clone())
    }

    pub(super) fn devices(&self) -> Vec<DeviceId> {
        self.lock().keys().copied().collect()
    }
}
