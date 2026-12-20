//! Who may use the relay. A device with the token may, for everything. One without it may only
//! come to pair, with a device that has the token and waits for it: it takes the new device's seat
//! of a number ([`mylla_core::meet`]) for as long as the member sits in the other.
//!
//! The seats are no secret, so anyone can take the new device's while a member waits, and use up
//! the code with one wrong try, just as anyone on the local network can (docs/OPEN-QUESTIONS.md,
//! Q8). What they say to the member, the pairing checks, not the relay.

use std::{
    collections::HashMap,
    fmt,
    sync::{Mutex, MutexGuard, OnceLock, PoisonError},
};

use iroh_base::{EndpointId, SecretKey};
use iroh_relay::server::{
    Access, AccessControl, ClientRequest, ConnectionId, http_server::RelayService,
};
use mylla_core::meet::{self, NOBODY, TAKEN};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Seat {
    Member,
    /// And the member's seat of the same number.
    New(EndpointId),
}

pub struct Door {
    /// Its hash, which compares in constant time.
    token: blake3::Hash,
    seats: HashMap<EndpointId, Seat>,
    /// Who sits in a seat now.
    taken: Mutex<HashMap<EndpointId, ConnectionId>>,
    relay: OnceLock<RelayService>,
}

impl Door {
    pub fn new(token: &str) -> Self {
        let seats = meet::NUMBERS.flat_map(|number| {
            let [member, new] = meet::seats(number).map(|key| SecretKey::from_bytes(&key).public());
            [(member, Seat::Member), (new, Seat::New(member))]
        });
        Self {
            token: blake3::hash(token.as_bytes()),
            seats: seats.collect(),
            taken: Mutex::default(),
            relay: OnceLock::new(),
        }
    }

    /// The relay whose door this is, so that a new device goes when its member does.
    pub(crate) fn keeps(&self, relay: &RelayService) {
        let _ = self.relay.set(relay.clone());
    }

    fn taken(&self) -> MutexGuard<'_, HashMap<EndpointId, ConnectionId>> {
        self.taken.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn admit(&self, id: EndpointId, token: Option<&str>, connection: ConnectionId) -> Access {
        let has_token = token.is_some_and(|token| blake3::hash(token.as_bytes()) == self.token);
        let seat = match self.seats.get(&id) {
            None if has_token => return Access::Allow,
            Some(Seat::Member) if !has_token => return no("not authorized"),
            None => return no("not authorized"),
            Some(seat) => *seat,
        };
        let mut taken = self.taken();
        if let Seat::New(member) = seat
            && !taken.contains_key(&member)
        {
            return no(NOBODY);
        }
        // One that lost its connection can come back once the relay has noticed that too.
        if taken.contains_key(&id) {
            return no(TAKEN);
        }
        taken.insert(id, connection);
        Access::Allow
    }

    fn left(&self, id: EndpointId, connection: ConnectionId) {
        let Some(seat) = self.seats.get(&id) else {
            return;
        };
        let mut taken = self.taken();
        if taken.get(&id) != Some(&connection) {
            return;
        }
        taken.remove(&id);
        if *seat != Seat::Member {
            return;
        }
        let new = self.seats.iter().find(|(_, seat)| **seat == Seat::New(id));
        if let Some((new, _)) = new
            && let Some(connection) = taken.get(new).copied()
            && let Some(relay) = self.relay.get()
        {
            // Not from here: the relay calls this while it takes the member out of its own list.
            let (clients, new) = (relay.clients().clone(), *new);
            tokio::spawn(async move { clients.disconnect(new, Some(connection)) });
        }
    }
}

fn no(why: &str) -> Access {
    Access::Deny {
        reason: Some(why.into()),
    }
}

impl fmt::Debug for Door {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Door").finish_non_exhaustive()
    }
}

impl AccessControl for Door {
    async fn on_connect(&self, request: &ClientRequest) -> Access {
        let token = request.auth_token();
        self.admit(
            request.endpoint_id(),
            token.as_deref(),
            request.connection_id(),
        )
    }

    fn on_disconnect(&self, endpoint_id: EndpointId, connection_id: ConnectionId) {
        self.left(endpoint_id, connection_id);
    }
}

#[cfg(test)]
mod tests {
    use iroh_relay::{http::ProtocolVersion, server::ClientRequest};

    use super::*;

    const TOKEN: &str = "a token of at least 32 characters";

    /// What the door says to someone who comes, and the connection.
    fn comes(door: &Door, id: EndpointId, token: Option<&str>) -> Result<ConnectionId, String> {
        // Only a request has a connection of its own.
        let (parts, ()) = http::Request::new(()).into_parts();
        let connection = ClientRequest::new(id, ProtocolVersion::OLDEST, parts).connection_id();
        match door.admit(id, token, connection) {
            Access::Allow => Ok(connection),
            Access::Deny { reason } => Err(reason.unwrap_or_default()),
        }
    }

    fn seats(number: u16) -> [EndpointId; 2] {
        meet::seats(number).map(|key| SecretKey::from_bytes(&key).public())
    }

    #[test]
    fn only_a_device_with_the_token_may_use_the_relay() {
        let door = Door::new(TOKEN);
        let device = SecretKey::from_bytes(&[7; 32]).public();
        assert!(comes(&door, device, Some(TOKEN)).is_ok());
        // A device may have more than one connection.
        assert!(comes(&door, device, Some(TOKEN)).is_ok());
        for token in [None, Some(""), Some("another")] {
            assert_eq!(comes(&door, device, token), Err("not authorized".into()));
        }
    }

    #[test]
    fn a_new_device_comes_in_only_while_a_member_waits() {
        let door = Door::new(TOKEN);
        let ([member, new], [_, other]) = (seats(42), seats(43));
        let nobody = || Err(NOBODY.to_owned());
        assert_eq!(comes(&door, new, None), nobody());
        // Nobody waits in the member's seat without the token.
        assert_eq!(comes(&door, member, None), Err("not authorized".into()));
        assert_eq!(comes(&door, new, None), nobody());

        let waits = comes(&door, member, Some(TOKEN)).unwrap();
        assert_eq!(comes(&door, member, Some(TOKEN)), Err(TAKEN.into()));
        assert_eq!(comes(&door, other, None), nobody());
        let came = comes(&door, new, None).unwrap();
        assert_eq!(comes(&door, new, None), Err(TAKEN.into()));
        // Once it has gone, another may try: whether the code still counts, the member knows.
        door.left(new, came);
        let came = comes(&door, new, None).unwrap();

        door.left(member, waits);
        assert_eq!(comes(&door, new, None), nobody());
        door.left(new, came);
        assert!(comes(&door, member, Some(TOKEN)).is_ok());
        // The end of a connection from before frees nobody's seat.
        door.left(member, waits);
        assert_eq!(comes(&door, member, Some(TOKEN)), Err(TAKEN.into()));
    }
}
