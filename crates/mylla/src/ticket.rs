//! `mylla:` tickets: all that a device needs to join a folder (spec §4.3, decision D16).
//!
//! A ticket holds the folder's genesis, so its id and owner follow from it, and the devices that
//! invite, with the addresses where they were reachable. It holds no secret: whoever has a ticket
//! still has to become a member before any device tells it anything (decision D10).

use std::{fmt, net::SocketAddr, str::FromStr};

use data_encoding::BASE32_NOPAD;
use iroh::{EndpointAddr, EndpointId, RelayUrl, TransportAddr};
use mylla_core::{id::DeviceId, op::Genesis};
use serde::{Deserialize, Serialize};

const PREFIX: &str = "mylla:";
const VERSION: u8 = 1;
/// Limits for what a ticket from someone else can make us hold.
const MAX_LEN: usize = 4096;
const MAX_INVITERS: usize = 8;
const MAX_ADDRS: usize = 16;
const MAX_CHANNEL: usize = 100;
const MAX_RELAY: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ticket {
    pub genesis: Genesis,
    pub inviters: Vec<Inviter>,
    /// The Myllra channel that the folder is bound to.
    pub channel: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inviter {
    pub device: DeviceId,
    pub addrs: Vec<SocketAddr>,
    pub relay: Option<String>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum TicketError {
    #[error("a ticket starts with `mylla:`")]
    Prefix,
    #[error("the ticket is damaged or too long")]
    Damaged,
    #[error("the ticket is for a newer version of Mylla")]
    Newer,
}

impl Inviter {
    pub fn from_addr(addr: &EndpointAddr) -> Self {
        let relay = addr.relay_urls().next().map(ToString::to_string);
        Self {
            device: DeviceId(*addr.id.as_bytes()),
            addrs: addr.ip_addrs().copied().take(MAX_ADDRS).collect(),
            relay,
        }
    }

    /// Where to reach the device. `None` if its key is not one.
    pub fn addr(&self) -> Option<EndpointAddr> {
        let id = EndpointId::from_bytes(&self.device.0).ok()?;
        let relay = self
            .relay
            .as_deref()
            .and_then(|url| url.parse::<RelayUrl>().ok());
        let addrs = self.addrs.iter().map(|addr| TransportAddr::Ip(*addr));
        Some(EndpointAddr::from_parts(
            id,
            addrs.chain(relay.map(TransportAddr::Relay)),
        ))
    }
}

impl fmt::Display for Ticket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bytes = postcard::to_stdvec(&(VERSION, self)).map_err(|_| fmt::Error)?;
        let text = BASE32_NOPAD.encode(&bytes).to_ascii_lowercase();
        write!(f, "{PREFIX}{text}")
    }
}

impl FromStr for Ticket {
    type Err = TicketError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let text = text.trim();
        let body = text
            .get(..PREFIX.len())
            .filter(|prefix| prefix.eq_ignore_ascii_case(PREFIX))
            .map(|_| &text[PREFIX.len()..])
            .ok_or(TicketError::Prefix)?;
        if body.len() > MAX_LEN {
            return Err(TicketError::Damaged);
        }
        let bytes = BASE32_NOPAD
            .decode(body.to_ascii_uppercase().as_bytes())
            .map_err(|_| TicketError::Damaged)?;
        match bytes.first() {
            Some(&VERSION) => {}
            Some(v) if *v > VERSION => return Err(TicketError::Newer),
            _ => return Err(TicketError::Damaged),
        }
        let (_, ticket): (u8, Self) =
            postcard::from_bytes(&bytes).map_err(|_| TicketError::Damaged)?;
        let fits = ticket.genesis.check().is_ok()
            && !ticket.inviters.is_empty()
            && ticket.inviters.len() <= MAX_INVITERS
            && ticket.inviters.iter().all(|inviter| {
                inviter.addrs.len() <= MAX_ADDRS
                    && inviter.relay.as_ref().is_none_or(|r| r.len() <= MAX_RELAY)
            })
            && ticket
                .channel
                .as_ref()
                .is_none_or(|channel| is_channel(channel));
        fits.then_some(ticket).ok_or(TicketError::Damaged)
    }
}

/// Whether this can be the name of a Myllra channel. Names go into a URL path, so only a safe set,
/// and not one of dots alone: `.` and `..` would be steps in the path and lead to another route.
pub fn is_channel(name: &str) -> bool {
    let safe = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ':' | '.');
    let is_dots = name.chars().all(|c| c == '.');
    !name.is_empty() && !is_dots && name.len() <= MAX_CHANNEL && name.chars().all(safe)
}

#[cfg(test)]
mod tests {
    use mylla_core::op::DeviceKey;

    use super::*;

    fn ticket() -> Ticket {
        let owner = DeviceKey::from_bytes(&[1; 32]).id();
        Ticket {
            genesis: Genesis {
                v: 1,
                owner,
                name: "team-memory".into(),
                nonce: [7; 16],
            },
            inviters: vec![Inviter {
                device: owner,
                addrs: vec![
                    "127.0.0.1:4433".parse().unwrap(),
                    "[::1]:1".parse().unwrap(),
                ],
                relay: Some("https://relay.example.com./".into()),
            }],
            channel: Some("hw".into()),
        }
    }

    #[test]
    fn a_ticket_goes_through_text() {
        let ticket = ticket();
        let text = ticket.to_string();
        assert!(text.starts_with("mylla:"), "{text}");
        assert!(text.len() < 300, "{}", text.len());
        assert_eq!(text.parse::<Ticket>(), Ok(ticket.clone()));
        assert_eq!(text.to_uppercase().parse::<Ticket>(), Ok(ticket.clone()));
        assert_eq!(format!(" {text}\n").parse::<Ticket>(), Ok(ticket));
    }

    #[test]
    fn a_bad_ticket_is_refused() {
        let text = ticket().to_string();
        assert_eq!("".parse::<Ticket>(), Err(TicketError::Prefix));
        assert_eq!("mylla".parse::<Ticket>(), Err(TicketError::Prefix));
        assert_eq!(text[6..].parse::<Ticket>(), Err(TicketError::Prefix));
        assert_eq!(text[..40].parse::<Ticket>(), Err(TicketError::Damaged));
        assert_eq!(
            format!("{text}aa").parse::<Ticket>(),
            Err(TicketError::Damaged)
        );
        let long = format!("mylla:{}", "a".repeat(MAX_LEN + 1));
        assert_eq!(long.parse::<Ticket>(), Err(TicketError::Damaged));

        let mut bad = ticket();
        bad.genesis.name = "../x".into();
        assert_eq!(bad.to_string().parse::<Ticket>(), Err(TicketError::Damaged));
        let mut bad = ticket();
        bad.channel = Some("a/b".into());
        assert_eq!(bad.to_string().parse::<Ticket>(), Err(TicketError::Damaged));
        let mut bad = ticket();
        bad.inviters.clear();
        assert_eq!(bad.to_string().parse::<Ticket>(), Err(TicketError::Damaged));

        let newer = postcard::to_stdvec(&(2u8, ticket())).unwrap();
        let newer = format!("mylla:{}", BASE32_NOPAD.encode(&newer));
        assert_eq!(newer.parse::<Ticket>(), Err(TicketError::Newer));
    }

    /// `.` and `..` would be steps up in the URL of the channel, and lead to another route.
    #[test]
    fn a_channel_name_stays_in_its_place_in_a_url() {
        for name in [".", "..", "...", "", "a/b", "a b", "a%2e", &"a".repeat(101)] {
            assert!(!is_channel(name), "{name:?}");
        }
        for name in ["hw", "team-memory", "a.b", ".hidden", "..x", "x:y", "_x"] {
            assert!(is_channel(name), "{name:?}");
        }
        let mut bad = ticket();
        bad.channel = Some("..".into());
        assert_eq!(bad.to_string().parse::<Ticket>(), Err(TicketError::Damaged));
    }

    #[test]
    fn an_inviter_has_its_addresses() {
        let ticket = ticket();
        let addr = ticket.inviters[0].addr().unwrap();
        assert_eq!(Inviter::from_addr(&addr), ticket.inviters[0]);
    }
}
