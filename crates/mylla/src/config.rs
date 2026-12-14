//! What can be set. The defaults of the decisions that are still open are here and nowhere else
//! (docs/OPEN-QUESTIONS.md).

use std::{
    net::{Ipv4Addr, SocketAddr},
    str::FromStr,
    time::Duration,
};

use iroh::{RelayUrl, RelayUrlParseError};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Config {
    pub relay: Relay,
    pub lookup: Lookup,
    /// Where to listen. Without it, on a free port of every network interface.
    pub bind: Option<SocketAddr>,
}

/// What carries the traffic while two devices cannot reach each other directly. A relay sees their
/// addresses, and when and how much they send. It never sees what they send.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Relay {
    /// The public relays of n0. Only for development.
    #[default]
    Default,
    Off,
    Url(RelayUrl),
}

/// How devices find each other's address. The server learns their ids and which relay they use, and
/// nothing about folders.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Lookup {
    #[default]
    N0,
    /// Only devices whose address we were told, or that connect to us.
    Off,
    /// A pkarr server.
    Url(RelayUrl),
}

impl Config {
    /// Stays on this machine, for tests. The devices have to be told each other's address.
    pub fn local() -> Self {
        Self {
            relay: Relay::Off,
            lookup: Lookup::Off,
            bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
        }
    }

    /// How long the first write after a start waits until all other members have said what they
    /// have. If this device went back to a backup, one of them has its later ops (decision D8).
    pub fn first_write_wait(&self) -> Duration {
        match (&self.relay, &self.lookup) {
            (Relay::Off, Lookup::Off) => Duration::from_secs(2),
            // Two devices that only had each other's key took 3.3 to 5.9 s in five tries.
            _ => Duration::from_secs(10),
        }
    }
}

impl FromStr for Relay {
    type Err = RelayUrlParseError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Ok(match text {
            "default" => Self::Default,
            "off" => Self::Off,
            url => Self::Url(url.parse()?),
        })
    }
}

impl FromStr for Lookup {
    type Err = RelayUrlParseError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Ok(match text {
            "n0" => Self::N0,
            "off" => Self::Off,
            url => Self::Url(url.parse()?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relays_and_lookups_are_read_from_text() {
        let url = "https://relay.example.com";
        let parsed = url.parse().unwrap();
        assert_eq!("default".parse().ok(), Some(Relay::Default));
        assert_eq!("off".parse().ok(), Some(Relay::Off));
        assert_eq!(url.parse().ok(), Some(Relay::Url(parsed)));
        assert!("of".parse::<Relay>().is_err());

        let parsed = url.parse().unwrap();
        assert_eq!("n0".parse().ok(), Some(Lookup::N0));
        assert_eq!("off".parse().ok(), Some(Lookup::Off));
        assert_eq!(url.parse().ok(), Some(Lookup::Url(parsed)));
        assert!("".parse::<Lookup>().is_err());
    }
}
