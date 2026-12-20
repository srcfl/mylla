//! Pairing over the internet, at a relay of our own (dist/vps). Each side sits in the seat that
//! the number of the code gives it ([`mylla_core::meet`]): the new device then knows the member's
//! endpoint from the code alone, and no server has to keep who waits where. All goes through the
//! relay, so neither side learns the other's address before the code is known to be right.
//!
//! The member needs the token of the relay. The new device does not, at a relay that runs
//! `mylla-relay`: it lets one in without, for as long as a member waits with the number. At another
//! relay, the new device needs whatever that relay asks for.
//!
//! Someone else can take the new device's seat and use up the code, with one guess in 2^24, as on
//! the local network (docs/OPEN-QUESTIONS.md, Q8). Whoever runs the relay learns the number, the
//! two addresses and when they met, and can keep them from meeting, but the PAKE and what follows
//! it are as closed to the relay as to anyone.

use std::time::Duration;

use async_trait::async_trait;
use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, SecretKey, Watcher,
    endpoint::{Connection, PortmapperConfig, presets},
};
use mylla_core::meet;
use tokio::time::timeout;
use tracing::debug;

use super::{
    quic::{ALPN, PATIENCE, QuicPipe},
    rendezvous::{MeetError, Pipe, Rendezvous, Side},
};
use crate::config::{Server, relay_name};

/// How long the relay may take to let a side in.
const ANSWERS: Duration = Duration::from_secs(10);

/// The relay as the place to meet.
#[derive(Clone)]
pub struct AtRelay(pub Server);

#[async_trait]
impl Rendezvous for AtRelay {
    async fn meet(&self, nameplate: u16, side: Side) -> Result<Box<dyn Pipe>, MeetError> {
        let [member, new] = meet::seats(nameplate).map(|key| SecretKey::from_bytes(&key));
        let key = match side {
            Side::Member => member.clone(),
            Side::New => new,
        };
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .alpns(match side {
                Side::Member => vec![ALPN.to_vec()],
                Side::New => Vec::new(),
            })
            .relay_mode(RelayMode::Custom(self.0.config().into()))
            // Through the relay only: the other side learns no address of ours.
            .clear_ip_transports()
            .portmapper_config(PortmapperConfig::Disabled)
            .bind()
            .await
            .map_err(failed)?;
        let met = match side {
            Side::Member => self.let_in(&endpoint).await.map(|()| None),
            Side::New => self.find(&endpoint, member.public()).await.map(Some),
        };
        let via = format!("the server {}", relay_name(&self.0.url));
        match met {
            Ok(None) => Ok(Box::new(QuicPipe::member(endpoint, via, None))),
            Ok(Some(to_member)) => {
                let pipe = QuicPipe::new_device(endpoint, via, to_member).await?;
                Ok(Box::new(pipe))
            }
            Err(error) => {
                endpoint.close().await;
                Err(error)
            }
        }
    }
}

impl AtRelay {
    /// Until the relay has let the endpoint in, or says why not.
    async fn let_in(&self, endpoint: &Endpoint) -> Result<(), MeetError> {
        let mut relays = endpoint.home_relay_status();
        let mut last = None;
        let answer = async {
            let mut now = relays.get();
            loop {
                for relay in &now {
                    if relay.is_connected() {
                        return Ok(());
                    }
                    if let Some(why) = relay.auth_denied_reason() {
                        return Err(refused(why));
                    }
                    last = relay.last_error().map(ToString::to_string).or(last.take());
                }
                now = relays.updated().await.map_err(failed)?;
            }
        };
        let answer = timeout(ANSWERS, answer).await;
        answer.unwrap_or_else(|_| {
            let why = last.unwrap_or_else(|| "it does not answer".into());
            Err(failed(format!("{}: {why}", relay_name(&self.0.url))))
        })
    }

    /// Connects to the member, or says that nobody waits, as soon as the relay does.
    async fn find(&self, endpoint: &Endpoint, member: EndpointId) -> Result<Connection, MeetError> {
        self.let_in(endpoint).await?;
        let member = EndpointAddr::new(member).with_relay_url(self.0.url.clone());
        match timeout(PATIENCE, endpoint.connect(member, ALPN)).await {
            Ok(Ok(connection)) => Ok(connection),
            // The member refuses a second try at its code.
            Ok(Err(error)) => {
                debug!(%error, "cannot connect to the member through the relay");
                Err(MeetError::Nobody)
            }
            Err(_) => Err(MeetError::Nobody),
        }
    }
}

fn failed(error: impl std::fmt::Display) -> MeetError {
    MeetError::Relay(error.to_string())
}

fn refused(why: &str) -> MeetError {
    match why {
        meet::NOBODY => MeetError::Nobody,
        meet::TAKEN => MeetError::Taken,
        _ => failed("it does not let this device in: check relay_token in config.toml"),
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use iroh::RelayUrl;
    use tokio::time::{Instant, sleep};

    use super::*;
    use crate::pair::{Code, PairError, as_member_at, as_new};

    const TOKEN: &str = "a token of at least 32 characters";

    async fn relay() -> (mylla_relay::Server, RelayUrl) {
        let at = (Ipv4Addr::LOCALHOST, 0).into();
        let server = mylla_relay::serve_plain(TOKEN, at).await.unwrap();
        let url = format!("http://{}", server.http_addr().unwrap());
        let url = url.parse().unwrap();
        (server, url)
    }

    fn at(url: &RelayUrl, token: Option<&str>) -> AtRelay {
        AtRelay(Server {
            url: url.clone(),
            token: token.map(Into::into),
        })
    }

    /// The new device has nothing but the code, and the two pair through the relay.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_device_without_the_token_meets_one_that_has_it() {
        let (_server, url) = relay().await;
        let (member, new) = (at(&url, Some(TOKEN)), at(&url, None));
        let code = Code::new(|_| false).unwrap();
        let start = Instant::now();
        // Nobody waits yet: the relay says so at once.
        let early = as_new(&new, &code).await;
        assert!(
            matches!(early, Err(PairError::Meet(MeetError::Nobody))),
            "{:?}",
            early.err()
        );
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );

        let pipe = member.meet(code.nameplate, Side::Member).await.unwrap();
        // Another member with the same number has to take another.
        let second = member.meet(code.nameplate, Side::Member).await;
        assert!(matches!(second.err(), Some(MeetError::Taken)));
        let member = tokio::spawn(async move { as_member_at(pipe, &code, || {}).await });
        let mut new = as_new(&new, &code).await.unwrap();
        let mut member = member.await.unwrap().unwrap();
        assert_eq!(member.id, new.id);
        assert_eq!(new.via(), format!("the server {}", relay_name(&url)));
        let long: Vec<u8> = (0..100_000u32).map(|n| n as u8).collect();
        new.send(&long).await.unwrap();
        assert_eq!(member.recv::<Vec<u8>>().await.unwrap(), long);
        member.send(&"welcome".to_owned()).await.unwrap();
        assert_eq!(new.recv::<String>().await.unwrap(), "welcome");

        // When the two are done, the number is free again.
        drop((member, new));
        let again = async {
            while at(&url, Some(TOKEN))
                .meet(code.nameplate, Side::Member)
                .await
                .is_err()
            {
                sleep(Duration::from_millis(50)).await;
            }
        };
        timeout(Duration::from_secs(20), again).await.unwrap();
    }

    /// Without the right token, no device can wait at the relay, and a new device finds nobody.
    #[tokio::test(flavor = "multi_thread")]
    async fn only_a_device_with_the_token_can_wait() {
        let (_server, url) = relay().await;
        for token in [None, Some("another token of 32 characters or more")] {
            let member = at(&url, token).meet(42, Side::Member).await;
            assert!(
                matches!(member.err(), Some(MeetError::Relay(_))),
                "{token:?}"
            );
            let new = at(&url, token).meet(42, Side::New).await;
            assert!(matches!(new.err(), Some(MeetError::Nobody)), "{token:?}");
        }
    }
}
