//! Pairing on the local network, without a Myllra (PLAN 6.1). The member announces a throwaway
//! endpoint by mDNS, tagged with the number of its code, and the new device connects to those with
//! that number that it finds, and takes the first that answers. The PAKE and every rule of a code
//! stay as they are: one try, ten minutes, and the code is used up by the first try, right or
//! wrong.
//!
//! What someone on the network learns, by listening or by asking (docs/OPEN-QUESTIONS.md, Q8):
//!
//! - That a device at these addresses offers a Mylla pairing now, and the number of its code. The
//!   number is the part of the code that every rendezvous sees (decision D17). Nothing in the
//!   announcement comes from the three words: 24 bits are tried in a second, so a tag that came
//!   from them, hashed or not, would give the code away.
//! - The id of an endpoint that exists for this one pairing and is never used again. Not the
//!   device's key, nor anything of the folder, the person or the agent (decision D15).
//! - When the pairing ends: the announcement stops at the first try, and when the code runs out.
//!
//! Someone on the network can connect first and use up the code, with one guess in 2^24, just as
//! anyone who can post in the person's Myllra channel can. Three codes used up so pause pairing on
//! that member for ten minutes. An announcer that is not the member, with the same number, gets the
//! new device's try there and nothing else: the PAKE fails, or the announcer says nothing more and
//! the new device stops waiting after 20 s ([`REPLY`](super::REPLY)). The member's code waits on,
//! and the new device goes on to the next place, the channel, where the member may wait too; only
//! if no place works does it say why the first try failed, such as that the code is used up
//! ([`as_new`](super::as_new)). One that names an endpoint whose key it does not have cannot finish
//! the QUIC handshake, which costs no try. After the PAKE, all is sealed, and the inviter is the
//! device that signed the invitation, whatever announced it.

use std::{
    any::Any,
    collections::BTreeMap,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use async_trait::async_trait;
use futures_util::{StreamExt, stream::BoxStream};
use iroh::{
    Endpoint, EndpointAddr, RelayMode, SecretKey, TransportAddr, Watcher,
    address_lookup::{AddressLookup, EndpointData, UserData},
    endpoint::{Connection, Incoming, RecvStream, SendStream, presets},
};
use iroh_mdns_address_lookup::{DiscoveryEvent, MdnsAddressLookup};
use tokio::{
    sync::watch,
    task::{AbortHandle, JoinSet},
    time::{Instant, timeout, timeout_at},
};
use tracing::debug;

use super::rendezvous::{MAX_MESSAGE, MeetError, Pipe, Rendezvous, Side};

/// What the throwaway endpoints speak. It names no folder (decision D15).
pub const ALPN: &[u8] = b"mylla-pair/1";
/// The mDNS service. Other iroh programs announce `irohv1`, and do not answer here.
const SERVICE: &str = "mylla-pair";
/// How long the new device looks for a member with its number, if no other rendezvous is left.
pub const LOOK: Duration = Duration::from_secs(5);
/// How often the new device asks the network.
const CADENCE: Duration = Duration::from_millis(250);
/// How long one connection may take, to the member and from it to its first message.
const PATIENCE: Duration = Duration::from_secs(10);
/// The most connections that the member waits for at once, and the most announcers that the new
/// device tries to connect to (decision D13).
const MAX_TRIES: usize = 16;
/// How long a side waits for what it sent last to arrive, before its endpoint closes.
const LINGER: Duration = Duration::from_secs(5);

/// What the announcement says: the number of the code, and nothing else.
fn tag(nameplate: u16) -> String {
    format!("v=1 n={nameplate}")
}

/// Holds an announcement up until it is dropped.
pub type Announcement = Box<dyn Any + Send + Sync>;

/// How members are announced on the network, and found.
#[async_trait]
pub trait Network: Send + Sync + 'static {
    /// Announces the endpoint with `tag`, until the announcement is dropped.
    fn announce(&self, endpoint: &Endpoint, tag: &str) -> Result<Announcement, MeetError>;
    /// The endpoints that announce `tag`, as they are found.
    async fn look(&self, tag: &str) -> Result<BoxStream<'static, EndpointAddr>, MeetError>;
}

/// mDNS, as [`MdnsAddressLookup`] does it, under a service name of our own.
pub struct Mdns;

#[async_trait]
impl Network for Mdns {
    /// Again whenever the endpoint's addresses change, as when the machine joins another network.
    fn announce(&self, endpoint: &Endpoint, tag: &str) -> Result<Announcement, MeetError> {
        let mdns = MdnsAddressLookup::builder()
            .service_name(SERVICE)
            .build(endpoint.id())
            .map_err(failed)?;
        let tag: UserData = tag.parse().map_err(failed)?;
        let publish = move |mdns: &MdnsAddressLookup, addr: EndpointAddr| {
            let addrs = addr.addrs.into_iter().filter(TransportAddr::is_ip);
            mdns.publish(&EndpointData::from_iter(addrs).with_user_data(tag.clone()));
        };
        publish(&mdns, endpoint.addr());
        let mut addrs = endpoint.watch_addr().stream_updates_only();
        let again = {
            let mdns = mdns.clone();
            tokio::spawn(async move {
                while let Some(addr) = addrs.next().await {
                    publish(&mdns, addr);
                }
            })
        };
        Ok(Box::new(Announced {
            _mdns: mdns,
            again: again.abort_handle(),
        }))
    }

    async fn look(&self, tag: &str) -> Result<BoxStream<'static, EndpointAddr>, MeetError> {
        // It announces nothing, so its id is never seen.
        let id = SecretKey::generate().public();
        let mdns = MdnsAddressLookup::builder()
            .service_name(SERVICE)
            .advertise(false)
            .discovery_cadence(CADENCE)
            .build(id)
            .map_err(failed)?;
        let events = mdns.subscribe().await;
        let tag = tag.to_owned();
        let found = events.filter_map(move |event| {
            // The stream keeps the lookup running.
            let _running = &mdns;
            let found = match event {
                DiscoveryEvent::Discovered { endpoint_info, .. }
                    if endpoint_info.user_data().map(AsRef::as_ref) == Some(tag.as_str()) =>
                {
                    Some(endpoint_info.into_endpoint_addr())
                }
                _ => None,
            };
            std::future::ready(found)
        });
        Ok(found.boxed())
    }
}

/// An announcement over mDNS, until it is dropped.
struct Announced {
    _mdns: MdnsAddressLookup,
    again: AbortHandle,
}

impl Drop for Announced {
    fn drop(&mut self) {
        self.again.abort();
    }
}

/// A network in memory, for tests: what is announced here is found here.
#[derive(Clone, Default)]
pub struct MemNetwork {
    board: Arc<Mutex<BTreeMap<u64, (String, EndpointAddr)>>>,
    changed: Arc<watch::Sender<u64>>,
}

impl MemNetwork {
    /// Announces any address with `tag`, until the announcement is dropped.
    pub fn publish(&self, tag: &str, addr: EndpointAddr) -> Announcement {
        let mut board = self.board.lock().unwrap_or_else(PoisonError::into_inner);
        let id = board.keys().next_back().map_or(0, |id| id + 1);
        board.insert(id, (tag.to_owned(), addr));
        self.changed.send_modify(|n| *n += 1);
        Box::new(Unpublish {
            network: self.clone(),
            id,
        })
    }

    pub fn tag(nameplate: u16) -> String {
        tag(nameplate)
    }
}

struct Unpublish {
    network: MemNetwork,
    id: u64,
}

impl Drop for Unpublish {
    fn drop(&mut self) {
        let board = &self.network.board;
        board
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.id);
    }
}

#[async_trait]
impl Network for MemNetwork {
    fn announce(&self, endpoint: &Endpoint, tag: &str) -> Result<Announcement, MeetError> {
        // Also at the loopback addresses, which a machine without a network has.
        let mut addr = endpoint.addr();
        for bound in endpoint.bound_sockets() {
            let ip = match bound.ip() {
                IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
                IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
            };
            let loopback = SocketAddr::new(ip, bound.port());
            addr.addrs.insert(TransportAddr::Ip(loopback));
        }
        Ok(self.publish(tag, addr))
    }

    async fn look(&self, tag: &str) -> Result<BoxStream<'static, EndpointAddr>, MeetError> {
        let (network, tag) = (self.clone(), tag.to_owned());
        let changed = self.changed.subscribe();
        let found = futures_util::stream::unfold(
            (network, tag, changed, 0),
            |(network, tag, mut changed, mut next)| async move {
                loop {
                    let found = {
                        let board = network.board.lock().unwrap_or_else(PoisonError::into_inner);
                        let mut later = board.range(next..);
                        later
                            .find(|(_, (at, _))| *at == tag)
                            .map(|(id, (_, addr))| (*id, addr.clone()))
                    };
                    if let Some((id, addr)) = found {
                        next = id + 1;
                        return Some((addr, (network, tag, changed, next)));
                    }
                    changed.changed().await.ok()?;
                }
            },
        );
        Ok(found.boxed())
    }
}

/// The local network.
#[derive(Clone)]
pub struct Lan {
    look: Duration,
    network: Arc<dyn Network>,
}

impl Lan {
    /// Over mDNS. `look` is how long the new device looks for its member.
    pub fn new(look: Duration) -> Self {
        Self::on(Arc::new(Mdns), look)
    }

    /// Over another network, such as one in memory.
    pub fn on(network: Arc<dyn Network>, look: Duration) -> Self {
        Self { look, network }
    }
}

fn failed(error: impl std::fmt::Display) -> MeetError {
    MeetError::Lan(error.to_string())
}

/// An endpoint for one pairing: a new key, no relay, and no lookup. The member's takes
/// connections for pairing, and the new device's none.
async fn endpoint(side: Side) -> Result<Endpoint, MeetError> {
    let mut builder = Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled);
    if side == Side::Member {
        builder = builder.alpns(vec![ALPN.to_vec()]);
    }
    builder.bind().await.map_err(failed)
}

#[async_trait]
impl Rendezvous for Lan {
    async fn meet(&self, nameplate: u16, side: Side) -> Result<Box<dyn Pipe>, MeetError> {
        match side {
            Side::Member => {
                let endpoint = endpoint(side).await?;
                match self.network.announce(&endpoint, &tag(nameplate)) {
                    Ok(announcement) => {
                        Ok(Box::new(LanPipe::new(endpoint, Some(announcement), None)))
                    }
                    Err(error) => {
                        endpoint.close().await;
                        Err(error)
                    }
                }
            }
            Side::New => self.find(nameplate).await,
        }
    }
}

impl Lan {
    /// Looks for a member with this number, and connects to the first one that has the key that
    /// it announced. Nothing is sent yet, so no try is used. One that lets no stream be opened
    /// holds it up for [`PATIENCE`] at most.
    async fn find(&self, nameplate: u16) -> Result<Box<dyn Pipe>, MeetError> {
        let (endpoint, connection) = self.connect(nameplate).await?;
        let error = match timeout(PATIENCE, connection.open_bi()).await {
            Ok(Ok((to, from))) => {
                let streams = Streams {
                    connection,
                    to,
                    from,
                };
                return Ok(Box::new(LanPipe::new(endpoint, None, Some(streams))));
            }
            Ok(Err(error)) => failed(error),
            Err(_) => failed("the member lets no stream be opened"),
        };
        endpoint.close().await;
        Err(error)
    }

    /// Connects to each announcement as it is found, at the same time, so that one that does not
    /// answer holds up none of the others. The first connection is the one. Each try has an
    /// endpoint of its own: an announcement that names the endpoint of another, at an address of
    /// its own, then spoils no try at the real one.
    async fn connect(&self, nameplate: u16) -> Result<(Endpoint, Connection), MeetError> {
        let mut found = self.network.look(&tag(nameplate)).await?;
        let until = Instant::now() + self.look;
        let (mut connecting, mut tried, mut looking) = (JoinSet::new(), 0, true);
        let connected = loop {
            tokio::select! {
                addr = timeout_at(until, found.next()), if looking => match addr {
                    Ok(Some(addr)) if tried < MAX_TRIES => {
                        tried += 1;
                        connecting.spawn(try_one(addr));
                    }
                    _ => looking = false,
                },
                Some(done) = connecting.join_next() => {
                    if let Ok(Some(connected)) = done {
                        break connected;
                    }
                }
                else => return Err(MeetError::Nobody),
            }
        };
        // The others are of no use now.
        tokio::spawn(async move {
            while let Some(done) = connecting.join_next().await {
                if let Ok(Some((endpoint, _))) = done {
                    endpoint.close().await;
                }
            }
        });
        Ok(connected)
    }
}

/// Connects to an announcement, from an endpoint of its own.
async fn try_one(addr: EndpointAddr) -> Option<(Endpoint, Connection)> {
    let endpoint = match endpoint(Side::New).await {
        Ok(endpoint) => endpoint,
        Err(error) => {
            debug!(%error, "cannot connect to a pairing on the network");
            return None;
        }
    };
    match timeout(PATIENCE, endpoint.connect(addr, ALPN)).await {
        Ok(Ok(connection)) => return Some((endpoint, connection)),
        // Such as one that announced a key that it does not have. Then the handshake fails,
        // before the PAKE: no try is used.
        Ok(Err(error)) => debug!(%error, "cannot connect to a pairing on the network"),
        Err(_) => debug!("a pairing on the network took too long to answer"),
    }
    endpoint.close().await;
    None
}

struct Streams {
    connection: Connection,
    to: SendStream,
    from: RecvStream,
}

/// One end of a pairing over QUIC. The member's has no streams until the first try comes.
struct LanPipe {
    endpoint: Endpoint,
    announcement: Option<Announcement>,
    streams: Option<Streams>,
    /// Refuses whoever else connects, once the member has taken a try.
    refusing: Option<AbortHandle>,
}

impl LanPipe {
    fn new(
        endpoint: Endpoint,
        announcement: Option<Announcement>,
        streams: Option<Streams>,
    ) -> Self {
        Self {
            endpoint,
            announcement,
            streams,
            refusing: None,
        }
    }

    /// The member waits for the first connection that sends a whole message: that is the try.
    /// Others that came at the same time, or come later, are refused, and the announcement
    /// stops.
    async fn first(&mut self) -> Result<Vec<u8>, MeetError> {
        let mut waiting = JoinSet::new();
        let (streams, message) = loop {
            tokio::select! {
                incoming = self.endpoint.accept() => {
                    let Some(incoming) = incoming else {
                        return Err(MeetError::Gone);
                    };
                    match waiting.len() < MAX_TRIES {
                        true => drop(waiting.spawn(timeout(PATIENCE, first_message(incoming)))),
                        false => incoming.refuse(),
                    }
                }
                Some(done) = waiting.join_next() => match done {
                    Ok(Ok(Ok(first))) => break first,
                    Ok(Ok(Err(error))) => debug!(%error, "a try on the network failed"),
                    _ => debug!("a try on the network did not say anything in time"),
                },
            }
        };
        waiting.abort_all();
        self.announcement = None;
        let endpoint = self.endpoint.clone();
        let refusing = tokio::spawn(async move {
            while let Some(incoming) = endpoint.accept().await {
                incoming.refuse();
            }
        });
        self.refusing = Some(refusing.abort_handle());
        self.streams = Some(streams);
        Ok(message)
    }
}

async fn first_message(incoming: Incoming) -> Result<(Streams, Vec<u8>), MeetError> {
    let connection = incoming.await.map_err(failed)?;
    let (to, mut from) = connection.accept_bi().await.map_err(failed)?;
    let message = read(&mut from).await?;
    let streams = Streams {
        connection,
        to,
        from,
    };
    Ok((streams, message))
}

async fn read(from: &mut RecvStream) -> Result<Vec<u8>, MeetError> {
    let mut len = [0; 4];
    from.read_exact(&mut len)
        .await
        .map_err(|_| MeetError::Gone)?;
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_MESSAGE {
        return Err(MeetError::TooLong);
    }
    let mut message = vec![0; len];
    from.read_exact(&mut message)
        .await
        .map_err(|_| MeetError::Gone)?;
    Ok(message)
}

#[async_trait]
impl Pipe for LanPipe {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), MeetError> {
        if message.len() > MAX_MESSAGE {
            return Err(MeetError::TooLong);
        }
        // The member speaks only once a try has come.
        let streams = self.streams.as_mut().ok_or(MeetError::Nobody)?;
        let len = (message.len() as u32).to_be_bytes();
        let to = &mut streams.to;
        to.write_all(&len).await.map_err(|_| MeetError::Gone)?;
        to.write_all(&message).await.map_err(|_| MeetError::Gone)
    }

    async fn recv(&mut self) -> Result<Vec<u8>, MeetError> {
        match &mut self.streams {
            Some(streams) => read(&mut streams.from).await,
            None => self.first().await,
        }
    }

    fn via(&self) -> String {
        "the local network".into()
    }
}

/// The endpoint goes away with the pipe, and so does the announcement. What was sent last still
/// gets there, such as the new device's word that it joined.
impl Drop for LanPipe {
    fn drop(&mut self) {
        self.announcement = None;
        if let Some(refusing) = self.refusing.take() {
            refusing.abort();
        }
        let (endpoint, streams) = (self.endpoint.clone(), self.streams.take());
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        runtime.spawn(async move {
            if let Some(mut streams) = streams
                && streams.to.finish().is_ok()
            {
                let _ = timeout(LINGER, streams.to.stopped()).await;
                drop(streams.connection);
            }
            endpoint.close().await;
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::task::JoinHandle;

    use super::*;
    use crate::pair::{Code, PairError, Session, as_member, as_new};

    type Member = JoinHandle<Result<Session, PairError>>;

    /// Real endpoints over QUIC, found through a network in memory.
    fn lan(network: &MemNetwork) -> Lan {
        Lan::on(Arc::new(network.clone()), Duration::from_secs(2))
    }

    /// A member shows the code, and waits until a try comes. Also gives the number of tries.
    fn offer(lan: Lan, code: Code) -> (Member, Arc<AtomicUsize>) {
        let tries = Arc::new(AtomicUsize::new(0));
        let counted = tries.clone();
        let member = tokio::spawn(async move {
            as_member(&lan, &code, || {
                counted.fetch_add(1, Ordering::SeqCst);
            })
            .await
        });
        (member, tries)
    }

    /// Until the member announces.
    async fn announced(network: &MemNetwork, code: Code) {
        let tag = tag(code.nameplate);
        let has = || {
            let board = network.board.lock().unwrap();
            board.values().any(|(at, _)| *at == tag)
        };
        while !has() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn other_words(code: Code, at: usize) -> Code {
        let mut other = code;
        other.words[at] = other.words[at].wrapping_add(1);
        other
    }

    fn is_nobody<T>(result: &Result<T, PairError>) -> bool {
        matches!(result, Err(PairError::Meet(MeetError::Nobody)))
    }

    async fn pair_through(lan: Lan) {
        let code = Code::new(|_| false).unwrap();
        let (member, tries) = offer(lan.clone(), code);
        let start = Instant::now();
        let mut new = as_new(&lan, &code).await.unwrap();
        let mut member = member.await.unwrap().unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "{:?}",
            start.elapsed()
        );
        assert_eq!(tries.load(Ordering::SeqCst), 1);
        assert_eq!(member.id, new.id);
        assert_eq!(new.via(), "the local network");
        assert_eq!(member.via(), "the local network");
        // Long messages go through, both ways.
        let long: Vec<u8> = (0..100_000u32).map(|n| n as u8).collect();
        new.send(&long).await.unwrap();
        assert_eq!(member.recv::<Vec<u8>>().await.unwrap(), long);
        member.send(&"welcome".to_owned()).await.unwrap();
        assert_eq!(new.recv::<String>().await.unwrap(), "welcome");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn two_endpoints_find_each_other_and_pair() {
        pair_through(lan(&MemNetwork::default())).await;
    }

    /// The same over mDNS, where the network lets multicast come back to this machine. Some
    /// sandboxes and firewalls do not, and then there is nothing to find: the test says so, and
    /// fails instead where `MYLLA_REQUIRE_MDNS` is set, as in CI.
    #[tokio::test(flavor = "multi_thread")]
    async fn two_endpoints_find_each_other_over_mdns() {
        if let Err(why) = multicast_comes_back() {
            let required = std::env::var_os("MYLLA_REQUIRE_MDNS").is_some();
            assert!(
                !required,
                "multicast does not come back here ({why}), so mDNS cannot be tried"
            );
            // Past the capture of the test harness, so that the run shows it.
            use std::io::Write;
            let said =
                format!("SKIPPED two_endpoints_find_each_other_over_mdns: no multicast ({why})\n");
            let _ = std::io::stderr().lock().write_all(said.as_bytes());
            return;
        }
        pair_through(Lan::new(Duration::from_secs(4))).await;
    }

    /// Whether multicast that this machine sends comes back to it, and if not, where it stopped.
    fn multicast_comes_back() -> Result<(), String> {
        use std::net::UdpSocket;
        let at = |step: &'static str| move |error: std::io::Error| format!("{step}: {error}");
        let group = Ipv4Addr::new(239, 255, 77, 77);
        let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).map_err(at("bind"))?;
        let port = socket.local_addr().map_err(at("address"))?.port();
        socket
            .join_multicast_v4(&group, &Ipv4Addr::UNSPECIFIED)
            .map_err(at("join"))?;
        socket.set_multicast_loop_v4(true).map_err(at("loop"))?;
        socket
            .set_read_timeout(Some(Duration::from_secs(1)))
            .map_err(at("timeout"))?;
        socket
            .send_to(b"mylla", (group, port))
            .map_err(at("send"))?;
        let mut buf = [0; 8];
        socket.recv_from(&mut buf).map_err(at("receive"))?;
        Ok(())
    }

    /// A wrong code fails on both sides and uses the code up: the member stops announcing, so a
    /// second try, also with the right code, finds nobody.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_wrong_code_uses_it_up() {
        let network = MemNetwork::default();
        let code = Code::new(|_| false).unwrap();
        let (member, tries) = offer(lan(&network), code);
        let new = as_new(&lan(&network), &other_words(code, 0)).await;
        assert!(matches!(new, Err(PairError::WrongCode)), "{:?}", new.err());
        let member = member.await.unwrap();
        assert!(
            matches!(member, Err(PairError::WrongCode)),
            "{:?}",
            member.err()
        );
        assert_eq!(tries.load(Ordering::SeqCst), 1);
        let again = as_new(&lan(&network), &code).await;
        assert!(is_nobody(&again), "{:?}", again.err());
    }

    /// A code that worked once finds nobody, also while the two still talk: the announcement
    /// stopped at the first try, and the member refuses whoever else connects.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_code_that_was_used_finds_nobody() {
        let network = MemNetwork::default();
        let code = Code::new(|_| false).unwrap();
        let (member, _) = offer(lan(&network), code);
        announced(&network, code).await;
        // Someone noted where the member was, and connects later.
        let late = network
            .board
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .1
            .clone();
        let new = as_new(&lan(&network), &code).await.unwrap();
        let member = member.await.unwrap().unwrap();
        let again = as_new(&lan(&network), &code).await;
        assert!(is_nobody(&again), "{:?}", again.err());
        let stranger = endpoint(Side::New).await.unwrap();
        let refused = match stranger.connect(late, ALPN).await {
            Err(_) => true,
            Ok(connection) => connection.closed().await.to_string().contains("refused"),
        };
        assert!(refused);
        drop((new, member));
        stranger.close().await;
    }

    /// When the code runs out, the member's side is dropped, and the announcement goes with it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_code_that_ran_out_finds_nobody() {
        let network = MemNetwork::default();
        let code = Code::new(|_| false).unwrap();
        let (lasts, member_lan) = (Duration::from_millis(300), lan(&network));
        let member = timeout(lasts, as_member(&member_lan, &code, || {})).await;
        assert!(member.is_err(), "it ran out");
        let late = as_new(&lan(&network), &code).await;
        assert!(is_nobody(&late), "{:?}", late.err());
        assert!(network.board.lock().unwrap().is_empty());
    }

    /// Someone else on the network announces the same number, and the new device takes it. The
    /// PAKE fails: the announcer learns nothing, the new device's one try is gone, and the
    /// member's code waits on, unused.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_announcer_without_the_code_gets_one_try_and_nothing_else() {
        let network = MemNetwork::default();
        let code = Code::new(|_| false).unwrap();
        let (impostor, tries) = offer(lan(&network), other_words(code, 1));
        announced(&network, code).await;
        let new = as_new(&lan(&network), &code).await;
        assert!(matches!(new, Err(PairError::WrongCode)), "{:?}", new.err());
        assert!(matches!(impostor.await.unwrap(), Err(PairError::WrongCode)));
        assert_eq!(tries.load(Ordering::SeqCst), 1);
        // The member, which came later, still waits, and its code works.
        let (member, tries) = offer(lan(&network), code);
        let new = as_new(&lan(&network), &code).await.unwrap();
        assert_eq!(member.await.unwrap().unwrap().id, new.id);
        assert_eq!(tries.load(Ordering::SeqCst), 1);
    }

    /// An announcement that names another device's endpoint, with the address of its own, cannot
    /// pass for it: the QUIC handshake checks the key, before anything of the PAKE is sent. The
    /// new device goes on to the next announcement with the number.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_announcer_that_names_another_key_gets_no_try() {
        let network = MemNetwork::default();
        let code = Code::new(|_| false).unwrap();
        let liar = endpoint(Side::Member).await.unwrap();
        let tries_at_liar = Arc::new(AtomicUsize::new(0));
        let counted = tries_at_liar.clone();
        let listening = liar.clone();
        tokio::spawn(async move {
            while let Some(incoming) = listening.accept().await {
                if incoming.await.is_ok() {
                    counted.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        // It names the member's endpoint, which it does not have the key of.
        let (member, tries) = offer(lan(&network), code);
        announced(&network, code).await;
        let member_id = network.board.lock().unwrap().values().next().unwrap().1.id;
        let addrs = MemNetwork::default();
        let _liar_here = addrs.announce(&liar, "x").unwrap();
        let liar_addr = addrs
            .board
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .1
            .clone();
        let forged = EndpointAddr::from_parts(member_id, liar_addr.addrs);
        // Found first, as it is the only one on a network of its own, then the real one.
        let both = MemNetwork::default();
        let _forged = both.publish(&tag(code.nameplate), forged);
        let real = network
            .board
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .1
            .clone();
        let _real = both.publish(&tag(code.nameplate), real);
        let new = as_new(&lan(&both), &code).await.unwrap();
        assert_eq!(member.await.unwrap().unwrap().id, new.id);
        assert_eq!(tries.load(Ordering::SeqCst), 1);
        assert_eq!(tries_at_liar.load(Ordering::SeqCst), 0);
        liar.close().await;
    }
}
