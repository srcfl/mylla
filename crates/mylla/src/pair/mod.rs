//! Pairing with a short code, as magic-wormhole does (docs/PRIOR-ART.md): a member shows
//! `42-otter-pencil-violin`, the new device types it, and the two run SPAKE2 with it through a
//! [`Rendezvous`]. Whoever does not know the code learns nothing from what passes, and has one try
//! per code: the member uses the code up as soon as the first try comes, right or wrong.
//!
//! Then, sealed with the key that both sides now share, the member names the folder, the role and
//! itself, and the new device checks where the files would go, and says who it is: it signs that
//! with its device key for this session, and claims its names and the role in that folder, from that
//! member ([`claim`](crate::invite::claim)). Or it says no, such as when it has the folder already. The
//! member, once its human says yes, sends the folder's ticket, a signed
//! [`Invitation`](crate::invite::Invitation) and the members that it knows. The new device joins,
//! and says whether it could: only then does the member take the invitation and pass it on.

pub mod lan;
mod quic;
pub mod relay;
pub mod rendezvous;
pub mod words;

use std::{collections::VecDeque, fmt, str::FromStr, time::Duration};

use iroh::RelayUrl;
use mylla_core::{
    id::DeviceId,
    meet::NUMBERS,
    member::{MemberSet, Role},
    op::{DeviceKey, Genesis},
};
use rand::random;
use ring::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, Nonce, UnboundKey};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use spake2::{Ed25519Group, Identity, Password, Spake2};
use tokio::time::{Instant, timeout};
use tracing::debug;

use self::rendezvous::{MeetError, Pipe, Rendezvous, Side};
use crate::{
    config::{Server, relay_name, relay_named},
    invite,
    myllra::record::is_handle,
};

/// How long a code can be used.
pub const CODE_LASTS: Duration = Duration::from_secs(600);
/// How long the new device waits for the other side of the PAKE. The member answers as soon as it
/// reads the first message, so silence means that no member waits with this code.
pub const REPLY: Duration = Duration::from_secs(20);
/// How long the member waits for the new device to say who it is, and then for its human to say yes
/// and, with a passkey, to vouch for it: all of that within this time.
pub const ANSWER: Duration = Duration::from_secs(600);
/// How much longer than [`ANSWER`] the new device waits for the member's answer, for the way.
pub const ANSWER_WAY: Duration = Duration::from_secs(60);
/// How long the member waits for the new device to say that it has joined.
pub const JOINED: Duration = Duration::from_secs(60);
/// After this many codes are used up by wrong tries within [`PAUSE`], pairing pauses for as long.
pub const WRONG_TRIES: usize = 3;
pub const PAUSE: Duration = Duration::from_secs(600);
/// The longest name of a device that is shown, in characters.
pub const MAX_NAME: usize = 64;
const HELLO: &str = "mylla 2026-12-15 pair hello";

#[derive(Debug, thiserror::Error)]
pub enum PairError {
    #[error("{0}")]
    Meet(#[from] MeetError),
    #[error("the code is not right; it is used up now, so ask for a new one")]
    WrongCode,
    #[error("the other side sent something that is not part of pairing")]
    Damaged,
    #[error("the code is too old; ask for a new one")]
    Expired,
    #[error("nobody answered with this code; check it, or ask for a new one")]
    NoAnswer,
    #[error("refused: {0}")]
    Refused(String),
    #[error("a code looks like 42-otter-pencil-violin")]
    NotACode,
}

/// A pairing code: the number that names it at the rendezvous, which anyone there sees, and three
/// words that only the two sides know (24 bits).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Code {
    pub nameplate: u16,
    words: [u8; 3],
}

impl Code {
    /// A new code whose number is not in `taken`. `None` if all are.
    pub fn new(taken: impl Fn(u16) -> bool) -> Option<Self> {
        let free: Vec<u16> = NUMBERS.filter(|n| !taken(*n)).collect();
        let nameplate = *free.get(random::<u32>() as usize % free.len().max(1))?;
        Some(Self {
            nameplate,
            words: random(),
        })
    }

    fn password(&self) -> Password {
        Password::new(format!("mylla pair v1 {self}").into_bytes())
    }

    fn identities(&self) -> (Identity, Identity) {
        let side = |side: &str| {
            Identity::new(format!("mylla pair v1 {side} {}", self.nameplate).as_bytes())
        };
        (side("member"), side("new"))
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [a, b, c] = self.words.map(|w| words::WORDS[usize::from(w)]);
        write!(f, "{}-{a}-{b}-{c}", self.nameplate)
    }
}

/// The code itself stays out of logs.
impl fmt::Debug for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Code({}-...)", self.nameplate)
    }
}

impl FromStr for Code {
    type Err = PairError;

    /// Takes `42-otter-pencil-violin`, in any case, with spaces for dashes.
    fn from_str(text: &str) -> Result<Self, PairError> {
        let text = text.trim().to_ascii_lowercase();
        let parts: Vec<&str> = text.split(['-', ' ']).filter(|p| !p.is_empty()).collect();
        let [n, a, b, c] = parts[..] else {
            return Err(PairError::NotACode);
        };
        let nameplate = n.parse().map_err(|_| PairError::NotACode)?;
        let word = |w| words::index(w).ok_or(PairError::NotACode);
        Ok(Self {
            nameplate,
            words: [word(a)?, word(b)?, word(c)?],
        })
    }
}

/// A code as it is shown and typed: with the relay where the member waits too, if it has one of its
/// own, as in `42-otter-pencil-violin@mylla.myllra.io`. On the same network, the new device finds
/// the member without it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shown {
    pub code: Code,
    pub relay: Option<RelayUrl>,
}

impl fmt::Display for Shown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.code)?;
        match &self.relay {
            Some(relay) => write!(f, "@{}", relay_name(relay)),
            None => Ok(()),
        }
    }
}

impl FromStr for Shown {
    type Err = PairError;

    fn from_str(text: &str) -> Result<Self, PairError> {
        let (code, relay) = match text.split_once('@') {
            Some((code, relay)) => (code, Some(relay.trim())),
            None => (text, None),
        };
        let relay = relay.map(|relay| relay_named(relay).ok_or(PairError::NotACode));
        Ok(Self {
            code: code.parse()?,
            relay: relay.transpose()?,
        })
    }
}

/// Codes that wrong tries used up. After [`WRONG_TRIES`] of them within [`PAUSE`], no code is
/// given for [`PAUSE`], so that a code cannot be guessed by asking for many: each try has a chance
/// of one in 2^24.
#[derive(Default)]
pub struct Limiter {
    wrong: VecDeque<Instant>,
    paused_until: Option<Instant>,
}

impl Limiter {
    /// Whether a new code may be given now. If not, how long until it may.
    pub fn check(&mut self, now: Instant) -> Result<(), Duration> {
        match self.paused_until {
            Some(until) if until > now => Err(until - now),
            _ => Ok(()),
        }
    }

    pub fn wrong_try(&mut self, now: Instant) {
        self.wrong.retain(|at| now.duration_since(*at) < PAUSE);
        self.wrong.push_back(now);
        if self.wrong.len() >= WRONG_TRIES {
            self.paused_until = Some(now + PAUSE);
            self.wrong.clear();
        }
    }
}

/// A channel that only the two sides can read, once the PAKE is done.
pub struct Session {
    pipe: Box<dyn Pipe>,
    sending: LessSafeKey,
    receiving: LessSafeKey,
    sent: u64,
    received: u64,
    /// Names this session, so that what is signed for it counts in no other.
    pub id: [u8; 32],
}

fn key(context: &str, secret: &[u8]) -> LessSafeKey {
    let key = blake3::derive_key(context, secret);
    LessSafeKey::new(UnboundKey::new(&CHACHA20_POLY1305, &key).expect("a key of 32 bytes"))
}

fn nonce(n: u64) -> Nonce {
    let mut nonce = [0; 12];
    nonce[4..].copy_from_slice(&n.to_be_bytes());
    Nonce::assume_unique_for_key(nonce)
}

impl Session {
    fn new(pipe: Box<dyn Pipe>, secret: &[u8], side: Side) -> Self {
        let to_member = key("mylla 2026-12-15 pair to member", secret);
        let to_new = key("mylla 2026-12-15 pair to new", secret);
        let (sending, receiving) = match side {
            Side::Member => (to_new, to_member),
            Side::New => (to_member, to_new),
        };
        Self {
            pipe,
            sending,
            receiving,
            sent: 0,
            received: 0,
            id: blake3::derive_key("mylla 2026-12-15 pair session", secret),
        }
    }

    pub async fn send<T: Serialize>(&mut self, message: &T) -> Result<(), PairError> {
        let mut bytes = postcard::to_stdvec(message).map_err(|_| PairError::Damaged)?;
        self.sending
            .seal_in_place_append_tag(nonce(self.sent), Aad::empty(), &mut bytes)
            .map_err(|_| PairError::Damaged)?;
        self.sent += 1;
        Ok(self.pipe.send(bytes).await?)
    }

    pub async fn recv<T: DeserializeOwned>(&mut self) -> Result<T, PairError> {
        postcard::from_bytes(&self.open().await?).map_err(|_| PairError::Damaged)
    }

    /// What the next message says, without its seal.
    async fn open(&mut self) -> Result<Vec<u8>, PairError> {
        let mut bytes = self.pipe.recv().await?;
        let plain = self
            .receiving
            .open_in_place(nonce(self.received), Aad::empty(), &mut bytes)
            .map_err(|_| PairError::Damaged)?
            .len();
        self.received += 1;
        bytes.truncate(plain);
        Ok(bytes)
    }

    /// The member's answer, and with a welcome, the relay of its own that the new device may use
    /// too. The relay follows the answer in the same message, where an earlier version, which does
    /// not send it, has nothing, and one that does not know it stops reading.
    pub async fn send_answer(
        &mut self,
        answer: &Answer,
        relay: Option<&Server>,
    ) -> Result<(), PairError> {
        self.send(&(answer, relay)).await
    }

    pub async fn recv_answer(&mut self) -> Result<(Answer, Option<Server>), PairError> {
        let plain = self.open().await?;
        let damaged = |_| PairError::Damaged;
        let (answer, rest) = postcard::take_from_bytes(&plain).map_err(damaged)?;
        let relay = match rest.is_empty() {
            true => None,
            false => postcard::from_bytes(rest).map_err(damaged)?,
        };
        Ok((answer, relay))
    }

    /// Where the two sides met, as it is shown.
    pub fn via(&self) -> String {
        self.pipe.via()
    }
}

/// What each side sends to show that it has the key, the new device first.
fn confirmation(secret: &[u8], side: Side) -> blake3::Hash {
    let context = match side {
        Side::Member => "mylla 2026-12-15 pair member has the key",
        Side::New => "mylla 2026-12-15 pair new device has the key",
    };
    blake3::Hash::from(blake3::derive_key(context, secret))
}

async fn recv_hash(pipe: &mut dyn Pipe) -> Result<blake3::Hash, PairError> {
    let bytes = pipe.recv().await?;
    let bytes: [u8; 32] = bytes.try_into().map_err(|_| PairError::Damaged)?;
    Ok(blake3::Hash::from(bytes))
}

/// The member's side of the PAKE. `tried` is called as soon as a try comes, before it is known to
/// be right: from then on, the code is used up.
pub async fn as_member(
    rendezvous: &dyn Rendezvous,
    code: &Code,
    tried: impl FnOnce(),
) -> Result<Session, PairError> {
    let pipe = rendezvous.meet(code.nameplate, Side::Member).await?;
    as_member_at(pipe, code, tried).await
}

/// The same, where the member waits already: it goes there before it shows the code, so that a new
/// device that comes at once is heard.
pub async fn as_member_at(
    mut pipe: Box<dyn Pipe>,
    code: &Code,
    tried: impl FnOnce(),
) -> Result<Session, PairError> {
    let theirs = pipe.recv().await?;
    tried();
    let (member, new) = code.identities();
    let (state, ours) = Spake2::<Ed25519Group>::start_a(&code.password(), &member, &new);
    let secret = state.finish(&theirs).map_err(|_| PairError::Damaged)?;
    pipe.send(ours).await?;
    // The new device shows first that it has the key, so that someone who guessed learns nothing
    // more from us.
    if recv_hash(&mut *pipe).await? != confirmation(&secret, Side::New) {
        return Err(PairError::WrongCode);
    }
    let ours = confirmation(&secret, Side::Member);
    pipe.send(ours.as_bytes().to_vec()).await?;
    Ok(Session::new(pipe, &secret, Side::Member))
}

/// The new device's side of the PAKE. It goes to the places to meet in turn, to the next one if
/// nobody waits with its number at one. If its try fails at one in any way, as where someone else
/// on the network offers a code with the same number, or announces it and then hangs up, answers
/// with nonsense or says nothing for [`REPLY`], it goes on too: the member may wait at the next.
/// What the first try that failed says counts, or else why no place could be used.
pub async fn as_new(rendezvous: &dyn Rendezvous, code: &Code) -> Result<Session, PairError> {
    let (mut failed, mut unmet) = (None, None);
    let mut at = 0;
    while let Some(met) = rendezvous.meet_new(at, code.nameplate).await {
        at += 1;
        match met {
            Ok(pipe) => match try_code(pipe, code).await {
                Ok(session) => return Ok(session),
                Err(error) => {
                    debug!(%error, "the try failed; trying the next place");
                    failed.get_or_insert(error);
                }
            },
            // That nobody waits says less than why a place could not be used.
            Err(error) if matches!(error, MeetError::Nobody) && unmet.is_some() => {}
            Err(error) => unmet = Some(error),
        }
    }
    Err(failed.unwrap_or_else(|| unmet.unwrap_or(MeetError::Nobody).into()))
}

/// One try at one place. The member answers each step at once, so each has [`REPLY`]: whoever
/// else announces the number, as anyone on the local network can, and then says nothing, holds
/// up the new device no longer, and the try counts as failed.
async fn try_code(mut pipe: Box<dyn Pipe>, code: &Code) -> Result<Session, PairError> {
    let (member, new) = code.identities();
    let (state, ours) = Spake2::<Ed25519Group>::start_b(&code.password(), &member, &new);
    let silent = |_| PairError::NoAnswer;
    timeout(REPLY, pipe.send(ours)).await.map_err(silent)??;
    let theirs = timeout(REPLY, pipe.recv()).await.map_err(silent)??;
    let secret = state.finish(&theirs).map_err(|_| PairError::Damaged)?;
    let ours = confirmation(&secret, Side::New).as_bytes().to_vec();
    timeout(REPLY, pipe.send(ours)).await.map_err(silent)??;
    match timeout(REPLY, recv_hash(&mut *pipe)).await {
        Ok(Ok(theirs)) if theirs == confirmation(&secret, Side::Member) => {}
        // The member stops at a wrong confirmation, so nothing comes: in a channel, not even
        // that it has gone.
        Ok(Ok(_) | Err(PairError::Meet(MeetError::Gone))) | Err(_) => {
            return Err(PairError::WrongCode);
        }
        Ok(Err(error)) => return Err(error),
    }
    Ok(Session::new(pipe, &secret, Side::New))
}

/// The member's first message: which folder the new device is asked to join, and as what. The
/// genesis gives the folder's id and its name, for a new directory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Joining {
    pub genesis: Genesis,
    pub role: Role,
    /// The member's device, which signs the invitation.
    pub by: DeviceId,
}

/// What the new device says to [`Joining`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Join {
    Hello(Hello),
    /// It does not join, and says why, such as that it has the folder already, or that the files
    /// cannot go where it was asked to put them.
    No(String),
}

/// What the new device says after [`Answer::Welcome`]: whether it has joined. The member binds it
/// only then, so that a device that could not join is not left in the folder.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Joined {
    Yes,
    No(String),
}

/// The new device says who it is, and shows that it holds the key of the device.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    pub device: DeviceId,
    pub agent: String,
    pub person: String,
    /// The name of the machine, to be shown to the member's human.
    pub name: String,
    /// The device's claim to these names and the role in the folder, for the invitation.
    pub claim: Vec<u8>,
    sig: Vec<u8>,
}

impl Hello {
    pub fn new(
        key: &DeviceKey,
        session: &Session,
        joining: &Joining,
        agent: &str,
        person: &str,
        name: &str,
    ) -> Self {
        let name: String = name
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_NAME)
            .collect();
        let mut hello = Self {
            device: key.id(),
            agent: agent.into(),
            person: person.into(),
            name,
            claim: invite::claim(
                key,
                joining.genesis.id(),
                joining.by,
                agent,
                person,
                joining.role,
            ),
            sig: Vec::new(),
        };
        hello.sig = key.sign_record(HELLO, &hello.signed(session)).to_vec();
        hello
    }

    fn signed(&self, session: &Session) -> Vec<u8> {
        let body = (
            &session.id,
            &self.device,
            &self.agent,
            &self.person,
            &self.name,
        );
        postcard::to_stdvec(&body).expect("writing to memory")
    }

    /// Whether the device signed this for this session, and claimed its names and the role in the
    /// folder, from the member, with names that a binding can have.
    pub fn holds(&self, session: &Session, joining: &Joining) -> bool {
        let Ok(sig) = <[u8; 64]>::try_from(self.sig.as_slice()) else {
            return false;
        };
        is_handle(&self.agent)
            && is_handle(&self.person)
            && self.name.chars().count() <= MAX_NAME
            && !self.name.chars().any(char::is_control)
            && self.device.has_signed(HELLO, &self.signed(session), &sig)
            && invite::claim_holds(
                self.device,
                joining.genesis.id(),
                joining.by,
                &self.agent,
                &self.person,
                joining.role,
                &self.claim,
            )
    }
}

/// The member's answer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    Welcome {
        ticket: String,
        /// A signed [`Invitation`](crate::invite::Invitation).
        invitation: Vec<u8>,
        /// The members that the member knows, so that the new device can talk to them from the
        /// start. They come from a device that the human chose, and are taken as they are,
        /// unchecked (docs/PASSKEYS.md).
        members: MemberSet,
    },
    Refused(String),
}

/// The name of this machine, as the other side sees it.
pub fn machine_name() -> String {
    rustix::system::uname()
        .nodename()
        .to_string_lossy()
        .into_owned()
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;
    use crate::pair::rendezvous::Mem;

    #[test]
    fn codes_are_read_back_and_kept_out_of_logs() {
        let code = Code::new(|n| n != 42).unwrap();
        assert_eq!(code.nameplate, 42);
        // All numbers are taken.
        assert!(Code::new(|_| true).is_none());
        let numbers: std::collections::BTreeSet<u16> = (0..2000)
            .map(|_| Code::new(|_| false).unwrap().nameplate)
            .collect();
        assert_eq!(numbers, (10..100).collect());
        let text = code.to_string();
        assert_eq!(text.parse::<Code>().unwrap(), code);
        assert_eq!(
            text.to_uppercase()
                .replace('-', " ")
                .parse::<Code>()
                .unwrap(),
            code
        );
        assert_eq!(format!("{code:?}"), "Code(42-...)");
        for bad in [
            "",
            "42",
            "42-otter-pencil",
            "x-otter-pencil-violin",
            "42-otter-pencil-nothing",
        ] {
            assert!(bad.parse::<Code>().is_err(), "{bad}");
        }
    }

    #[test]
    fn a_code_can_say_at_which_relay_the_member_waits() {
        let code = Code::new(|_| false).unwrap();
        let relay: RelayUrl = "https://mylla.myllra.io".parse().unwrap();
        let shown = Shown {
            code,
            relay: Some(relay),
        };
        let text = shown.to_string();
        assert_eq!(text, format!("{code}@mylla.myllra.io"));
        for typed in [
            text.clone(),
            text.replace('-', " "),
            format!(" {code} @ mylla.myllra.io\n"),
        ] {
            assert_eq!(typed.parse::<Shown>().unwrap(), shown, "{typed}");
        }
        let alone: Shown = code.to_string().parse().unwrap();
        assert_eq!((alone.code, alone.relay), (code, None));
        for bad in [
            format!("{code}@"),
            format!("{code}@a b"),
            "@mylla.myllra.io".into(),
        ] {
            assert!(bad.parse::<Shown>().is_err(), "{bad}");
        }
    }

    /// The relay follows the answer, where a version that does not know it does not look, and one
    /// that does finds nothing from a version that does not send it.
    #[tokio::test]
    async fn the_relay_comes_with_the_answer_and_older_versions_get_by_without() {
        let code = Code::new(|_| false).unwrap();
        let (member, new, _) = pair(code, code).await;
        let (mut member, mut new) = (member.unwrap(), new.unwrap());
        let answer = Answer::Refused("no".into());
        let relay = Server {
            url: "https://mylla.myllra.io".parse().unwrap(),
            token: Some("secret".into()),
        };
        member.send_answer(&answer, Some(&relay)).await.unwrap();
        assert_eq!(
            new.recv_answer().await.unwrap(),
            (answer.clone(), Some(relay.clone()))
        );
        member.send_answer(&answer, None).await.unwrap();
        assert_eq!(new.recv_answer().await.unwrap(), (answer.clone(), None));
        member.send(&answer).await.unwrap();
        assert_eq!(new.recv_answer().await.unwrap(), (answer.clone(), None));
        member.send_answer(&answer, Some(&relay)).await.unwrap();
        assert_eq!(new.recv::<Answer>().await.unwrap(), answer);
    }

    #[test]
    fn three_wrong_tries_pause_pairing() {
        let mut limiter = Limiter::default();
        let start = Instant::now();
        limiter.wrong_try(start);
        limiter.wrong_try(start + PAUSE);
        // The first is too old to count.
        limiter.wrong_try(start + PAUSE + Duration::from_secs(1));
        assert!(
            limiter
                .check(start + PAUSE + Duration::from_secs(2))
                .is_ok()
        );
        let later = start + PAUSE + Duration::from_secs(3);
        limiter.wrong_try(later);
        assert_eq!(limiter.check(later), Err(PAUSE));
        assert!(limiter.check(later + PAUSE).is_ok());
    }

    type Paired = (
        Result<Session, PairError>,
        Result<Session, PairError>,
        usize,
    );

    async fn pair(member_code: Code, new_code: Code) -> Paired {
        let mem = Mem::default();
        let tries = Arc::new(AtomicUsize::new(0));
        let member = {
            let (mem, tries) = (mem.clone(), tries.clone());
            tokio::spawn(async move {
                as_member(&mem, &member_code, || {
                    tries.fetch_add(1, Ordering::SeqCst);
                })
                .await
            })
        };
        // The member is at the rendezvous first.
        let new = loop {
            match as_new(&mem, &new_code).await {
                Err(PairError::Meet(MeetError::Nobody)) => tokio::task::yield_now().await,
                new => break new,
            }
        };
        let member = member.await.unwrap();
        (member, new, tries.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn the_right_code_gives_both_sides_one_key() {
        let code = Code::new(|_| false).unwrap();
        let (member, new, tries) = pair(code, code).await;
        let (mut member, mut new) = (member.unwrap(), new.unwrap());
        assert_eq!(tries, 1);
        assert_eq!(member.id, new.id);
        let key = DeviceKey::from_bytes(&[7; 32]);
        let joining = Joining {
            genesis: Genesis {
                v: Genesis::VERSION,
                owner: DeviceKey::from_bytes(&[8; 32]).id(),
                name: "notes".into(),
                nonce: [0; 16],
            },
            role: Role::Writer,
            by: DeviceKey::from_bytes(&[9; 32]).id(),
        };
        let hello = Hello::new(&key, &new, &joining, "alice-codex", "alice", "laptop\n");
        assert_eq!(hello.name, "laptop");
        new.send(&hello).await.unwrap();
        let got: Hello = member.recv().await.unwrap();
        assert!(got.holds(&member, &joining));
        // Its claim is for that folder, that role and that member only.
        let mut elsewhere = joining.clone();
        elsewhere.genesis.nonce = [4; 16];
        assert!(!got.holds(&member, &elsewhere));
        let mut reader = joining.clone();
        reader.role = Role::Reader(None);
        assert!(!got.holds(&member, &reader));
        let mut other = joining.clone();
        other.by = DeviceKey::from_bytes(&[8; 32]).id();
        assert!(!got.holds(&member, &other));
        member.send(&Answer::Refused("no".into())).await.unwrap();
        assert_eq!(
            new.recv::<Answer>().await.unwrap(),
            Answer::Refused("no".into())
        );

        // Signed for another session, or with other names, it does not hold.
        let (other, _, _) = pair(code, code).await;
        assert!(!got.holds(&other.unwrap(), &joining));
        let mut renamed = got.clone();
        renamed.person = "bob".into();
        assert!(!renamed.holds(&member, &joining));
    }

    #[tokio::test]
    async fn a_wrong_code_fails_on_both_sides_and_uses_the_code_up() {
        let code = Code::new(|n| n != 50).unwrap();
        let mut wrong = code;
        wrong.words[2] = wrong.words[2].wrapping_add(1);
        let (member, new, tries) = pair(code, wrong).await;
        assert!(
            matches!(member, Err(PairError::WrongCode)),
            "{:?}",
            member.err()
        );
        assert!(matches!(new, Err(PairError::WrongCode)), "{:?}", new.err());
        assert_eq!(tries, 1);
    }

    #[tokio::test]
    async fn a_sealed_message_that_was_changed_is_refused() {
        let code = Code::new(|_| false).unwrap();
        let mem = Mem::default();
        let member = {
            let mem = mem.clone();
            tokio::spawn(async move { as_member(&mem, &code, || {}).await })
        };
        tokio::task::yield_now().await;
        let mut new = as_new(&mem, &code).await.unwrap();
        let mut member = member.await.unwrap().unwrap();
        // Sealed under the key of the other direction, as a replay of our own message would be.
        let mut bytes = postcard::to_stdvec(&Answer::Refused("x".into())).unwrap();
        new.receiving
            .seal_in_place_append_tag(nonce(0), Aad::empty(), &mut bytes)
            .unwrap();
        new.pipe.send(bytes).await.unwrap();
        assert!(matches!(
            member.recv::<Answer>().await,
            Err(PairError::Damaged)
        ));
    }
}
