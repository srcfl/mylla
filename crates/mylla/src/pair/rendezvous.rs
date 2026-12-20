//! Where two devices meet to pair: a place that passes messages between exactly two sides, and
//! knows only the number of the code. Nothing it carries is secret before the PAKE, and after it
//! everything is sealed, so it needs no trust. It can be a Myllra channel or anything else that
//! carries messages (decision D17).

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use async_trait::async_trait;
use data_encoding::{BASE32_NOPAD, HEXLOWER};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use rand::random;
use tokio::{
    sync::mpsc,
    time::{Instant, sleep},
};
use tracing::debug;

use crate::myllra::{Identity, MsgId, Myllra, MyllraError};

/// The longest message that a pipe carries.
pub const MAX_MESSAGE: usize = 256 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum MeetError {
    #[error("nobody waits with this code; check the number, or ask for a new code")]
    Nobody,
    #[error("someone else is pairing with this code already")]
    Taken,
    #[error("the other side has gone")]
    Gone,
    #[error("a message is too long")]
    TooLong,
    #[error("cannot pass messages through Myllra: {0}")]
    Myllra(#[from] MyllraError),
    #[error("cannot pair on the local network: {0}")]
    Lan(String),
    #[error("cannot pair through the server: {0}")]
    Relay(String),
    #[error("the connection to the other side failed: {0}")]
    Connection(String),
}

/// Which side of a pairing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    /// The device that is a member already and shows the code.
    Member,
    /// The device that types the code.
    New,
}

/// Two-way, in order, between the two sides of one pairing.
#[async_trait]
pub trait Pipe: Send {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), MeetError>;
    /// The next message from the other side. Waits for as long as it takes: the caller sets the
    /// time limits.
    async fn recv(&mut self) -> Result<Vec<u8>, MeetError>;
    /// Where the two sides met, as it is shown.
    fn via(&self) -> String;
}

#[async_trait]
pub trait Rendezvous: Send + Sync + 'static {
    /// Meets the other side of the code with this number. The member comes first.
    async fn meet(&self, nameplate: u16, side: Side) -> Result<Box<dyn Pipe>, MeetError>;

    /// The new device's way to the place with index `at`, of those that this stands for, in the
    /// order in which they are tried. `None` past the last. Most are one place.
    async fn meet_new(
        &self,
        at: usize,
        nameplate: u16,
    ) -> Option<Result<Box<dyn Pipe>, MeetError>> {
        match at {
            0 => Some(self.meet(nameplate, Side::New).await),
            _ => None,
        }
    }
}

/// How long the new device looks for the member in memory.
const MEM_LOOK: Duration = Duration::from_secs(5);

/// In memory, for tests: both sides in one process.
#[derive(Clone, Default)]
pub struct Mem(Arc<Mutex<HashMap<u16, MemSlot>>>);

/// The new device's end of the pipe, until a new device takes it. Then only the two sides hold
/// the pipe, so that each notices when the other has gone.
struct MemSlot(Option<MemPipe>);

struct MemPipe {
    to: mpsc::UnboundedSender<Vec<u8>>,
    from: mpsc::UnboundedReceiver<Vec<u8>>,
}

#[async_trait]
impl Pipe for MemPipe {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), MeetError> {
        if message.len() > MAX_MESSAGE {
            return Err(MeetError::TooLong);
        }
        self.to.send(message).map_err(|_| MeetError::Gone)
    }

    async fn recv(&mut self) -> Result<Vec<u8>, MeetError> {
        self.from.recv().await.ok_or(MeetError::Gone)
    }

    fn via(&self) -> String {
        "memory".into()
    }
}

#[async_trait]
impl Rendezvous for Mem {
    async fn meet(&self, nameplate: u16, side: Side) -> Result<Box<dyn Pipe>, MeetError> {
        let slots = || self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match side {
            Side::Member => {
                let (to_member, member_inbox) = mpsc::unbounded_channel();
                let (to_new, new_inbox) = mpsc::unbounded_channel();
                let member = MemPipe {
                    to: to_new,
                    from: member_inbox,
                };
                let new = MemPipe {
                    to: to_member,
                    from: new_inbox,
                };
                slots().insert(nameplate, MemSlot(Some(new)));
                Ok(Box::new(member))
            }
            // As on a network, the new device looks for a while: the member may begin to wait
            // only after it has given the code.
            Side::New => {
                let start = Instant::now();
                loop {
                    let found = slots().get_mut(&nameplate).map(|slot| slot.0.take());
                    match found {
                        // The member has gone: the code ran out.
                        Some(Some(new)) if new.to.is_closed() => return Err(MeetError::Nobody),
                        Some(Some(new)) => return Ok(Box::new(new)),
                        Some(None) => return Err(MeetError::Taken),
                        None if start.elapsed() >= MEM_LOOK => return Err(MeetError::Nobody),
                        None => sleep(Duration::from_millis(10)).await,
                    }
                }
            }
        }
    }
}

/// Messages in a Myllra channel, such as the person's own `own-<handle>`. Each message is one or
/// more posts:
///
/// ~~~text
/// mylla:pair v=1 n=<nameplate> open
/// mylla:pair v=1 n=<nameplate> s=<session> from=m|n i=<message> part=<j>/<k> <base32>
/// ~~~
///
/// The member posts `open` before it shows the code, and reads only what comes after it. The new
/// device picks a session of its own, and the member takes the first session that speaks: anyone
/// who can post in the channel can try a code, but each try uses it up. Each side then hears only
/// the agent that posted the first message it took, and takes the first whole message with each
/// number, so that two members who offered the same number cannot mix their messages.
///
/// The data is lowercase base32, as in tickets: a post in base64url could look like a token, such
/// as `ghp_` and 16 letters, and Myllra refuses posts with secrets in them.
pub struct Channel {
    myllra: Arc<dyn Myllra>,
    channel: String,
    /// The shortest wait between two reads of the channel. It grows while nothing comes.
    poll: Duration,
}

/// The most bytes in one post, so that it stays under Myllra's limit in base32.
const PART: usize = 8 * 1024;
const MAX_PARTS: usize = MAX_MESSAGE / PART;
/// How many messages past the next one are held, while they come out of order (decision D13).
const AHEAD: u64 = 4;
const PREFIX: &str = "mylla:pair v=1";
/// The longest wait between two reads of the channel.
const MAX_POLL: Duration = Duration::from_secs(2);

impl Channel {
    pub fn new(myllra: Arc<dyn Myllra>, channel: String, poll: Duration) -> Self {
        Self {
            myllra,
            channel,
            poll,
        }
    }
}

#[async_trait]
impl Rendezvous for Channel {
    async fn meet(&self, nameplate: u16, side: Side) -> Result<Box<dyn Pipe>, MeetError> {
        let mut pipe = ChannelPipe {
            myllra: self.myllra.clone(),
            channel: self.channel.clone(),
            poll: self.poll,
            nameplate,
            side,
            session: None,
            peer: None,
            cursor: None,
            sent: 0,
            received: 0,
            parts: BTreeMap::new(),
            ready: BTreeMap::new(),
        };
        match side {
            Side::Member => {
                let text = format!("{PREFIX} n={nameplate} open");
                let nonce = HEXLOWER.encode(&random::<[u8; 8]>());
                let id = self
                    .myllra
                    .post(&self.channel, &text, &format!("mylla-pair-open-{nonce}"))
                    .await?;
                pipe.cursor = Some(id);
            }
            Side::New => pipe.session = Some(HEXLOWER.encode(&random::<[u8; 8]>())),
        }
        Ok(Box::new(pipe))
    }
}

struct ChannelPipe {
    myllra: Arc<dyn Myllra>,
    channel: String,
    poll: Duration,
    nameplate: u16,
    side: Side,
    /// The new device's session. The member learns it from the first message.
    session: Option<String>,
    /// Who posted the first message from the other side that we took.
    peer: Option<Option<Identity>>,
    /// The last message read, or our own first post.
    cursor: Option<MsgId>,
    sent: u64,
    received: u64,
    /// Parts of messages that have not all come, by message.
    parts: BTreeMap<u64, BTreeMap<usize, Vec<u8>>>,
    ready: BTreeMap<u64, Vec<u8>>,
}

struct Post {
    session: String,
    from: Side,
    message: u64,
    part: usize,
    parts: usize,
    data: Vec<u8>,
}

fn read_post(text: &str, nameplate: u16) -> Option<Post> {
    let rest = text.strip_prefix(PREFIX)?.strip_prefix(' ')?;
    let mut words = rest.split(' ');
    let mut field = |name: &str| words.next()?.strip_prefix(name)?.strip_prefix('=');
    (field("n")?.parse::<u16>().ok()? == nameplate).then_some(())?;
    let session = field("s")?.to_owned();
    let from = match field("from")? {
        "m" => Side::Member,
        "n" => Side::New,
        _ => return None,
    };
    let message = field("i")?.parse().ok()?;
    let (part, parts) = field("part")?.split_once('/')?;
    let (part, parts): (usize, usize) = (part.parse().ok()?, parts.parse().ok()?);
    let data = words.next()?;
    // Lowercase only, so that a message has one text.
    if data.bytes().any(|b| b.is_ascii_uppercase()) {
        return None;
    }
    let data = BASE32_NOPAD
        .decode(data.to_ascii_uppercase().as_bytes())
        .ok()?;
    let fits = session.len() == 16 && part < parts && parts <= MAX_PARTS && words.next().is_none();
    fits.then_some(Post {
        session,
        from,
        message,
        part,
        parts,
        data,
    })
}

#[async_trait]
impl Pipe for ChannelPipe {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), MeetError> {
        if message.len() > MAX_MESSAGE {
            return Err(MeetError::TooLong);
        }
        // The member speaks only once it knows the new device's session.
        let session = self.session.clone().ok_or(MeetError::Nobody)?;
        let from = match self.side {
            Side::Member => "m",
            Side::New => "n",
        };
        let chunks: Vec<&[u8]> = match message.is_empty() {
            true => vec![&[]],
            false => message.chunks(PART).collect(),
        };
        let n = self.nameplate;
        // The message has its place even if a post fails: one that Myllra took may be read, and the
        // next message must not have its client ids, which Myllra would take for a retry of it.
        let i = self.sent;
        self.sent += 1;
        for (j, chunk) in chunks.iter().enumerate() {
            let text = format!(
                "{PREFIX} n={n} s={session} from={from} i={i} part={j}/{} {}",
                chunks.len(),
                BASE32_NOPAD.encode(chunk).to_ascii_lowercase()
            );
            let client_id = format!("mylla-pair-{n}-{session}-{from}-{i}-{j}");
            let id = self.myllra.post(&self.channel, &text, &client_id).await?;
            // The new device reads only what comes after its first post.
            if self.cursor.is_none() {
                self.cursor = Some(id);
            }
        }
        Ok(())
    }

    async fn recv(&mut self) -> Result<Vec<u8>, MeetError> {
        let mut wait = self.poll;
        loop {
            if let Some(message) = self.ready.remove(&self.received) {
                self.received += 1;
                return Ok(message);
            }
            let start = Instant::now();
            let messages = self.myllra.read(&self.channel, self.cursor).await?;
            let mut any = false;
            for message in messages {
                self.cursor = Some(message.id);
                let Some(post) = read_post(&message.text, self.nameplate) else {
                    continue;
                };
                let ahead = self.received + AHEAD;
                let is_old = post.message < self.received || self.ready.contains_key(&post.message);
                if post.from == self.side || is_old || post.message > ahead {
                    continue;
                }
                match &self.session {
                    Some(session) if *session != post.session => continue,
                    Some(_) => {}
                    // The first session that speaks is the one.
                    None => self.session = Some(post.session.clone()),
                }
                match &self.peer {
                    Some(peer) if *peer != message.author => continue,
                    Some(_) => {}
                    None => self.peer = Some(message.author.clone()),
                }
                any = true;
                let parts = self.parts.entry(post.message).or_default();
                parts.insert(post.part, post.data);
                if parts.len() == post.parts {
                    let parts = self.parts.remove(&post.message).unwrap_or_default();
                    if parts.keys().copied().eq(0..post.parts) {
                        self.ready
                            .insert(post.message, parts.into_values().flatten().collect());
                    }
                }
            }
            if self.ready.contains_key(&self.received) {
                continue;
            }
            wait = match any {
                true => self.poll,
                false => (wait * 2).min(MAX_POLL.max(self.poll)),
            };
            sleep(wait.saturating_sub(start.elapsed())).await;
        }
    }

    fn via(&self) -> String {
        format!("the Myllra channel {}", self.channel)
    }
}

/// Several places to meet, in the order in which they are tried (PLAN 6.1). The member waits at
/// all of them, and the first try that comes, at any of them, is the one: a code still has one
/// try. The new device goes to them in order, and to the next one if nobody waits with its number
/// at one, or if its try there fails, as when someone else on the network has the same number
/// ([`as_new`](super::as_new)). So where two devices could meet at either, they meet at the first.
pub struct Either(pub Vec<Arc<dyn Rendezvous>>);

#[async_trait]
impl Rendezvous for Either {
    async fn meet(&self, nameplate: u16, side: Side) -> Result<Box<dyn Pipe>, MeetError> {
        let mut pipes = Vec::new();
        let mut error = None;
        for rendezvous in &self.0 {
            match rendezvous.meet(nameplate, side).await {
                Ok(pipe) if side == Side::New => return Ok(pipe),
                Ok(pipe) => pipes.push(pipe),
                Err(failed) => {
                    debug!(error = %failed, "cannot meet there; trying the next place");
                    // That nobody waits says less than why a place could not be used.
                    if !matches!(failed, MeetError::Nobody) || error.is_none() {
                        error = Some(failed);
                    }
                }
            }
        }
        first_of(pipes).ok_or(error.unwrap_or(MeetError::Nobody))
    }

    async fn meet_new(
        &self,
        at: usize,
        nameplate: u16,
    ) -> Option<Result<Box<dyn Pipe>, MeetError>> {
        Some(self.0.get(at)?.meet(nameplate, Side::New).await)
    }
}

/// The member's side at all of these places. `None` if there are none.
pub fn first_of(mut pipes: Vec<Box<dyn Pipe>>) -> Option<Box<dyn Pipe>> {
    match pipes.len() {
        0 => None,
        1 => pipes.pop(),
        _ => Some(Box::new(FirstOf::new(pipes))),
    }
}

type First = BoxFuture<'static, (Box<dyn Pipe>, Result<Vec<u8>, MeetError>)>;

/// The member's side at several places, until the first try comes at one of them. The others are
/// dropped then, and stop waiting. One that fails before leaves the others waiting as they were,
/// also in the middle of a message.
struct FirstOf {
    waiting: FuturesUnordered<First>,
    chosen: Option<Box<dyn Pipe>>,
}

impl FirstOf {
    fn new(pipes: Vec<Box<dyn Pipe>>) -> Self {
        let first = |mut pipe: Box<dyn Pipe>| -> First {
            Box::pin(async move {
                let first = pipe.recv().await;
                (pipe, first)
            })
        };
        Self {
            waiting: pipes.into_iter().map(first).collect(),
            chosen: None,
        }
    }
}

#[async_trait]
impl Pipe for FirstOf {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), MeetError> {
        // The member speaks only once a try has come.
        let chosen = self.chosen.as_mut().ok_or(MeetError::Nobody)?;
        chosen.send(message).await
    }

    async fn recv(&mut self) -> Result<Vec<u8>, MeetError> {
        if let Some(chosen) = &mut self.chosen {
            return chosen.recv().await;
        }
        while let Some((pipe, first)) = self.waiting.next().await {
            match first {
                Ok(message) => {
                    self.waiting = FuturesUnordered::new();
                    self.chosen = Some(pipe);
                    return Ok(message);
                }
                Err(error) if self.waiting.is_empty() => return Err(error),
                Err(error) => debug!(%error, "one place to meet failed"),
            }
        }
        Err(MeetError::Gone)
    }

    fn via(&self) -> String {
        let chosen = self.chosen.as_ref().map(|pipe| pipe.via());
        chosen.unwrap_or_else(|| "nowhere yet".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::myllra::{Identity, Local};

    fn local(dir: &std::path::Path, agent: &str) -> Arc<dyn Myllra> {
        let me = Identity {
            agent: agent.into(),
            person: "alice".into(),
        };
        Arc::new(Local::new(dir, me).unwrap())
    }

    async fn talk(member: &mut dyn Pipe, new: &mut dyn Pipe) {
        new.send(b"first".to_vec()).await.unwrap();
        assert_eq!(member.recv().await.unwrap(), b"first");
        let long: Vec<u8> = (0..40_000u32).map(|n| n as u8).collect();
        member.send(long.clone()).await.unwrap();
        member.send(Vec::new()).await.unwrap();
        assert_eq!(new.recv().await.unwrap(), long);
        assert_eq!(new.recv().await.unwrap(), b"");
    }

    #[tokio::test]
    async fn two_sides_meet_in_memory() {
        let mem = Mem::default();
        assert!(matches!(
            mem.meet(5, Side::New).await.err(),
            Some(MeetError::Nobody)
        ));
        let mut member = mem.meet(5, Side::Member).await.unwrap();
        let mut new = mem.meet(5, Side::New).await.unwrap();
        assert!(matches!(
            mem.meet(5, Side::New).await.err(),
            Some(MeetError::Taken)
        ));
        talk(&mut *member, &mut *new).await;
        // Each side notices when the other has gone.
        drop(new);
        assert!(matches!(member.recv().await, Err(MeetError::Gone)));
    }

    /// A place whose first message is lost if the wait for it is cut short, as with a connection
    /// in the middle of its first message.
    struct Fragile(Option<tokio::sync::oneshot::Receiver<Vec<u8>>>);

    #[async_trait]
    impl Pipe for Fragile {
        async fn send(&mut self, _: Vec<u8>) -> Result<(), MeetError> {
            Ok(())
        }

        async fn recv(&mut self) -> Result<Vec<u8>, MeetError> {
            let coming = self.0.take().ok_or(MeetError::Gone)?;
            coming.await.map_err(|_| MeetError::Gone)
        }

        fn via(&self) -> String {
            "fragile".into()
        }
    }

    /// A place that fails soon, as a channel whose server is down.
    struct Failing;

    #[async_trait]
    impl Pipe for Failing {
        async fn send(&mut self, _: Vec<u8>) -> Result<(), MeetError> {
            Ok(())
        }

        async fn recv(&mut self) -> Result<Vec<u8>, MeetError> {
            sleep(Duration::from_millis(10)).await;
            Err(MeetError::Lan("down".into()))
        }

        fn via(&self) -> String {
            "failing".into()
        }
    }

    /// The new device can come before the member, who begins to wait only after it has given the
    /// code. In memory too, it then looks for a while, as it would on a network.
    #[tokio::test]
    async fn the_new_device_can_come_before_the_member() {
        let mem = Mem::default();
        let new = tokio::spawn({
            let mem = mem.clone();
            async move { mem.meet(7, Side::New).await }
        });
        sleep(Duration::from_millis(100)).await;
        let mut member = mem.meet(7, Side::Member).await.unwrap();
        let mut new = new.await.unwrap().unwrap();
        new.send(b"hello".to_vec()).await.unwrap();
        assert_eq!(member.recv().await.unwrap(), b"hello");
        // The code is used up.
        assert!(matches!(
            mem.meet(7, Side::New).await,
            Err(MeetError::Taken)
        ));
    }

    /// The member waits at two places, and one fails while a try is on its way at the other: the
    /// try still comes.
    #[tokio::test]
    async fn a_place_that_fails_leaves_the_others_waiting() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut both = FirstOf::new(vec![Box::new(Fragile(Some(rx))), Box::new(Failing)]);
        tokio::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            tx.send(b"try".to_vec())
        });
        assert_eq!(both.recv().await.unwrap(), b"try");
        assert_eq!(both.via(), "fragile");
        let mut none = FirstOf::new(vec![Box::new(Failing), Box::new(Failing)]);
        assert!(matches!(none.recv().await, Err(MeetError::Lan(_))));
    }

    /// Someone at the first place has a code with the same number. The new device's try fails
    /// there, and it goes on to the next place, where the member waits.
    #[tokio::test]
    async fn after_a_failed_try_the_new_device_goes_on() {
        use crate::pair::{Code, PairError, as_member, as_new};
        let (first, next) = (Mem::default(), Mem::default());
        let code = Code::new(|_| false).unwrap();
        let mut other = code;
        other.words[0] = other.words[0].wrapping_add(1);
        let stranger = {
            let first = first.clone();
            tokio::spawn(async move { as_member(&first, &other, || {}).await })
        };
        let member = {
            let next = next.clone();
            tokio::spawn(async move { as_member(&next, &code, || {}).await })
        };
        sleep(Duration::from_millis(20)).await;
        let both = Either(vec![Arc::new(first), Arc::new(next)]);
        let new = as_new(&both, &code).await.unwrap();
        assert_eq!(member.await.unwrap().unwrap().id, new.id);
        assert!(matches!(stranger.await.unwrap(), Err(PairError::WrongCode)));
        // Both codes are used up.
        assert!(as_new(&both, &code).await.is_err());
    }

    /// Someone at the first place with the new device's number hangs up after its first message,
    /// or answers with what is not part of pairing. Neither stops the new device: it goes on to
    /// the next place, where the member waits (OPEN-QUESTIONS Q8).
    #[tokio::test]
    async fn a_place_that_hangs_up_or_answers_nonsense_is_passed_by() {
        use crate::pair::{Code, as_member, as_new};
        for nonsense in [false, true] {
            let (first, next) = (Mem::default(), Mem::default());
            let code = Code::new(|_| false).unwrap();
            let stranger = {
                let first = first.clone();
                tokio::spawn(async move {
                    let mut pipe = first.meet(code.nameplate, Side::Member).await.unwrap();
                    pipe.recv().await.unwrap();
                    if nonsense {
                        pipe.send(b"not a PAKE message".to_vec()).await.unwrap();
                        // Kept open, so that only the message says what is wrong.
                        sleep(Duration::from_secs(5)).await;
                    }
                })
            };
            let member = {
                let next = next.clone();
                tokio::spawn(async move { as_member(&next, &code, || {}).await })
            };
            sleep(Duration::from_millis(20)).await;
            let both = Either(vec![Arc::new(first), Arc::new(next)]);
            let new = as_new(&both, &code).await.unwrap();
            assert_eq!(member.await.unwrap().unwrap().id, new.id, "{nonsense}");
            stranger.abort();
        }
    }

    /// Someone at the first place with the new device's number answers its first message as a
    /// member would, with a code of its own, or not at all, and then holds the place open and says
    /// nothing, as anyone on the local network can. The new device gives up on that place in time
    /// and goes on to the next, where the member waits (OPEN-QUESTIONS Q8).
    #[tokio::test(start_paused = true)]
    async fn a_place_that_goes_silent_is_passed_by() {
        use spake2::{Ed25519Group, Identity, Password, Spake2};

        use crate::pair::{Code, as_member, as_new};
        for answers in [true, false] {
            let (first, next) = (Mem::default(), Mem::default());
            let code = Code::new(|_| false).unwrap();
            let stranger = {
                let first = first.clone();
                tokio::spawn(async move {
                    let mut pipe = first.meet(code.nameplate, Side::Member).await.unwrap();
                    pipe.recv().await.unwrap();
                    if answers {
                        let (password, side) =
                            (Password::new(b"another code"), Identity::new(b"x"));
                        let (_, ours) = Spake2::<Ed25519Group>::start_a(&password, &side, &side);
                        pipe.send(ours).await.unwrap();
                    }
                    sleep(Duration::from_secs(3600)).await;
                })
            };
            let member = {
                let next = next.clone();
                tokio::spawn(async move { as_member(&next, &code, || {}).await })
            };
            sleep(Duration::from_millis(20)).await;
            let both = Either(vec![Arc::new(first), Arc::new(next)]);
            let new = tokio::time::timeout(Duration::from_secs(120), as_new(&both, &code)).await;
            let new = new.expect("the new device still waits at the silent place");
            assert_eq!(
                member.await.unwrap().unwrap().id,
                new.unwrap().id,
                "{answers}"
            );
            stranger.abort();
        }
    }

    #[tokio::test]
    async fn two_sides_meet_in_a_channel_and_strangers_are_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let poll = Duration::from_millis(10);
        let a = Channel::new(local(dir.path(), "alice-claude"), "own-alice".into(), poll);
        let b = Channel::new(local(dir.path(), "alice-codex"), "own-alice".into(), poll);
        // Something from before the code is not read.
        let old = a.myllra.post(
            "own-alice",
            "mylla:pair v=1 n=7 s=0000000000000000 from=n i=0 part=0/1 b2xk",
            "old",
        );
        old.await.unwrap();
        let mut member = a.meet(7, Side::Member).await.unwrap();
        let mut new = b.meet(7, Side::New).await.unwrap();
        // Another code's messages, and noise.
        b.myllra
            .post(
                "own-alice",
                "mylla:pair v=1 n=8 s=1111111111111111 from=n i=0 part=0/1 eA",
                "x",
            )
            .await
            .unwrap();
        b.myllra.post("own-alice", "hello", "y").await.unwrap();
        talk(&mut *member, &mut *new).await;
        // A second new device with the same code is not heard.
        let mut other = b.meet(7, Side::New).await.unwrap();
        other.send(b"me too".to_vec()).await.unwrap();
        new.send(b"second".to_vec()).await.unwrap();
        assert_eq!(member.recv().await.unwrap(), b"second");
    }

    /// Two members of one person that offered the same number both answer the new device. It
    /// hears only the first, also for later messages, and never a mix of the two.
    #[tokio::test]
    async fn a_second_member_with_the_same_number_is_not_heard() {
        let dir = tempfile::tempdir().unwrap();
        let poll = Duration::from_millis(10);
        let one = Channel::new(local(dir.path(), "alice-claude"), "own-alice".into(), poll);
        let two = Channel::new(local(dir.path(), "alice-cursor"), "own-alice".into(), poll);
        let new = Channel::new(local(dir.path(), "alice-codex"), "own-alice".into(), poll);
        let mut first = one.meet(9, Side::Member).await.unwrap();
        let mut second = two.meet(9, Side::Member).await.unwrap();
        let mut device = new.meet(9, Side::New).await.unwrap();
        device.send(b"pake".to_vec()).await.unwrap();
        assert_eq!(first.recv().await.unwrap(), b"pake");
        assert_eq!(second.recv().await.unwrap(), b"pake");
        first.send(b"from one".to_vec()).await.unwrap();
        second.send(b"from two".to_vec()).await.unwrap();
        second.send(b"two again".to_vec()).await.unwrap();
        first.send(b"one again".to_vec()).await.unwrap();
        assert_eq!(device.recv().await.unwrap(), b"from one");
        assert_eq!(device.recv().await.unwrap(), b"one again");
    }

    /// A sealed message is random bytes. In base64url, some of them read as a token, such as
    /// `ghp_` and 16 more letters, and Myllra refuses such a post; base32 never does.
    #[tokio::test]
    async fn a_post_never_looks_like_a_secret() {
        use data_encoding::BASE64URL_NOPAD;
        let dir = tempfile::tempdir().unwrap();
        let poll = Duration::from_millis(10);
        let a = Channel::new(local(dir.path(), "alice-claude"), "own-alice".into(), poll);
        let b = Channel::new(local(dir.path(), "alice-codex"), "own-alice".into(), poll);
        let mut member = a.meet(11, Side::Member).await.unwrap();
        let mut new = b.meet(11, Side::New).await.unwrap();
        let shaped = BASE64URL_NOPAD.decode(b"ghp_AAAAAAAAAAAAAAAAAAAA").unwrap();
        let as_before = format!(" {}", BASE64URL_NOPAD.encode(&shaped));
        assert!(crate::secret::first_shape(&as_before).is_some());
        new.send(shaped.clone()).await.unwrap();
        assert_eq!(member.recv().await.unwrap(), shaped);
    }
}
