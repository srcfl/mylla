//! Pairing on the daemon (docs/PASSKEYS.md): a member offers a code for a folder, the new device
//! accepts it, and the member's human says yes and, with a passkey, vouches for the device.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use data_encoding::HEXLOWER;
use futures_util::future::join;
use mylla_core::{
    id::FolderId,
    member::{Member, Role},
};
use rand::random;
use tokio::{
    select,
    sync::{oneshot, watch},
    time::{Instant, timeout, timeout_at},
};
use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};
use tracing::{debug, info, warn};

use super::{
    ApiError, Daemon, Open,
    keys::now_ms,
    lock,
    records::{Source, known_otherwise},
};
use crate::{
    api::types::{PairAcceptReply, PairOfferReply, PairState},
    config::{Server, relay_name},
    identity::cert::{DeviceCert, VERSION as CERT_VERSION, fingerprint},
    invite::Invitation,
    myllra::record::is_handle,
    pair::{
        ANSWER, ANSWER_WAY, Answer, Code, Hello, JOINED, Join, Joined, Joining, Limiter, PairError,
        REPLY, Session, Shown, as_member_at, as_new,
        lan::{self, Lan},
        machine_name,
        relay::AtRelay,
        rendezvous::{Channel, Either, MeetError, Pipe, Rendezvous, Side, first_of},
    },
    ticket::Ticket,
};

/// How often the channel is read while two devices pair.
const PAIR_POLL: Duration = Duration::from_millis(250);
/// How long the new device looks on the local network before it goes to the channel.
const LAN_LOOK: Duration = Duration::from_secs(3);
/// How many more numbers the member tries while other devices of ours wait with the same one at the
/// relay.
const RELAY_TRIES: usize = 5;
/// How long a call waits for the next step of a pairing.
const NEXT: Duration = Duration::from_secs(25);
/// The most pairings that a daemon keeps at once, also those that ended a moment ago (decision
/// D13).
const MAX_OFFERS: usize = 16;
/// The most characters of what the other side says that are shown.
const MAX_SAID: usize = 200;

#[derive(Default)]
pub(super) struct Pairing {
    offers: Mutex<BTreeMap<String, Arc<Offer>>>,
    limiter: Mutex<Limiter>,
}

struct Offer {
    nameplate: u16,
    state: watch::Sender<PairState>,
    answer: Mutex<Option<oneshot::Sender<bool>>>,
}

impl From<PairError> for ApiError {
    fn from(error: PairError) -> Self {
        let code = match &error {
            PairError::NotACode => "invalid",
            PairError::Refused(_) => "forbidden",
            _ => "pair_failed",
        };
        Self::new(code, error.to_string())
    }
}

/// What the other side says, as it is shown: escaped, and no longer than a line or two (decision
/// D13).
fn said(why: &str) -> String {
    let short: String = why.chars().take(MAX_SAID).collect();
    crate::text::shown(&short).into_owned()
}

/// Tells the new device why it may not join, and stops.
async fn refuse(session: &mut Session, why: &str) -> Result<(), PairError> {
    let _ = session.send(&Answer::Refused(why.into())).await;
    Err(PairError::Refused(why.into()))
}

fn step(state: &watch::Sender<PairState>, change: impl FnOnce(&mut PairState)) {
    state.send_modify(|now| {
        change(now);
        now.step += 1;
    });
}

/// What the new device tells the member when it stops before it joined.
const STOPPED: &str = "the device stopped before it joined";
/// How long the new device tries to tell the member whether it joined.
const TELL: Duration = Duration::from_secs(20);

/// What the new device owes the member once it has said who it is: whether it joined. If the
/// pairing ends before it says so, as when the caller goes away (Ctrl-C) or the daemon stops, a
/// task says that it did not, so that the member binds nothing. In a Myllra channel nothing else
/// would tell the member that this side has gone (docs/PASSKEYS.md). Until then, the daemon waits
/// for it when it stops.
struct Owed {
    session: Option<Session>,
    tasks: TaskTracker,
    _running: TaskTrackerToken,
}

impl Owed {
    fn new(daemon: &Daemon, session: Session) -> Self {
        Self {
            session: Some(session),
            tasks: daemon.0.tasks.clone(),
            _running: daemon.0.tasks.token(),
        }
    }

    fn session(&mut self) -> &mut Session {
        self.session.as_mut().expect("held until it is said")
    }

    async fn say(mut self, joined: Joined) {
        if let Some(session) = self.session.take() {
            tell(session, joined).await;
        }
    }

    /// The member has ended the pairing: it waits for nothing.
    fn forget(mut self) {
        self.session = None;
    }
}

impl Drop for Owed {
    fn drop(&mut self) {
        if let Some(session) = self.session.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let stopped = Joined::No(STOPPED.into());
            self.tasks.spawn_on(tell(session, stopped), &runtime);
        }
    }
}

fn stopped() -> ApiError {
    ApiError::new("unavailable", "the daemon stopped")
}

async fn tell(mut session: Session, joined: Joined) {
    match timeout(TELL, session.send(&joined)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => debug!(%error, "cannot tell the member whether this device joined"),
        Err(_) => debug!("cannot tell the member in time whether this device joined"),
    }
}

/// An offer in the list, until its pairing runs. Dropped before, as when the call that offers it
/// fails or goes away while the member goes to its places, it takes the offer out again.
struct Reserved {
    daemon: Daemon,
    id: Option<String>,
}

impl Reserved {
    /// The pairing runs, and takes the offer out when it ends.
    fn keep(mut self) -> String {
        self.id.take().expect("held until it is kept")
    }
}

impl Drop for Reserved {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            lock(&self.daemon.pairing().offers).remove(&id);
        }
    }
}

/// A folder that this device is pairing into, until the pairing ends.
struct PairingInto {
    daemon: Daemon,
    folder: FolderId,
}

impl Drop for PairingInto {
    fn drop(&mut self) {
        lock(&self.daemon.0.pairing_into).remove(&self.folder);
    }
}

/// The new directory for a folder that the member named, in `parent`, as `mylla join` makes one
/// without a directory: never one that is there already, such as `.ssh`.
fn new_dir_in(parent: &Path, name: &str) -> Result<PathBuf, String> {
    let say = "say where its files go: `mylla pair <code> <dir>`";
    if name.starts_with('.') {
        return Err(format!(
            "the folder is called {}, which starts with a dot; {say}",
            crate::text::shown(name)
        ));
    }
    let dir = parent.join(name);
    if fs::symlink_metadata(&dir).is_ok() {
        return Err(format!("{} is there already; {say}", dir.display()));
    }
    Ok(dir)
}

/// Where two devices meet besides a relay of our own.
#[derive(Default)]
struct Places {
    /// The local network, or what the tests gave.
    near: Option<Arc<dyn Rendezvous>>,
    /// The person's channel in Myllra.
    channel: Option<Arc<dyn Rendezvous>>,
}

impl Places {
    /// In the order in which a new device tries them (PLAN 6.1). The channel comes last: it is
    /// slow, and nothing there says that nobody waits.
    fn in_order(self, relay: Option<AtRelay>) -> Vec<Arc<dyn Rendezvous>> {
        let relay = relay.map(|relay| Arc::new(relay) as _);
        [self.near, relay, self.channel]
            .into_iter()
            .flatten()
            .collect()
    }
}

impl Daemon {
    fn pairing(&self) -> &Pairing {
        &self.0.pairing
    }

    /// Where two devices meet besides `relay`, a relay of our own.
    fn places(&self, relay: Option<&AtRelay>) -> Result<Places, ApiError> {
        let mut places = Places::default();
        if let Some(rendezvous) = &self.0.rendezvous {
            places.near = Some(rendezvous.clone());
            return Ok(places);
        }
        let channel = self
            .0
            .myllra
            .clone()
            .zip(self.0.settings.pair_channel(&self.me().person));
        if self.0.settings.pair_lan() {
            // Not long, if another place comes after it: the member waits there too.
            let look = match channel.is_some() || relay.is_some() {
                true => LAN_LOOK,
                false => lan::LOOK,
            };
            places.near = Some(Arc::new(Lan::new(look)));
        }
        if let Some((myllra, channel)) = channel {
            places.channel = Some(Arc::new(Channel::new(myllra, channel, PAIR_POLL)));
        }
        match places.near.is_none() && places.channel.is_none() && relay.is_none() {
            true => Err(ApiError::invalid(
                "pairing with a code needs the local network (`pair_lan`), a relay of your own or \
                 a Myllra channel to meet in; give the other device a ticket instead (`mylla \
                 share`)",
            )),
            false => Ok(places),
        }
    }

    /// The member waits at all places at once, also at the relay of our own: a new device finds
    /// it at any of them, and looks on the network first. Says why it does not wait at the relay,
    /// if so. At a relay, the numbers of all our devices are one list, so another may have this
    /// number ([`MeetError::Taken`]); then the code needs another.
    async fn wait_at(
        places: &[Arc<dyn Rendezvous>],
        relay: Option<&AtRelay>,
        number: u16,
    ) -> Result<(Box<dyn Pipe>, Option<MeetError>), MeetError> {
        let near = Either(places.to_vec());
        let at_relay = async {
            match relay {
                Some(relay) => Some(relay.meet(number, Side::Member).await),
                None => None,
            }
        };
        let (near, far) = join(near.meet(number, Side::Member), at_relay).await;
        match (near, far) {
            (_, Some(Err(MeetError::Taken))) => Err(MeetError::Taken),
            (Ok(near), Some(Ok(far))) => {
                Ok((first_of(vec![near, far]).ok_or(MeetError::Nobody)?, None))
            }
            (Ok(near), Some(Err(error))) => Ok((near, Some(error))),
            (Ok(near), None) => Ok((near, None)),
            (Err(_), Some(Ok(far))) => Ok((far, None)),
            (Err(error), None) => Err(error),
            // Why the relay could not be used says more than that there was no other place.
            (Err(MeetError::Nobody), Some(Err(error))) | (Err(error), Some(Err(_))) => Err(error),
        }
    }

    /// Offers a code that lets one device join a folder.
    pub async fn pair_offer(
        &self,
        folder: Option<String>,
        reader: bool,
        no_passkey: bool,
    ) -> Result<PairOfferReply, ApiError> {
        self.need_presence("inviting a device")?;
        let relay = self.0.node.server().map(AtRelay);
        let places = self.places(relay.as_ref())?.in_order(None);
        let open = self.folder_named(folder)?;
        let me = self.device();
        let (is_writer, is_named) = open
            .folder
            .view(move |e| {
                let members = e.state().members();
                let is_named = members.get(me).is_some_and(|m| !m.person.is_empty());
                (members.is_writer(me), is_named)
            })
            .await?;
        if !is_writer {
            return Err(ApiError::new(
                "forbidden",
                "only a writer of the folder can invite",
            ));
        }
        // Its invitations count once the others know whose devices it may invite.
        if !is_named && me != open.genesis.owner {
            return Err(ApiError::new(
                "forbidden",
                "the members do not know whose device this is yet, so it cannot invite: wait \
                 until `mylla status` shows its binding in the channel",
            ));
        }
        if reader && me != open.genesis.owner {
            return Err(ApiError::new(
                "forbidden",
                "only the folder's owner can invite a reader",
            ));
        }
        if let Err(wait) = lock(&self.pairing().limiter).check(Instant::now()) {
            return Err(ApiError::new(
                "paused",
                format!(
                    "three codes were used up by wrong tries, so pairing pauses for {} more \
                     minutes",
                    wait.as_secs().div_ceil(60)
                ),
            ));
        }
        // The member waits at the places before the code is shown: a new device that comes at
        // once would not be heard in a channel, where the member reads only after its first post.
        let mut tries = 0..RELAY_TRIES;
        let (code, id, offer, answered, pipe, no_relay) = loop {
            let (code, offer, answered, reserved) = self.reserve()?;
            match Self::wait_at(&places, relay.as_ref(), code.nameplate).await {
                Ok((pipe, no_relay)) => {
                    break (code, reserved.keep(), offer, answered, pipe, no_relay);
                }
                Err(MeetError::Taken) if tries.next().is_some() => {}
                Err(error) => return Err(PairError::from(error).into()),
            }
        };
        let role = match reader {
            true => Role::Reader(None),
            false => Role::Writer,
        };
        let attest = !no_passkey && self.has_passkeys();
        let (daemon, cancel, offer_id) = (self.clone(), self.0.cancel.clone(), id.clone());
        let name = open.genesis.name.clone();
        let folder = open.id();
        self.0.tasks.spawn(async move {
            let run = daemon.run_offer(&open, &offer, pipe, code, role, attest, answered);
            let result = cancel
                .run_until_cancelled(run)
                .await
                .unwrap_or_else(|| Err(PairError::Refused("the daemon stopped".into())));
            if let Err(error) = result {
                debug!(%error, "a pairing ended");
                step(&offer.state, |state| {
                    state.state = "failed".into();
                    state.message = Some(error.to_string());
                });
            }
            // Kept a little for those who ask how it ended.
            cancel
                .run_until_cancelled(tokio::time::sleep(NEXT * 2))
                .await;
            lock(&daemon.pairing().offers).remove(&offer_id);
        });
        if let Some(error) = &no_relay {
            debug!(%error, "the member does not wait at the relay");
        }
        let shown = Shown {
            code,
            relay: relay
                .filter(|_| no_relay.is_none())
                .map(|relay| relay.0.url),
        };
        Ok(PairOfferReply {
            offer: id,
            code: shown.to_string(),
            message: no_relay.map(|error| error.to_string()),
            expires_ms: now_ms() + self.0.settings.pair_code_lasts().as_millis() as i64,
            folder: folder.to_string(),
            name,
        })
    }

    /// A new code, with a number of its own, and its offer in the list.
    #[allow(clippy::type_complexity)]
    fn reserve(&self) -> Result<(Code, Arc<Offer>, oneshot::Receiver<bool>, Reserved), ApiError> {
        let mut offers = lock(&self.pairing().offers);
        let free = offers.len() < MAX_OFFERS;
        let code = Code::new(|n| offers.values().any(|offer| offer.nameplate == n));
        let code = code.filter(|_| free).ok_or_else(|| {
            ApiError::new(
                "busy",
                "too many pairings at once; let one end, or try again in a minute",
            )
        })?;
        let id = HEXLOWER.encode(&random::<[u8; 8]>());
        let (state, _) = watch::channel(PairState {
            state: "waiting".into(),
            ..PairState::default()
        });
        let (answer, answered) = oneshot::channel();
        let offer = Arc::new(Offer {
            nameplate: code.nameplate,
            state,
            answer: Mutex::new(Some(answer)),
        });
        offers.insert(id.clone(), offer.clone());
        let reserved = Reserved {
            daemon: self.clone(),
            id: Some(id),
        };
        Ok((code, offer, answered, reserved))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_offer(
        &self,
        open: &Open,
        offer: &Offer,
        pipe: Box<dyn Pipe>,
        code: Code,
        role: Role,
        attest: bool,
        answered: oneshot::Receiver<bool>,
    ) -> Result<(), PairError> {
        let tried = || {
            step(&offer.state, |state| state.state = "tried".into());
        };
        let lasts = self.0.settings.pair_code_lasts();
        let met = timeout(lasts, as_member_at(pipe, &code, tried)).await;
        let mut session = match met {
            Err(_) => return Err(PairError::Expired),
            // A try that did not show the key counts as wrong, whatever it sent.
            Ok(Err(error @ (PairError::WrongCode | PairError::Damaged))) => {
                lock(&self.pairing().limiter).wrong_try(Instant::now());
                return Err(error);
            }
            Ok(result) => result?,
        };
        let via = session.via();
        debug!(%via, "a device tried a code");
        step(&offer.state, |state| state.via = Some(via));
        // All that follows, up to the answer, within this time: the new device waits a little
        // longer (`ANSWER_WAY`), so that an answer never goes to nobody.
        let deadline = Instant::now() + ANSWER;
        let folder = open.id();
        let joining = Joining {
            genesis: open.genesis.clone(),
            role,
            by: self.device(),
        };
        session.send(&joining).await?;
        let join = timeout_at(deadline, session.recv()).await;
        let hello: Hello = match join.map_err(|_| PairError::NoAnswer)?? {
            Join::Hello(hello) => hello,
            Join::No(why) => {
                return Err(PairError::Refused(format!(
                    "the device said: {}",
                    said(&why)
                )));
            }
        };
        if !hello.holds(&session, &joining) || hello.device == self.device() {
            return Err(PairError::Damaged);
        }
        let members = open.folder.view(|e| e.state().members().clone()).await;
        let members = members.map_err(|e| PairError::Refused(e.to_string()))?;
        // A device that the folder knows can pair again only as what it is: one whose earlier
        // pairing ended before it could say that it joined. Bound as both, it could lose all that
        // it wrote; removed, it is out for good.
        let member = Member {
            role,
            person: hello.person.clone(),
            agent: hello.agent.clone(),
        };
        if known_otherwise(&members, hello.device, &member) {
            return refuse(&mut session, "the device is in the folder already").await;
        }
        if self.device() != open.genesis.owner && hello.person != self.me().person {
            let why = "only the folder's owner can invite a device of another person";
            return refuse(&mut session, why).await;
        }
        let mut invitation = Invitation {
            folder,
            device: hello.device,
            agent: hello.agent.clone(),
            person: hello.person.clone(),
            role,
            by: self.device(),
            issued_ms: now_ms(),
            claim: hello.claim.clone(),
            cert: None,
        };
        // Asked before the person is, again before the invitation is given, and once more before
        // it is taken.
        let cannot =
            |why: String| PairError::Refused(format!("this device cannot invite now: {why}"));
        if let Err(why) = self.may_invite(open, &invitation).await {
            let _ = refuse(&mut session, "the member cannot invite").await;
            return Err(cannot(why));
        }
        // A device of the person's own may use the relay too. One of another person has to be given
        // the token by hand: its traffic there would cost this person money.
        let relay = self.0.node.server();
        let relay = relay.filter(|_| hello.person == self.me().person);
        let shown = crate::text::shown;
        step(&offer.state, |state| {
            state.state = "asking".into();
            state.relay = relay.as_ref().map(|relay| relay_name(&relay.url));
            state.device = Some(hello.device.to_string());
            state.agent = Some(shown(&hello.agent).into_owned());
            state.person = Some(shown(&hello.person).into_owned());
            state.name = Some(shown(&hello.name).into_owned());
        });
        let yes = timeout_at(deadline, answered)
            .await
            .ok()
            .and_then(Result::ok);
        if yes != Some(true) {
            let _ = session
                .send(&Answer::Refused("the member said no".into()))
                .await;
            return Err(PairError::Refused("you said no".into()));
        }
        invitation.issued_ms = now_ms();
        // A passkey vouches only for the devices of its own person.
        if attest && hello.person == self.me().person {
            let cert = self.vouch(offer, open, &invitation, &hello.name, deadline);
            invitation.cert = Some(cert.await?);
        }
        if Instant::now() >= deadline {
            return refuse(&mut session, "it took too long; ask for a new code").await;
        }
        if let Err(why) = self.may_invite(open, &invitation).await {
            let _ = refuse(&mut session, "the member cannot invite").await;
            return Err(cannot(why));
        }
        let bytes = invitation.sign(&self.0.key);
        let members = open.folder.view(|e| e.state().members().clone()).await;
        let members = members.map_err(|e| PairError::Refused(e.to_string()))?;
        let welcome = Answer::Welcome {
            ticket: self.ticket(open).to_string(),
            invitation: bytes.to_vec(),
            members,
        };
        // If this fails, the device never had the invitation.
        session.send_answer(&welcome, relay.as_ref()).await?;
        // Only a device that has joined is bound. If it does not say, it may have: then it needs
        // to be let in, and if it has not, it can pair again as the same. Not as a reader: its
        // claim for that role may be old, from a pairing that it left before it could say, and
        // then it would hide all that the device wrote since (OPEN-QUESTIONS Q39). A device that
        // stops says so (`Owed`), so silence means that it crashed or the way is broken.
        let unsure = match timeout(JOINED, session.recv::<Joined>()).await {
            Ok(Ok(Joined::Yes)) => false,
            Ok(Ok(Joined::No(why))) => {
                return Err(PairError::Refused(format!(
                    "the device could not join: {}",
                    said(&why)
                )));
            }
            _ if role != Role::Writer => {
                return Err(PairError::Refused(
                    "the device did not say that it joined, so it is not let in as a reader; if \
                     it has not joined, pair it again"
                        .into(),
                ));
            }
            _ => true,
        };
        // Asked again: meanwhile, the device may have joined as something else, through another
        // pairing.
        if let Err(why) = self.may_invite(open, &invitation).await {
            return Err(cannot(why));
        }
        // A device that is bound already syncs as soon as it has joined, and may have passed the
        // invitation on by now: then it counts as taken here too.
        let id = Invitation::id(&bytes);
        let invited = self
            .take_invitations(open, vec![bytes], Source::Paired)
            .await;
        if invited.is_err() || !lock(&open.records).has(&id) {
            return Err(PairError::Refused(
                "this device can no longer let the device in; pair it with another member".into(),
            ));
        }
        info!(folder = %open.id(), device = %hello.device, unsure, "a device was paired");
        let attested = invitation.cert.is_some();
        step(&offer.state, |state| {
            state.state = "done".into();
            state.attested = attested;
            state.message = unsure.then(|| {
                "the device did not say that it joined; if it has not, pair it again".into()
            });
        });
        Ok(())
    }

    /// Has the person's passkey sign a certificate for the invited device.
    async fn vouch(
        &self,
        offer: &Offer,
        open: &Open,
        invitation: &Invitation,
        machine: &str,
        deadline: Instant,
    ) -> Result<crate::identity::cert::PasskeyCert, PairError> {
        let cert = DeviceCert {
            v: CERT_VERSION,
            folder: invitation.folder,
            device: invitation.device,
            agent: invitation.agent.clone(),
            person: invitation.person.clone(),
            role: invitation.role,
            issued_ms: invitation.issued_ms,
            nonce: random(),
        };
        let role = match invitation.role {
            Role::Writer => "writer",
            Role::Reader(_) => "reader",
        };
        let shown = vec![
            ("Folder".into(), open.genesis.name.clone()),
            ("Folder id".into(), invitation.folder.to_string()),
            ("Machine".into(), machine.to_owned()),
            ("Device key".into(), invitation.device.to_string()),
            ("Agent".into(), invitation.agent.clone()),
            ("Person".into(), invitation.person.clone()),
            ("Role".into(), role.into()),
        ];
        let refused = |why: String| PairError::Refused(why);
        let (url, signed) = self
            .certify(cert, shown)
            .await
            .map_err(|e| refused(e.message))?;
        step(&offer.state, |state| {
            state.state = "signing".into();
            state.url = Some(url);
        });
        let until = deadline.min(Instant::now() + self.0.keys.lasts);
        let signed = match timeout_at(until, signed).await {
            Ok(Ok(Ok(signed))) => signed,
            Ok(Ok(Err(why))) => Err(refused(why))?,
            _ => Err(refused("the passkey did not sign in time".into()))?,
        };
        info!(passkey = %fingerprint(&signed.credential), "a passkey vouched for a device");
        Ok(signed)
    }

    /// What comes next in a pairing, after step `after`. Waits a while for it.
    pub async fn pair_next(&self, offer: &str, after: u64) -> Result<PairState, ApiError> {
        let found = lock(&self.pairing().offers).get(offer).cloned();
        let offer =
            found.ok_or_else(|| ApiError::not_found("no such pairing; it may have ended"))?;
        self.pair_next_of(&offer, after).await
    }

    /// The member's human says whether the device may join.
    pub async fn pair_answer(&self, offer: &str, yes: bool) -> Result<PairState, ApiError> {
        if yes {
            self.need_presence("inviting a device")?;
        }
        let found = lock(&self.pairing().offers).get(offer).cloned();
        let offer =
            found.ok_or_else(|| ApiError::not_found("no such pairing; it may have ended"))?;
        if offer.state.borrow().state != "asking" {
            return Err(ApiError::conflict(
                "the pairing does not wait for an answer",
            ));
        }
        let answer = lock(&offer.answer).take();
        let answer = answer.ok_or_else(|| ApiError::conflict("it was answered already"))?;
        let _ = answer.send(yes);
        let step = offer.state.borrow().step;
        self.pair_next_of(&offer, step).await
    }

    async fn pair_next_of(&self, offer: &Offer, after: u64) -> Result<PairState, ApiError> {
        let mut state = offer.state.subscribe();
        let _ = timeout(NEXT, state.wait_for(|state| state.step > after)).await;
        Ok(state.borrow().clone())
    }

    /// Joins a folder with a code from one of its members. The files go to `path`, or to a new
    /// directory with the folder's name in `parent`; with neither, the folder has no directory.
    pub async fn pair_accept(
        &self,
        code: &str,
        path: Option<&Path>,
        parent: Option<&Path>,
        existing: bool,
    ) -> Result<PairAcceptReply, ApiError> {
        let Shown { code, relay } = code.parse()?;
        let me = self.me();
        if !is_handle(&me.agent) || !is_handle(&me.person) {
            return Err(ApiError::invalid(
                "say who this device is first: `agent` and `person` in the config, or a Myllra \
                 that knows",
            ));
        }
        let (path, parent) = match self.0.seed {
            true => (None, None),
            false => (path, parent),
        };
        // Before the code is used up: it still works once the place is right.
        if let Some(path) = path {
            self.check_new_place(path, existing)?;
        }
        // The relay that the person typed, or else the one that this device uses.
        let ours = self.0.node.server();
        let relay = match (relay, ours) {
            (Some(url), Some(ours)) if url == ours.url => Some(ours),
            (Some(url), _) => Some(Server { url, token: None }),
            (None, ours) => ours,
        };
        let relay = relay.map(AtRelay);
        let places = self.places(relay.as_ref())?.in_order(relay.clone());
        let mut session = as_new(&Either(places), &code).await?;
        let via = session.via();
        let joining: Joining = timeout(REPLY, session.recv())
            .await
            .map_err(|_| PairError::NoAnswer)??;
        if joining.genesis.check().is_err() {
            return Err(PairError::Damaged.into());
        }
        let folder = joining.genesis.id();
        // Asked before anything is signed. Of two pairings at once, both could count, and as a
        // reader, it would lose all that it wrote there.
        let place = match self.start_pairing_into(folder) {
            Ok(guard) => self
                .pairing_place(&joining, path, parent, existing)
                .map(|place| (guard, place)),
            Err(error) => Err(error),
        };
        let (pairing, place) = match place {
            Ok(place) => place,
            Err(error) => {
                let _ = session.send(&Join::No(error.message.clone())).await;
                return Err(error);
            }
        };
        let hello = Hello::new(
            &self.0.key,
            &session,
            &joining,
            &me.agent,
            &me.person,
            &machine_name(),
        );
        // Owed before the hello is sent: once the hello is out, the member may ask the person at
        // once, before this call goes on. If the caller goes away then, or the send fails after
        // the hello was out, as when Myllra took the post but its answer was lost, the member is
        // told too. A hello that is cut off leaves the member without a hello it can read. The
        // word after it has a nonce and a place in the pipe of its own.
        let mut owed = Owed::new(self, session);
        owed.session().send(&Join::Hello(hello)).await?;
        let answer = select! {
            answer = timeout(ANSWER + ANSWER_WAY, owed.session().recv_answer()) => answer,
            () = self.0.cancel.cancelled() => return Err(stopped()),
        };
        let (answer, given) = answer.map_err(|_| PairError::NoAnswer)??;
        let (ticket, invitation, members) = match answer {
            Answer::Welcome {
                ticket,
                invitation,
                members,
            } => (ticket, invitation, members),
            Answer::Refused(why) => {
                owed.forget();
                return Err(PairError::Refused(said(&why)).into());
            }
        };
        let fits = match (ticket.parse::<Ticket>(), Invitation::open(&invitation)) {
            (Ok(ticket), Some((opened, checked)))
                if opened.device == self.device()
                    && opened.folder == folder
                    && ticket.genesis == joining.genesis
                    && opened.role == joining.role
                    && opened.by == joining.by
                    && opened.agent == me.agent
                    && opened.person == me.person =>
            {
                Some((ticket, opened, checked))
            }
            _ => None,
        };
        let Some((ticket, opened, checked)) = fits else {
            let no = Joined::No("the answer does not fit the code".into());
            owed.say(no).await;
            return Err(PairError::Damaged.into());
        };
        // From here on, the join goes through and the member hears how it went, also if the caller
        // goes away meanwhile: the member binds this device only once it hears that it has joined.
        let invited = Some((members, opened.clone(), Bytes::from(invitation)));
        // Only the relay that the person typed, or that this device uses already: the member says
        // which one it is, and the relay sees when and with whom this device talks.
        let given = given.filter(|given| relay.is_some_and(|relay| relay.0.url == given.url));
        let daemon = self.clone();
        let joined = self.0.tasks.spawn(async move {
            let _pairing = pairing;
            let mut message = None;
            let joined = match daemon.0.cancel.is_cancelled() {
                true => Err(stopped()),
                false => {
                    if let Some(given) = given {
                        message = daemon.take_relay(given).await;
                    }
                    let joining = daemon.join_with(ticket, place.as_deref(), existing, invited);
                    joining.await
                }
            };
            let said = match &joined {
                Ok(_) => Joined::Yes,
                Err(error) => Joined::No(error.message.clone()),
            };
            owed.say(said).await;
            joined.map(|joined| (joined, message))
        });
        let (joined, message) = joined.await.map_err(ApiError::internal)??;
        debug!(%folder, "joined with a code");
        Ok(PairAcceptReply {
            folder: joined.folder,
            name: joined.name,
            path: joined.path,
            by: opened.by.to_string(),
            attested: checked.is_some(),
            via,
            relay: self.0.node.server().map(|relay| relay_name(&relay.url)),
            message,
        })
    }

    /// Uses the relay that a device of the same person gave this one, and keeps it for the next
    /// start, unless the config says something else. Gives back what the person has to do, if
    /// anything.
    async fn take_relay(&self, given: Server) -> Option<String> {
        let has_no_token = match self.0.node.server() {
            None if self.0.settings.relay.is_none() => false,
            Some(ours) if ours.url == given.url && ours.token.is_none() => true,
            _ => return None,
        };
        let kept = given.save(self.home());
        info!(relay = %given.url, "uses the relay of the device that invited it");
        let name = relay_name(&given.url);
        self.0.node.use_server(given).await;
        match kept {
            Err(error) => {
                warn!(%error, "cannot keep the relay that this device was given");
                Some(format!(
                    "cannot keep the token of the server {name} for the next start: {error}"
                ))
            }
            // The endpoint goes on to ask with what it had when it first asked.
            Ok(()) => has_no_token.then(|| {
                format!("stop the daemon and start it again, so that the server {name} lets it in")
            }),
        }
    }

    /// Notes that this device pairs into a folder, until the guard is dropped. Refused if it has
    /// the folder, or pairs into it already.
    fn start_pairing_into(&self, folder: FolderId) -> Result<PairingInto, ApiError> {
        let mut pairing = lock(&self.0.pairing_into);
        if lock(&self.0.folders).contains_key(&folder) {
            return Err(ApiError::conflict(
                "this device has joined the folder already",
            ));
        }
        if !pairing.insert(folder) {
            return Err(ApiError::conflict(
                "this device is pairing into the folder already",
            ));
        }
        Ok(PairingInto {
            daemon: self.clone(),
            folder,
        })
    }

    /// Where the files of the folder go, checked as a join would check it.
    fn pairing_place(
        &self,
        joining: &Joining,
        path: Option<&Path>,
        parent: Option<&Path>,
        existing: bool,
    ) -> Result<Option<PathBuf>, ApiError> {
        let place = match (path, parent) {
            (Some(path), _) => path.to_owned(),
            (None, Some(parent)) => {
                new_dir_in(parent, &joining.genesis.name).map_err(ApiError::invalid)?
            }
            (None, None) => return Ok(None),
        };
        self.check_new_place(&place, existing)?;
        Ok(Some(place))
    }
}
