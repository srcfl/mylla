//! Pairing on the daemon (docs/PASSKEYS.md): a member offers a code for a folder, the new device
//! accepts it, and the member's human says yes and, with a passkey, vouches for the device.

use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use data_encoding::HEXLOWER;
use mylla_core::{id::FolderId, member::Role};
use rand::random;
use tokio::{
    sync::{oneshot, watch},
    time::{Instant, timeout, timeout_at},
};
use tracing::{debug, info};

use super::{ApiError, Daemon, Open, keys::now_ms, lock};
use crate::{
    api::types::{PairAcceptReply, PairOfferReply, PairState},
    identity::cert::{DeviceCert, VERSION as CERT_VERSION, fingerprint},
    invite::Invitation,
    myllra::record::is_handle,
    pair::{
        ANSWER, ANSWER_WAY, Answer, Code, Hello, Join, Joining, Limiter, PairError, REPLY, Session,
        as_member, as_new, machine_name,
        rendezvous::{Channel, Rendezvous},
    },
    ticket::Ticket,
};

/// How often the channel is read while two devices pair.
const PAIR_POLL: Duration = Duration::from_millis(250);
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

impl Daemon {
    fn pairing(&self) -> &Pairing {
        &self.0.pairing
    }

    /// Where two devices meet: what the tests gave, or the person's channel in Myllra.
    fn rendezvous(&self) -> Result<Arc<dyn Rendezvous>, ApiError> {
        if let Some(rendezvous) = &self.0.rendezvous {
            return Ok(rendezvous.clone());
        }
        let no = || {
            ApiError::invalid(
                "pairing with a code needs a Myllra to meet in; give the other device a ticket \
                 instead (`mylla share`)",
            )
        };
        let myllra = self.0.myllra.clone().ok_or_else(no)?;
        let channel = self
            .0
            .settings
            .pair_channel(&self.me().person)
            .ok_or_else(no)?;
        Ok(Arc::new(Channel::new(myllra, channel, PAIR_POLL)))
    }

    /// Offers a code that lets one device join a folder.
    pub async fn pair_offer(
        &self,
        folder: Option<String>,
        reader: bool,
        no_passkey: bool,
    ) -> Result<PairOfferReply, ApiError> {
        self.need_presence("inviting a device")?;
        let rendezvous = self.rendezvous()?;
        let open = self.folder_named(folder)?;
        let me = self.device();
        let is_writer = open.folder.view(move |e| e.state().members().is_writer(me));
        if !is_writer.await? {
            return Err(ApiError::new(
                "forbidden",
                "only a writer of the folder can invite",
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
        let code = {
            let offers = lock(&self.pairing().offers);
            let free = offers.len() < MAX_OFFERS;
            let code = Code::new(|n| offers.values().any(|offer| offer.nameplate == n));
            code.filter(|_| free).ok_or_else(|| {
                ApiError::new(
                    "busy",
                    "too many pairings at once; let one end, or try again in a minute",
                )
            })?
        };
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
        lock(&self.pairing().offers).insert(id.clone(), offer.clone());
        let role = match reader {
            true => Role::Reader(None),
            false => Role::Writer,
        };
        let attest = !no_passkey && self.has_passkeys();
        let (daemon, cancel, offer_id) = (self.clone(), self.0.cancel.clone(), id.clone());
        let name = open.genesis.name.clone();
        let folder = open.id();
        self.0.tasks.spawn(async move {
            let run = daemon.run_offer(&open, &offer, &*rendezvous, code, role, attest, answered);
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
        Ok(PairOfferReply {
            offer: id,
            code: code.to_string(),
            expires_ms: now_ms() + self.0.settings.pair_code_lasts().as_millis() as i64,
            folder: folder.to_string(),
            name,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_offer(
        &self,
        open: &Open,
        offer: &Offer,
        rendezvous: &dyn Rendezvous,
        code: Code,
        role: Role,
        attest: bool,
        answered: oneshot::Receiver<bool>,
    ) -> Result<(), PairError> {
        let tried = || {
            step(&offer.state, |state| state.state = "tried".into());
        };
        let lasts = self.0.settings.pair_code_lasts();
        let met = timeout(lasts, as_member(rendezvous, &code, tried)).await;
        let mut session = match met {
            Err(_) => return Err(PairError::Expired),
            // A try that did not show the key counts as wrong, whatever it sent.
            Ok(Err(error @ (PairError::WrongCode | PairError::Damaged))) => {
                lock(&self.pairing().limiter).wrong_try(Instant::now());
                return Err(error);
            }
            Ok(result) => result?,
        };
        // All that follows, up to the answer, within this time: the new device waits a little
        // longer (`ANSWER_WAY`), so that an answer never goes to nobody.
        let deadline = Instant::now() + ANSWER;
        let folder = open.id();
        session.send(&Joining { folder }).await?;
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
        if !hello.holds(&session, folder) || hello.device == self.device() {
            return Err(PairError::Damaged);
        }
        let members = open.folder.view(|e| e.state().members().clone()).await;
        let members = members.map_err(|e| PairError::Refused(e.to_string()))?;
        // A device that is bound already would be bound again as something else, which counts on
        // no peer; or, as a reader, would lose all that it wrote.
        if members.knows(hello.device) {
            return refuse(&mut session, "the device is in the folder already").await;
        }
        if self.device() != open.genesis.owner && hello.person != self.me().person {
            let why = "only the folder's owner can invite a device of another person";
            return refuse(&mut session, why).await;
        }
        let shown = crate::text::shown;
        step(&offer.state, |state| {
            state.state = "asking".into();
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
        // A passkey vouches only for the devices of its own person.
        if attest && hello.person == self.me().person {
            invitation.cert = Some(self.vouch(offer, &invitation, deadline).await?);
        }
        if Instant::now() >= deadline {
            return refuse(&mut session, "it took too long; ask for a new code").await;
        }
        let bytes = invitation.sign(&self.0.key);
        let invited = self
            .take_invitations(open, vec![bytes.clone()], false)
            .await;
        if !invited.is_ok_and(|devices| devices.contains(&hello.device)) {
            let _ = session
                .send(&Answer::Refused("the member cannot invite".into()))
                .await;
            return Err(PairError::Refused("this device cannot invite now".into()));
        }
        let members = open.folder.view(|e| e.state().members().clone()).await;
        let members = members.map_err(|e| PairError::Refused(e.to_string()))?;
        let welcome = Answer::Welcome {
            ticket: self.ticket(open).to_string(),
            invitation: bytes.to_vec(),
            members,
        };
        session.send(&welcome).await?;
        info!(folder = %open.id(), device = %hello.device, "a device was paired");
        let attested = invitation.cert.is_some();
        step(&offer.state, |state| {
            state.state = "done".into();
            state.attested = attested;
        });
        Ok(())
    }

    /// Has the person's passkey sign a certificate for the invited device.
    async fn vouch(
        &self,
        offer: &Offer,
        invitation: &Invitation,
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
        let shown = vec![
            ("Folder".into(), invitation.folder.to_string()),
            ("Device key".into(), invitation.device.to_string()),
            ("Agent".into(), invitation.agent.clone()),
            ("Person".into(), invitation.person.clone()),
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

    /// Joins a folder with a code from one of its members.
    pub async fn pair_accept(
        &self,
        code: &str,
        path: Option<&Path>,
        existing: bool,
    ) -> Result<PairAcceptReply, ApiError> {
        let code: Code = code.parse()?;
        let me = self.me();
        if !is_handle(&me.agent) || !is_handle(&me.person) {
            return Err(ApiError::invalid(
                "say who this device is first: `agent` and `person` in the config, or a Myllra \
                 that knows",
            ));
        }
        let rendezvous = self.rendezvous()?;
        let mut session = as_new(&*rendezvous, &code).await?;
        let joining: Joining = timeout(REPLY, session.recv())
            .await
            .map_err(|_| PairError::NoAnswer)??;
        // Asked before anything is signed: as a reader, it would lose all that it wrote there.
        if lock(&self.0.folders).contains_key(&joining.folder) {
            let has = "this device has joined the folder already";
            let _ = session.send(&Join::No(has.into())).await;
            return Err(ApiError::conflict(has));
        }
        let hello = Hello::new(
            &self.0.key,
            &session,
            joining.folder,
            &me.agent,
            &me.person,
            &machine_name(),
        );
        session.send(&Join::Hello(hello)).await?;
        let answer = timeout(ANSWER + ANSWER_WAY, session.recv::<Answer>())
            .await
            .map_err(|_| PairError::NoAnswer)??;
        let (ticket, invitation, members) = match answer {
            Answer::Welcome {
                ticket,
                invitation,
                members,
            } => (ticket, invitation, members),
            Answer::Refused(why) => {
                return Err(PairError::Refused(said(&why)).into());
            }
        };
        let ticket: Ticket = ticket
            .parse()
            .map_err(|_| ApiError::from(PairError::Damaged))?;
        let (opened, checked) =
            Invitation::open(&invitation).ok_or(ApiError::from(PairError::Damaged))?;
        let fits = opened.device == self.device()
            && opened.folder == joining.folder
            && opened.folder == ticket.genesis.id()
            && opened.agent == me.agent
            && opened.person == me.person;
        if !fits {
            return Err(PairError::Damaged.into());
        }
        let folder: FolderId = opened.folder;
        let joined = self
            .join_with(
                ticket,
                path,
                existing,
                Some((members, opened.clone(), Bytes::from(invitation))),
            )
            .await?;
        debug!(%folder, "joined with a code");
        Ok(PairAcceptReply {
            folder: joined.folder,
            name: joined.name,
            path: joined.path,
            by: opened.by.to_string(),
            attested: checked.is_some(),
        })
    }
}
