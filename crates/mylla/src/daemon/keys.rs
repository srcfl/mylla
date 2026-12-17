//! Passkeys and sign-ins on this device: ceremonies on the page, the passkeys file, and whether the
//! person is here now (spec §4.6, docs/PASSKEYS.md).
//!
//! A ceremony starts with a request on the socket, which gives a link. The person opens it in their
//! browser, and the page hands the browser's answer back here, where it is checked. Whoever started
//! the ceremony waits for how it ended with [`Daemon::ceremony`].

use std::{
    collections::VecDeque,
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde_json::Value;
use tokio::{
    sync::{oneshot, watch},
    time::timeout,
};
use tracing::{debug, info};
use webauthn_rs::prelude::{PublicKeyCredential, RegisterPublicKeyCredential};

use super::{ApiError, Daemon, lock};
use crate::{
    api::types::{CeremonyOutcome, CeremonyReply, PasskeyInfo, Presence as ShownPresence},
    identity::{
        cert::{DeviceCert, PasskeyCert},
        oauth,
        page::{Ask, Page, Reply},
        passkey::{Entry, PasskeyError, Passkeys, Rp},
        presence::{Presence, Via},
    },
};

/// How many ceremonies are remembered for those who ask how they ended.
const KEPT: usize = 32;

pub(super) fn now_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as i64)
}

pub(super) struct Keys {
    page: Page,
    rp_id: String,
    /// How long a ceremony waits for the browser. Its challenge is good for as long, and once.
    pub(super) lasts: Duration,
    /// Held while the passkeys file is read and written.
    file: tokio::sync::Mutex<()>,
    presence: Mutex<Option<Presence>>,
    outcomes: Mutex<VecDeque<(String, watch::Receiver<Option<CeremonyOutcome>>)>>,
}

impl Keys {
    pub(super) fn new(rp_id: String, port: u16, lasts: Duration) -> Self {
        Self {
            page: Page::new(&rp_id, port),
            rp_id,
            lasts,
            file: tokio::sync::Mutex::default(),
            presence: Mutex::default(),
            outcomes: Mutex::default(),
        }
    }
}

impl From<PasskeyError> for ApiError {
    fn from(error: PasskeyError) -> Self {
        let code = match &error {
            PasskeyError::NotFound(_) | PasskeyError::None(_) => "not_found",
            PasskeyError::Ambiguous(_) | PasskeyError::Refused(_) | PasskeyError::Algorithm => {
                "invalid"
            }
            PasskeyError::Known => "conflict",
            PasskeyError::Io(..) | PasskeyError::Damaged(_) | PasskeyError::Config(_) => "internal",
        };
        Self::new(code, error.to_string())
    }
}

fn info(entry: &Entry) -> PasskeyInfo {
    PasskeyInfo {
        id: entry.id(),
        label: entry.label.clone(),
        added_ms: entry.added_ms,
        used_ms: entry.used_ms,
        rp_id: entry.rp_id.clone(),
        origin: entry.origin.clone(),
    }
}

fn shown(presence: &Presence) -> ShownPresence {
    let (via, passkey) = match &presence.via {
        Via::Passkey { passkey } => ("passkey", Some(passkey.clone())),
        Via::Myllra => ("myllra", None),
    };
    ShownPresence {
        via: via.into(),
        passkey,
        until_ms: presence.until_ms,
    }
}

fn failed(message: impl Into<String>) -> CeremonyOutcome {
    CeremonyOutcome {
        done: false,
        message: message.into(),
        presence: None,
    }
}

/// A ceremony that has started: what the browser sends comes to `replied`.
struct Started {
    token: String,
    replied: oneshot::Receiver<Reply>,
    url: String,
}

impl Daemon {
    fn keys(&self) -> &Keys {
        &self.0.keys
    }

    /// Whether the person is here now: signed in within the last ten minutes, as the person that
    /// this device writes as.
    pub(super) fn presence(&self) -> Option<Presence> {
        let mut presence = lock(&self.keys().presence);
        if presence.as_ref().is_some_and(Presence::is_over) {
            *presence = None;
        }
        let person = self.me().person;
        presence.clone().filter(|p| p.person == person)
    }

    pub(super) fn shown_presence(&self) -> Option<ShownPresence> {
        self.presence().as_ref().map(shown)
    }

    /// Refuses what needs a person who is here now.
    pub(super) fn need_presence(&self, what: &str) -> Result<Presence, ApiError> {
        self.presence().ok_or_else(|| {
            ApiError::new(
                "sign_in",
                format!(
                    "{what} needs you, not an agent: sign in first with `mylla passkey login` or \
                     `mylla login`, then try again within ten minutes"
                ),
            )
        })
    }

    fn set_presence(&self, via: Via) -> ShownPresence {
        let presence = Presence::new(self.me().person, via, now_ms());
        let shown = shown(&presence);
        *lock(&self.keys().presence) = Some(presence);
        shown
    }

    async fn passkeys(&self) -> Result<(tokio::sync::MutexGuard<'_, ()>, Passkeys), ApiError> {
        let guard = self.keys().file.lock().await;
        Ok((guard, Passkeys::load(self.home())?))
    }

    async fn rp(&self) -> Result<Rp, ApiError> {
        let origin = self.keys().page.open().await.map_err(ApiError::internal)?;
        Ok(Rp::new(&self.keys().rp_id, &origin)?)
    }

    fn usable(&self, passkeys: &Passkeys, rp: &Rp) -> usize {
        let usable = passkeys.keys().iter().filter(|e| e.rp_id == rp.rp_id);
        usable.count()
    }

    fn begin(&self, rp: &Rp, ask: Ask) -> Started {
        let (token, replied) = self.keys().page.begin(ask);
        let url = Page::link(&rp.origin, &token);
        Started {
            token,
            replied,
            url,
        }
    }

    /// Runs a ceremony to its end in the background, and keeps how it ended for
    /// [`ceremony`](Self::ceremony).
    fn finish_in_background<F, Fut>(&self, started: Started, finish: F) -> CeremonyReply
    where
        F: FnOnce(Daemon, Value) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(String, Option<ShownPresence>), String>> + Send + 'static,
    {
        let Started {
            token,
            replied,
            url,
        } = started;
        let (outcome, watched) = watch::channel(None);
        {
            let mut outcomes = lock(&self.keys().outcomes);
            outcomes.push_back((token.clone(), watched));
            while outcomes.len() > KEPT {
                outcomes.pop_front();
            }
        }
        let daemon = self.clone();
        let ceremony = token.clone();
        let cancel = self.0.cancel.clone();
        let lasts = self.keys().lasts;
        self.0.tasks.spawn(async move {
            let ended = cancel.run_until_cancelled(timeout(lasts, replied)).await;
            let result = match ended {
                Some(Ok(Ok(Reply { body, answer }))) => {
                    let result = finish(daemon.clone(), body).await;
                    let _ = answer.send(result.clone().map(|(done, _)| done));
                    match result {
                        Ok((message, presence)) => CeremonyOutcome {
                            done: true,
                            message,
                            presence,
                        },
                        Err(why) => failed(why),
                    }
                }
                Some(_) => {
                    daemon.keys().page.end(&ceremony);
                    failed("nobody used the link in time; run the command again")
                }
                None => failed("the daemon stopped"),
            };
            debug!(done = result.done, "a ceremony ended");
            outcome.send_replace(Some(result));
        });
        CeremonyReply {
            ceremony: token,
            url,
        }
    }

    /// Waits until a ceremony has ended, for up to `wait`.
    pub async fn ceremony(&self, token: &str, wait: Duration) -> Result<CeremonyOutcome, ApiError> {
        let found = lock(&self.keys().outcomes)
            .iter()
            .find(|(t, _)| t == token)
            .map(|(_, outcome)| outcome.clone());
        let mut outcome = found.ok_or_else(|| ApiError::not_found("no such ceremony"))?;
        let ended = timeout(wait, outcome.wait_for(Option::is_some)).await;
        match ended {
            Ok(Ok(ended)) => Ok(ended.clone().expect("it has ended")),
            Ok(Err(_)) => Err(ApiError::new("unavailable", "the daemon stopped")),
            Err(_) => Err(ApiError::new("waiting", "the ceremony has not ended yet")),
        }
    }

    pub async fn list_passkeys(&self) -> Result<Vec<PasskeyInfo>, ApiError> {
        let (_file, passkeys) = self.passkeys().await?;
        Ok(passkeys.keys().iter().map(info).collect())
    }

    /// Whether a passkey may be registered now. Every one but the first needs the person. The
    /// first needs a sign-in to Myllra (`mylla login`) where there is one; without, it is whoever
    /// comes first, as whoever can use this socket can use the device already (docs/PASSKEYS.md).
    ///
    /// Asked when a registration starts, and again when it ends: a passkey may have been
    /// registered meanwhile, or the sign-in may have run out.
    fn may_register(&self, passkeys: &Passkeys, rp: &Rp) -> Result<(), ApiError> {
        if self.usable(passkeys, rp) > 0 {
            self.need_presence("adding a passkey")?;
        } else if self.0.myllra_url.is_some() && self.presence().is_none() {
            return Err(ApiError::new(
                "sign_in",
                "the first passkey here needs you, not an agent: sign in to Myllra first with \
                 `mylla login`, then try again within ten minutes",
            ));
        }
        Ok(())
    }

    /// Starts the registration of a passkey, if [`may_register`](Self::may_register) says so.
    ///
    /// A registration never makes the person present: only a sign-in does.
    pub async fn register_passkey(&self, label: String) -> Result<CeremonyReply, ApiError> {
        let rp = self.rp().await?;
        let (state, options) = {
            let (_file, passkeys) = self.passkeys().await?;
            self.may_register(&passkeys, &rp)?;
            let (options, state) = rp.start_register(&passkeys, &self.me().person)?;
            (state, options)
        };
        let ask = Ask {
            kind: "register",
            options: serde_json::to_value(&options).map_err(ApiError::internal)?,
            shown: vec![
                ("Person".into(), self.me().person),
                ("Device".into(), self.device().to_string()),
            ],
        };
        let started = self.begin(&rp, ask);
        let finish = move |daemon: Daemon, body: Value| async move {
            let reply: RegisterPublicKeyCredential =
                serde_json::from_value(body).map_err(|_| "not a passkey".to_owned())?;
            let entry = rp
                .finish_register(&reply, &state, &label, now_ms())
                .map_err(|e| e.to_string())?;
            let (_file, mut passkeys) = daemon.passkeys().await.map_err(|e| e.message)?;
            daemon
                .may_register(&passkeys, &rp)
                .map_err(|error| error.message)?;
            let id = entry.id();
            passkeys.add(entry).map_err(|e| e.to_string())?;
            info!(passkey = %id, "a passkey was registered");
            Ok((
                format!(
                    "registered passkey {id}; sign in with it to invite devices: `mylla passkey \
                     login`"
                ),
                None,
            ))
        };
        Ok(self.finish_in_background(started, finish))
    }

    /// Starts a sign-in with a passkey.
    pub async fn login_passkey(&self) -> Result<CeremonyReply, ApiError> {
        let rp = self.rp().await?;
        let (state, options) = {
            let (_file, passkeys) = self.passkeys().await?;
            let (options, state) = rp.start_login(&passkeys, &self.me().person)?;
            (state, options)
        };
        let ask = Ask {
            kind: "login",
            options: serde_json::to_value(&options).map_err(ApiError::internal)?,
            shown: vec![
                ("Person".into(), self.me().person),
                ("Device".into(), self.device().to_string()),
            ],
        };
        let started = self.begin(&rp, ask);
        let finish = move |daemon: Daemon, body: Value| async move {
            let reply: PublicKeyCredential =
                serde_json::from_value(body).map_err(|_| "not a passkey".to_owned())?;
            let (_file, mut passkeys) = daemon.passkeys().await.map_err(|e| e.message)?;
            let id = rp
                .finish_login(&mut passkeys, &reply, &state, now_ms())
                .map_err(|e| e.to_string())?;
            let presence = daemon.set_presence(Via::Passkey {
                passkey: id.clone(),
            });
            Ok((format!("signed in with passkey {id}"), Some(presence)))
        };
        Ok(self.finish_in_background(started, finish))
    }

    /// Removes a passkey. The last one only if `last` says so, since then nobody can vouch for
    /// devices here until another is registered.
    pub async fn remove_passkey(&self, name: &str, last: bool) -> Result<PasskeyInfo, ApiError> {
        self.need_presence("removing a passkey")?;
        let (_file, mut passkeys) = self.passkeys().await?;
        let entry = passkeys.find(name)?;
        let others = passkeys.keys().iter().filter(|e| e.rp_id == entry.rp_id);
        if others.count() == 1 && !last {
            return Err(ApiError::new(
                "last_passkey",
                "this is the last passkey here; without one, only `mylla login` can vouch for \
                 devices. Say so with `--last` to remove it",
            ));
        }
        let removed = passkeys.remove(name)?;
        info!(passkey = %removed.id(), "a passkey was removed");
        Ok(info(&removed))
    }

    /// Starts a sign-in to Myllra in the browser. Only with a Myllra server.
    pub async fn login_myllra(&self) -> Result<CeremonyReply, ApiError> {
        let url = self.0.myllra_url.clone().ok_or_else(|| {
            ApiError::invalid("this device has no Myllra server to sign in to; use a passkey")
        })?;
        let origin = self.keys().page.open().await.map_err(ApiError::internal)?;
        let back = format!("{origin}/oauth/callback");
        let me = self.me();
        let agent = Some(me.agent.as_str()).filter(|a| !a.is_empty());
        let started = oauth::start(self.home(), &url, &back, agent)
            .await
            .map_err(|e| ApiError::new("unavailable", e.to_string()))?;
        let ask = Ask {
            kind: "myllra",
            options: Value::Null,
            shown: Vec::new(),
        };
        let (token, replied) = self.keys().page.begin_as(started.state, ask);
        let pending = started.pending;
        let finish = move |daemon: Daemon, body: Value| async move {
            let back: oauth::Back =
                serde_json::from_value(body).map_err(|_| "no answer from Myllra".to_owned())?;
            let who = pending
                .finish(daemon.home(), back)
                .await
                .map_err(|e| e.to_string())?;
            let person = daemon.me().person;
            if who.person != person || person.is_empty() {
                return Err(format!(
                    "Myllra signed in {}, but this device is {}'s",
                    crate::text::shown(&who.person),
                    crate::text::shown(&person)
                ));
            }
            let presence = daemon.set_presence(Via::Myllra);
            Ok(("signed in to Myllra".to_owned(), Some(presence)))
        };
        let started = Started {
            token,
            replied,
            url: started.link,
        };
        Ok(self.finish_in_background(started, finish))
    }

    /// Asks the person's passkey to sign a certificate. Returns the link for the browser, and what
    /// it will come to.
    pub(super) async fn certify(
        &self,
        cert: DeviceCert,
        shown: Vec<(String, String)>,
    ) -> Result<(String, oneshot::Receiver<Result<PasskeyCert, String>>), ApiError> {
        let rp = self.rp().await?;
        let options = {
            let (_file, passkeys) = self.passkeys().await?;
            rp.certify_options(&passkeys, &self.me().person, &cert)?
        };
        let ask = Ask {
            kind: "certify",
            options,
            shown,
        };
        let started = self.begin(&rp, ask);
        let (signed, signed_rx) = oneshot::channel();
        let finish = move |daemon: Daemon, body: Value| async move {
            let result = async {
                let reply: PublicKeyCredential =
                    serde_json::from_value(body).map_err(|_| "not a passkey".to_owned())?;
                let (_file, mut passkeys) = daemon.passkeys().await.map_err(|e| e.message)?;
                rp.finish_certify(&mut passkeys, &cert, &reply, now_ms())
                    .map_err(|e| e.to_string())
            };
            let result = result.await;
            let message = result
                .as_ref()
                .map(|_| "certified".to_owned())
                .map_err(Clone::clone);
            let _ = signed.send(result);
            message.map(|message| (message, None))
        };
        let reply = self.finish_in_background(started, finish);
        Ok((reply.url, signed_rx))
    }

    pub(super) fn has_passkeys(&self) -> bool {
        Passkeys::load(self.home())
            .is_ok_and(|p| p.keys().iter().any(|e| e.rp_id == self.keys().rp_id))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use webauthn_authenticator_rs::{WebauthnAuthenticator, softpasskey::SoftPasskey};
    use webauthn_rs::prelude::Url;

    use super::*;
    use crate::{daemon::Options, myllra::Local};

    /// Uses a ceremony's link as a browser on this machine would, with a new software passkey.
    async fn register_with_a_new_passkey(url: &str) {
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let origin = url.split("/c/").next().unwrap().to_owned();
        let ask = http.get(format!("{url}/ask")).send().await.unwrap();
        let ask: Value = ask.json().await.unwrap();
        let options = serde_json::from_value(ask["options"].clone()).unwrap();
        let at = Url::parse(&origin).unwrap();
        let reply = SoftPasskey::new(true).do_registration(at, options).unwrap();
        let sent = http.post(url).header("origin", origin).json(&reply);
        sent.send().await.unwrap();
    }

    /// Where there is a Myllra, the first passkey needs a sign-in there, also when the passkey
    /// comes: one that ran out meanwhile no longer counts.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_first_passkey_needs_the_sign_in_until_it_is_registered() {
        crate::install_crypto();
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        std::fs::create_dir(&home).unwrap();
        let config = "agent = \"alice-claude\"\nperson = \"alice\"\nrelay = \"off\"\n\
                      lookup = \"off\"\nlisten = \"127.0.0.1:0\"\nmyllra = \"off\"\n\
                      passkey_port = 0\n";
        std::fs::write(home.join("config.toml"), config).unwrap();
        let channels = dir.path().join("channels");
        std::fs::create_dir(&channels).unwrap();
        let me = crate::myllra::Identity {
            agent: "alice-claude".into(),
            person: "alice".into(),
        };
        let options = Options {
            myllra: Some(Arc::new(Local::new(&channels, me).unwrap())),
            // Never asked: the sign-in is made up below.
            myllra_url: Some("http://127.0.0.1:9".into()),
            ..Options::default()
        };
        let daemon = Daemon::start(&home, options).await.unwrap();
        daemon.set_presence(Via::Myllra);
        let started = daemon.register_passkey("laptop".into()).await.unwrap();
        *lock(&daemon.keys().presence) = None;
        register_with_a_new_passkey(&started.url).await;
        let wait = Duration::from_secs(30);
        let outcome = daemon.ceremony(&started.ceremony, wait).await.unwrap();
        assert!(!outcome.done);
        assert!(
            outcome.message.contains("mylla login"),
            "{}",
            outcome.message
        );
        assert!(daemon.list_passkeys().await.unwrap().is_empty());

        // Signed in until it comes, it is registered.
        daemon.set_presence(Via::Myllra);
        let started = daemon.register_passkey("laptop".into()).await.unwrap();
        register_with_a_new_passkey(&started.url).await;
        let outcome = daemon.ceremony(&started.ceremony, wait).await.unwrap();
        assert!(outcome.done, "{}", outcome.message);
        assert_eq!(daemon.list_passkeys().await.unwrap().len(), 1);
        daemon.close().await;
    }
}
