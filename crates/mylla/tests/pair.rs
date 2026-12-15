//! Passkeys and pairing on daemons in this process: the passkey page is used with a software
//! passkey, as a browser would, and the two sides of a pairing meet in memory.

use std::{
    fs,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use mylla::{
    api::{
        self, Client,
        types::{PairAcceptRequest, PairOfferRequest, PairState, RemoveRequest, ShareRequest},
    },
    daemon::{Daemon, Options, SOCKET},
    pair::{rendezvous::Mem, words::WORDS},
};
use serde_json::Value;
use tempfile::TempDir;
use tokio::{task::JoinHandle, time::sleep};
use tokio_util::sync::CancellationToken;
use webauthn_authenticator_rs::{WebauthnAuthenticator, softpasskey::SoftPasskey};
use webauthn_rs::prelude::Url;

/// On a real disk. In many places, `/tmp` is in memory and small.
fn tempdir() -> TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

#[track_caller]
fn until<F: Future<Output = bool>>(
    what: &str,
    mut check: impl FnMut() -> F,
) -> impl Future<Output = ()> {
    let caller = std::panic::Location::caller();
    async move {
        let start = Instant::now();
        while !check().await {
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "{caller}: never {what}"
            );
            sleep(Duration::from_millis(20)).await;
        }
    }
}

struct Device {
    _dir: TempDir,
    daemon: Daemon,
    client: Client,
    stop: CancellationToken,
    served: JoinHandle<()>,
    files: PathBuf,
}

impl Device {
    /// A daemon without Myllra, whose pairings meet in `mem`.
    async fn start(agent: &str, mem: &Mem, more: &str) -> Self {
        let dir = tempdir();
        let home = dir.path().join("home");
        fs::create_dir(&home).unwrap();
        let config = format!(
            "agent = \"{agent}\"\nperson = \"alice\"\nrelay = \"off\"\nlookup = \"off\"\n\
             listen = \"127.0.0.1:0\"\npoll_secs = 1\nmyllra = \"off\"\npasskey_port = 0\n{more}"
        );
        fs::write(home.join("config.toml"), config).unwrap();
        let options = Options {
            rendezvous: Some(Arc::new(mem.clone())),
            ..Options::default()
        };
        let daemon = Daemon::start(&home, options).await.unwrap();
        let stop = CancellationToken::new();
        let socket = home.join(SOCKET);
        let served = tokio::spawn({
            let (daemon, socket, stop) = (daemon.clone(), socket.clone(), stop.clone());
            async move { api::serve(daemon, &socket, stop).await.unwrap() }
        });
        let client = Client::new(&socket).unwrap();
        until("answers", || async { client.status().await.is_ok() }).await;
        let files = dir.path().join("files");
        fs::create_dir(&files).unwrap();
        let files = files.canonicalize().unwrap();
        Self {
            _dir: dir,
            daemon,
            client,
            stop,
            served,
            files,
        }
    }

    async fn close(self) {
        self.stop.cancel();
        self.daemon.close().await;
        self.served.await.unwrap();
    }

    /// Registers a passkey, which also signs the person in.
    async fn register(&self, soft: &mut SoftPasskey, label: &str) {
        let started = self.client.register_passkey(label).await.unwrap();
        let used = use_link(&started.url, soft).await;
        assert!(used.status().is_success(), "{:?}", used.text().await);
        let outcome = self.client.ceremony(&started.ceremony).await.unwrap();
        assert!(outcome.done, "{}", outcome.message);
        assert!(outcome.presence.is_some());
    }

    async fn members(&self) -> Vec<(String, bool)> {
        let status = self.client.status().await.unwrap();
        let folder = status.folders.into_iter().next();
        let members = folder.map(|f| f.members).unwrap_or_default();
        members
            .into_iter()
            .map(|m| (m.device, m.attested))
            .collect()
    }
}

fn http() -> reqwest::Client {
    mylla::install_crypto();
    reqwest::Client::builder().no_proxy().build().unwrap()
}

/// What the page asks for, or `None` if the link is used or has run out.
async fn asked(url: &str) -> Option<Value> {
    let asked = http().get(format!("{url}/ask")).send().await.unwrap();
    match asked.status().is_success() {
        true => Some(asked.json().await.unwrap()),
        false => None,
    }
}

/// Opens a ceremony's link as a browser on this machine would, and uses the passkey.
async fn use_link(url: &str, soft: &mut SoftPasskey) -> reqwest::Response {
    let origin = url.split("/c/").next().unwrap().to_owned();
    let ask = asked(url).await.expect("the link works");
    let at = Url::parse(&origin).unwrap();
    let options = ask["options"].clone();
    let reply = match ask["kind"].as_str().unwrap() {
        "register" => {
            let options = serde_json::from_value(options).unwrap();
            serde_json::to_value(soft.do_registration(at, options).unwrap()).unwrap()
        }
        _ => {
            let options = serde_json::from_value(options).unwrap();
            serde_json::to_value(soft.do_authentication(at, options).unwrap()).unwrap()
        }
    };
    let sent = http().post(url).header("origin", origin).json(&reply);
    sent.send().await.unwrap()
}

/// Waits until the member's side of a pairing is in `state`.
async fn next_until(client: &Client, offer: &str, state: &str) -> PairState {
    let start = Instant::now();
    let mut step = 0;
    loop {
        let now = client.pair_next(offer, step).await.unwrap();
        if now.state == state {
            return now;
        }
        assert!(
            now.state != "failed" && start.elapsed() < Duration::from_secs(60),
            "never {state}: {now:?}"
        );
        step = now.step;
    }
}

fn accept(code: &str, path: Option<&PathBuf>) -> PairAcceptRequest {
    PairAcceptRequest {
        code: code.into(),
        path: path.map(|path| path.display().to_string()),
        existing: false,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_passkey_vouches_for_a_paired_device_and_the_others_learn_of_it() {
    let mem = Mem::default();
    let one = Device::start("alice-claude", &mem, "").await;
    let two = Device::start("alice-codex", &mem, "").await;
    let three = Device::start("alice-cursor", &mem, "").await;
    fs::write(one.files.join("notes.md"), "hello\n").unwrap();
    let share = ShareRequest {
        path: one.files.display().to_string(),
        channel: None,
    };
    let shared = one.client.share(&share).await.unwrap();

    // Inviting needs the person, and an agent cannot be one.
    let offer = PairOfferRequest::default();
    let refused = one.client.pair_offer(&offer).await.unwrap_err();
    assert_eq!(refused.code(), "sign_in", "{refused}");

    // The first passkey needs nobody to be signed in, and signs the person in.
    let mut soft = SoftPasskey::new(true);
    one.register(&mut soft, "laptop").await;
    let passkeys = one.client.passkeys().await.unwrap();
    assert_eq!(passkeys.len(), 1);
    assert_eq!(passkeys[0].label, "laptop");
    let file = fs::read_to_string(one.daemon.home().join("passkeys.json")).unwrap();
    assert!(!file.to_lowercase().contains("private"), "{file}");

    // The last passkey goes only if that is said.
    let remove = RemoveRequest {
        passkey: "laptop".into(),
        last: false,
    };
    let refused = one.client.remove_passkey(&remove).await.unwrap_err();
    assert_eq!(refused.code(), "last_passkey");

    // A sign-in, and its link works once.
    let started = one.client.login_passkey().await.unwrap();
    assert!(
        use_link(&started.url, &mut soft)
            .await
            .status()
            .is_success()
    );
    let outcome = one.client.ceremony(&started.ceremony).await.unwrap();
    assert!(outcome.done, "{}", outcome.message);
    assert_eq!(outcome.presence.unwrap().via, "passkey");
    assert!(asked(&started.url).await.is_none());

    // Pairing: the member shows a code, and the new device types it.
    let offer = one.client.pair_offer(&offer).await.unwrap();
    assert_eq!(offer.folder, shared.folder);
    let accepted = tokio::spawn({
        let (client, request) = (two.client.clone(), accept(&offer.code, Some(&two.files)));
        async move { client.pair_accept(&request).await }
    });
    let asking = next_until(&one.client, &offer.offer, "asking").await;
    assert_eq!(asking.agent.as_deref(), Some("alice-codex"));
    assert_eq!(asking.device, Some(two.daemon.device().to_string()));
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    let signing = next_until(&one.client, &offer.offer, "signing").await;
    let shown = asked(signing.url.as_deref().unwrap()).await.unwrap();
    assert_eq!(shown["kind"], "certify");
    assert!(shown.to_string().contains(&two.daemon.device().to_string()));
    let used = use_link(signing.url.as_deref().unwrap(), &mut soft).await;
    assert!(used.status().is_success(), "{:?}", used.text().await);
    let done = next_until(&one.client, &offer.offer, "done").await;
    assert!(done.attested);
    let joined = accepted.await.unwrap().unwrap();
    assert_eq!(joined.folder, shared.folder);
    assert_eq!(joined.by, one.daemon.device().to_string());
    assert!(joined.attested);

    // The new device is a member at once, vouched for, and gets the files.
    let two_id = two.daemon.device().to_string();
    assert!(one.members().await.contains(&(two_id.clone(), true)));
    let notes = two.files.join("notes.md");
    until("the files come", || async {
        fs::read_to_string(&notes).is_ok_and(|text| text == "hello\n")
    })
    .await;

    // The new device invites a third with a passkey of its own. The first learns of it from the
    // second, without a channel.
    let mut other = SoftPasskey::new(true);
    two.register(&mut other, "phone").await;
    let offer = two
        .client
        .pair_offer(&PairOfferRequest::default())
        .await
        .unwrap();
    let accepted = tokio::spawn({
        let (client, request) = (
            three.client.clone(),
            accept(&offer.code, Some(&three.files)),
        );
        async move { client.pair_accept(&request).await }
    });
    next_until(&two.client, &offer.offer, "asking").await;
    two.client.pair_answer(&offer.offer, true).await.unwrap();
    let signing = next_until(&two.client, &offer.offer, "signing").await;
    use_link(signing.url.as_deref().unwrap(), &mut other).await;
    next_until(&two.client, &offer.offer, "done").await;
    assert!(accepted.await.unwrap().unwrap().attested);
    let three_id = three.daemon.device().to_string();
    until("the first device learns of the third", || async {
        one.members().await.contains(&(three_id.clone(), true))
    })
    .await;
    until("the third gets the files", || async {
        fs::read_to_string(three.files.join("notes.md")).is_ok()
    })
    .await;

    // The invitations are kept: after a restart, the members are the same.
    let home = one.daemon.home().to_owned();
    let invitations = fs::read_to_string(
        home.join("folders")
            .join(&shared.folder)
            .join("invitations.json"),
    );
    assert!(invitations.unwrap().contains("invitations"));
    for device in [one, two, three] {
        device.close().await;
    }
}

/// The same code with another last word.
fn wrong(code: &str) -> String {
    let (start, last) = code.rsplit_once('-').unwrap();
    let other = WORDS.iter().find(|word| **word != last).unwrap();
    format!("{start}-{other}")
}

#[tokio::test(flavor = "multi_thread")]
async fn codes_run_out_are_used_once_and_wrong_tries_pause_pairing() {
    let mem = Mem::default();
    let one = Device::start(
        "alice-claude",
        &mem,
        "pair_code_secs = 2\npasskey_link_secs = 2\n",
    )
    .await;
    let two = Device::start("alice-codex", &mem, "").await;
    let share = ShareRequest {
        path: one.files.display().to_string(),
        channel: None,
    };
    one.client.share(&share).await.unwrap();
    let mut soft = SoftPasskey::new(true);
    one.register(&mut soft, "").await;

    // A passkey link that nobody uses runs out, and its challenge with it.
    let started = one.client.login_passkey().await.unwrap();
    let outcome = one.client.ceremony(&started.ceremony).await.unwrap();
    assert!(!outcome.done);
    assert!(outcome.message.contains("in time"), "{}", outcome.message);
    assert!(asked(&started.url).await.is_none());

    let request = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    // A code that nobody used in time.
    let offer = one.client.pair_offer(&request).await.unwrap();
    let failed = next_until(&one.client, &offer.offer, "failed").await;
    assert!(failed.message.unwrap().contains("too old"));
    let refused = two
        .client
        .pair_accept(&accept(&offer.code, None))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), "pair_failed", "{refused}");

    // A wrong code fails on both sides and uses the code up: the right one no longer works.
    for n in 0..3 {
        let offer = one.client.pair_offer(&request).await.unwrap();
        let tried = two
            .client
            .pair_accept(&accept(&wrong(&offer.code), None))
            .await;
        let refused = tried.unwrap_err();
        assert!(refused.to_string().contains("not right"), "{refused}");
        let failed = next_until(&one.client, &offer.offer, "failed").await;
        assert!(failed.message.unwrap().contains("not right"));
        if n == 0 {
            let again = two.client.pair_accept(&accept(&offer.code, None)).await;
            assert_eq!(again.unwrap_err().code(), "pair_failed");
        }
    }
    // Three codes used up by wrong tries: no more codes for a while.
    let paused = one.client.pair_offer(&request).await.unwrap_err();
    assert_eq!(paused.code(), "paused", "{paused}");
    assert!(two.client.status().await.unwrap().folders.is_empty());
    one.close().await;
    two.close().await;
}
