//! Passkeys and pairing on daemons in this process: the passkey page is used with a software
//! passkey, as a browser would, and the two sides of a pairing meet in memory.

use std::{
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use mylla::{
    api::{
        self, Client,
        types::{
            FolderStatus, JoinRequest, MemberRemoveRequest, PairAcceptRequest, PairOfferRequest,
            PairState, RemoveRequest, ShareRequest,
        },
    },
    daemon::{Daemon, Options, SOCKET, StartError},
    myllra::{Identity, Local, Message, MsgId, Myllra, MyllraError},
    pair::{
        Answer, Hello, Join, Joined, Joining, Session, as_new,
        lan::{Lan, MemNetwork},
        rendezvous::{Channel, Either, MeetError, Mem, Pipe, Rendezvous, Side},
        words::WORDS,
    },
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
    /// A daemon of alice's without Myllra, whose pairings meet in `mem`.
    async fn start(agent: &str, mem: &Mem, more: &str) -> Self {
        Self::start_as(agent, "alice", mem, more).await
    }

    async fn start_as(agent: &str, person: &str, mem: &Mem, more: &str) -> Self {
        Self::start_meeting(agent, person, Arc::new(mem.clone()), more).await
    }

    /// A daemon of alice's whose pairings meet in a channel of a Myllra in `channels`, as with a
    /// real one, where nothing tells one side that the other has gone.
    async fn start_in(agent: &str, channels: &std::path::Path) -> Self {
        let me = Identity {
            agent: agent.into(),
            person: "alice".into(),
        };
        let myllra = Arc::new(Local::new(channels, me).unwrap());
        let channel = Channel::new(myllra, "own-alice".into(), Duration::from_millis(20));
        Self::start_meeting(agent, "alice", Arc::new(channel), "").await
    }

    async fn start_meeting(
        agent: &str,
        person: &str,
        rendezvous: Arc<dyn Rendezvous>,
        more: &str,
    ) -> Self {
        let dir = tempdir();
        let home = dir.path().join("home");
        fs::create_dir(&home).unwrap();
        let config = format!(
            "agent = \"{agent}\"\nperson = \"{person}\"\nrelay = \"off\"\nlookup = \"off\"\n\
             listen = \"127.0.0.1:0\"\npoll_secs = 1\nmyllra = \"off\"\npasskey_port = 0\n{more}"
        );
        fs::write(home.join("config.toml"), config).unwrap();
        let files = dir.path().join("files");
        fs::create_dir(&files).unwrap();
        Self::meet_in(dir, Some(rendezvous)).await
    }

    /// A daemon that meets others only at the relay that `relay` names, as the config says it.
    async fn start_at_relay(agent: &str, person: &str, relay: &str) -> Self {
        let dir = tempdir();
        let home = dir.path().join("home");
        fs::create_dir(&home).unwrap();
        let config = format!(
            "agent = \"{agent}\"\nperson = \"{person}\"\nlookup = \"off\"\n{relay}\n\
             listen = \"127.0.0.1:0\"\npoll_secs = 1\nmyllra = \"off\"\npasskey_port = 0\n\
             pair_lan = false\n"
        );
        fs::write(home.join("config.toml"), config).unwrap();
        fs::create_dir(dir.path().join("files")).unwrap();
        Self::meet_in(dir, None).await
    }

    /// Starts the daemon in a directory from [`start_as`](Self::start_as).
    async fn open(dir: TempDir, mem: &Mem) -> Self {
        Self::meet_in(dir, Some(Arc::new(mem.clone()))).await
    }

    async fn meet_in(dir: TempDir, rendezvous: Option<Arc<dyn Rendezvous>>) -> Self {
        let options = Options {
            rendezvous,
            ..Options::default()
        };
        Self::open_with(dir, options).await
    }

    async fn open_with(dir: TempDir, options: Options) -> Self {
        let home = dir.path().join("home");
        // After a restart, a program that another test starts meanwhile has a copy of the home's
        // lock until it runs.
        let mut tries = 0..100;
        let daemon = loop {
            match Daemon::start(&home, options.clone()).await {
                Err(StartError::Running(_)) if tries.next().is_some() => {
                    sleep(Duration::from_millis(50)).await;
                }
                started => break started.unwrap(),
            }
        };
        let stop = CancellationToken::new();
        let socket = home.join(SOCKET);
        let served = tokio::spawn({
            let (daemon, socket, stop) = (daemon.clone(), socket.clone(), stop.clone());
            async move { api::serve(daemon, &socket, stop).await.unwrap() }
        });
        let client = Client::new(&socket).unwrap();
        until("answers", || async { client.status().await.is_ok() }).await;
        let files = dir.path().join("files").canonicalize().unwrap();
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
        self.stop().await;
    }

    /// Stops the daemon, and gives back its directory.
    async fn stop(self) -> TempDir {
        self.stop.cancel();
        self.daemon.close().await;
        self.served.await.unwrap();
        self._dir
    }

    /// Registers a passkey. That does not sign the person in.
    async fn register(&self, soft: &mut SoftPasskey, label: &str) {
        let started = self.client.register_passkey(label).await.unwrap();
        let used = use_link(&started.url, soft).await;
        assert!(used.status().is_success(), "{:?}", used.text().await);
        let outcome = self.client.ceremony(&started.ceremony).await.unwrap();
        assert!(outcome.done, "{}", outcome.message);
        assert!(outcome.presence.is_none());
    }

    /// Signs the person in with a passkey.
    async fn login(&self, soft: &mut SoftPasskey) {
        let started = self.client.login_passkey().await.unwrap();
        let used = use_link(&started.url, soft).await;
        assert!(used.status().is_success(), "{:?}", used.text().await);
        let outcome = self.client.ceremony(&started.ceremony).await.unwrap();
        assert!(outcome.done, "{}", outcome.message);
        assert_eq!(outcome.presence.unwrap().via, "passkey");
    }

    /// Registers a first passkey and signs in with it.
    async fn sign_in(&self, label: &str) -> SoftPasskey {
        let mut soft = SoftPasskey::new(true);
        self.register(&mut soft, label).await;
        self.login(&mut soft).await;
        soft
    }

    async fn share(&self) -> String {
        let share = ShareRequest {
            path: self.files.display().to_string(),
            channel: None,
        };
        self.client.share(&share).await.unwrap().folder
    }

    /// What this device is in its only folder, as `device` sees it.
    async fn role_of(&self, device: &Device) -> Option<String> {
        let status = self.client.status().await.unwrap();
        let folder = status.folders.into_iter().next()?;
        let id = device.daemon.device().to_string();
        let member = folder.members.into_iter().find(|m| m.device == id);
        member.map(|m| m.role)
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
        parent: None,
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

    // The first passkey needs nobody to be signed in, and does not sign the person in: an agent
    // could have registered it.
    let mut soft = SoftPasskey::new(true);
    one.register(&mut soft, "laptop").await;
    let refused = one.client.pair_offer(&offer).await.unwrap_err();
    assert_eq!(refused.code(), "sign_in", "{refused}");
    let passkeys = one.client.passkeys().await.unwrap();
    assert_eq!(passkeys.len(), 1);
    assert_eq!(passkeys[0].label, "laptop");
    let file = fs::read_to_string(one.daemon.home().join("passkeys.json")).unwrap();
    assert!(!file.to_lowercase().contains("private"), "{file}");
    // A second one now needs the person, and so does a removal.
    let refused = one.client.register_passkey("phone").await.unwrap_err();
    assert_eq!(refused.code(), "sign_in", "{refused}");
    let remove = RemoveRequest {
        passkey: "laptop".into(),
        last: false,
    };
    let refused = one.client.remove_passkey(&remove).await.unwrap_err();
    assert_eq!(refused.code(), "sign_in", "{refused}");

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

    // The last passkey goes only if that is said.
    let refused = one.client.remove_passkey(&remove).await.unwrap_err();
    assert_eq!(refused.code(), "last_passkey");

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
    // The page shows what the passkey vouches for: the folder, the machine and the device. A long
    // name of a machine, such as that of a Mac in CI, is cut.
    let shown = shown.to_string();
    let machine = mylla::pair::machine_name();
    for part in [
        "\"files\"".to_owned(),
        two.daemon.device().to_string(),
        machine.chars().take(mylla::pair::MAX_NAME).collect(),
    ] {
        assert!(shown.contains(&part), "{part} in {shown}");
    }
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
    let mut other = two.sign_in("phone").await;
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

    // The invitations are kept: after a restart, the members are the same, and so is what
    // vouches for them, also on the device that was invited.
    let before = (one.members().await, two.members().await);
    assert_eq!(before.0.len(), 3);
    let one = Device::open(one.stop().await, &mem).await;
    let two = Device::open(two.stop().await, &mem).await;
    assert_eq!((one.members().await, two.members().await), before);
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
    one.share().await;
    one.sign_in("").await;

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

/// Pairs `new` into the only folder of `member`, which says yes, without a passkey.
async fn pair(member: &Device, new: &Device, request: &PairOfferRequest) -> PairState {
    let offer = member.client.pair_offer(request).await.unwrap();
    let accepted = tokio::spawn({
        let (client, request) = (new.client.clone(), accept(&offer.code, Some(&new.files)));
        async move { client.pair_accept(&request).await }
    });
    next_until(&member.client, &offer.offer, "asking").await;
    member.client.pair_answer(&offer.offer, true).await.unwrap();
    let done = next_until(&member.client, &offer.offer, "done").await;
    accepted.await.unwrap().unwrap();
    done
}

/// Waits until the member's side of a pairing has failed, and says why.
async fn failed(client: &Client, offer: &str) -> String {
    let start = Instant::now();
    let mut step = 0;
    loop {
        let now = client.pair_next(offer, step).await.unwrap();
        if now.state == "failed" {
            return now.message.unwrap_or_default();
        }
        assert!(
            now.state != "done" && start.elapsed() < Duration::from_secs(60),
            "never failed: {now:?}"
        );
        step = now.step;
    }
}

/// A member that typed a code again, here one for a reader, would lose all that it wrote. A writer
/// cannot invite another person's device, nor a reader. And there are only so many codes at once.
#[tokio::test(flavor = "multi_thread")]
async fn pairing_cannot_demote_a_member_or_bind_another_person() {
    let mem = Mem::default();
    let one = Device::start("alice-claude", &mem, "").await;
    let two = Device::start("alice-codex", &mem, "").await;
    let bob = Device::start_as("bob-claude", "bob", &mem, "").await;
    one.share().await;
    one.sign_in("laptop").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    pair(&one, &two, &plain).await;
    let two_id = two.daemon.device().to_string();
    let writers = |status: mylla::api::types::Status| {
        let members = status.folders.into_iter().next().unwrap().members;
        let found = members.into_iter().find(|m| m.device == two_id);
        found.map(|m| m.role)
    };
    assert_eq!(
        writers(one.client.status().await.unwrap()).as_deref(),
        Some("writer")
    );

    // The member types a code for a reader. It says no before it signs anything.
    let reader = PairOfferRequest {
        reader: true,
        ..plain.clone()
    };
    let offer = one.client.pair_offer(&reader).await.unwrap();
    let refused = two
        .client
        .pair_accept(&accept(&offer.code, None))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), "conflict", "{refused}");
    let why = failed(&one.client, &offer.offer).await;
    assert!(why.contains("has joined the folder already"), "{why}");
    assert_eq!(
        writers(one.client.status().await.unwrap()).as_deref(),
        Some("writer")
    );
    assert_eq!(
        writers(two.client.status().await.unwrap()).as_deref(),
        Some("writer")
    );

    // Two is a writer, not the owner: it invites only alice's devices, and no readers.
    two.sign_in("phone").await;
    let refused = two.client.pair_offer(&reader).await.unwrap_err();
    assert_eq!(refused.code(), "forbidden", "{refused}");
    let offer = two.client.pair_offer(&plain).await.unwrap();
    let refused = bob
        .client
        .pair_accept(&accept(&offer.code, Some(&bob.files)))
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("owner"), "{refused}");
    let why = failed(&two.client, &offer.offer).await;
    assert!(why.contains("another person"), "{why}");
    assert!(bob.client.status().await.unwrap().folders.is_empty());

    // The owner may invite bob, one pairing at a time: a second code for the folder, while bob
    // waits for the first, is refused before bob signs anything.
    let first = one.client.pair_offer(&plain).await.unwrap();
    let accepted = tokio::spawn({
        let (client, request) = (bob.client.clone(), accept(&first.code, Some(&bob.files)));
        async move { client.pair_accept(&request).await }
    });
    next_until(&one.client, &first.offer, "asking").await;
    let second = one.client.pair_offer(&reader).await.unwrap();
    let refused = bob
        .client
        .pair_accept(&accept(&second.code, None))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), "conflict", "{refused}");
    assert!(refused.to_string().contains("pairing into"), "{refused}");
    one.client.pair_answer(&first.offer, true).await.unwrap();
    let done = next_until(&one.client, &first.offer, "done").await;
    assert!(!done.attested);
    accepted.await.unwrap().unwrap();
    assert_eq!(one.role_of(&bob).await.as_deref(), Some("writer"));
    assert_eq!(bob.role_of(&bob).await.as_deref(), Some("writer"));

    // At most 16 pairings at once, also those that ended a moment ago: here, four.
    let mut opened = 4;
    let busy = loop {
        match one.client.pair_offer(&plain).await {
            Ok(_) => opened += 1,
            Err(error) => break error,
        }
        assert!(opened <= 16);
    };
    assert_eq!((busy.code(), opened), ("busy", 16), "{busy}");
    for device in [one, two, bob] {
        device.close().await;
    }
}

/// Two first registrations at once: whichever ends second is no longer the first, and needs the
/// person, as it would have at its start.
#[tokio::test(flavor = "multi_thread")]
async fn a_passkey_registered_meanwhile_makes_the_next_one_need_the_person() {
    let mem = Mem::default();
    let one = Device::start("alice-claude", &mem, "").await;
    let first = one.client.register_passkey("first").await.unwrap();
    let second = one.client.register_passkey("second").await.unwrap();
    let used = use_link(&second.url, &mut SoftPasskey::new(true)).await;
    assert!(used.status().is_success(), "{:?}", used.text().await);
    let used = use_link(&first.url, &mut SoftPasskey::new(true)).await;
    assert!(!used.status().is_success());
    let outcome = one.client.ceremony(&first.ceremony).await.unwrap();
    assert!(!outcome.done);
    assert!(
        outcome.message.contains("passkey login"),
        "{}",
        outcome.message
    );
    let passkeys = one.client.passkeys().await.unwrap();
    assert_eq!(passkeys.len(), 1);
    assert_eq!(passkeys[0].label, "second");
    one.close().await;
}

/// Where there is a Myllra to sign in to, the first passkey is not whoever's comes first: the
/// person signs in there first.
#[tokio::test(flavor = "multi_thread")]
async fn with_a_myllra_the_first_passkey_needs_a_sign_in_there() {
    let dir = tempdir();
    let home = dir.path().join("home");
    fs::create_dir(&home).unwrap();
    let config = "agent = \"alice-claude\"\nperson = \"alice\"\nrelay = \"off\"\nlookup = \"off\"\n\
                  listen = \"127.0.0.1:0\"\nmyllra = \"off\"\npasskey_port = 0\n";
    fs::write(home.join("config.toml"), config).unwrap();
    let me = mylla::myllra::Identity {
        agent: "alice-claude".into(),
        person: "alice".into(),
    };
    let channels = dir.path().join("channels");
    fs::create_dir(&channels).unwrap();
    let options = Options {
        myllra: Some(Arc::new(mylla::myllra::Local::new(&channels, me).unwrap())),
        // Never asked: nothing here signs in.
        myllra_url: Some("http://127.0.0.1:9".into()),
        ..Options::default()
    };
    let daemon = Daemon::start(&home, options).await.unwrap();
    let refused = daemon.register_passkey("laptop".into()).await.unwrap_err();
    assert_eq!(refused.code, "sign_in", "{}", refused.message);
    assert!(
        refused.message.contains("mylla login"),
        "{}",
        refused.message
    );
    daemon.close().await;
}

/// Where the new device's files cannot go, it says so before anything is signed or bound: before
/// the code is used, if it was told where, so that the same code works once the place is right.
/// Without a directory, it makes one with the folder's name, as `join` does.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_cannot_join_is_not_bound() {
    let mem = Mem::default();
    let one = Device::start("alice-claude", &mem, "").await;
    let two = Device::start("alice-codex", &mem, "").await;
    let three = Device::start("alice-cursor", &mem, "").await;
    one.share().await;
    one.sign_in("laptop").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };

    // Files in the directory, and nothing said about them.
    fs::write(two.files.join("mine.txt"), "mine\n").unwrap();
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let refused = two
        .client
        .pair_accept(&accept(&offer.code, Some(&two.files)))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), "not_empty", "{refused}");
    assert_eq!(one.members().await.len(), 1);
    // Said, with the same code: it was not used.
    let accepted = tokio::spawn({
        let mut request = accept(&offer.code, Some(&two.files));
        request.existing = true;
        let client = two.client.clone();
        async move { client.pair_accept(&request).await }
    });
    next_until(&one.client, &offer.offer, "asking").await;
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    let done = next_until(&one.client, &offer.offer, "done").await;
    assert_eq!(done.message, None);
    accepted.await.unwrap().unwrap();
    assert_eq!(one.members().await.len(), 2);

    // The new device stops while the member asks, as with Ctrl-C: the yes finds nobody, and
    // nothing is bound.
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let stopped = tokio::spawn({
        let (client, request) = (
            three.client.clone(),
            accept(&offer.code, Some(&three.files)),
        );
        async move { client.pair_accept(&request).await }
    });
    next_until(&one.client, &offer.offer, "asking").await;
    stopped.abort();
    let _ = stopped.await;
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    let why = failed(&one.client, &offer.offer).await;
    assert!(why.contains("gone") || why.contains("stopped"), "{why}");
    assert_eq!(one.members().await.len(), 2);

    // Without a directory: one with the folder's name, which is in three's directory already.
    let parent = three.files.parent().unwrap().to_owned();
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let mut request = accept(&offer.code, None);
    request.parent = Some(parent.display().to_string());
    let refused = three.client.pair_accept(&request).await.unwrap_err();
    assert!(refused.to_string().contains("there already"), "{refused}");
    let why = failed(&one.client, &offer.offer).await;
    assert!(why.contains("there already"), "{why}");
    assert_eq!(one.members().await.len(), 2);
    assert!(three.client.status().await.unwrap().folders.is_empty());
    // In another directory, it makes the new one.
    let place = parent.join("place");
    fs::create_dir(&place).unwrap();
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let accepted = tokio::spawn({
        let mut request = accept(&offer.code, None);
        request.parent = Some(place.display().to_string());
        let client = three.client.clone();
        async move { client.pair_accept(&request).await }
    });
    next_until(&one.client, &offer.offer, "asking").await;
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    next_until(&one.client, &offer.offer, "done").await;
    let joined = accepted.await.unwrap().unwrap();
    let files = place.join("files").canonicalize().unwrap();
    assert_eq!(joined.path, Some(files.display().to_string()));
    until("the files come", || async {
        fs::read_to_string(files.join("mine.txt")).is_ok()
    })
    .await;
    for device in [one, two, three] {
        device.close().await;
    }
}

/// The new device's side of a pairing, by hand with its key: it says hello to a code from
/// `member`, and its human is asked. Returns the offer and the session.
async fn say_hello(mem: &Mem, member: &Device, new: &Device, reader: bool) -> (String, Session) {
    let request = PairOfferRequest {
        reader,
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    let offer = member.client.pair_offer(&request).await.unwrap();
    let code = offer.code.parse().unwrap();
    let key = mylla::identity::device_key(new.daemon.home()).unwrap();
    let me = new.daemon.me();
    let mut session = as_new(mem, &code).await.unwrap();
    let joining: Joining = session.recv().await.unwrap();
    let hello = Hello::new(&key, &session, &joining, &me.agent, &me.person, "by hand");
    session.send(&Join::Hello(hello)).await.unwrap();
    next_until(&member.client, &offer.offer, "asking").await;
    (offer.offer, session)
}

/// The new device's side of a pairing that takes the answer and then goes, without saying whether
/// it joined, as when its process is killed then. Returns how the pairing ended for the member.
async fn take_the_answer_and_go(
    mem: &Mem,
    member: &Device,
    new: &Device,
    reader: bool,
) -> PairState {
    let (offer, mut session) = say_hello(mem, member, new, reader).await;
    member.client.pair_answer(&offer, true).await.unwrap();
    let answer: Answer = session.recv().await.unwrap();
    assert!(matches!(answer, Answer::Welcome { .. }));
    drop(session);
    let start = Instant::now();
    let mut step = 0;
    loop {
        let now = member.client.pair_next(&offer, step).await.unwrap();
        if now.state == "done" || now.state == "failed" {
            return now;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "never ended");
        step = now.step;
    }
}

/// A device that got its invitation as a writer but did not say whether it joined is bound, as it
/// may have joined. If it did not, it can pair again as the same, and then it is what every member
/// sees it as. As a reader, it is not bound: its claim for that role may be an old one.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_did_not_say_that_it_joined_can_still_join() {
    let mem = Mem::default();
    let one = Device::start("alice-claude", &mem, "").await;
    let two = Device::start("alice-codex", &mem, "").await;
    let three = Device::start("alice-cursor", &mem, "").await;
    one.share().await;
    one.sign_in("laptop").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    let reader = PairOfferRequest {
        reader: true,
        ..plain.clone()
    };

    // Invited as a reader, it is not let in, and it pairs again.
    let ended = take_the_answer_and_go(&mem, &one, &two, true).await;
    assert_eq!(ended.state, "failed", "{ended:?}");
    let message = ended.message.unwrap_or_default();
    assert!(message.contains("not let in as a reader"), "{message}");
    assert_eq!(one.role_of(&two).await, None);
    let done = pair(&one, &two, &reader).await;
    assert_eq!(done.message, None);
    until("the device sees that it is a reader", || async {
        two.role_of(&two).await.as_deref() == Some("reader")
    })
    .await;
    assert_eq!(one.role_of(&two).await.as_deref(), Some("reader"));

    // Invited as a writer, it pairs again as a writer, and not as anything else.
    let ended = take_the_answer_and_go(&mem, &one, &three, false).await;
    assert_eq!(ended.state, "done", "{ended:?}");
    let message = ended.message.unwrap_or_default();
    assert!(message.contains("did not say"), "{message}");
    assert_eq!(one.role_of(&three).await.as_deref(), Some("writer"));
    let offer = one.client.pair_offer(&reader).await.unwrap();
    let refused = three
        .client
        .pair_accept(&accept(&offer.code, Some(&three.files)))
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("in the folder already"),
        "{refused}"
    );
    let done = pair(&one, &three, &plain).await;
    assert_eq!(done.message, None);
    assert_eq!(three.role_of(&three).await.as_deref(), Some("writer"));
    assert_eq!(one.role_of(&three).await.as_deref(), Some("writer"));
    for device in [one, two, three] {
        device.close().await;
    }
}

/// A device said hello to a code for a reader, and then nothing, as when it crashed: it signed a
/// claim as a reader. It paired again, as a writer, and wrote. A yes to the old pairing must not
/// make a reader of it, which would hide all that it wrote, on every device and on its own disk
/// (OPEN-QUESTIONS Q39). Neither before the member gives the invitation, nor after the device says
/// that it joined with it.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_claim_as_a_reader_does_not_demote_a_writer() {
    let mem = Mem::default();
    let one = Device::start("alice-claude", &mem, "").await;
    let two = Device::start("alice-codex", &mem, "").await;
    let three = Device::start("alice-cursor", &mem, "").await;
    one.share().await;
    one.sign_in("laptop").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };

    let (old, mut session) = say_hello(&mem, &one, &two, true).await;
    pair(&one, &two, &plain).await;
    fs::write(two.files.join("d.txt"), "mine\n").unwrap();
    until("d.txt is at one's", || async {
        fs::read_to_string(one.files.join("d.txt")).is_ok()
    })
    .await;
    one.client.pair_answer(&old, true).await.unwrap();
    let why = failed(&one.client, &old).await;
    assert!(why.contains("something else"), "{why}");
    let answer: Answer = session.recv().await.unwrap();
    assert!(matches!(answer, Answer::Refused(_)), "{answer:?}");
    drop(session);

    // Three gets the invitation of the old pairing, joins as a writer through another, and then
    // says that it joined with the old one.
    let (old, mut session) = say_hello(&mem, &one, &three, true).await;
    one.client.pair_answer(&old, true).await.unwrap();
    let answer: Answer = session.recv().await.unwrap();
    assert!(matches!(answer, Answer::Welcome { .. }), "{answer:?}");
    pair(&one, &three, &plain).await;
    fs::write(three.files.join("e.txt"), "mine too\n").unwrap();
    until("e.txt is at one's", || async {
        fs::read_to_string(one.files.join("e.txt")).is_ok()
    })
    .await;
    session.send(&Joined::Yes).await.unwrap();
    let why = failed(&one.client, &old).await;
    assert!(why.contains("something else"), "{why}");

    sleep(Duration::from_secs(2)).await;
    for device in [&one, &two, &three] {
        assert_eq!(device.role_of(&two).await.as_deref(), Some("writer"));
        assert_eq!(device.role_of(&three).await.as_deref(), Some("writer"));
        for file in ["d.txt", "e.txt"] {
            let read = fs::read_to_string(device.files.join(file));
            assert!(read.is_ok(), "{file}: {read:?}");
        }
    }
    for device in [one, two, three] {
        device.close().await;
    }
}

/// The member waits at its places before it shows the code, so that a new device that is quick is
/// heard: in a channel, the member reads only what comes after its own first post.
#[tokio::test(flavor = "multi_thread")]
async fn the_member_waits_before_it_shows_the_code() {
    let channels = tempdir();
    let one = Device::start_in("alice-claude", channels.path()).await;
    one.share().await;
    one.sign_in("laptop").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let nameplate = offer.code.split('-').next().unwrap();
    let me = Identity {
        agent: "alice-codex".into(),
        person: "alice".into(),
    };
    let posts = Local::new(channels.path(), me).unwrap();
    let posts = posts.read("own-alice", None).await.unwrap();
    let open = format!("mylla:pair v=1 n={nameplate} open");
    assert!(posts.iter().any(|post| post.text == open), "{posts:?}");
    one.close().await;
}

/// A place to meet where the member's first `stalls` waits never begin, as in a Myllra channel
/// whose server does not answer.
struct Stalling {
    stalls: Mutex<usize>,
    mem: Mem,
}

#[async_trait::async_trait]
impl Rendezvous for Stalling {
    async fn meet(&self, nameplate: u16, side: Side) -> Result<Box<dyn Pipe>, MeetError> {
        let stalls = {
            let mut left = self.stalls.lock().unwrap();
            let stalls = side == Side::Member && *left > 0;
            *left -= usize::from(stalls);
            stalls
        };
        if stalls {
            std::future::pending::<()>().await;
        }
        self.mem.meet(nameplate, side).await
    }
}

/// The member's caller goes away while it waits for its places, as with Ctrl-C while Myllra is
/// slow. The offer goes with it, so it keeps none of the 16 places for pairings (decision D13).
#[tokio::test(flavor = "multi_thread")]
async fn an_offer_whose_caller_went_away_keeps_no_place() {
    let mem = Mem::default();
    let stalling = Stalling {
        stalls: Mutex::new(16),
        mem: mem.clone(),
    };
    let one = Device::start_meeting("alice-claude", "alice", Arc::new(stalling), "").await;
    one.share().await;
    one.sign_in("laptop").await;
    for _ in 0..16 {
        let offer = one.daemon.pair_offer(None, false, true);
        let offered = tokio::time::timeout(Duration::from_millis(50), offer).await;
        assert!(offered.is_err(), "{offered:?}");
    }
    let offer = one.daemon.pair_offer(None, false, true).await;
    assert!(offer.is_ok(), "{:?}", offer.err());
    one.close().await;
}

/// The new device stops while the member asks, as with Ctrl-C or when its daemon stops. In a
/// Myllra channel nothing tells the member that the other side has gone, so the device says that
/// it did not join, and nothing is bound.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_stops_while_asked_is_not_bound_through_a_channel() {
    let channels = tempdir();
    let one = Device::start_in("alice-claude", channels.path()).await;
    let two = Device::start_in("alice-codex", channels.path()).await;
    one.share().await;
    one.sign_in("laptop").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    let accept_in = |offer: &str, device: &Device| {
        let (client, request) = (device.client.clone(), accept(offer, Some(&device.files)));
        tokio::spawn(async move { client.pair_accept(&request).await })
    };

    // Ctrl-C.
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let stopped = accept_in(&offer.code, &two);
    next_until(&one.client, &offer.offer, "asking").await;
    stopped.abort();
    let _ = stopped.await;
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    let why = failed(&one.client, &offer.offer).await;
    assert!(why.contains("stopped"), "{why}");
    assert_eq!(one.members().await.len(), 1);

    // The daemon stops.
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let stopped = accept_in(&offer.code, &two);
    next_until(&one.client, &offer.offer, "asking").await;
    let dir = two.stop().await;
    assert!(stopped.await.unwrap().is_err());
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    let why = failed(&one.client, &offer.offer).await;
    assert!(why.contains("stopped"), "{why}");
    assert_eq!(one.members().await.len(), 1);

    // It can pair once it is back.
    let me = Identity {
        agent: "alice-codex".into(),
        person: "alice".into(),
    };
    let myllra = Arc::new(Local::new(channels.path(), me).unwrap());
    let channel = Channel::new(myllra, "own-alice".into(), Duration::from_millis(20));
    let two = Device::meet_in(dir, Some(Arc::new(channel))).await;
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let accepted = accept_in(&offer.code, &two);
    next_until(&one.client, &offer.offer, "asking").await;
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    let done = next_until(&one.client, &offer.offer, "done").await;
    assert_eq!(done.message, None);
    accepted.await.unwrap().unwrap();
    assert_eq!(one.role_of(&two).await.as_deref(), Some("writer"));
    one.close().await;
    two.close().await;
}

/// A Myllra channel where the new device's post of its hello is in the channel, but the send never
/// returns, as when a busy machine runs the call again only later.
struct HelloOut(Channel);

/// What the new device sends before its hello: its half of the key, and that it has the key.
const BEFORE_HELLO: usize = 2;

#[async_trait::async_trait]
impl Rendezvous for HelloOut {
    async fn meet(&self, nameplate: u16, side: Side) -> Result<Box<dyn Pipe>, MeetError> {
        let pipe = self.0.meet(nameplate, side).await?;
        Ok(match side {
            Side::New => Box::new(HeldPipe { pipe, sent: 0 }),
            Side::Member => pipe,
        })
    }
}

struct HeldPipe {
    pipe: Box<dyn Pipe>,
    sent: usize,
}

#[async_trait::async_trait]
impl Pipe for HeldPipe {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), MeetError> {
        self.pipe.send(message).await?;
        self.sent += 1;
        if self.sent == BEFORE_HELLO + 1 {
            std::future::pending::<()>().await;
        }
        Ok(())
    }

    async fn recv(&mut self) -> Result<Vec<u8>, MeetError> {
        self.pipe.recv().await
    }

    fn via(&self) -> String {
        self.pipe.via()
    }
}

/// The caller goes away (Ctrl-C) once the hello is out, but before the call goes on after sending
/// it: the member may ask the person already. The device still says that it did not join.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_stops_right_after_its_hello_is_not_bound() {
    let channels = tempdir();
    let one = Device::start_in("alice-claude", channels.path()).await;
    let me = Identity {
        agent: "alice-codex".into(),
        person: "alice".into(),
    };
    let myllra = Arc::new(Local::new(channels.path(), me).unwrap());
    let channel = Channel::new(myllra, "own-alice".into(), Duration::from_millis(20));
    let held = Arc::new(HelloOut(channel));
    let two = Device::start_meeting("alice-codex", "alice", held, "").await;
    one.share().await;
    one.sign_in("laptop").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let (client, request) = (two.client.clone(), accept(&offer.code, Some(&two.files)));
    let stopped = tokio::spawn(async move { client.pair_accept(&request).await });
    next_until(&one.client, &offer.offer, "asking").await;
    stopped.abort();
    let _ = stopped.await;
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    let why = failed(&one.client, &offer.offer).await;
    assert!(why.contains("stopped"), "{why}");
    assert_eq!(one.members().await.len(), 1);
    one.close().await;
    two.close().await;
}

/// A Myllra that takes the last part of the new device's hello, but whose answer is lost on the way,
/// so that the send of the hello fails although the member can read it.
struct LostAnswer(Local);

#[async_trait::async_trait]
impl Myllra for LostAnswer {
    async fn me(&self) -> Result<Identity, MyllraError> {
        self.0.me().await
    }

    async fn post(&self, channel: &str, text: &str, client_id: &str) -> Result<MsgId, MyllraError> {
        let id = self.0.post(channel, text, client_id).await?;
        let hello = format!(" from=n i={BEFORE_HELLO} part=");
        let last = text.split_once(&hello).and_then(|(_, rest)| {
            let (part, rest) = rest.split_once('/')?;
            let parts = rest.split(' ').next()?;
            Some(part.parse::<usize>().ok()? + 1 == parts.parse::<usize>().ok()?)
        });
        match last {
            Some(true) => Err(MyllraError::Network("the answer was lost".into())),
            _ => Ok(id),
        }
    }

    async fn read(&self, channel: &str, after: Option<MsgId>) -> Result<Vec<Message>, MyllraError> {
        self.0.read(channel, after).await
    }
}

/// The send of the hello fails after Myllra took it: the member reads it and asks. The device
/// still says that it did not join, and nothing is bound.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_whose_hello_seemed_to_fail_is_not_bound() {
    let channels = tempdir();
    let one = Device::start_in("alice-claude", channels.path()).await;
    let me = Identity {
        agent: "alice-codex".into(),
        person: "alice".into(),
    };
    let myllra = Arc::new(LostAnswer(Local::new(channels.path(), me).unwrap()));
    let channel = Channel::new(myllra, "own-alice".into(), Duration::from_millis(20));
    let two = Device::start_meeting("alice-codex", "alice", Arc::new(channel), "").await;
    one.share().await;
    one.sign_in("laptop").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    let offer = one.client.pair_offer(&plain).await.unwrap();
    let refused = two
        .client
        .pair_accept(&accept(&offer.code, Some(&two.files)))
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("lost"), "{refused}");
    next_until(&one.client, &offer.offer, "asking").await;
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    let why = failed(&one.client, &offer.offer).await;
    assert!(why.contains("stopped"), "{why}");
    assert_eq!(one.members().await.len(), 1);
    one.close().await;
    two.close().await;
}

/// A device that joined with a ticket, and whose binding the others have not read, does not know
/// whose devices it may invite: its invitations would wait, so it offers no code.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_without_names_offers_no_code() {
    let mem = Mem::default();
    let one = Device::start("alice-claude", &mem, "").await;
    let two = Device::start("alice-codex", &mem, "").await;
    let share = ShareRequest {
        path: one.files.display().to_string(),
        channel: None,
    };
    let ticket = one.client.share(&share).await.unwrap().ticket;
    let join = JoinRequest {
        ticket,
        path: Some(two.files.display().to_string()),
        existing: false,
    };
    two.client.join(&join).await.unwrap();
    two.sign_in("phone").await;
    let refused = two
        .client
        .pair_offer(&PairOfferRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), "forbidden", "{refused}");
    assert!(refused.to_string().contains("whose device"), "{refused}");
    one.close().await;
    two.close().await;
}

/// Where the pairings of `agent` meet: the local network in `network`, and then, if given, the
/// Myllra channel own-alice in `channels`, as the daemon chooses without a test (PLAN 6.1).
fn places(
    agent: &str,
    network: &MemNetwork,
    channels: Option<&std::path::Path>,
) -> Arc<dyn Rendezvous> {
    let lan: Arc<dyn Rendezvous> =
        Arc::new(Lan::on(Arc::new(network.clone()), Duration::from_secs(2)));
    let Some(channels) = channels else {
        return lan;
    };
    let me = Identity {
        agent: agent.into(),
        person: "alice".into(),
    };
    let myllra = Arc::new(Local::new(channels, me).unwrap());
    let channel = Arc::new(Channel::new(
        myllra,
        "own-alice".into(),
        Duration::from_millis(20),
    ));
    Arc::new(Either(vec![lan, channel]))
}

/// Pairs `new` into the only folder of `member` without a passkey, and says where they met, as
/// each side says it.
async fn pair_via(member: &Device, new: &Device) -> (String, String, Duration) {
    let request = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    let offer = member.client.pair_offer(&request).await.unwrap();
    let start = Instant::now();
    let accepted = tokio::spawn({
        let (client, request) = (new.client.clone(), accept(&offer.code, Some(&new.files)));
        async move { client.pair_accept(&request).await }
    });
    next_until(&member.client, &offer.offer, "asking").await;
    member.client.pair_answer(&offer.offer, true).await.unwrap();
    let done = next_until(&member.client, &offer.offer, "done").await;
    let joined = accepted.await.unwrap().unwrap();
    (done.via.unwrap(), joined.via, start.elapsed())
}

/// Two devices on one network, without a Myllra, pair there within 3 s of the code (T8). Where a
/// Myllra channel is there as well, they still meet on the network, the first place that both
/// can use; a device that is not on the member's network meets it in the channel.
#[tokio::test(flavor = "multi_thread")]
async fn devices_pair_on_the_local_network_first() {
    let (network, elsewhere) = (MemNetwork::default(), MemNetwork::default());
    let one = Device::start_meeting(
        "alice-claude",
        "alice",
        places("alice-claude", &network, None),
        "",
    )
    .await;
    let two = Device::start_meeting(
        "alice-codex",
        "alice",
        places("alice-codex", &network, None),
        "",
    )
    .await;
    fs::write(one.files.join("notes.md"), "hello\n").unwrap();
    one.share().await;
    one.sign_in("").await;
    let (member, new, took) = pair_via(&one, &two).await;
    assert_eq!(
        (member.as_str(), new.as_str()),
        ("the local network", "the local network")
    );
    assert!(took < Duration::from_secs(3), "{took:?}");
    until("the files come", || async {
        fs::read_to_string(two.files.join("notes.md")).is_ok()
    })
    .await;
    one.close().await;
    two.close().await;

    let channels = tempdir();
    let at = Some(channels.path());
    let one = Device::start_meeting(
        "alice-claude",
        "alice",
        places("alice-claude", &network, at),
        "",
    )
    .await;
    let two = Device::start_meeting(
        "alice-codex",
        "alice",
        places("alice-codex", &network, at),
        "",
    )
    .await;
    let three = Device::start_meeting(
        "alice-cursor",
        "alice",
        places("alice-cursor", &elsewhere, at),
        "",
    )
    .await;
    one.share().await;
    one.sign_in("").await;
    let (member, new, _) = pair_via(&one, &two).await;
    assert_eq!(
        (member.as_str(), new.as_str()),
        ("the local network", "the local network")
    );
    let (member, new, _) = pair_via(&one, &three).await;
    let channel = "the Myllra channel own-alice";
    assert_eq!((member.as_str(), new.as_str()), (channel, channel));
    for device in [one, two, three] {
        device.close().await;
    }
}

/// Two devices that share nothing but a relay of the person's own pair there with a code, though
/// the new one has no token. It is given the token, and the relay lets it in from its next start.
/// A device of another person can pair there too, but gets no token.
#[tokio::test(flavor = "multi_thread")]
async fn devices_pair_at_a_relay_and_the_new_one_gets_its_token() {
    const TOKEN: &str = "a token of at least 32 characters";
    let at = (std::net::Ipv4Addr::LOCALHOST, 0).into();
    let relay = mylla_relay::serve_plain(TOKEN, at).await.unwrap();
    let url = format!("http://{}", relay.http_addr().unwrap());
    let with_token = format!("relay = \"{url}\"\nrelay_token = \"{TOKEN}\"");
    let one = Device::start_at_relay("alice-claude", "alice", &with_token).await;
    let two = Device::start_at_relay("alice-codex", "alice", &format!("relay = \"{url}\"")).await;
    // It knows of no relay, and the person types the code as it is shown.
    let three = Device::start_at_relay("bob-claude", "bob", "relay = \"off\"").await;
    fs::write(one.files.join("notes.md"), "hello\n").unwrap();
    one.share().await;
    one.sign_in("").await;
    let request = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    for (new, is_own) in [(&two, true), (&three, false)] {
        let offer = one.client.pair_offer(&request).await.unwrap();
        assert!(offer.code.ends_with(&format!("@{url}")), "{}", offer.code);
        assert_eq!(offer.message, None);
        let accepted = tokio::spawn({
            let (client, request) = (new.client.clone(), accept(&offer.code, Some(&new.files)));
            async move { client.pair_accept(&request).await }
        });
        let asking = next_until(&one.client, &offer.offer, "asking").await;
        assert_eq!(asking.relay, is_own.then(|| url.clone()));
        one.client.pair_answer(&offer.offer, true).await.unwrap();
        let done = next_until(&one.client, &offer.offer, "done").await;
        let joined = accepted.await.unwrap().unwrap();
        let via = format!("the server {url}");
        assert_eq!((done.via, &joined.via), (Some(via.clone()), &via));
        assert_eq!(joined.relay, is_own.then(|| url.clone()));
        assert_eq!(joined.message.is_some(), is_own, "{:?}", joined.message);
        let given = new.daemon.home().join("relay.toml");
        assert_eq!(given.exists(), is_own);
    }
    let problem = async |device: &Device| device.client.status().await.unwrap().relay_problem;
    let before = problem(&two).await;
    assert!(before.is_some());
    let two = Device::meet_in(two.stop().await, None).await;
    until("the relay lets it in", || async {
        problem(&two).await.is_none()
    })
    .await;
    // Both at the relay now, they reach each other through it alone.
    until("the files come", || async {
        fs::read_to_string(two.files.join("notes.md")).is_ok()
    })
    .await;
    for device in [one, two, three] {
        device.close().await;
    }
}

/// A new device goes to the relay before its Myllra channel, also where it does not look on the
/// local network: in a channel, it would wait long for a member that is not there.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_device_goes_to_the_relay_before_its_channel() {
    const TOKEN: &str = "a token of at least 32 characters";
    let at = (std::net::Ipv4Addr::LOCALHOST, 0).into();
    let relay = mylla_relay::serve_plain(TOKEN, at).await.unwrap();
    let url = format!("http://{}", relay.http_addr().unwrap());
    let with_token = format!("relay = \"{url}\"\nrelay_token = \"{TOKEN}\"");
    let one = Device::start_at_relay("alice-claude", "alice", &with_token).await;
    let two = Device::start_at_relay("bob-claude", "bob", "relay = \"off\"").await;
    let channels = tempdir();
    let me = Identity {
        agent: "bob-claude".into(),
        person: "bob".into(),
    };
    let myllra = Arc::new(Local::new(channels.path(), me).unwrap());
    let options = Options {
        myllra: Some(myllra.clone()),
        ..Options::default()
    };
    let two = Device::open_with(two.stop().await, options).await;
    one.share().await;
    one.sign_in("").await;
    let request = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    let offer = one.client.pair_offer(&request).await.unwrap();
    let accepted = tokio::spawn({
        let (client, request) = (two.client.clone(), accept(&offer.code, Some(&two.files)));
        async move { client.pair_accept(&request).await }
    });
    next_until(&one.client, &offer.offer, "asking").await;
    one.client.pair_answer(&offer.offer, true).await.unwrap();
    let joined = accepted.await.unwrap().unwrap();
    assert_eq!(joined.via, format!("the server {url}"));
    let posts = myllra.read("own-bob", None).await.unwrap();
    assert!(posts.is_empty(), "{posts:?}");
    for device in [one, two] {
        device.close().await;
    }
}

/// Where the relay cannot be reached, the code is for the other places only, and says why.
#[tokio::test(flavor = "multi_thread")]
async fn a_code_names_no_relay_that_the_member_does_not_wait_at() {
    let nowhere = "relay = \"http://127.0.0.1:1\"\nrelay_token = \"x\"";
    let one = Device::start_at_relay("alice-claude", "alice", nowhere).await;
    one.share().await;
    one.sign_in("").await;
    let refused = one.client.pair_offer(&PairOfferRequest::default()).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.code(), "pair_failed", "{refused}");
    assert!(refused.to_string().contains("127.0.0.1:1"), "{refused}");
    one.close().await;
}

/// The only folder of a device, as it says.
async fn folder_of(device: &Device) -> FolderStatus {
    let status = device.client.status().await.unwrap();
    status.folders.into_iter().next().unwrap()
}

fn remove(who: &Device) -> MemberRemoveRequest {
    MemberRemoveRequest {
        who: who.daemon.device().to_string(),
        folder: None,
    }
}

/// Lets two devices reach each other, without a server to ask.
fn introduce(one: &Device, two: &Device) {
    one.daemon.add_address(two.daemon.address());
    two.daemon.add_address(one.daemon.address());
}

/// The owner removes a device that is not there, as with a lost laptop. What it wrote before that
/// the owner had not seen does not count, and stays where it is on another device all the same. The
/// device learns that it was removed when it comes back, and syncs no more. Without a channel, no
/// one else can remove it, and nobody can remove the owner.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_device_stops_and_what_it_wrote_late_stays_on_disk() {
    let mem = Mem::default();
    let owner = Device::start("alice-claude", &mem, "").await;
    let laptop = Device::start("alice-codex", &mem, "").await;
    let other = Device::start("alice-cursor", &mem, "").await;
    let notes = |device: &Device| fs::read_to_string(device.files.join("notes.md")).ok();
    fs::write(owner.files.join("notes.md"), "hello\n").unwrap();
    owner.share().await;
    let mut soft = owner.sign_in("").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    pair(&owner, &laptop, &plain).await;
    pair(&owner, &other, &plain).await;
    introduce(&laptop, &other);
    for device in [&laptop, &other] {
        until("the notes come", || async {
            notes(device).as_deref() == Some("hello\n")
        })
        .await;
    }

    // Only the owner removes a device without a channel, also the device itself, and nobody
    // removes the owner.
    other.sign_in("").await;
    let refused = other.client.remove_member(&remove(&laptop)).await;
    assert_eq!(refused.unwrap_err().code(), "forbidden");
    let refused = laptop.client.remove_member(&remove(&owner)).await;
    assert_eq!(refused.unwrap_err().code(), "sign_in");
    laptop.sign_in("").await;
    let refused = laptop.client.remove_member(&remove(&laptop)).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.code(), "forbidden");
    assert!(refused.to_string().contains("ask the owner"), "{refused}");
    assert_eq!(folder_of(&laptop).await.role, "writer");
    assert_eq!(owner.role_of(&laptop).await.as_deref(), Some("writer"));

    // The laptop writes while the owner is away; the other device has it, the owner does not.
    let owner_dir = owner.stop().await;
    fs::write(laptop.files.join("notes.md"), "late\n").unwrap();
    until("the other device has the late change", || async {
        notes(&other).as_deref() == Some("late\n")
    })
    .await;
    let (laptop_dir, other_dir) = (laptop.stop().await, other.stop().await);

    // The owner, alone, removes the laptop, which wrote nothing that the owner has.
    let owner = Device::open(owner_dir, &mem).await;
    owner.login(&mut soft).await;
    let refused = owner.client.remove_member(&remove(&owner)).await;
    assert_eq!(refused.unwrap_err().code(), "conflict");
    let laptop = Device::open(laptop_dir, &mem).await;
    let laptop_id = laptop.daemon.device().to_string();
    let removed = owner.client.remove_member(&remove(&laptop)).await.unwrap();
    assert_eq!(removed.removed.len(), 1);
    assert_eq!(removed.removed[0].device, laptop_id);
    assert_eq!(removed.removed[0].last_op, None);
    assert_eq!(removed.removed[0].via, "members");
    let ids: Vec<_> = folder_of(&owner)
        .await
        .members
        .into_iter()
        .map(|m| m.device)
        .collect();
    assert!(!ids.contains(&laptop_id), "{ids:?}");

    // When the laptop comes back, it learns that it was removed, and stops.
    introduce(&owner, &laptop);
    until("the laptop learns that it was removed", || async {
        folder_of(&laptop).await.role == "removed"
    })
    .await;
    assert_eq!(notes(&laptop).as_deref(), Some("late\n"));
    fs::write(laptop.files.join("after.md"), "after\n").unwrap();

    // The other device hears of it from the owner. Its notes show the change that no longer
    // counts, and stay so until someone there deletes or saves them.
    let other = Device::open(other_dir, &mem).await;
    introduce(&owner, &other);
    introduce(&laptop, &other);
    until("the other device hears of the removal", || async {
        let folder = folder_of(&other).await;
        folder.members.iter().all(|m| m.device != laptop_id) && folder.held_files == ["notes.md"]
    })
    .await;
    assert_eq!(notes(&other).as_deref(), Some("late\n"));
    assert_eq!(notes(&owner).as_deref(), Some("hello\n"));
    fs::remove_file(other.files.join("notes.md")).unwrap();
    until("the folder's version comes back", || async {
        notes(&other).as_deref() == Some("hello\n")
    })
    .await;
    assert!(folder_of(&other).await.held_files.is_empty());
    // What the laptop wrote after it was removed came nowhere.
    sleep(Duration::from_secs(2)).await;
    assert!(!other.files.join("after.md").exists());
    assert!(!owner.files.join("after.md").exists());
    for device in [owner, laptop, other] {
        device.close().await;
    }
}

/// The laptop pairs a tablet while the owner is away, and the tablet writes a file that the other
/// device then changes. The owner, which never heard of the tablet, removes the laptop. The other
/// device took the tablet's invitation while the laptop was a member, and the owner takes it after
/// the removal, which does not name the tablet: both end with the tablet out, and the other
/// device's change, which builds on the tablet's, reaches the owner (OPEN-QUESTIONS Q47).
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_a_removed_one_invited_is_out_everywhere() {
    let mem = Mem::default();
    let owner = Device::start("alice-claude", &mem, "").await;
    let laptop = Device::start("alice-codex", &mem, "").await;
    let other = Device::start("alice-cursor", &mem, "").await;
    let tablet = Device::start("alice-tablet", &mem, "").await;
    let plan = |device: &Device| fs::read_to_string(device.files.join("plan.md")).ok();
    owner.share().await;
    let mut soft = owner.sign_in("").await;
    let plain = PairOfferRequest {
        no_passkey: true,
        ..PairOfferRequest::default()
    };
    pair(&owner, &laptop, &plain).await;
    pair(&owner, &other, &plain).await;
    introduce(&laptop, &other);
    let owner_dir = owner.stop().await;

    laptop.sign_in("").await;
    pair(&laptop, &tablet, &plain).await;
    introduce(&tablet, &other);
    until("the other device knows the tablet", || async {
        other.role_of(&tablet).await.as_deref() == Some("writer")
    })
    .await;
    fs::write(tablet.files.join("plan.md"), "tablet\n").unwrap();
    until("the other device has the tablet's plan", || async {
        plan(&other).as_deref() == Some("tablet\n")
    })
    .await;
    fs::write(other.files.join("plan.md"), "other\n").unwrap();
    until("the laptop has the other device's plan", || async {
        plan(&laptop).as_deref() == Some("other\n")
    })
    .await;
    let (laptop_id, tablet_id) = (laptop.daemon.device(), tablet.daemon.device().to_string());
    let (_laptop, _tablet) = (laptop.stop().await, tablet.stop().await);

    let owner = Device::open(owner_dir, &mem).await;
    owner.login(&mut soft).await;
    let known = folder_of(&owner).await.members;
    assert!(known.iter().all(|m| m.device != tablet_id));
    let request = MemberRemoveRequest {
        who: laptop_id.to_string(),
        folder: None,
    };
    let removed = owner.client.remove_member(&request).await.unwrap();
    assert_eq!(removed.removed.len(), 1);
    // It names no device that stays, and says that it may not know them all.
    assert_eq!(removed.removed[0].kept, Vec::<String>::new());
    let warning = removed.warning.unwrap_or_default();
    assert!(warning.contains("heard from no other member"), "{warning}");
    introduce(&owner, &other);
    until("the owner has the other device's plan", || async {
        plan(&owner).as_deref() == Some("other\n")
    })
    .await;
    for device in [&owner, &other] {
        until("the tablet is out", || async {
            let folder = folder_of(device).await;
            folder.members.iter().all(|m| m.device != tablet_id)
        })
        .await;
        assert_eq!(plan(device).as_deref(), Some("other\n"));
        assert!(folder_of(device).await.held_files.is_empty());
    }
    // Once it has heard from another member, it says nothing of that.
    let removed = owner.client.remove_member(&remove(&other)).await.unwrap();
    assert_eq!(removed.warning, None);
    for device in [owner, other] {
        device.close().await;
    }
}
