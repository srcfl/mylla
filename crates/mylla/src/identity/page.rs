//! The page on this machine where a person uses a passkey, or comes back after signing in to Myllra.
//!
//! It listens on loopback only, at one fixed port, since the origin is part of what WebAuthn checks:
//! if the port is taken, it fails instead of taking another one. It runs while a ceremony waits, and
//! stops a minute after the last one. Each ceremony has a link with a one-time token, which only the
//! command that started it prints. The page checks the `Host` header, so that no other name for
//! this machine reaches it (DNS rebinding), and the `Origin` of every answer.
//!
//! The page knows nothing of passkeys. It shows what a ceremony asks for, and hands the browser's
//! answer to whoever started the ceremony, who checks it.

use std::{
    collections::HashMap,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use data_encoding::HEXLOWER;
use rand::random;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{Mutex as AsyncMutex, oneshot},
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// How long the page stays up after the last ceremony.
const IDLE: Duration = Duration::from_secs(60);
/// How long a page that starts waits for the one that stopped to let its port go.
const PORT_FREED: Duration = Duration::from_secs(2);
/// How long the browser waits for the answer to what it sent.
const ANSWER: Duration = Duration::from_secs(60);
/// The longest answer from a browser.
const MAX_REPLY: usize = 64 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum PageError {
    #[error(
        "cannot listen at port {0} of this machine for the passkey page: {1}; stop what uses it, \
         or set `passkey_port` in the config (passkeys belong to the relying party, not the port)"
    )]
    Port(u16, std::io::Error),
}

/// What the page shows and asks the browser for.
#[derive(Clone, Debug, Serialize)]
pub struct Ask {
    /// `register`, `login` or `certify`, or `myllra` for the way back from Myllra.
    pub kind: &'static str,
    /// The options for `navigator.credentials`, as JSON.
    pub options: Value,
    /// What the person should see before they use the passkey: names and keys, as text.
    pub shown: Vec<(String, String)>,
}

/// What the browser sent. The page tells the browser what `answer` says.
pub struct Reply {
    pub body: Value,
    pub answer: oneshot::Sender<Result<String, String>>,
}

struct Ceremony {
    ask: Ask,
    reply: oneshot::Sender<Reply>,
}

/// The page. Cheap to clone.
#[derive(Clone)]
pub struct Page(Arc<Shared>);

struct Shared {
    host: String,
    port: u16,
    state: Mutex<PageState>,
    /// Held while the page starts, so that two calls at once do not both listen at the port.
    opening: AsyncMutex<()>,
}

#[derive(Default)]
struct PageState {
    ceremonies: HashMap<String, Ceremony>,
    server: Option<Server>,
}

struct Server {
    origin: String,
    /// When the last ceremony ended.
    idle_since: Option<Instant>,
}

impl Page {
    /// `host` is the name in the origin, such as `localhost`. With port 0, any free port, for tests.
    pub fn new(host: &str, port: u16) -> Self {
        Self(Arc::new(Shared {
            host: host.into(),
            port,
            state: Mutex::default(),
            opening: AsyncMutex::new(()),
        }))
    }

    fn state(&self) -> MutexGuard<'_, PageState> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts the page if it is not up, and gives its origin.
    pub async fn open(&self) -> Result<String, PageError> {
        let _opening = self.0.opening.lock().await;
        if let Some(server) = &mut self.state().server {
            server.idle_since = Some(Instant::now());
            return Ok(server.origin.clone());
        }
        let (port, listeners) = self.listen().await?;
        let origin = format!("http://{}:{port}", self.0.host);
        let stop = CancellationToken::new();
        self.state().server = Some(Server {
            origin: origin.clone(),
            idle_since: Some(Instant::now()),
        });
        let router = Router::new()
            .route("/c/{token}", get(page).post(finish))
            .route("/c/{token}/ask", get(ask))
            .route("/oauth/callback", get(callback))
            .fallback(|| async { (StatusCode::NOT_FOUND, "not here") })
            .with_state((self.clone(), port));
        for listener in listeners {
            let (router, stop) = (router.clone(), stop.clone());
            tokio::spawn(async move {
                let served = axum::serve(listener, router)
                    .with_graceful_shutdown(stop.cancelled_owned())
                    .await;
                if let Err(error) = served {
                    warn!(%error, "the passkey page stopped");
                }
            });
        }
        tokio::spawn(self.clone().stop_when_idle(stop));
        Ok(origin)
    }

    /// Listens at the port on both loopback addresses, since a browser may try either one for
    /// `localhost`: if another program had one of them, it would get the page's requests and could
    /// ask for passkey signatures at this origin. Only a machine without IPv6 goes without `::1`.
    /// With port 0, a port that is free on both.
    ///
    /// A page that stopped lets its port go only once its task runs again, so a fixed port that is
    /// taken is tried again for [`PORT_FREED`] before the page fails.
    async fn listen(&self) -> Result<(u16, Vec<TcpListener>), PageError> {
        let wanted = self.0.port;
        let mut tries = 0;
        let freed = Instant::now() + PORT_FREED;
        loop {
            let v4 = match TcpListener::bind((Ipv4Addr::LOCALHOST, wanted)).await {
                Err(error) if wanted != 0 && is_taken(&error) && Instant::now() < freed => {
                    sleep(Duration::from_millis(50)).await;
                    continue;
                }
                v4 => v4.map_err(|error| PageError::Port(wanted, error))?,
            };
            let port = v4
                .local_addr()
                .map_err(|e| PageError::Port(wanted, e))?
                .port();
            match TcpListener::bind(SocketAddr::from((Ipv6Addr::LOCALHOST, port))).await {
                Ok(v6) => return Ok((port, vec![v4, v6])),
                Err(error) if no_ipv6(&error) => return Ok((port, vec![v4])),
                Err(error) if wanted != 0 && is_taken(&error) && Instant::now() < freed => {
                    drop(v4);
                    sleep(Duration::from_millis(50)).await;
                }
                Err(error) if wanted == 0 && tries < 8 => {
                    debug!(%error, port, "the port is taken on ::1; another one");
                    tries += 1;
                }
                Err(error) => return Err(PageError::Port(port, error)),
            }
        }
    }

    async fn stop_when_idle(self, stop: CancellationToken) {
        loop {
            tokio::select! {
                () = sleep(Duration::from_secs(1)) => {}
                () = stop.cancelled() => return,
            }
            let mut state = self.state();
            let is_idle = state.ceremonies.is_empty()
                && state
                    .server
                    .as_ref()
                    .and_then(|server| server.idle_since)
                    .is_some_and(|since| since.elapsed() >= IDLE);
            if is_idle {
                state.server = None;
                stop.cancel();
                return;
            }
        }
    }

    /// Adds a ceremony. Returns its token, which is also the last part of its link, and what the
    /// browser will send. Call [`end`](Self::end) when it has run out.
    pub fn begin(&self, ask: Ask) -> (String, oneshot::Receiver<Reply>) {
        self.begin_as(HEXLOWER.encode(&random::<[u8; 16]>()), ask)
    }

    /// The same, with a token that someone else chose, such as the `state` of an OAuth sign-in.
    pub fn begin_as(&self, token: String, ask: Ask) -> (String, oneshot::Receiver<Reply>) {
        let (reply, replied) = oneshot::channel();
        let mut state = self.state();
        state
            .ceremonies
            .insert(token.clone(), Ceremony { ask, reply });
        (token, replied)
    }

    /// The link to a ceremony.
    pub fn link(origin: &str, token: &str) -> String {
        format!("{origin}/c/{token}")
    }

    /// Takes a ceremony away, if it is still there: it has run out, or was used.
    pub fn end(&self, token: &str) {
        let mut state = self.state();
        state.ceremonies.remove(token);
        if state.ceremonies.is_empty()
            && let Some(server) = &mut state.server
        {
            server.idle_since = Some(Instant::now());
        }
    }

    /// The ceremony for a token, without taking it.
    fn asked(&self, token: &str) -> Option<Ask> {
        let state = self.state();
        state.ceremonies.get(token).map(|c| c.ask.clone())
    }

    /// Takes a ceremony: one answer each.
    fn take(&self, token: &str) -> Option<Ceremony> {
        let ceremony = self.state().ceremonies.remove(token);
        self.end(token);
        ceremony
    }
}

/// Whether binding `::1` failed only because this machine has no IPv6.
/// Whether another socket listens at the address, as one of a page that is stopping does.
fn is_taken(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::AddrInUse
}

fn no_ipv6(error: &std::io::Error) -> bool {
    use rustix::io::Errno;
    let none = [
        Errno::AFNOSUPPORT,
        Errno::PROTONOSUPPORT,
        Errno::ADDRNOTAVAIL,
    ];
    error.kind() == std::io::ErrorKind::AddrNotAvailable
        || none
            .iter()
            .any(|errno| error.raw_os_error() == Some(errno.raw_os_error()))
}

type Here = (Page, u16);

/// Whether the request is for this page under its own name, and, for an answer, from it.
fn is_ours(page: &Page, port: u16, headers: &HeaderMap, answer: bool) -> bool {
    let host = format!("{}:{port}", page.0.host);
    let has = |name, value: &str| {
        headers
            .get(name)
            .is_some_and(|got: &HeaderValue| got.as_bytes() == value.as_bytes())
    };
    has(header::HOST, &host) && (!answer || has(header::ORIGIN, &format!("http://{host}")))
}

fn refused(why: &str) -> Response {
    (StatusCode::FORBIDDEN, why.to_owned()).into_response()
}

/// Headers that keep the page in its own window and the token out of other requests.
fn guarded(mut response: Response, nonce: Option<&str>) -> Response {
    let script = match nonce {
        Some(nonce) => format!("script-src 'nonce-{nonce}'"),
        None => "script-src 'none'".into(),
    };
    let policy = format!(
        "default-src 'none'; {script}; style-src 'unsafe-inline'; connect-src 'self'; \
         base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    );
    let headers = response.headers_mut();
    for (name, value) in [
        (header::CONTENT_SECURITY_POLICY, policy.as_str()),
        (header::X_FRAME_OPTIONS, "DENY"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::CACHE_CONTROL, "no-store"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ] {
        if let Ok(value) = HeaderValue::from_str(value) {
            headers.insert(name, value);
        }
    }
    response
}

async fn page(
    State((page, port)): State<Here>,
    Path(token): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !is_ours(&page, port, &headers, false) {
        return refused("not for this name");
    }
    if page.asked(&token).is_none() {
        let gone = Html(
            "<!doctype html><title>Mylla</title><p>This link was used or has run out. \
                         Run the command again.</p>",
        );
        return guarded((StatusCode::NOT_FOUND, gone).into_response(), None);
    }
    let nonce = HEXLOWER.encode(&random::<[u8; 16]>());
    let html = PAGE.replace("{nonce}", &nonce);
    guarded(Html(html).into_response(), Some(&nonce))
}

async fn ask(
    State((page, port)): State<Here>,
    Path(token): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !is_ours(&page, port, &headers, false) {
        return refused("not for this name");
    }
    match page.asked(&token) {
        Some(ask) => guarded(Json(ask).into_response(), None),
        None => (StatusCode::NOT_FOUND, "used or run out").into_response(),
    }
}

async fn finish(
    State((page, port)): State<Here>,
    Path(token): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if !is_ours(&page, port, &headers, true) {
        return refused("not from this page");
    }
    if body.len() > MAX_REPLY {
        return (StatusCode::PAYLOAD_TOO_LARGE, "too long").into_response();
    }
    let Ok(body) = serde_json::from_slice::<Value>(&body) else {
        return (StatusCode::BAD_REQUEST, "not JSON").into_response();
    };
    answer(&page, &token, body).await
}

/// Hands the browser's answer to whoever started the ceremony. The ceremony is used up, whatever
/// the answer says.
async fn answer(page: &Page, token: &str, body: Value) -> Response {
    let Some(ceremony) = page.take(token) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "used or run out"})),
        )
            .into_response();
    };
    let (tx, rx) = oneshot::channel();
    if ceremony.reply.send(Reply { body, answer: tx }).is_err() {
        return (
            StatusCode::GONE,
            Json(json!({"error": "nobody waits for it"})),
        )
            .into_response();
    }
    match timeout(ANSWER, rx).await {
        Ok(Ok(Ok(done))) => Json(json!({"done": done})).into_response(),
        Ok(Ok(Err(error))) => {
            debug!(%error, "a ceremony failed");
            (StatusCode::BAD_REQUEST, Json(json!({"error": error}))).into_response()
        }
        _ => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({"error": "no answer"})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct Callback {
    state: Option<String>,
    code: Option<String>,
    error: Option<String>,
    error_description: Option<String>,
}

/// The way back from signing in to Myllra: `state` names the ceremony.
async fn callback(
    State((page, port)): State<Here>,
    Query(query): Query<Callback>,
    headers: HeaderMap,
) -> Response {
    if !is_ours(&page, port, &headers, false) {
        return refused("not for this name");
    }
    let Some(token) = query.state.as_deref() else {
        return (StatusCode::BAD_REQUEST, "no state").into_response();
    };
    if page.asked(token).is_none_or(|ask| ask.kind != "myllra") {
        return (StatusCode::NOT_FOUND, "used or run out").into_response();
    }
    let body = json!({
        "code": query.code,
        "error": query.error,
        "error_description": query.error_description,
    });
    let response = answer(&page, token, body).await;
    let text = match response.status().is_success() {
        true => "You are signed in. You can close this page.",
        false => "The sign-in did not work. See the command line for why.",
    };
    let html = format!("<!doctype html><title>Mylla</title><p>{text}</p>");
    guarded((response.status(), Html(html)).into_response(), None)
}

/// The page itself. Everything it shows is set as text, never as HTML.
const PAGE: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Mylla passkey</title>
<style>
body { font: 16px/1.5 system-ui, sans-serif; max-width: 36em; margin: 3em auto; padding: 0 1em; }
dt { font-weight: 600; } dd { margin: 0 0 .5em 0; font-family: ui-monospace, monospace; word-break: break-all; }
button { font-size: 1em; padding: .5em 1.5em; }
</style>
</head>
<body>
<h1 id="title">Mylla</h1>
<p id="what"></p>
<dl id="shown"></dl>
<button id="go" hidden>Continue</button>
<p id="result"></p>
<script nonce="{nonce}">
"use strict";
const token = location.pathname.split("/")[2];
const dec = (s) => Uint8Array.from(atob(s.replace(/-/g, "+").replace(/_/g, "/") + "===".slice((s.length + 3) % 4)), (c) => c.charCodeAt(0));
const enc = (b) => btoa(String.fromCharCode(...new Uint8Array(b))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
const say = (id, text) => { document.getElementById(id).textContent = text; };
const titles = {
  register: ["Register a passkey", "Mylla keeps only the public key. Your passkey stays with you."],
  login: ["Sign in with your passkey", "For ten minutes, this device may invite devices and change passkeys."],
  certify: ["Vouch for a device", "Your passkey signs that this device belongs to you, in this folder. Check the key before you go on."],
};
async function main() {
  const asked = await fetch(`/c/${token}/ask`);
  if (!asked.ok) { say("what", "This link was used or has run out. Run the command again."); return; }
  const ask = await asked.json();
  const [title, what] = titles[ask.kind] || ["Mylla", ""];
  say("title", title); say("what", what);
  const list = document.getElementById("shown");
  for (const [name, value] of ask.shown) {
    const dt = document.createElement("dt"); dt.textContent = name;
    const dd = document.createElement("dd"); dd.textContent = value;
    list.append(dt, dd);
  }
  const go = document.getElementById("go");
  go.hidden = false;
  go.onclick = async () => {
    go.disabled = true;
    try {
      const pk = ask.options.publicKey;
      pk.challenge = dec(pk.challenge);
      let reply;
      if (ask.kind === "register") {
        pk.user.id = dec(pk.user.id);
        (pk.excludeCredentials || []).forEach((c) => { c.id = dec(c.id); });
        const cred = await navigator.credentials.create({ publicKey: pk });
        reply = {
          id: cred.id, rawId: enc(cred.rawId), type: cred.type,
          response: {
            attestationObject: enc(cred.response.attestationObject),
            clientDataJSON: enc(cred.response.clientDataJSON),
            transports: cred.response.getTransports ? cred.response.getTransports() : undefined,
          },
          extensions: cred.getClientExtensionResults(),
        };
      } else {
        (pk.allowCredentials || []).forEach((c) => { c.id = dec(c.id); });
        const cred = await navigator.credentials.get({ publicKey: pk });
        reply = {
          id: cred.id, rawId: enc(cred.rawId), type: cred.type,
          response: {
            authenticatorData: enc(cred.response.authenticatorData),
            clientDataJSON: enc(cred.response.clientDataJSON),
            signature: enc(cred.response.signature),
            userHandle: cred.response.userHandle ? enc(cred.response.userHandle) : null,
          },
          extensions: cred.getClientExtensionResults(),
        };
      }
      const sent = await fetch(`/c/${token}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(reply) });
      const answer = await sent.json();
      say("result", sent.ok ? `Done: ${answer.done}. You can close this page.` : `Refused: ${answer.error}`);
    } catch (error) {
      say("result", `It did not work: ${error}`);
    }
  };
}
main();
</script>
</body>
</html>
"#;

#[cfg(test)]
mod tests {
    use super::*;

    async fn get(url: &str, host: &str) -> reqwest::Response {
        reqwest::Client::new()
            .get(url)
            .header("host", host)
            .send()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn the_page_answers_its_own_name_once_per_ceremony() {
        crate::install_crypto();
        let page = Page::new("localhost", 0);
        let origin = page.open().await.unwrap();
        let port = origin.rsplit(':').next().unwrap().to_owned();
        let host = format!("localhost:{port}");
        let ask = Ask {
            kind: "login",
            options: json!({"publicKey": {}}),
            shown: vec![("Device".into(), "<b>x</b>".into())],
        };
        let (token, replied) = page.begin(ask);
        let base = format!("http://127.0.0.1:{port}/c/{token}");

        let html = get(&base, &host).await;
        assert!(html.status().is_success());
        let policy = html.headers()["content-security-policy"].to_str().unwrap();
        assert!(policy.contains("frame-ancestors 'none'"), "{policy}");
        // Another name for this machine, as a page elsewhere could make a browser use.
        let other = get(&base, &format!("evil.example:{port}")).await;
        assert_eq!(other.status(), StatusCode::FORBIDDEN);
        let asked: Value = get(&format!("{base}/ask"), &host)
            .await
            .json()
            .await
            .unwrap();
        assert_eq!(asked["kind"], "login");
        assert_eq!(asked["shown"][0][1], "<b>x</b>");

        let client = reqwest::Client::new();
        let post = |origin: String| {
            client
                .post(&base)
                .header("host", &host)
                .header("origin", origin)
                .body("{\"a\": 1}")
                .send()
        };
        // From another page.
        let foreign = post("http://evil.example".into()).await.unwrap();
        assert_eq!(foreign.status(), StatusCode::FORBIDDEN);
        let answered = tokio::spawn(async move {
            let reply = replied.await.unwrap();
            assert_eq!(reply.body["a"], 1);
            reply.answer.send(Ok("ok".into())).unwrap();
        });
        let sent = post(format!("http://{host}")).await.unwrap();
        assert!(sent.status().is_success());
        answered.await.unwrap();
        // Used up.
        let again = post(format!("http://{host}")).await.unwrap();
        assert_eq!(again.status(), StatusCode::NOT_FOUND);
        assert_eq!(get(&base, &host).await.status(), StatusCode::NOT_FOUND);
        // An unknown token.
        let unknown = format!("http://127.0.0.1:{port}/c/00/ask");
        assert_eq!(get(&unknown, &host).await.status(), StatusCode::NOT_FOUND);
    }

    /// Two ceremonies that start at once, as a passkey sign-in and a pairing that needs a passkey,
    /// share one page at the fixed port; the second does not find the port taken by the first.
    /// Each starts on a thread of its own, at the same moment, many times.
    #[test]
    fn two_calls_at_once_share_the_page_at_its_port() {
        for _ in 0..200 {
            let free = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            let port = free.local_addr().unwrap().port();
            drop(free);
            let page = Page::new("localhost", port);
            let ready = Arc::new(std::sync::Barrier::new(2));
            let calls: Vec<_> = (0..2)
                .map(|_| {
                    let (page, ready) = (page.clone(), ready.clone());
                    std::thread::spawn(move || {
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        ready.wait();
                        let origin = runtime.block_on(page.open());
                        // The page runs on this runtime: it stays until both calls are done.
                        ready.wait();
                        origin
                    })
                })
                .collect();
            let origins: Vec<_> = calls.into_iter().map(|call| call.join().unwrap()).collect();
            for origin in &origins {
                let origin = origin.as_ref().unwrap();
                assert_eq!(*origin, format!("http://localhost:{port}"));
            }
        }
    }

    #[tokio::test]
    async fn a_port_that_is_taken_is_not_swapped_for_another() {
        let taken = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = taken.local_addr().unwrap().port();
        let error = Page::new("localhost", port).open().await.unwrap_err();
        assert!(error.to_string().contains(&port.to_string()), "{error}");
    }

    /// Another program that has the port on `::1` would get the browser's requests for
    /// `localhost`, at the page's origin.
    #[tokio::test]
    async fn a_port_that_is_taken_on_ipv6_is_refused_too() {
        let Ok(taken) = std::net::TcpListener::bind((Ipv6Addr::LOCALHOST, 0)) else {
            eprintln!("no IPv6 on this machine");
            return;
        };
        let port = taken.local_addr().unwrap().port();
        if std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_err() {
            eprintln!("the port is taken on IPv4 as well");
            return;
        }
        let error = Page::new("localhost", port).open().await.unwrap_err();
        assert!(error.to_string().contains(&port.to_string()), "{error}");
        // With any port, one that is free on both is found.
        let origin = Page::new("localhost", 0).open().await.unwrap();
        assert!(origin.starts_with("http://localhost:"), "{origin}");
    }
}
