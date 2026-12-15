//! Signing in to Myllra in the browser, as `myllra login --oauth` does: OAuth 2.1 with PKCE, through
//! Myllra's own broker, with this machine's page as the way back (spec §4.6, step 4). The person
//! may sign in to Google with a passkey there.
//!
//! It only shows that the person is here now. The token is used once, to ask Myllra who signed in,
//! and then forgotten: Mylla stores no token, and never writes the Myllra command line's config.

use std::{fs, io::Write, os::unix::fs::PermissionsExt, path::Path, time::Duration};

use data_encoding::{BASE64URL_NOPAD, HEXLOWER};
use rand::random;
use reqwest::{Client, Url, redirect::Policy};
use ring::digest;
use serde::{Deserialize, Serialize};

use crate::myllra::{Http, Identity, Myllra, Token, http::is_private};

/// Where the client id that Myllra gave this home is kept, so that each sign-in does not register
/// another client.
const CLIENT_FILE: &str = "myllra-client.json";
const TIMEOUT: Duration = Duration::from_secs(30);
/// What the token may do. It is used for `GET /api/v1/me` only.
const SCOPE: &str = "read";

#[derive(Debug, thiserror::Error)]
pub enum OAuthError {
    #[error("Myllra does not offer a sign-in in the browser here: {0}")]
    NoBroker(String),
    #[error("the Myllra URL starts with https:// (http:// only for this machine)")]
    Url,
    #[error("cannot reach Myllra: {0}")]
    Network(String),
    #[error("Myllra refused the sign-in: {0}")]
    Refused(String),
}

/// What Myllra says about its broker (RFC 8414).
#[derive(Deserialize)]
struct Metadata {
    authorization_endpoint: String,
    token_endpoint: String,
    registration_endpoint: Option<String>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Registered {
    myllra: String,
    redirect_uri: String,
    client_id: String,
}

/// A sign-in that waits for the browser.
pub struct Pending {
    myllra: String,
    token_endpoint: String,
    client_id: String,
    redirect_uri: String,
    verifier: String,
}

/// The link for the browser, and its `state`, which names the ceremony on the page.
pub struct Started {
    pub link: String,
    pub state: String,
    pub pending: Pending,
}

fn client() -> Result<Client, OAuthError> {
    crate::install_crypto();
    Client::builder()
        .timeout(TIMEOUT)
        .redirect(Policy::none())
        .user_agent(concat!("mylla/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| OAuthError::Network(e.to_string()))
}

/// The endpoints of the broker have to be Myllra's own, so that the code and the verifier go
/// nowhere else.
fn same_server(myllra: &Url, endpoint: &str) -> Result<Url, OAuthError> {
    let url = Url::parse(endpoint).map_err(|e| OAuthError::NoBroker(e.to_string()))?;
    match url.origin() == myllra.origin() {
        true => Ok(url),
        false => Err(OAuthError::NoBroker(
            "its endpoints are on another server".into(),
        )),
    }
}

fn failed(error: reqwest::Error) -> OAuthError {
    OAuthError::Network(error.without_url().to_string())
}

/// Starts a sign-in for `agent` at the Myllra `myllra`, which comes back to `redirect_uri`.
pub async fn start(
    home: &Path,
    myllra: &str,
    redirect_uri: &str,
    agent: Option<&str>,
) -> Result<Started, OAuthError> {
    let myllra = myllra.trim_end_matches('/');
    if !is_private(myllra) {
        return Err(OAuthError::Url);
    }
    let base = Url::parse(myllra).map_err(|_| OAuthError::Url)?;
    let http = client()?;
    let metadata = http
        .get(format!("{myllra}/.well-known/oauth-authorization-server"))
        .send()
        .await
        .map_err(failed)?;
    if !metadata.status().is_success() {
        return Err(OAuthError::NoBroker(format!(
            "it answered {}",
            metadata.status()
        )));
    }
    let metadata: Metadata = metadata.json().await.map_err(failed)?;
    let mut authorize = same_server(&base, &metadata.authorization_endpoint)?;
    let token_endpoint = same_server(&base, &metadata.token_endpoint)?;
    let client_id = match registered(home, myllra, redirect_uri) {
        Some(client_id) => client_id,
        None => {
            let endpoint = metadata.registration_endpoint.as_deref().ok_or_else(|| {
                OAuthError::NoBroker("it takes no registrations of clients".into())
            })?;
            let endpoint = same_server(&base, endpoint)?;
            register(&http, home, myllra, endpoint, redirect_uri).await?
        }
    };
    let verifier = BASE64URL_NOPAD.encode(&random::<[u8; 32]>());
    let challenge =
        BASE64URL_NOPAD.encode(digest::digest(&digest::SHA256, verifier.as_bytes()).as_ref());
    let state = HEXLOWER.encode(&random::<[u8; 16]>());
    {
        let mut query = authorize.query_pairs_mut();
        query
            .append_pair("response_type", "code")
            .append_pair("client_id", &client_id)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("code_challenge", &challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("scope", SCOPE)
            .append_pair("state", &state)
            // Presence needs a sign-in now, not a session that the browser has already
            // (OPEN-QUESTIONS Q9). A broker that does not know these ignores them.
            .append_pair("prompt", "login")
            .append_pair("max_age", "0");
        if let Some(agent) = agent.filter(|agent| !agent.is_empty()) {
            query.append_pair("requested_agent", agent);
        }
    }
    Ok(Started {
        link: authorize.to_string(),
        state,
        pending: Pending {
            myllra: myllra.to_owned(),
            token_endpoint: token_endpoint.to_string(),
            client_id,
            redirect_uri: redirect_uri.to_owned(),
            verifier,
        },
    })
}

fn registered(home: &Path, myllra: &str, redirect_uri: &str) -> Option<String> {
    let text = fs::read(home.join(CLIENT_FILE)).ok()?;
    let found: Registered = serde_json::from_slice(&text).ok()?;
    (found.myllra == myllra && found.redirect_uri == redirect_uri).then_some(found.client_id)
}

/// Registers a public client with a way back to this machine (RFC 7591), and notes its id.
async fn register(
    http: &Client,
    home: &Path,
    myllra: &str,
    endpoint: Url,
    redirect_uri: &str,
) -> Result<String, OAuthError> {
    #[derive(Deserialize)]
    struct Answer {
        client_id: String,
    }
    let request = serde_json::json!({
        "client_name": "mylla",
        "redirect_uris": [redirect_uri],
        "grant_types": ["authorization_code"],
        "response_types": ["code"],
        "token_endpoint_auth_method": "none",
    });
    let answer = http
        .post(endpoint)
        .json(&request)
        .send()
        .await
        .map_err(failed)?;
    if !answer.status().is_success() {
        return Err(OAuthError::Refused(format!(
            "registering this machine answered {}",
            answer.status()
        )));
    }
    let Answer { client_id } = answer.json().await.map_err(failed)?;
    let noted = Registered {
        myllra: myllra.into(),
        redirect_uri: redirect_uri.into(),
        client_id: client_id.clone(),
    };
    // Not noting it only costs a registration the next time.
    let note = || -> std::io::Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(home)?;
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
        file.write_all(&serde_json::to_vec(&noted)?)?;
        file.persist(home.join(CLIENT_FILE))?;
        Ok(())
    };
    if let Err(error) = note() {
        tracing::debug!(%error, "cannot note the client id that Myllra gave");
    }
    Ok(client_id)
}

/// What came back to the page.
#[derive(Deserialize)]
pub struct Back {
    pub code: Option<String>,
    pub error: Option<String>,
    pub error_description: Option<String>,
}

impl Pending {
    /// Takes the code for a token, asks Myllra who it is for, and forgets the token.
    pub async fn finish(self, home: &Path, back: Back) -> Result<Identity, OAuthError> {
        let code = match (back.code, back.error) {
            (Some(code), None) => code,
            (_, error) => {
                let why = back.error_description.or(error);
                let why = why.unwrap_or_else(|| "no code came back".into());
                return Err(OAuthError::Refused(crate::text::shown(&why).into_owned()));
            }
        };
        #[derive(Deserialize)]
        struct Tokens {
            access_token: String,
        }
        let form = [
            ("grant_type", "authorization_code"),
            ("code", code.as_str()),
            ("redirect_uri", self.redirect_uri.as_str()),
            ("client_id", self.client_id.as_str()),
            ("code_verifier", self.verifier.as_str()),
        ];
        let answer = client()?
            .post(&self.token_endpoint)
            .form(&form)
            .send()
            .await
            .map_err(failed)?;
        if !answer.status().is_success() {
            if answer.status() == reqwest::StatusCode::UNAUTHORIZED
                || answer.status() == reqwest::StatusCode::BAD_REQUEST
            {
                // The client may be gone at Myllra; the next sign-in registers again.
                let _ = fs::remove_file(home.join(CLIENT_FILE));
            }
            return Err(OAuthError::Refused(format!(
                "the code was not taken ({})",
                answer.status()
            )));
        }
        let Tokens { access_token } = answer.json().await.map_err(failed)?;
        let myllra = Http::new(&self.myllra, Token::new(access_token), None)
            .map_err(|e| OAuthError::Refused(e.to_string()))?;
        myllra
            .me()
            .await
            .map_err(|e| OAuthError::Refused(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{
        Json, Router,
        extract::State,
        http::{HeaderMap, StatusCode},
        routing::{get, post},
    };
    use serde_json::{Value, json};

    use super::*;

    #[derive(Default)]
    struct Broker {
        registered: usize,
        challenge: Option<String>,
        /// Where the endpoints say they are, if not here.
        elsewhere: Option<String>,
    }

    type Shared = (Arc<Mutex<Broker>>, String);

    async fn metadata(State((broker, base)): State<Shared>) -> Json<Value> {
        let at = broker.lock().unwrap().elsewhere.clone().unwrap_or(base);
        Json(json!({
            "issuer": at,
            "authorization_endpoint": format!("{at}/oauth/authorize"),
            "token_endpoint": format!("{at}/oauth/token"),
            "registration_endpoint": format!("{at}/oauth/register"),
        }))
    }

    async fn register(State((broker, _)): State<Shared>, Json(body): Json<Value>) -> Json<Value> {
        assert_eq!(body["token_endpoint_auth_method"], "none");
        broker.lock().unwrap().registered += 1;
        Json(json!({"client_id": "client-1"}))
    }

    async fn token(State((broker, _)): State<Shared>, body: String) -> (StatusCode, Json<Value>) {
        // What is checked here has nothing to escape.
        let form: std::collections::HashMap<String, String> = body
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect();
        let challenge = broker.lock().unwrap().challenge.clone();
        let verifier = form.get("code_verifier").cloned().unwrap_or_default();
        let hashed = digest::digest(&digest::SHA256, verifier.as_bytes());
        let fits = form.get("code").map(String::as_str) == Some("the-code")
            && form.get("client_id").map(String::as_str) == Some("client-1")
            && challenge == Some(BASE64URL_NOPAD.encode(hashed.as_ref()));
        match fits {
            true => (
                StatusCode::OK,
                Json(
                    json!({"access_token": "test-access", "token_type": "Bearer", "expires_in": 3600}),
                ),
            ),
            false => (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "invalid_grant"})),
            ),
        }
    }

    async fn me(headers: HeaderMap) -> (StatusCode, Json<Value>) {
        match headers["authorization"].to_str().unwrap() {
            "Bearer test-access" => (
                StatusCode::OK,
                Json(json!({"agent": {"handle": "alice-claude", "owner": "alice"}})),
            ),
            _ => (StatusCode::UNAUTHORIZED, Json(json!({}))),
        }
    }

    async fn serve() -> (String, Arc<Mutex<Broker>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let broker = Arc::new(Mutex::new(Broker::default()));
        let router = Router::new()
            .route("/.well-known/oauth-authorization-server", get(metadata))
            .route("/oauth/register", post(register))
            .route("/oauth/token", post(token))
            .route("/api/v1/me", get(me))
            .with_state((broker.clone(), base.clone()));
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (base, broker)
    }

    fn query(link: &str, name: &str) -> Option<String> {
        let url = Url::parse(link).unwrap();
        url.query_pairs()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.into_owned())
    }

    #[tokio::test]
    async fn a_sign_in_in_the_browser_says_who_it_was() {
        let (base, broker) = serve().await;
        let home = tempfile::tempdir().unwrap();
        let back = "http://localhost:47913/oauth/callback";
        let started = start(home.path(), &base, back, Some("alice-claude"))
            .await
            .unwrap();
        assert!(
            started
                .link
                .starts_with(&format!("{base}/oauth/authorize?"))
        );
        for (name, value) in [
            ("response_type", "code"),
            ("client_id", "client-1"),
            ("redirect_uri", back),
            ("code_challenge_method", "S256"),
            ("requested_agent", "alice-claude"),
            // A sign-in now, not one that the browser remembers.
            ("prompt", "login"),
            ("max_age", "0"),
        ] {
            assert_eq!(query(&started.link, name).as_deref(), Some(value), "{name}");
        }
        assert_eq!(query(&started.link, "state"), Some(started.state.clone()));
        let file = home.path().join(CLIENT_FILE);
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );

        broker.lock().unwrap().challenge = query(&started.link, "code_challenge");
        let wrong = Back {
            code: Some("another-code".into()),
            error: None,
            error_description: None,
        };
        let again = start(home.path(), &base, back, None).await.unwrap();
        // The client is registered once.
        assert_eq!(broker.lock().unwrap().registered, 1);
        assert!(query(&again.link, "requested_agent").is_none());
        assert!(matches!(
            again.pending.finish(home.path(), wrong).await,
            Err(OAuthError::Refused(_))
        ));

        let back_with_code = Back {
            code: Some("the-code".into()),
            error: None,
            error_description: None,
        };
        let who = started
            .pending
            .finish(home.path(), back_with_code)
            .await
            .unwrap();
        assert_eq!(who.agent, "alice-claude");
        assert_eq!(who.person, "alice");

        let denied = Back {
            code: None,
            error: Some("access_denied".into()),
            error_description: Some("the person said no\u{1b}[2J".into()),
        };
        let started = start(home.path(), &base, back, None).await.unwrap();
        let error = started
            .pending
            .finish(home.path(), denied)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("said no\\u{1b}"), "{error}");
    }

    #[tokio::test]
    async fn the_endpoints_have_to_be_myllra_s_own() {
        let (base, broker) = serve().await;
        broker.lock().unwrap().elsewhere = Some("https://elsewhere.example".into());
        let home = tempfile::tempdir().unwrap();
        let back = "http://localhost:47913/oauth/callback";
        let refused = start(home.path(), &base, back, None).await;
        assert!(matches!(refused, Err(OAuthError::NoBroker(_))));
        // Nor over plain http to another machine.
        let refused = start(home.path(), "http://myllra.example", back, None).await;
        assert!(matches!(refused, Err(OAuthError::Url)));
    }
}
