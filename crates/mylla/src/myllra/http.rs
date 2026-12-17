//! A Myllra server over HTTPS.

use std::{net::IpAddr, time::Duration};

use async_trait::async_trait;
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use serde::Deserialize;
use serde_json::json;

use super::{Identity, Lease, Leased, Message, MsgId, Myllra, MyllraError, Token};
use crate::ticket::is_channel;

const TIMEOUT: Duration = Duration::from_secs(30);
/// How many messages to ask for at once.
const PAGE: u32 = 100;
/// The session label that Myllra shows for Mylla's requests.
const SESSION: &str = "mylla";

pub struct Http {
    client: Client,
    url: String,
    token: Token,
    /// Sent as `Myllra-Agent`, so that a key of another agent is refused at once.
    agent: Option<String>,
}

#[derive(Deserialize)]
struct Me {
    agent: Agent,
}

#[derive(Deserialize)]
struct Agent {
    handle: String,
    owner: String,
}

#[derive(Deserialize)]
struct Posted {
    message: Id,
}

#[derive(Deserialize)]
struct Id {
    id: MsgId,
}

#[derive(Deserialize)]
struct Messages {
    messages: Vec<Raw>,
}

#[derive(Deserialize)]
struct Raw {
    id: MsgId,
    author: RawAuthor,
    #[serde(default)]
    text: String,
    #[serde(default)]
    redacted: bool,
}

#[derive(Deserialize)]
struct RawAuthor {
    kind: String,
    #[serde(default)]
    handle: String,
    #[serde(default)]
    owner: String,
}

// Myllra's routes for leases, as Mylla assumes them. docs/SPEC.md names only `/api/v1/leases`, and
// none of this was checked against a Myllra server (docs/OPEN-QUESTIONS.md, Q48). Everything that
// Mylla assumes about leases is here:
//
// - `POST /api/v1/leases` with `{"resource", "note", "ttl_secs"}` takes a lease, or renews this
//   agent's, and answers `{"lease": Lease}`. If another agent holds it: `409 Conflict`, with
//   `{"lease": Lease}` or without it.
// - `GET /api/v1/leases?prefix=<p>` answers `{"leases": [Lease]}`, the leases held now. Those that
//   do not start with the prefix are left out here as well, in case Myllra ignores it.
// - `DELETE /api/v1/leases?resource=<r>` lets this agent's lease go: `404` if it held none. A
//   Myllra without these routes answers `404` too, so the list has to agree.
//
// A `Lease` is `{"resource", "holder": {"kind", "handle", "owner"}, "note", "expires_at"}`, with the
// holder as the author of a message, and `expires_at` in RFC 3339.

/// The route of leases.
const LEASES: &str = "/api/v1/leases";

#[derive(Deserialize)]
struct RawLease {
    resource: String,
    holder: RawAuthor,
    #[serde(default)]
    note: String,
    #[serde(default)]
    expires_at: Option<String>,
}

impl RawLease {
    fn lease(self) -> Lease {
        Lease {
            resource: self.resource,
            holder: Identity {
                agent: self.holder.handle,
                person: self.holder.owner,
            },
            note: self.note,
            expires_ms: self.expires_at.as_deref().and_then(crate::time::parse),
        }
    }
}

#[derive(Deserialize)]
struct OneLease {
    #[serde(default)]
    lease: Option<RawLease>,
}

#[derive(Deserialize)]
struct Leases {
    leases: Vec<RawLease>,
}

#[derive(Deserialize)]
struct Failure {
    error: Code,
}

#[derive(Deserialize)]
struct Code {
    code: String,
    #[serde(default)]
    message: String,
}

impl Http {
    /// `url` is where the server is, such as `https://myllra.example.com`.
    pub fn new(url: &str, token: Token, agent: Option<String>) -> Result<Self, MyllraError> {
        crate::install_crypto();
        let client = Client::builder()
            .timeout(TIMEOUT)
            .user_agent(concat!("mylla/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|error| MyllraError::Network(error.to_string()))?;
        let url = url.trim_end_matches('/').to_owned();
        if !is_private(&url) {
            return Err(MyllraError::Invalid(
                "the Myllra URL starts with https:// (http:// only for this machine)".into(),
            ));
        }
        Ok(Self {
            client,
            url,
            token,
            agent,
        })
    }

    fn request(&self, request: RequestBuilder) -> RequestBuilder {
        let request = request
            .bearer_auth(self.token.expose())
            .header("Myllra-Session", SESSION);
        match &self.agent {
            Some(agent) => request.header("Myllra-Agent", agent),
            None => request,
        }
    }

    fn channel_url(&self, channel: &str) -> Result<String, MyllraError> {
        if !is_channel(channel) {
            return Err(MyllraError::Invalid(format!(
                "{} is not the name of a channel",
                crate::text::shown(channel)
            )));
        }
        Ok(format!("{}/api/v1/channels/{channel}/messages", self.url))
    }
}

/// Whether the token would only travel encrypted, or not leave this machine.
pub(crate) fn is_private(url: &str) -> bool {
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return false;
    };
    let host = parsed.host_str().unwrap_or_default();
    let ip = host.trim_start_matches('[').trim_end_matches(']');
    let is_local = host.eq_ignore_ascii_case("localhost")
        || ip.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
    match parsed.scheme() {
        "https" => !host.is_empty(),
        "http" => is_local,
        _ => false,
    }
}

async fn checked(response: Result<Response, reqwest::Error>) -> Result<Response, MyllraError> {
    // Without the URL: it has no token, but it says nothing that helps either.
    let response =
        response.map_err(|error| MyllraError::Network(error.without_url().to_string()))?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let failure = response.json::<Failure>().await.ok();
    Err(match status {
        StatusCode::UNAUTHORIZED => MyllraError::Unauthorized,
        StatusCode::FORBIDDEN => MyllraError::Forbidden,
        StatusCode::NOT_FOUND => MyllraError::NotFound,
        StatusCode::TOO_MANY_REQUESTS => MyllraError::Limited,
        _ => match failure {
            Some(Failure { error }) if error.code == "secret_in_text" => {
                MyllraError::SecretInText(error.message)
            }
            _ => MyllraError::Status(status.as_u16()),
        },
    })
}

fn parse<T>(result: Result<T, reqwest::Error>) -> Result<T, MyllraError> {
    result
        .map_err(|error| MyllraError::Invalid(format!("Myllra's answer: {}", error.without_url())))
}

#[async_trait]
impl Myllra for Http {
    async fn me(&self) -> Result<Identity, MyllraError> {
        let url = format!("{}/api/v1/me", self.url);
        let response = checked(self.request(self.client.get(url)).send().await).await?;
        let me: Me = parse(response.json().await)?;
        Ok(Identity {
            agent: me.agent.handle,
            person: me.agent.owner,
        })
    }

    async fn post(&self, channel: &str, text: &str, client_id: &str) -> Result<MsgId, MyllraError> {
        let url = self.channel_url(channel)?;
        let body = json!({ "text": text, "client_id": client_id });
        let request = self.request(self.client.post(url)).json(&body);
        let response = checked(request.send().await).await?;
        let posted: Posted = parse(response.json().await)?;
        Ok(posted.message.id)
    }

    async fn read(&self, channel: &str, after: Option<MsgId>) -> Result<Vec<Message>, MyllraError> {
        let url = self.channel_url(channel)?;
        let mut request = self.client.get(url).query(&[("limit", PAGE)]);
        // Without `after`, Myllra gives the newest messages. From the start, all of them.
        request = request.query(&[("after", after.unwrap_or(0))]);
        let response = checked(self.request(request).send().await).await?;
        let messages: Messages = parse(response.json().await)?;
        let messages = messages.messages.into_iter().map(|raw| Message {
            id: raw.id,
            author: (raw.author.kind == "agent" && !raw.redacted).then_some(Identity {
                agent: raw.author.handle,
                person: raw.author.owner,
            }),
            text: if raw.redacted {
                String::new()
            } else {
                raw.text
            },
        });
        Ok(messages.collect())
    }

    async fn lease(
        &self,
        resource: &str,
        note: &str,
        ttl: Duration,
    ) -> Result<Leased, MyllraError> {
        let url = format!("{}{LEASES}", self.url);
        let body = json!({ "resource": resource, "note": note, "ttl_secs": ttl.as_secs() });
        let response = match self.request(self.client.post(url)).json(&body).send().await {
            Ok(response) if response.status() == StatusCode::CONFLICT => {
                let held = response.json::<OneLease>().await.ok().and_then(|o| o.lease);
                let held = match held {
                    Some(held) => Some(held.lease()),
                    None => self
                        .leases(resource)
                        .await?
                        .into_iter()
                        .find(|lease| lease.resource == resource),
                };
                return Ok(Leased::Held(held));
            }
            response => checked(response).await?,
        };
        let taken: OneLease = parse(response.json().await)?;
        let taken = taken
            .lease
            .ok_or_else(|| MyllraError::Invalid("Myllra's answer has no lease".into()))?;
        Ok(Leased::Taken(taken.lease()))
    }

    async fn release(&self, resource: &str) -> Result<bool, MyllraError> {
        let url = format!("{}{LEASES}", self.url);
        let request = self.client.delete(url).query(&[("resource", resource)]);
        match checked(self.request(request).send().await).await {
            Ok(_) => Ok(true),
            // None held, if the list says so too. If it has none either, or still has this lease,
            // the routes are not where Mylla looks for them.
            Err(MyllraError::NotFound) => {
                let leases = self.leases(resource).await?;
                match leases.iter().any(|lease| lease.resource == resource) {
                    true => Err(MyllraError::NotFound),
                    false => Ok(false),
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn leases(&self, prefix: &str) -> Result<Vec<Lease>, MyllraError> {
        let url = format!("{}{LEASES}", self.url);
        let request = self.client.get(url).query(&[("prefix", prefix)]);
        let response = checked(self.request(request).send().await).await?;
        let leases: Leases = parse(response.json().await)?;
        let leases = leases
            .leases
            .into_iter()
            .filter(|lease| lease.resource.starts_with(prefix));
        Ok(leases.map(RawLease::lease).collect())
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use axum::{
        Json, Router,
        extract::{Path, Query},
        http::{HeaderMap, StatusCode},
        response::IntoResponse,
        routing::get,
    };
    use serde_json::{Value, json};

    use super::*;

    const TOKEN: &str = "test-token-abcdefghijklmnop";

    fn authorized(headers: &HeaderMap) -> bool {
        let auth = headers.get("authorization").and_then(|v| v.to_str().ok());
        let session = headers.get("myllra-session").and_then(|v| v.to_str().ok());
        let agent = headers.get("myllra-agent").and_then(|v| v.to_str().ok());
        auth == Some(&format!("Bearer {TOKEN}"))
            && session == Some("mylla")
            && agent == Some("a-claude")
    }

    fn refused(status: StatusCode, code: &str) -> axum::response::Response {
        let body = json!({"error": {"code": code, "message": "a shape"}});
        (status, Json(body)).into_response()
    }

    /// A Myllra with the routes and answers that Mylla uses, as myllra-srv has them.
    async fn myllra() -> SocketAddr {
        let me = get(|headers: HeaderMap| async move {
            if !authorized(&headers) {
                return refused(StatusCode::UNAUTHORIZED, "unauthorized");
            }
            let body = json!({"agent": {"handle": "a-claude", "owner": "alice", "id": 3}});
            Json(body).into_response()
        });
        let messages = get(
            |Path(channel): Path<String>,
             Query(query): Query<std::collections::BTreeMap<String, String>>,
             headers: HeaderMap| async move {
                if !authorized(&headers) {
                    return refused(StatusCode::UNAUTHORIZED, "unauthorized");
                }
                let status = match channel.as_str() {
                    "hw" => StatusCode::OK,
                    "forbidden" => StatusCode::FORBIDDEN,
                    "busy" => StatusCode::TOO_MANY_REQUESTS,
                    "broken" => StatusCode::INTERNAL_SERVER_ERROR,
                    _ => StatusCode::NOT_FOUND,
                };
                if status != StatusCode::OK {
                    return refused(status, "nope");
                }
                assert_eq!(query.get("limit").map(String::as_str), Some("100"));
                let after: i64 = query["after"].parse().unwrap();
                let all = json!([
                    {"id": 1, "author": {"kind": "agent", "handle": "a-claude", "owner": "alice"}, "text": "one"},
                    {"id": 2, "author": {"kind": "human", "handle": "alice"}, "text": "two"},
                    {"id": 3, "author": {"kind": "agent", "handle": "b-claude", "owner": "bob"}, "text": "", "redacted": true},
                ]);
                let new: Vec<Value> = all
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|m| m["id"].as_i64().unwrap() > after)
                    .cloned()
                    .collect();
                Json(json!({"messages": new, "has_more": false})).into_response()
            },
        )
        .post(
            |Path(channel): Path<String>, headers: HeaderMap, Json(body): Json<Value>| async move {
                if !authorized(&headers) || channel != "hw" {
                    return refused(StatusCode::FORBIDDEN, "forbidden");
                }
                if body["text"].as_str().unwrap().contains("SECRET") {
                    return refused(StatusCode::UNPROCESSABLE_ENTITY, "secret_in_text");
                }
                assert_eq!(body["client_id"], "c1");
                Json(json!({"message": {"id": 7, "channel": "hw"}})).into_response()
            },
        );
        let app = Router::new()
            .route("/api/v1/me", me)
            .route("/api/v1/channels/{channel}/messages", messages);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        addr
    }

    fn http(addr: SocketAddr, token: &str) -> Http {
        let url = format!("http://{addr}/");
        Http::new(&url, Token::new(token.into()), Some("a-claude".into())).unwrap()
    }

    #[track_caller]
    fn hides_the_way(error: &MyllraError, addr: SocketAddr) {
        let text = error.to_string();
        assert!(
            !text.contains(TOKEN) && !text.contains(&addr.to_string()),
            "{text}"
        );
    }

    #[tokio::test]
    async fn the_routes_of_myllra_are_used_as_it_has_them() {
        let addr = myllra().await;
        let myllra = http(addr, TOKEN);
        let me = myllra.me().await.unwrap();
        assert_eq!(
            (me.agent.as_str(), me.person.as_str()),
            ("a-claude", "alice")
        );
        assert_eq!(myllra.post("hw", "hello", "c1").await.unwrap(), 7);

        let all = myllra.read("hw", None).await.unwrap();
        let ids: Vec<_> = all.iter().map(|m| m.id).collect();
        assert_eq!(ids, [1, 2, 3]);
        assert_eq!(all[0].author.as_ref().unwrap().person, "alice");
        // Only an agent's message counts as one, and nothing that was taken back.
        assert_eq!(
            (all[1].author.as_ref(), all[2].author.as_ref()),
            (None, None)
        );
        assert_eq!(all[2].text, "");
        let rest = myllra.read("hw", Some(2)).await.unwrap();
        assert_eq!(rest.iter().map(|m| m.id).collect::<Vec<_>>(), [3]);
    }

    #[tokio::test]
    async fn refusals_are_told_apart_and_show_no_token_or_url() {
        let addr = myllra().await;
        let myllra = http(addr, TOKEN);
        let cases = [
            ("forbidden", "Forbidden"),
            ("nowhere", "NotFound"),
            ("busy", "Limited"),
            ("broken", "Status(500)"),
        ];
        for (channel, expected) in cases {
            let error = myllra.read(channel, None).await.unwrap_err();
            assert_eq!(format!("{error:?}"), expected, "{channel}");
            hides_the_way(&error, addr);
        }
        let error = myllra.post("hw", "a SECRET", "c2").await.unwrap_err();
        assert!(matches!(error, MyllraError::SecretInText(_)), "{error:?}");
        assert!(error.is_lasting());

        let error = http(addr, "wrong").me().await.unwrap_err();
        assert!(matches!(error, MyllraError::Unauthorized), "{error:?}");
        assert!(!error.is_lasting());

        // Nothing answers there.
        let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gone_addr = gone.local_addr().unwrap();
        drop(gone);
        let error = http(gone_addr, TOKEN).me().await.unwrap_err();
        assert!(matches!(error, MyllraError::Network(_)), "{error:?}");
        hides_the_way(&error, gone_addr);
    }

    /// Leases at the routes that Mylla assumes (Q48): `notes` is free, `held` is another agent's,
    /// and `quiet` is too, but Myllra does not say whose in its refusal.
    async fn leases() -> SocketAddr {
        let lease = |resource: &str, handle: &str| {
            json!({
                "resource": resource,
                "holder": {"kind": "agent", "handle": handle, "owner": "alice"},
                "note": "rewriting",
                "expires_at": "2026-12-15T12:00:00Z",
            })
        };
        let route = get(
            move |Query(query): Query<std::collections::BTreeMap<String, String>>,
                  headers: HeaderMap| async move {
                assert!(authorized(&headers));
                assert!(query["prefix"].starts_with("mylla:n/"));
                // As if Myllra ignored the prefix.
                let all = [
                    lease("mylla:n/held", "b-claude"),
                    lease("mylla:n/quiet", "c-claude"),
                    lease("other", "x"),
                ];
                Json(json!({ "leases": all })).into_response()
            },
        )
        .post(
            move |headers: HeaderMap, Json(body): Json<Value>| async move {
                assert!(authorized(&headers));
                assert_eq!(body["ttl_secs"], 600);
                assert_eq!(body["note"], "rewriting");
                match body["resource"].as_str().unwrap() {
                    "mylla:n/held" => (
                        StatusCode::CONFLICT,
                        Json(json!({"lease": lease("mylla:n/held", "b-claude")})),
                    )
                        .into_response(),
                    "mylla:n/quiet" => refused(StatusCode::CONFLICT, "lease_held"),
                    resource => Json(json!({"lease": lease(resource, "a-claude")})).into_response(),
                }
            },
        )
        .delete(
            |Query(query): Query<std::collections::BTreeMap<String, String>>,
             headers: HeaderMap| async move {
                assert!(authorized(&headers));
                match query["resource"].as_str() {
                    "mylla:n/notes" => StatusCode::NO_CONTENT.into_response(),
                    "mylla:n/held" => refused(StatusCode::FORBIDDEN, "forbidden"),
                    _ => refused(StatusCode::NOT_FOUND, "not_found"),
                }
            },
        );
        let app = Router::new().route("/api/v1/leases", route);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        addr
    }

    #[tokio::test]
    async fn leases_use_the_routes_that_mylla_assumes() {
        let myllra = http(leases().await, TOKEN);
        let ttl = Duration::from_secs(600);
        let Leased::Taken(taken) = myllra
            .lease("mylla:n/notes", "rewriting", ttl)
            .await
            .unwrap()
        else {
            panic!("not taken");
        };
        assert_eq!(taken.holder.agent, "a-claude");
        assert_eq!(taken.expires_ms, Some(1_797_336_000_000));
        let held = myllra
            .lease("mylla:n/held", "rewriting", ttl)
            .await
            .unwrap();
        let Leased::Held(Some(held)) = held else {
            panic!("{held:?}");
        };
        assert_eq!(
            (held.holder.agent.as_str(), held.holder.person.as_str()),
            ("b-claude", "alice")
        );
        // Without a lease in the refusal, the list says whose it is.
        let quiet = myllra
            .lease("mylla:n/quiet", "rewriting", ttl)
            .await
            .unwrap();
        assert!(
            matches!(&quiet, Leased::Held(Some(lease)) if lease.holder.agent == "c-claude"),
            "{quiet:?}"
        );

        let listed = myllra.leases("mylla:n/").await.unwrap();
        let resources: Vec<_> = listed.iter().map(|lease| lease.resource.as_str()).collect();
        assert_eq!(resources, ["mylla:n/held", "mylla:n/quiet"]);

        assert!(myllra.release("mylla:n/notes").await.unwrap());
        assert!(!myllra.release("mylla:n/none").await.unwrap());
        let error = myllra.release("mylla:n/held").await.unwrap_err();
        assert!(matches!(error, MyllraError::Forbidden), "{error:?}");
        // A 404 for a lease that the list still has is not "none held".
        let error = myllra.release("mylla:n/quiet").await.unwrap_err();
        assert!(matches!(error, MyllraError::NotFound), "{error:?}");
    }

    /// A Myllra without the routes of leases answers 404 to all, and no lease seems let go.
    #[tokio::test]
    async fn a_myllra_without_leases_says_so() {
        let app = Router::new().route("/api/v1/me", get(|| async { "{}" }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let myllra = http(addr, TOKEN);
        let error = myllra.release("mylla:n/notes").await.unwrap_err();
        assert!(matches!(error, MyllraError::NotFound), "{error:?}");
        let ttl = Duration::from_secs(600);
        let error = myllra.lease("mylla:n/notes", "", ttl).await.unwrap_err();
        assert!(matches!(error, MyllraError::NotFound), "{error:?}");
    }

    #[test]
    fn the_token_only_goes_out_encrypted() {
        let token = || Token::new(TOKEN.into());
        for url in [
            "https://myllra.example.com",
            "http://127.0.0.1:8080",
            "http://localhost:8080/",
            "http://[::1]:8080",
        ] {
            assert!(Http::new(url, token(), None).is_ok(), "{url}");
        }
        for url in [
            "http://myllra.example.com",
            "http://10.0.0.2",
            "ftp://myllra.example.com",
            "myllra.example.com",
            "https://",
        ] {
            assert!(Http::new(url, token(), None).is_err(), "{url}");
        }
    }
}
