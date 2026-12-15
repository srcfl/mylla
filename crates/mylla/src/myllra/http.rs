//! A Myllra server over HTTPS.

use std::time::Duration;

use async_trait::async_trait;
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use serde::Deserialize;
use serde_json::json;

use super::{Identity, Message, MsgId, Myllra, MyllraError, Token};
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
        if !(url.starts_with("https://") || url.starts_with("http://")) {
            return Err(MyllraError::Invalid(
                "the Myllra URL starts with https://".into(),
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
}
