//! Myllra: who we are, and the channel that says who the members of a folder are (spec §4.6, §5.3).
//!
//! Only routes that Myllra has today are used: `GET /api/v1/me`, posting and reading messages in a
//! channel, and advisory leases (`/api/v1/leases`). Nothing in Myllra's core changes.

pub(crate) mod http;
mod local;
pub mod record;
pub mod summary;

use std::{env, fmt, path::PathBuf, time::Duration};

use async_trait::async_trait;
use serde::Deserialize;

pub use self::{http::Http, local::Local};

/// The id of a message in a channel. Ids go up.
pub type MsgId = i64;

/// The longest text that Myllra takes in one post.
pub const MAX_POST: usize = 16 * 1024;

/// Who this daemon is in Myllra.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    /// The handle of the agent.
    pub agent: String,
    /// The handle of the person who owns the agent.
    pub person: String,
}

/// A message in a channel. Myllra has checked who wrote it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub id: MsgId,
    /// `None` if a hook or something else than an agent wrote it.
    pub author: Option<Identity>,
    pub text: String,
}

/// An advisory lease in Myllra on a resource, such as `mylla:notes/plan.md` for a file of a folder
/// (spec §3, story S2). Nothing stops a write without it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lease {
    pub resource: String,
    /// The agent that holds it, and its person.
    pub holder: Identity,
    pub note: String,
    /// When it runs out, in milliseconds since 1970, if Myllra says.
    pub expires_ms: Option<i64>,
}

/// What came of asking for a lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Leased {
    /// This agent holds it, until it runs out or is let go. Asking again renews it.
    Taken(Lease),
    /// Another agent holds it: this one, if Myllra says.
    Held(Option<Lease>),
}

#[derive(Debug, thiserror::Error)]
pub enum MyllraError {
    #[error("Myllra does not take the key; log in again")]
    Unauthorized,
    #[error("Myllra refuses this")]
    Forbidden,
    #[error("there is no such channel, or this agent may not read it")]
    NotFound,
    #[error("Myllra refuses text that looks like a secret ({0})")]
    SecretInText(String),
    #[error("too many requests to Myllra; later")]
    Limited,
    #[error("Myllra answered {0}")]
    Status(u16),
    #[error("cannot reach Myllra: {0}")]
    Network(String),
    #[error("{0}")]
    Invalid(String),
}

impl MyllraError {
    /// Whether asking again the same thing cannot help: Myllra refuses it as it is.
    pub fn is_lasting(&self) -> bool {
        match self {
            Self::Forbidden | Self::NotFound | Self::SecretInText(_) | Self::Invalid(_) => true,
            Self::Status(status) => (400..500).contains(status) && ![408, 429].contains(status),
            Self::Unauthorized | Self::Limited | Self::Network(_) => false,
        }
    }
}

#[async_trait]
pub trait Myllra: Send + Sync + 'static {
    /// `GET /api/v1/me`.
    async fn me(&self) -> Result<Identity, MyllraError>;
    /// Posts in a channel. A second post with the same `client_id` writes nothing new and gives the
    /// id of the first, so a retry is safe.
    async fn post(&self, channel: &str, text: &str, client_id: &str) -> Result<MsgId, MyllraError>;
    /// The next messages of a channel after `after`, oldest first. An empty list means that there
    /// are no more for now.
    async fn read(&self, channel: &str, after: Option<MsgId>) -> Result<Vec<Message>, MyllraError>;

    /// Takes a lease on `resource` for `ttl`, or renews this agent's.
    async fn lease(
        &self,
        resource: &str,
        note: &str,
        ttl: Duration,
    ) -> Result<Leased, MyllraError> {
        let _ = (resource, note, ttl);
        Err(no_leases())
    }

    /// Lets this agent's lease on `resource` go. `false` if it held none.
    async fn release(&self, resource: &str) -> Result<bool, MyllraError> {
        let _ = resource;
        Err(no_leases())
    }

    /// The leases that are held now on resources that start with `prefix`.
    async fn leases(&self, prefix: &str) -> Result<Vec<Lease>, MyllraError> {
        let _ = prefix;
        Err(no_leases())
    }
}

fn no_leases() -> MyllraError {
    MyllraError::Invalid("this Myllra has no leases".into())
}

/// A key or token for Myllra. It is never shown, nor written anywhere by Mylla.
#[derive(Clone)]
pub struct Token(String);

impl Token {
    pub fn new(token: String) -> Self {
        Self(token)
    }

    fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(…)")
    }
}

/// The Myllra command line's config file, as far as Mylla reads it. Mylla never writes it and never
/// renews a token in it, since that could sign out the command line.
#[derive(Default, Deserialize)]
struct CliConfig {
    url: Option<String>,
    key: Option<String>,
    #[serde(default)]
    agents: std::collections::BTreeMap<String, CliAgent>,
}

#[derive(Deserialize)]
struct CliAgent {
    key: Option<String>,
}

/// Where Myllra is and the token to use, the way the Myllra command line finds them: `MYLLRA_URL`
/// and `MYLLRA_TOKEN` or `MYLLRA_KEY` first, then its config file
/// (`$XDG_CONFIG_HOME/myllra/config.toml` or `~/.config/myllra/config.toml`), with the key of
/// `agent` if one is named. `url` from Mylla's own config comes before the file's.
///
/// `None` for the token if there is none. Then Mylla does not talk to Myllra.
pub fn credentials(
    var: impl Fn(&str) -> Option<String>,
    url: Option<&str>,
    agent: Option<&str>,
) -> (Option<String>, Option<Token>) {
    let file = cli_config_path(&var)
        .and_then(|path| std::fs::read_to_string(path).ok())
        .and_then(|text| toml::from_str::<CliConfig>(&text).ok())
        .unwrap_or_default();
    let url = var("MYLLRA_URL")
        .or_else(|| url.map(str::to_owned))
        .or(file.url);
    let from_file = match agent {
        Some(agent) => file.agents.get(agent).and_then(|a| a.key.clone()),
        None if file.agents.len() == 1 => file.agents.into_values().next().and_then(|a| a.key),
        None => None,
    };
    let token = var("MYLLRA_TOKEN")
        .or_else(|| var("MYLLRA_KEY"))
        .or(from_file)
        .or(file.key)
        .filter(|token| !token.trim().is_empty())
        .map(Token);
    (url.filter(|url| !url.is_empty()), token)
}

fn cli_config_path(var: &impl Fn(&str) -> Option<String>) -> Option<PathBuf> {
    let dir = match var("XDG_CONFIG_HOME").filter(|dir| !dir.is_empty()) {
        Some(dir) => PathBuf::from(dir),
        None => PathBuf::from(var("HOME")?).join(".config"),
    };
    Some(dir.join("myllra/config.toml"))
}

/// Reads the environment of this process.
pub fn env_var(name: &str) -> Option<String> {
    env::var(name).ok()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn env(dir: &std::path::Path, vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let mut vars: BTreeMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        vars.insert("XDG_CONFIG_HOME".into(), dir.display().to_string());
        move |name| vars.get(name).cloned()
    }

    #[test]
    fn the_token_is_found_like_the_command_line_does() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("myllra")).unwrap();
        let config = "url = \"https://file.example\"\nkey = \"old\"\n\
                      [agents.a-claude]\nkey = \"for-claude\"\n[agents.a-codex]\nkey = \"for-codex\"\n";
        std::fs::write(dir.path().join("myllra/config.toml"), config).unwrap();
        let get = |vars: &[(&str, &str)], url, agent| {
            let (url, token) = credentials(env(dir.path(), vars), url, agent);
            (url, token.map(|t| t.0))
        };
        let file = Some("https://file.example".to_owned());
        assert_eq!(
            get(&[], None, Some("a-codex")),
            (file.clone(), Some("for-codex".into()))
        );
        // With two agents and none named, only the key without a name.
        assert_eq!(get(&[], None, None), (file.clone(), Some("old".into())));
        assert_eq!(
            get(&[("MYLLRA_KEY", "k")], Some("https://mine.example"), None),
            (Some("https://mine.example".into()), Some("k".into()))
        );
        assert_eq!(
            get(
                &[
                    ("MYLLRA_TOKEN", "t"),
                    ("MYLLRA_KEY", "k"),
                    ("MYLLRA_URL", "https://env.example")
                ],
                Some("https://mine.example"),
                Some("a-claude")
            ),
            (Some("https://env.example".into()), Some("t".into()))
        );
    }

    #[test]
    fn no_file_and_no_variables_is_no_token() {
        let dir = tempfile::tempdir().unwrap();
        let (url, token) = credentials(env(dir.path(), &[]), None, None);
        assert!(url.is_none() && token.is_none());
        let (_, token) = credentials(env(dir.path(), &[("MYLLRA_TOKEN", " ")]), None, None);
        assert!(token.is_none());
    }

    #[test]
    fn a_token_is_never_shown() {
        let token = Token::new("myllra_sk_abcdefghijklmnopqrstuvwxyz".into());
        assert_eq!(format!("{token:?}"), "Token(…)");
    }
}
