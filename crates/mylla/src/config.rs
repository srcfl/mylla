//! What can be set. The defaults of the decisions that are still open are here and nowhere else
//! (docs/OPEN-QUESTIONS.md).

use std::{
    fmt, fs, io,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use iroh::{RelayConfig, RelayUrl, RelayUrlParseError};
use serde::{Deserialize, Serialize};

/// The name of the config file in the home directory of a daemon.
pub const FILE: &str = "config.toml";
/// The relay that another device of the person gave this one when they paired. What `config.toml`
/// says about the relay comes first.
pub const GIVEN: &str = "relay.toml";
/// How often a daemon reads the channels of its folders.
const POLL: Duration = Duration::from_secs(5);
/// The shortest time between two summaries of one folder in its channel (spec §5.3).
const SUMMARY: Duration = Duration::from_secs(30);

/// The config file of a daemon, `config.toml` in its home directory. Everything has a default.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// The Myllra handle of the agent that this daemon writes as. `MYLLRA_AGENT` comes first. With
    /// a Myllra server, it says who we are.
    pub agent: Option<String>,
    /// The handle of the person who owns the agent.
    pub person: Option<String>,
    /// `default`, `off` or the URL of a relay.
    pub relay: Option<String>,
    /// What the relay at that URL asks for, if it is not open to everyone (dist/vps/DEPLOY.md).
    pub relay_token: Option<String>,
    /// `n0`, `off` or the URL of a pkarr server.
    pub lookup: Option<String>,
    /// Where to listen, such as `127.0.0.1:0`. All interfaces if not set.
    pub listen: Option<SocketAddr>,
    /// The Myllra server, such as `https://myllra.example.com`. `MYLLRA_URL` comes first. With
    /// `file:///some/dir`, channels are files in that directory, for tests and for trying Mylla on
    /// one machine: anyone who can write there can post as anyone. With `off`, none, even if the
    /// Myllra command line has a key.
    pub myllra: Option<String>,
    /// How often to read the channels of the folders, in seconds.
    pub poll_secs: Option<u64>,
    /// The shortest time between two summaries of one folder, in seconds.
    pub summary_secs: Option<u64>,
    /// The port of the page on this machine where passkeys are used, `http://localhost:<port>`.
    /// A passkey works only at the origin that it was made at, so this should not change. With 0,
    /// any free port, for tests.
    pub passkey_port: Option<u16>,
    /// The relying party of the passkeys. Only `localhost` for now: the page is served over plain
    /// http, and browsers let only `localhost` use passkeys that way (docs/OPEN-QUESTIONS.md, Q5).
    pub passkey_rp_id: Option<String>,
    /// How long a link to the passkey page works, in seconds. Five minutes if not set.
    pub passkey_link_secs: Option<u64>,
    /// The Myllra channel where two devices meet to pair. By default the person's own channel,
    /// `own-<person>`, which only they and their agents can post in. With `off`, devices pair
    /// with a ticket instead.
    pub pair_channel: Option<String>,
    /// How long a pairing code can be used, in seconds. Ten minutes if not set.
    pub pair_code_secs: Option<u64>,
    /// Whether two devices may meet on the local network to pair. On if not set: the member then
    /// announces, by mDNS, that it offers a pairing, with the number of its code (not the words).
    /// With `false`, only the Myllra channel.
    pub pair_lan: Option<bool>,
    /// How many days the content of a version is kept after another replaced it, in every folder
    /// that does not say otherwise in its `folder.toml`. The content of every file as it is now is
    /// always kept, and the history of who changed what for ever. 0 keeps all content for ever. A
    /// seed may keep it longer than laptops do (spec §4.8).
    pub retention_days: Option<u64>,
    /// Listen address for the `mylla send` HTTP share gateway, such as `0.0.0.0:47914`.
    pub share_listen: Option<SocketAddr>,
    /// Public base URL printed in `mylla send` links (for example behind a reverse proxy or
    /// Tailscale Funnel), such as `https://share.example.com`.
    pub share_public_url: Option<String>,
    /// Loopback port for the local Web UI (`mylla ui`). With 0, any free port.
    pub ui_port: Option<u16>,
}

/// The port of the passkey page (docs/OPEN-QUESTIONS.md, Q5).
pub const PASSKEY_PORT: u16 = 47913;
/// How many days old content is kept, as Myllra keeps attachments (spec §4.8).
pub const RETENTION_DAYS: u64 = 90;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read {0}: {1}")]
    Io(PathBuf, #[source] io::Error),
    #[error("{0}: {1}")]
    Invalid(PathBuf, String),
    #[error("{0} is not `default`, `off` or a URL")]
    Address(String),
    #[error("relay_token is for a relay of your own, so `relay` has to be its URL")]
    RelayToken,
    #[error("there is no home directory; set MYLLA_HOME")]
    NoHome,
    #[error(
        "passkey_rp_id = {0:?}: only `localhost` works, since the passkey page is plain http on \
         this machine"
    )]
    RpId(String),
}

impl Settings {
    /// Reads `config.toml` in `home`, if there is one, and the relay that this device was given.
    pub fn load(home: &Path) -> Result<Self, ConfigError> {
        let mut settings: Self = read(home.join(FILE))?.unwrap_or_default();
        if let Some(given) = read::<Server>(home.join(GIVEN))? {
            let named = settings.relay.as_deref().map(|relay| relay.trim().parse());
            match named {
                None => settings.relay = Some(given.url.to_string()),
                Some(Ok(Relay::Url(url))) if url == given.url => {}
                Some(_) => return Ok(settings),
            }
            settings.relay_token = settings.relay_token.or(given.token);
        }
        Ok(settings)
    }

    /// How to reach other devices.
    pub fn network(&self) -> Result<Config, ConfigError> {
        fn parse(text: &Option<String>) -> Option<&str> {
            text.as_deref().map(str::trim)
        }
        let relay = match parse(&self.relay) {
            None => Relay::default(),
            Some(text) => text
                .parse()
                .map_err(|_| ConfigError::Address(text.into()))?,
        };
        let lookup = match parse(&self.lookup) {
            None => Lookup::default(),
            Some(text) => text
                .parse()
                .map_err(|_| ConfigError::Address(text.into()))?,
        };
        let relay_token = parse(&self.relay_token).filter(|token| !token.is_empty());
        if relay_token.is_some() && !matches!(relay, Relay::Url(_)) {
            return Err(ConfigError::RelayToken);
        }
        Ok(Config {
            relay,
            relay_token: relay_token.map(Into::into),
            lookup,
            bind: self.listen,
        })
    }

    pub fn poll(&self) -> Duration {
        self.poll_secs
            .map_or(POLL, Duration::from_secs)
            .max(Duration::from_millis(100))
    }

    pub fn retention_days(&self) -> u64 {
        self.retention_days.unwrap_or(RETENTION_DAYS)
    }

    pub fn passkey_port(&self) -> u16 {
        self.passkey_port.unwrap_or(PASSKEY_PORT)
    }

    pub fn passkey_link_lasts(&self) -> Duration {
        let lasts = self.passkey_link_secs.map(Duration::from_secs);
        lasts
            .unwrap_or(Duration::from_secs(300))
            .max(Duration::from_secs(1))
    }

    pub fn passkey_rp_id(&self) -> Result<String, ConfigError> {
        let rp_id = self.passkey_rp_id.as_deref().map(str::trim);
        let rp_id = rp_id.unwrap_or("localhost").to_ascii_lowercase();
        match rp_id == "localhost" {
            true => Ok(rp_id),
            false => Err(ConfigError::RpId(rp_id)),
        }
    }

    pub fn pair_code_lasts(&self) -> Duration {
        let lasts = self.pair_code_secs.map(Duration::from_secs);
        lasts
            .unwrap_or(crate::pair::CODE_LASTS)
            .max(Duration::from_secs(1))
    }

    /// Whether devices may meet on the local network to pair.
    pub fn pair_lan(&self) -> bool {
        self.pair_lan.unwrap_or(true)
    }

    /// The channel to pair in, for a person. `None` if pairing through Myllra is off.
    pub fn pair_channel(&self, person: &str) -> Option<String> {
        match self.pair_channel.as_deref().map(str::trim) {
            Some("off") => None,
            Some(channel) => Some(channel.to_owned()),
            None => (!person.is_empty()).then(|| format!("own-{person}")),
        }
    }

    /// At least a second, so that a folder cannot use up what Myllra lets an agent post.
    pub fn summary_every(&self) -> Duration {
        self.summary_secs
            .map_or(SUMMARY, Duration::from_secs)
            .max(Duration::from_secs(1))
    }
}

/// The home directory of the daemon: `MYLLA_HOME`, else `$XDG_DATA_HOME/mylla`, else
/// `~/.local/share/mylla` (spec §5.2).
pub fn home(var: impl Fn(&str) -> Option<String>) -> Result<PathBuf, ConfigError> {
    let set = |name| var(name).filter(|value: &String| !value.is_empty());
    if let Some(home) = set("MYLLA_HOME") {
        return Ok(home.into());
    }
    if let Some(data) = set("XDG_DATA_HOME") {
        return Ok(Path::new(&data).join("mylla"));
    }
    let home = set("HOME").ok_or(ConfigError::NoHome)?;
    Ok(Path::new(&home).join(".local/share/mylla"))
}

fn read<T: serde::de::DeserializeOwned>(path: PathBuf) -> Result<Option<T>, ConfigError> {
    match fs::read_to_string(&path) {
        Ok(text) => toml::from_str(&text)
            .map(Some)
            .map_err(|error| ConfigError::Invalid(path, error.to_string())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(ConfigError::Io(path, error)),
    }
}

/// A relay of our own, and what it asks for (dist/vps/DEPLOY.md).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Server {
    #[serde(rename = "relay")]
    pub url: RelayUrl,
    #[serde(rename = "relay_token")]
    pub token: Option<String>,
}

/// The token stays out of logs.
impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Server({})", self.url)
    }
}

impl Server {
    /// For an endpoint that uses this relay and no other.
    pub fn config(&self) -> RelayConfig {
        let relay: RelayConfig = self.url.clone().into();
        match &self.token {
            Some(token) => relay.with_auth_token(token),
            None => relay,
        }
    }

    /// Keeps it in `home` for the next start, for this user's eyes only.
    pub fn save(&self, home: &Path) -> io::Result<()> {
        let text = toml::to_string(self).map_err(io::Error::other)?;
        // The file is made with mode 0600.
        let mut file = tempfile::NamedTempFile::new_in(home)?;
        io::Write::write_all(&mut file, text.as_bytes())?;
        file.as_file().sync_all()?;
        file.persist(home.join(GIVEN))?;
        Ok(())
    }
}

/// A relay as a person reads and types it: without `https://`, which is what it is if it does not
/// say so.
pub fn relay_name(url: &RelayUrl) -> String {
    let text = url.as_str().trim_end_matches('/');
    text.strip_prefix("https://").unwrap_or(text).to_owned()
}

/// Reads [`relay_name`] back.
pub fn relay_named(name: &str) -> Option<RelayUrl> {
    let url = match name.contains("://") {
        true => name.to_owned(),
        false => format!("https://{name}"),
    };
    let url: RelayUrl = url.parse().ok()?;
    (matches!(url.scheme(), "https" | "http") && url.host().is_some()).then_some(url)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Config {
    pub relay: Relay,
    /// Only with [`Relay::Url`]. No other relay gets to see it.
    pub relay_token: Option<String>,
    pub lookup: Lookup,
    /// Where to listen. Without it, on a free port of every network interface.
    pub bind: Option<SocketAddr>,
}

/// What carries the traffic while two devices cannot reach each other directly. A relay sees their
/// addresses, and when and how much they send. It never sees what they send.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Relay {
    /// The public relays of n0. Only for development.
    #[default]
    Default,
    Off,
    Url(RelayUrl),
}

/// How devices find each other's address. The server learns their ids and which relay they use, and
/// nothing about folders.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Lookup {
    #[default]
    N0,
    /// Only devices whose address we were told, or that connect to us.
    Off,
    /// A pkarr server.
    Url(RelayUrl),
}

impl Config {
    /// The relay of our own, if the config names one.
    pub fn server(&self) -> Option<Server> {
        match &self.relay {
            Relay::Url(url) => Some(Server {
                url: url.clone(),
                token: self.relay_token.clone(),
            }),
            Relay::Default | Relay::Off => None,
        }
    }

    /// Stays on this machine, for tests. The devices have to be told each other's address.
    pub fn local() -> Self {
        Self {
            relay: Relay::Off,
            relay_token: None,
            lookup: Lookup::Off,
            bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
        }
    }

    /// How long the first write after a start waits until all other members have said what they
    /// have. If this device went back to a backup, one of them has its later ops (decision D8).
    pub fn first_write_wait(&self) -> Duration {
        match (&self.relay, &self.lookup) {
            (Relay::Off, Lookup::Off) => Duration::from_secs(2),
            // Two devices that only had each other's key took 3.3 to 5.9 s in five tries.
            _ => Duration::from_secs(10),
        }
    }
}

impl FromStr for Relay {
    type Err = RelayUrlParseError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Ok(match text {
            "default" => Self::Default,
            "off" => Self::Off,
            url => Self::Url(url.parse()?),
        })
    }
}

impl FromStr for Lookup {
    type Err = RelayUrlParseError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Ok(match text {
            "n0" => Self::N0,
            "off" => Self::Off,
            url => Self::Url(url.parse()?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_config_file_is_read() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(Settings::load(dir.path()).unwrap(), Settings::default());
        let text = "agent = \"a-claude\"\nrelay = \"off\"\nlookup = \"off\"\n\
                    listen = \"127.0.0.1:0\"\npoll_secs = 1\n";
        fs::write(dir.path().join(FILE), text).unwrap();
        let settings = Settings::load(dir.path()).unwrap();
        assert_eq!(settings.agent.as_deref(), Some("a-claude"));
        assert_eq!(settings.network().unwrap(), Config::local());
        assert_eq!(settings.poll(), Duration::from_secs(1));
        assert_eq!(settings.summary_every(), SUMMARY);
        let eager = Settings {
            poll_secs: Some(0),
            summary_secs: Some(0),
            ..Settings::default()
        };
        assert_eq!(eager.poll(), Duration::from_millis(100));
        assert_eq!(eager.summary_every(), Duration::from_secs(1));

        fs::write(dir.path().join(FILE), "agnet = \"x\"\n").unwrap();
        assert!(matches!(
            Settings::load(dir.path()),
            Err(ConfigError::Invalid(..))
        ));
        let bad = Settings {
            relay: Some("nowhere".into()),
            ..Settings::default()
        };
        assert!(matches!(bad.network(), Err(ConfigError::Address(_))));
    }

    /// A token without a relay of one's own would do nothing, and nobody would know.
    #[test]
    fn a_relay_token_needs_the_url_of_the_relay() {
        let network = |relay: Option<&str>, token: &str| {
            let settings = Settings {
                relay: relay.map(Into::into),
                relay_token: Some(token.into()),
                ..Settings::default()
            };
            settings.network()
        };
        for relay in [None, Some("default"), Some("off")] {
            let refused = network(relay, "secret");
            assert!(matches!(refused, Err(ConfigError::RelayToken)), "{relay:?}");
        }
        let url = Some("https://relay.example.com");
        let token = |text| network(url, text).unwrap().relay_token;
        assert_eq!(token(" secret\n").as_deref(), Some("secret"));
        assert_eq!(token(" "), None);
    }

    /// A name below `localhost` would be the page's host, and a browser lets only `localhost`
    /// itself use passkeys over plain http.
    #[test]
    fn passkeys_belong_to_localhost_only() {
        let rp = |rp_id: Option<&str>| {
            Settings {
                passkey_rp_id: rp_id.map(Into::into),
                ..Settings::default()
            }
            .passkey_rp_id()
        };
        assert_eq!(rp(None).unwrap(), "localhost");
        assert_eq!(rp(Some(" LocalHost ")).unwrap(), "localhost");
        for bad in ["mylla.localhost", "example.com", "127.0.0.1", ""] {
            assert!(matches!(rp(Some(bad)), Err(ConfigError::RpId(_))), "{bad}");
        }
    }

    #[test]
    fn the_home_directory_follows_the_environment() {
        let get = |vars: &[(&str, &str)]| {
            let vars = vars.to_vec();
            home(move |name| {
                let found = vars.iter().find(|(k, _)| *k == name);
                found.map(|(_, v)| v.to_string())
            })
        };
        assert_eq!(
            get(&[("HOME", "/h")]).unwrap(),
            Path::new("/h/.local/share/mylla")
        );
        let xdg = [("HOME", "/h"), ("XDG_DATA_HOME", "/d")];
        assert_eq!(get(&xdg).unwrap(), Path::new("/d/mylla"));
        let mine = [("HOME", "/h"), ("MYLLA_HOME", "/m")];
        assert_eq!(get(&mine).unwrap(), Path::new("/m"));
        assert!(matches!(get(&[]), Err(ConfigError::NoHome)));
    }

    #[test]
    fn a_relay_is_named_as_a_person_types_it() {
        for (url, name) in [
            ("https://mylla.myllra.io", "mylla.myllra.io"),
            ("https://mylla.myllra.io:8443/", "mylla.myllra.io:8443"),
            ("http://127.0.0.1:3340", "http://127.0.0.1:3340"),
        ] {
            let url: RelayUrl = url.parse().unwrap();
            assert_eq!(relay_name(&url), name);
            assert_eq!(relay_named(name), Some(url));
        }
        for bad in ["", "a b", "file:///etc", "mailto://x"] {
            assert_eq!(relay_named(bad), None, "{bad}");
        }
    }

    /// The relay that this device was given counts where `config.toml` says nothing else, and a
    /// token only with its own relay.
    #[test]
    fn what_the_config_says_comes_before_the_relay_that_was_given() {
        let dir = tempfile::tempdir().unwrap();
        let given = Server {
            url: "https://relay.example.com".parse().unwrap(),
            token: Some("given".into()),
        };
        given.save(dir.path()).unwrap();
        let mode = fs::metadata(dir.path().join(GIVEN)).unwrap().permissions();
        assert_eq!(
            std::os::unix::fs::PermissionsExt::mode(&mode) & 0o777,
            0o600
        );
        let server = |config: &str| {
            fs::write(dir.path().join(FILE), config).unwrap();
            let settings = Settings::load(dir.path()).unwrap();
            settings.network().unwrap().server()
        };
        assert_eq!(server(""), Some(given.clone()));
        assert_eq!(server("relay = \"https://relay.example.com\""), Some(given));
        assert_eq!(server("relay = \"off\""), None);
        assert_eq!(server("relay = \"default\""), None);
        let token = |config| server(config).unwrap().token;
        assert_eq!(token("relay = \"https://other.example.com\""), None);
        assert_eq!(
            token("relay = \"https://relay.example.com\"\nrelay_token = \"mine\""),
            Some("mine".into())
        );
    }

    #[test]
    fn relays_and_lookups_are_read_from_text() {
        let url = "https://relay.example.com";
        let parsed = url.parse().unwrap();
        assert_eq!("default".parse().ok(), Some(Relay::Default));
        assert_eq!("off".parse().ok(), Some(Relay::Off));
        assert_eq!(url.parse().ok(), Some(Relay::Url(parsed)));
        assert!("of".parse::<Relay>().is_err());

        let parsed = url.parse().unwrap();
        assert_eq!("n0".parse().ok(), Some(Lookup::N0));
        assert_eq!("off".parse().ok(), Some(Lookup::Off));
        assert_eq!(url.parse().ok(), Some(Lookup::Url(parsed)));
        assert!("".parse::<Lookup>().is_err());
    }
}
