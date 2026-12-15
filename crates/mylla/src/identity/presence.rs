//! Whether a person has just shown that they are here: with a passkey, or with a sign-in to Myllra
//! in the browser. Inviting a device, and adding or removing a passkey, need it. Agents never have
//! it, since a stored agent key never counts (OPEN-QUESTIONS Q9).

use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

/// How long one sign-in counts.
pub const LASTS: Duration = Duration::from_secs(600);

/// How the person showed that they are here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "via")]
pub enum Via {
    /// A passkey, with user verification. Its short id.
    Passkey { passkey: String },
    /// A sign-in to Myllra in the browser, which the IdP may have done with a passkey.
    Myllra,
}

#[derive(Clone, Debug)]
pub struct Presence {
    pub person: String,
    pub via: Via,
    until: Instant,
    /// The same, in milliseconds since 1970, for people.
    pub until_ms: i64,
}

impl Presence {
    pub fn new(person: String, via: Via, now_ms: i64) -> Self {
        Self {
            person,
            via,
            until: Instant::now() + LASTS,
            until_ms: now_ms + LASTS.as_millis() as i64,
        }
    }

    pub fn is_over(&self) -> bool {
        Instant::now() >= self.until
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn presence_lasts_ten_minutes() {
        let presence = Presence::new("alice".into(), Via::Myllra, 0);
        assert_eq!(presence.until_ms, 600_000);
        tokio::time::advance(LASTS - Duration::from_secs(1)).await;
        assert!(!presence.is_over());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(presence.is_over());
    }
}
