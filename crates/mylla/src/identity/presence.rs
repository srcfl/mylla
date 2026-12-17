//! Whether a person has just shown that they are here: with a sign-in with a passkey, or to Myllra
//! in the browser. A registration does not count, nor does a stored agent key (OPEN-QUESTIONS Q9).
//! Inviting a device, and adding or removing a passkey, need it.
//!
//! It is the daemon's, not a caller's: while the person is present, an agent that can use the
//! socket can do the same. Without a Myllra, the first passkey is whoever's comes first, an agent's
//! too (docs/PASSKEYS.md, Q34).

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
