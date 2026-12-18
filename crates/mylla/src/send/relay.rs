//! Zero-knowledge relay store on the central VPS (`mylla.myllra.io`).
//!
//! Clients encrypt the manifest and every 64 KiB chunk locally with AES-256-GCM before uploading.
//! The relay stores only opaque ciphertext files under `<home>/relay/<id>/` along with minimal
//! operational metadata (`expires_ms`, `max_downloads`, `downloads`, `total_bytes`) — never keys,
//! never filenames, never plaintext.

use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard, PoisonError},
};

use mylla_core::chunk::MAX_CHUNK;
use serde::{Deserialize, Serialize};

use super::{SendError, Started, may_fetch, now_ms, start_download};

/// Maximum encrypted blob size: 256 KiB chunk + 16-byte AES-GCM tag.
pub const MAX_ENCRYPTED_BLOB: usize = MAX_CHUNK + 16;
/// Maximum encrypted manifest size (64 KiB).
pub const MAX_ENCRYPTED_MANIFEST: usize = 64 * 1024;
/// Default total relay disk budget (20 GiB).
pub const DEFAULT_MAX_BYTES: u64 = 20 * 1024 * 1024 * 1024;
/// The longest that a relay keeps a share (30 days). It refuses a longer one, and one without end.
pub const MAX_TTL_SECS: u64 = 30 * 24 * 60 * 60;

const RELAY_DIR: &str = "relay";
const META_FILE: &str = "meta.json";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RelayMeta {
    pub id: String,
    pub created_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_downloads: Option<u64>,
    #[serde(default)]
    pub downloads: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub started: Vec<Started>,
    #[serde(default)]
    pub total_bytes: u64,
    #[serde(default)]
    pub finalized: bool,
}

impl RelayMeta {
    pub fn is_expired(&self, now: i64) -> bool {
        self.expires_ms.is_some_and(|exp| now >= exp)
    }

    pub fn is_exhausted(&self) -> bool {
        self.max_downloads.is_some_and(|max| self.downloads >= max)
    }

    /// Whether the share can be deleted: nobody may open it, and no download goes on.
    fn is_over(&self, now: i64) -> bool {
        let is_fetched = self.started.iter().any(|download| now < download.until_ms);
        self.is_expired(now) || (self.is_exhausted() && !is_fetched)
    }
}

/// Manages opaque ciphertext uploads under `<home>/relay/`.
pub struct RelayStore {
    root: PathBuf,
    max_bytes: u64,
    mu: Mutex<()>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl RelayStore {
    pub fn open(home: &Path, max_bytes: u64) -> Self {
        Self {
            root: home.join(RELAY_DIR),
            max_bytes,
            mu: Mutex::new(()),
        }
    }

    fn share_dir(&self, id: &str) -> PathBuf {
        self.root.join(id)
    }

    fn meta_path(&self, id: &str) -> PathBuf {
        self.share_dir(id).join(META_FILE)
    }

    fn read_meta_unlocked(&self, id: &str) -> Option<RelayMeta> {
        let bytes = fs::read(self.meta_path(id)).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    fn write_meta_unlocked(&self, meta: &RelayMeta) -> io::Result<()> {
        let dir = self.share_dir(&meta.id);
        fs::create_dir_all(&dir)?;
        let tmp = dir.join(".meta.json.tmp");
        let data = serde_json::to_vec(meta).map_err(io::Error::other)?;
        fs::write(&tmp, data)?;
        fs::rename(&tmp, self.meta_path(&meta.id))?;
        Ok(())
    }

    /// Approximate total ciphertext bytes currently stored across all relayed shares.
    pub fn total_bytes(&self) -> u64 {
        let Ok(entries) = fs::read_dir(&self.root) else {
            return 0;
        };
        let mut total = 0u64;
        for entry in entries.flatten() {
            let meta_path = entry.path().join(META_FILE);
            if let Ok(bytes) = fs::read(meta_path)
                && let Ok(meta) = serde_json::from_slice::<RelayMeta>(&bytes)
            {
                total = total.saturating_add(meta.total_bytes);
            }
        }
        total
    }

    /// Stores one pre-encrypted blob for share `id`. Enforces the relay disk budget.
    pub fn put_blob(&self, id: &str, hash_hex: &str, ciphertext: &[u8]) -> Result<(), SendError> {
        if ciphertext.is_empty() || ciphertext.len() > MAX_ENCRYPTED_BLOB {
            return Err(SendError::Verify(
                "encrypted blob size out of bounds".into(),
            ));
        }
        let _g = lock(&self.mu);
        let used = self.total_bytes();
        let added = ciphertext.len() as u64;
        if used.saturating_add(added) > self.max_bytes {
            return Err(SendError::QuotaExceeded);
        }
        let blob_dir = self.share_dir(id).join("blob");
        fs::create_dir_all(&blob_dir)?;
        let blob_path = blob_dir.join(hash_hex);
        let already = blob_path.exists();
        if !already {
            let tmp = blob_dir.join(format!(".{hash_hex}.tmp"));
            fs::write(&tmp, ciphertext)?;
            fs::rename(&tmp, &blob_path)?;
        }
        let mut meta = self.read_meta_unlocked(id).unwrap_or(RelayMeta {
            id: id.to_owned(),
            created_ms: now_ms(),
            // Unfinalized uploads expire after 1 hour if the sender disconnects midway.
            expires_ms: Some(now_ms().saturating_add(3600 * 1000)),
            max_downloads: None,
            downloads: 0,
            started: Vec::new(),
            total_bytes: 0,
            finalized: false,
        });
        if !already {
            meta.total_bytes = meta.total_bytes.saturating_add(added);
        }
        self.write_meta_unlocked(&meta)?;
        Ok(())
    }

    /// Stores the pre-encrypted manifest and activates the relayed share with its TTL and limits.
    pub fn finalize_manifest(
        &self,
        id: &str,
        ciphertext: &[u8],
        expires_secs: Option<u64>,
        max_downloads: Option<u64>,
    ) -> Result<RelayMeta, SendError> {
        if ciphertext.is_empty() || ciphertext.len() > MAX_ENCRYPTED_MANIFEST {
            return Err(SendError::Verify(
                "encrypted manifest size out of bounds".into(),
            ));
        }
        // The sender is told, rather than given a link that ends at another time than it says.
        let ttl = expires_secs.unwrap_or(super::DEFAULT_EXPIRES_SECS);
        if ttl == 0 || ttl > MAX_TTL_SECS {
            return Err(SendError::Verify(
                "this relay keeps a share for at most 30 days".into(),
            ));
        }
        let _g = lock(&self.mu);
        let dir = self.share_dir(id);
        fs::create_dir_all(&dir)?;
        let tmp = dir.join(".manifest.tmp");
        fs::write(&tmp, ciphertext)?;
        fs::rename(&tmp, dir.join("manifest"))?;

        let now = now_ms();
        let expires_ms = Some(now.saturating_add((ttl as i64).saturating_mul(1000)));

        let mut meta = self.read_meta_unlocked(id).unwrap_or(RelayMeta {
            id: id.to_owned(),
            created_ms: now,
            expires_ms,
            max_downloads,
            downloads: 0,
            started: Vec::new(),
            total_bytes: 0,
            finalized: false,
        });
        meta.expires_ms = expires_ms;
        meta.max_downloads = max_downloads;
        meta.finalized = true;
        meta.total_bytes = meta.total_bytes.saturating_add(ciphertext.len() as u64);
        self.write_meta_unlocked(&meta)?;
        Ok(meta)
    }

    /// What the relay knows about a finalized share.
    pub fn meta(&self, id: &str) -> Option<RelayMeta> {
        let _g = lock(&self.mu);
        self.read_meta_unlocked(id).filter(|m| m.finalized)
    }

    fn unexpired(&self, id: &str, now: i64) -> Result<RelayMeta, SendError> {
        let meta = self.read_meta_unlocked(id).ok_or(SendError::NotFound)?;
        if !meta.finalized {
            return Err(SendError::NotFound);
        }
        if meta.is_expired(now) {
            return Err(SendError::Gone);
        }
        Ok(meta)
    }

    /// Reads the encrypted manifest of a relayed share. That does not count as a download.
    pub fn manifest(&self, id: &str) -> Result<Vec<u8>, SendError> {
        let _g = lock(&self.mu);
        if self.unexpired(id, now_ms())?.is_exhausted() {
            return Err(SendError::Gone);
        }
        fs::read(self.share_dir(id).join("manifest")).map_err(|_| SendError::NotFound)
    }

    /// Counts a download that starts, and returns its ticket if the share has a limit.
    pub fn start_download(&self, id: &str) -> Result<Option<String>, SendError> {
        let now = now_ms();
        let _g = lock(&self.mu);
        let mut meta = self.unexpired(id, now)?;
        let ticket = start_download(
            meta.max_downloads,
            &mut meta.downloads,
            &mut meta.started,
            now,
        )?;
        self.write_meta_unlocked(&meta)?;
        Ok(ticket)
    }

    /// The recipient has the whole file, so the ticket is of no more use.
    pub fn end_download(&self, id: &str, ticket: &str) -> Result<(), SendError> {
        let _g = lock(&self.mu);
        let mut meta = self.unexpired(id, now_ms())?;
        meta.started.retain(|download| download.ticket != ticket);
        self.write_meta_unlocked(&meta)?;
        Ok(())
    }

    /// Reads an encrypted blob for a relayed share (strictly isolated to `<home>/relay/<id>/blob/`).
    /// On a share with a limit, only a download that started may.
    pub fn get_blob(
        &self,
        id: &str,
        hash_hex: &str,
        ticket: Option<&str>,
    ) -> Result<Vec<u8>, SendError> {
        let now = now_ms();
        let _g = lock(&self.mu);
        let meta = self.unexpired(id, now)?;
        if !may_fetch(meta.max_downloads, &meta.started, ticket, now) {
            return Err(SendError::Gone);
        }
        fs::read(self.share_dir(id).join("blob").join(hash_hex)).map_err(|_| SendError::NotFound)
    }

    /// Permanently deletes a relayed share directory from disk.
    pub fn delete(&self, id: &str) -> Result<bool, SendError> {
        let _g = lock(&self.mu);
        let dir = self.share_dir(id);
        if !dir.exists() {
            return Ok(false);
        }
        fs::remove_dir_all(&dir)?;
        Ok(true)
    }

    /// Deletes the shares that expired, or that reached their limit once no download of them goes
    /// on, and returns how many.
    pub fn reap_expired(&self) -> usize {
        let _g = lock(&self.mu);
        let Ok(entries) = fs::read_dir(&self.root) else {
            return 0;
        };
        let now = now_ms();
        let mut removed = 0;
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let expired = fs::read(path.join(META_FILE))
                .ok()
                .and_then(|b| serde_json::from_slice::<RelayMeta>(&b).ok())
                .is_none_or(|m| m.is_over(now));
            if expired && fs::remove_dir_all(&path).is_ok() {
                removed += 1;
            }
        }
        removed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "0123456789abcdef0123456789abcdef";

    /// Someone who downloads a large file may take longer than the reaper waits.
    #[test]
    fn a_used_up_share_stays_until_its_download_ends() {
        let dir = tempfile::tempdir().unwrap();
        let relay = RelayStore::open(dir.path(), DEFAULT_MAX_BYTES);
        relay
            .finalize_manifest(ID, b"sealed", Some(60), Some(1))
            .unwrap();
        assert_eq!(relay.reap_expired(), 0);
        let ticket = relay.start_download(ID).unwrap().unwrap();
        assert!(matches!(relay.manifest(ID), Err(SendError::Gone)));
        assert!(matches!(relay.start_download(ID), Err(SendError::Gone)));
        assert_eq!(relay.reap_expired(), 0);
        relay.end_download(ID, &ticket).unwrap();
        assert_eq!(relay.reap_expired(), 1);
        assert!(relay.meta(ID).is_none());
    }

    #[test]
    fn a_download_that_never_ends_does_not_keep_a_share() {
        let now = now_ms();
        let mut meta = RelayMeta {
            id: ID.into(),
            created_ms: now,
            expires_ms: None,
            max_downloads: Some(1),
            downloads: 1,
            started: vec![Started {
                ticket: "t".into(),
                until_ms: now + 1,
            }],
            total_bytes: 0,
            finalized: true,
        };
        assert!(!meta.is_over(now));
        assert!(meta.is_over(now + 1));
        meta.max_downloads = None;
        assert!(!meta.is_over(now + 1));
    }
}
