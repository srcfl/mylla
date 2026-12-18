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

use super::{SendError, now_ms};

/// Maximum encrypted blob size: 256 KiB chunk + 16-byte AES-GCM tag.
pub const MAX_ENCRYPTED_BLOB: usize = MAX_CHUNK + 16;
/// Maximum encrypted manifest size (64 KiB).
pub const MAX_ENCRYPTED_MANIFEST: usize = 64 * 1024;
/// Default total relay disk budget (20 GiB).
pub const DEFAULT_MAX_BYTES: u64 = 20 * 1024 * 1024 * 1024;
/// Default maximum share lifetime accepted by a relay (30 days).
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
        let _g = lock(&self.mu);
        let dir = self.share_dir(id);
        fs::create_dir_all(&dir)?;
        let tmp = dir.join(".manifest.tmp");
        fs::write(&tmp, ciphertext)?;
        fs::rename(&tmp, dir.join("manifest"))?;

        let now = now_ms();
        let ttl = expires_secs
            .filter(|&s| s > 0)
            .map(|s| s.min(MAX_TTL_SECS))
            .unwrap_or(super::DEFAULT_EXPIRES_SECS);
        let expires_ms = Some(now.saturating_add((ttl as i64).saturating_mul(1000)));

        let mut meta = self.read_meta_unlocked(id).unwrap_or(RelayMeta {
            id: id.to_owned(),
            created_ms: now,
            expires_ms,
            max_downloads,
            downloads: 0,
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

    /// Whether a finalized, non-expired share with `id` exists on this relay.
    pub fn has_active(&self, id: &str) -> bool {
        let _g = lock(&self.mu);
        self.read_meta_unlocked(id)
            .is_some_and(|m| m.finalized && !m.is_expired(now_ms()))
    }

    /// Reads the encrypted manifest for a relayed share and increments its download counter.
    pub fn take_manifest(&self, id: &str) -> Result<Vec<u8>, SendError> {
        let _g = lock(&self.mu);
        let mut meta = self.read_meta_unlocked(id).ok_or(SendError::NotFound)?;
        if !meta.finalized {
            return Err(SendError::NotFound);
        }
        if meta.is_expired(now_ms()) || meta.is_exhausted() {
            return Err(SendError::Gone);
        }
        let bytes =
            fs::read(self.share_dir(id).join("manifest")).map_err(|_| SendError::NotFound)?;
        meta.downloads += 1;
        self.write_meta_unlocked(&meta)?;
        Ok(bytes)
    }

    /// Reads an encrypted blob for a relayed share (strictly isolated to `<home>/relay/<id>/blob/`).
    pub fn get_blob(&self, id: &str, hash_hex: &str) -> Result<Vec<u8>, SendError> {
        let _g = lock(&self.mu);
        let meta = self.read_meta_unlocked(id).ok_or(SendError::NotFound)?;
        if !meta.finalized {
            return Err(SendError::NotFound);
        }
        if meta.is_expired(now_ms()) {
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

    /// Deletes all expired or exhausted share directories and returns how many were removed.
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
                .is_none_or(|m| m.is_expired(now) || m.is_exhausted());
            if expired && fs::remove_dir_all(&path).is_ok() {
                removed += 1;
            }
        }
        removed
    }
}
