//! Capability-based, zero-knowledge file sharing (`mylla send` / `mylla receive`).
//!
//! A share grants read-only access to one immutable file snapshot (`Content`) without revealing
//! folder membership, history, or any other blob in the store (decision D10). All metadata
//! (including file name) and every 64 KiB chunk are encrypted with AES-256-GCM using a random
//! 256-bit key carried only in the URL `#fragment`. Recipients can open the link in any browser
//! (where `mylla-core` compiled to WebAssembly verifies every chunk and the whole-file BLAKE3
//! root) or download via `mylla receive <url>`.

pub mod crypto;
pub mod download;
pub mod relay;
pub mod server;
pub mod upload;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{SystemTime, UNIX_EPOCH},
};

use data_encoding::HEXLOWER;
use mylla_core::{
    chunk::{Content, Part, Walk},
    id::{FolderId, Hash},
};
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

use self::crypto::{CryptoError, MANIFEST_VERSION, Manifest};
use crate::store::{ContentStore, IrohStore, StoreError};

/// Compiled `crates/mylla-wasm` verifier served at `/s/<id>/mylla.wasm`.
pub const WASM_BYTES: &[u8] = include_bytes!("mylla_wasm.wasm");
/// Self-contained browser receiver UI served at `/s/<id>`.
pub const CLIENT_HTML: &str = include_str!("client.html");
/// Default loopback port for the share HTTP gateway.
pub const DEFAULT_PORT: u16 = 47914;
/// Default share lifetime (24 hours).
pub const DEFAULT_EXPIRES_SECS: u64 = 24 * 60 * 60;
/// How long a download that started may go on, on a share with a download limit. Until then, or
/// until the recipient says that it has the file, a share that reached its limit is kept.
pub const DOWNLOAD_LASTS_MS: i64 = 24 * 60 * 60 * 1000;
/// On a manifest: this server counts downloads, so `POST /s/<id>/download` before the blobs. Where
/// a share is static files, nobody counts, and the header is not there.
pub const COUNTS_HEADER: &str = "x-mylla-counts-downloads";
/// The ticket of a download, on requests for blobs and when it ends.
pub const TICKET_HEADER: &str = "x-mylla-ticket";
const SHARES_FILE: &str = "shares.json";

/// A download that started on a share with a download limit. Only who has its ticket may fetch the
/// file's blobs, also once the limit is reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Started {
    pub ticket: String,
    pub until_ms: i64,
}

/// Counts a download, and returns its ticket if the share has a limit. Opening the page is not a
/// download.
fn start_download(
    max: Option<u64>,
    downloads: &mut u64,
    started: &mut Vec<Started>,
    now: i64,
) -> Result<Option<String>, SendError> {
    started.retain(|download| now < download.until_ms);
    if max.is_some_and(|max| *downloads >= max) {
        return Err(SendError::Gone);
    }
    *downloads += 1;
    Ok(max.map(|_| {
        let ticket = crypto::random_share_id();
        started.push(Started {
            ticket: ticket.clone(),
            until_ms: now.saturating_add(DOWNLOAD_LASTS_MS),
        });
        ticket
    }))
}

/// Whether a blob may be fetched with this ticket, or without one if the share has no limit.
fn may_fetch(max: Option<u64>, started: &[Started], ticket: Option<&str>, now: i64) -> bool {
    max.is_none()
        || started
            .iter()
            .any(|download| now < download.until_ms && Some(&*download.ticket) == ticket)
}

#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Crypto(#[from] CryptoError),
    #[error("share not found or revoked")]
    NotFound,
    #[error("share has expired or reached its download limit")]
    Gone,
    #[error("invalid share URL: {0}")]
    BadUrl(String),
    #[error("verification failed: {0}")]
    Verify(String),
    #[error("HTTP transfer failed: {0}")]
    Http(String),
    #[error("relay storage quota exceeded")]
    QuotaExceeded,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ShareRecord {
    pub id: String,
    pub name: String,
    pub content: Content,
    /// If the file lives in a Mylla folder's store, its id; otherwise stored in `<home>/shares/blobs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<FolderId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub created_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_downloads: Option<u64>,
    /// For a share on a relay, as the relay last said.
    #[serde(default)]
    pub downloads: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub started: Vec<Started>,
    #[serde(default)]
    pub revoked: bool,
    /// Whether the relay still has to delete the share, since it could not be reached when the
    /// share was revoked. The link works until then.
    #[serde(default)]
    pub revoke_pending: bool,
    /// Whether the relay said last that it does not have the share, as once its limit is reached.
    #[serde(default)]
    pub gone: bool,
    /// Base64url-encoded 32-byte AES-256-GCM key, stored locally in mode 0600 `shares.json` so
    /// the live gateway can encrypt blobs on the fly without duplicating files.
    pub key: String,
    /// If uploaded to a remote zero-knowledge share relay (e.g. `https://mylla.myllra.io`), its
    /// base URL so `mylla sends` shows the public link and `--revoke` deletes it remotely too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<String>,
}

impl ShareRecord {
    pub fn is_expired(&self, now_ms: i64) -> bool {
        self.expires_ms.is_some_and(|exp| now_ms >= exp)
    }

    pub fn is_exhausted(&self) -> bool {
        self.max_downloads.is_some_and(|max| self.downloads >= max)
    }

    /// Whether the link still works, as far as this device knows.
    pub fn is_active(&self, now_ms: i64) -> bool {
        !self.revoked && !self.gone && !self.is_expired(now_ms) && !self.is_exhausted()
    }

    /// Whether a blob may be fetched with this ticket.
    pub fn may_fetch(&self, ticket: Option<&str>, now_ms: i64) -> bool {
        may_fetch(self.max_downloads, &self.started, ticket, now_ms)
    }

    pub fn manifest(&self) -> Manifest {
        Manifest {
            v: MANIFEST_VERSION,
            name: self.name.clone(),
            size: self.content.size,
            tree: self.content.tree.to_string(),
            root: self.content.root.to_string(),
            note: self.note.clone(),
            created_ms: self.created_ms,
            expires_ms: self.expires_ms,
        }
    }

    pub fn key_bytes(&self) -> Result<[u8; 32], CryptoError> {
        crypto::decode_key(&self.key)
    }

    pub fn url(&self, base: &str) -> String {
        let base = base.trim_end_matches('/');
        format!("{base}/s/{}#{}", self.id, self.key)
    }
}

/// Manages active capability shares and the lazy standalone blob store for non-folder files.
pub struct ShareManager {
    home: PathBuf,
    records: Mutex<BTreeMap<String, ShareRecord>>,
    /// Cached allowlist of blob hashes per share id (enforces D10: no blob outside this share).
    allowed: Mutex<BTreeMap<String, Arc<BTreeSet<Hash>>>>,
    standalone: OnceCell<Arc<dyn ContentStore>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64)
}

/// Keeps only a safe filename component so a share can never suggest a path traversal on download.
pub fn safe_filename(name: &str) -> String {
    let base = Path::new(name)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let cleaned: String = base
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '/' | '\\') {
                '_'
            } else {
                c
            }
        })
        .collect();
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        "file".to_owned()
    } else {
        cleaned
    }
}

impl ShareManager {
    pub fn open(home: &Path) -> Result<Self, SendError> {
        let path = home.join(SHARES_FILE);
        let map = match fs::read(&path) {
            Ok(bytes) => {
                let list: Vec<ShareRecord> = serde_json::from_slice(&bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                list.into_iter().map(|r| (r.id.clone(), r)).collect()
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(e) => return Err(e.into()),
        };
        Ok(Self {
            home: home.to_owned(),
            records: Mutex::new(map),
            allowed: Mutex::new(BTreeMap::new()),
            standalone: OnceCell::new(),
        })
    }

    pub async fn standalone_store(&self) -> Result<Arc<dyn ContentStore>, SendError> {
        let dir = self.home.join("shares").join("blobs");
        self.standalone
            .get_or_try_init(|| async move {
                fs::create_dir_all(&dir)?;
                let store = IrohStore::open(&dir).await?;
                Ok::<Arc<dyn ContentStore>, SendError>(Arc::new(store))
            })
            .await
            .cloned()
    }

    pub async fn close(&self) {
        if let Some(store) = self.standalone.get() {
            let _ = store.close().await;
        }
    }

    pub fn insert(&self, record: ShareRecord, blobs: BTreeSet<Hash>) -> Result<(), SendError> {
        let id = record.id.clone();
        lock(&self.allowed).insert(id.clone(), Arc::new(blobs));
        {
            let mut records = lock(&self.records);
            records.insert(id, record);
            self.save_locked(&records)?;
        }
        Ok(())
    }

    pub fn list(&self) -> Vec<ShareRecord> {
        let mut items: Vec<_> = lock(&self.records).values().cloned().collect();
        items.sort_by_key(|a| std::cmp::Reverse(a.created_ms));
        items
    }

    pub fn get(&self, id: &str) -> Option<ShareRecord> {
        lock(&self.records).get(id).cloned()
    }

    /// Revokes a share. One on a relay is pending until [`Self::revoke_done`].
    pub fn revoke(&self, prefix: &str) -> Result<ShareRecord, SendError> {
        let mut records = lock(&self.records);
        let matches: Vec<String> = records
            .keys()
            .filter(|id| id.starts_with(prefix))
            .cloned()
            .collect();
        if matches.len() != 1 {
            return Err(SendError::NotFound);
        }
        let id = &matches[0];
        let rec = records.get_mut(id).ok_or(SendError::NotFound)?;
        rec.revoked = true;
        rec.revoke_pending = rec.relay.is_some();
        let out = rec.clone();
        self.save_locked(&records)?;
        lock(&self.allowed).remove(id);
        Ok(out)
    }

    /// The relay has deleted a revoked share.
    pub fn revoke_done(&self, id: &str) -> Result<(), SendError> {
        let mut records = lock(&self.records);
        let rec = records.get_mut(id).ok_or(SendError::NotFound)?;
        rec.revoke_pending = false;
        self.save_locked(&records)
    }

    /// Keeps what the relay says about shares: how often each was downloaded, or `None` if it no
    /// longer has it.
    pub fn relay_said(&self, said: &[(String, Option<u64>)]) -> Result<(), SendError> {
        let mut records = lock(&self.records);
        let mut is_new = false;
        for (id, downloads) in said {
            let Some(rec) = records.get_mut(id) else {
                continue;
            };
            let downloads_now = downloads.unwrap_or(rec.downloads);
            is_new |= rec.downloads != downloads_now || rec.gone != downloads.is_none();
            rec.downloads = downloads_now;
            rec.gone = downloads.is_none();
        }
        match is_new {
            true => self.save_locked(&records),
            false => Ok(()),
        }
    }

    /// The share, if someone may open it now.
    pub fn view(&self, id: &str) -> Result<ShareRecord, SendError> {
        let rec = self.get(id).ok_or(SendError::NotFound)?;
        if rec.revoked {
            return Err(SendError::NotFound);
        }
        if rec.is_expired(now_ms()) || rec.is_exhausted() {
            return Err(SendError::Gone);
        }
        Ok(rec)
    }

    /// Counts a download that starts, and returns its ticket if the share has a limit.
    pub fn start_download(&self, id: &str) -> Result<Option<String>, SendError> {
        let now = now_ms();
        let mut records = lock(&self.records);
        let rec = records.get_mut(id).ok_or(SendError::NotFound)?;
        if rec.revoked {
            return Err(SendError::NotFound);
        }
        if rec.is_expired(now) {
            return Err(SendError::Gone);
        }
        let ticket = start_download(rec.max_downloads, &mut rec.downloads, &mut rec.started, now)?;
        self.save_locked(&records)?;
        Ok(ticket)
    }

    /// The recipient has the whole file, so the ticket is of no more use.
    pub fn end_download(&self, id: &str, ticket: &str) -> Result<(), SendError> {
        let mut records = lock(&self.records);
        let rec = records.get_mut(id).ok_or(SendError::NotFound)?;
        rec.started.retain(|download| download.ticket != ticket);
        self.save_locked(&records)
    }

    /// Returns the cached blob allowlist for `record`, computing it once from `store` if needed.
    pub async fn allowed_blobs(
        &self,
        record: &ShareRecord,
        store: &dyn ContentStore,
    ) -> Result<Arc<BTreeSet<Hash>>, SendError> {
        if let Some(set) = lock(&self.allowed).get(&record.id).cloned() {
            return Ok(set);
        }
        let set = Arc::new(collect_blobs(store, &record.content).await?);
        lock(&self.allowed).insert(record.id.clone(), Arc::clone(&set));
        Ok(set)
    }

    fn save_locked(&self, records: &BTreeMap<String, ShareRecord>) -> Result<(), SendError> {
        let list: Vec<&ShareRecord> = records.values().collect();
        let data = serde_json::to_vec_pretty(&list)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let path = self.home.join(SHARES_FILE);
        let tmp = self.home.join(format!(".{SHARES_FILE}.tmp"));
        fs::write(&tmp, &data)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600))?;
        }
        fs::rename(&tmp, &path)?;
        Ok(())
    }
}

/// Walks a file's chunk tree in `store` and returns every node and chunk hash that belongs to it.
pub async fn collect_blobs(
    store: &dyn ContentStore,
    content: &Content,
) -> Result<BTreeSet<Hash>, SendError> {
    let mut walk = Walk::new(content).map_err(StoreError::from)?;
    let mut set = BTreeSet::new();
    while let Some(part) = walk.next_part() {
        let id = part.id();
        set.insert(id);
        if let Part::Node(_) = part {
            let node = store
                .get(id, part.max_len())
                .await?
                .ok_or_else(|| SendError::Verify(format!("missing tree node {id}")))?;
            walk.enter(node).map_err(StoreError::from)?;
        }
    }
    Ok(set)
}

/// Exports a self-contained static share directory (`<out_dir>/s/<id>/...`) with pre-encrypted
/// manifest and blobs + `index.html` + `mylla.wasm`, ready for S3, R2, Cloudflare Pages, or nginx.
pub async fn export_static(
    store: &dyn ContentStore,
    record: &ShareRecord,
    out_dir: &Path,
) -> Result<PathBuf, SendError> {
    let key = record.key_bytes()?;
    let share_dir = out_dir.join("s").join(&record.id);
    let blob_dir = share_dir.join("blob");
    fs::create_dir_all(&blob_dir)?;

    fs::write(share_dir.join("index.html"), CLIENT_HTML)?;
    fs::write(share_dir.join("mylla.wasm"), WASM_BYTES)?;

    let manifest_json = serde_json::to_vec(&record.manifest())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let manifest_ct = crypto::seal(&key, &record.id, "manifest", &manifest_json)?;
    fs::write(share_dir.join("manifest"), manifest_ct)?;

    let mut walk = Walk::new(&record.content).map_err(StoreError::from)?;
    let mut exported = BTreeSet::new();
    while let Some(part) = walk.next_part() {
        let id = part.id();
        let bytes = store
            .get(id, part.max_len())
            .await?
            .ok_or_else(|| SendError::Verify(format!("missing blob {id}")))?;
        if exported.insert(id) {
            let hex = HEXLOWER.encode(&id.0);
            let ct = crypto::seal(&key, &record.id, &hex, &bytes)?;
            fs::write(blob_dir.join(&hex), ct)?;
        }
        if let Part::Node(_) = part {
            walk.enter(bytes).map_err(StoreError::from)?;
        }
    }

    Ok(share_dir)
}
