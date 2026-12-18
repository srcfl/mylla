//! Client-side zero-knowledge uploader from a laptop/agent to a central Mylla relay
//! (e.g. `https://mylla.myllra.io`).
//!
//! All encryption happens locally before any byte touches the network. The relay receives only
//! AES-256-GCM ciphertext blobs and an encrypted manifest; the 256-bit key stays solely in the
//! URL `#fragment` returned to the sender.

use std::{collections::BTreeSet, time::Duration};

use data_encoding::HEXLOWER;
use futures_util::future::try_join_all;
use mylla_core::{
    chunk::{Part, Walk},
    id::Hash,
};

use super::{SendError, ShareRecord, crypto, server::UploadState};
use crate::store::{ContentStore, StoreError};

const UPLOAD_CONCURRENCY: usize = 8;
/// How long the relay may take to connect, and to answer a question without content.
const CONNECTS: Duration = Duration::from_secs(10);
const ANSWERS: Duration = Duration::from_secs(10);

fn http() -> Result<reqwest::Client, SendError> {
    let client = reqwest::Client::builder().connect_timeout(CONNECTS).build();
    client.map_err(|e| SendError::Http(e.to_string()))
}

/// Encrypts all tree nodes, chunks, and manifest of `record` locally and uploads them to
/// `relay_url` using `Authorization: Bearer <token>`. Returns the public share URL.
pub async fn upload_to_relay(
    store: &dyn ContentStore,
    record: &ShareRecord,
    relay_url: &str,
    token: &str,
    expires_secs: Option<u64>,
) -> Result<String, SendError> {
    let key = record.key_bytes()?;
    let base = relay_url.trim_end_matches('/');
    let client = http()?;

    // Collect all unique parts in deterministic walk order, sealing & uploading in parallel batches.
    let mut walk = Walk::new(&record.content).map_err(StoreError::from)?;
    let mut seen = BTreeSet::new();
    let mut pending: Vec<(Hash, Vec<u8>)> = Vec::new();

    while let Some(part) = walk.next_part() {
        let id = part.id();
        let bytes = store
            .get(id, part.max_len())
            .await?
            .ok_or_else(|| SendError::Verify(format!("missing blob {id}")))?;
        if seen.insert(id) {
            let hex = HEXLOWER.encode(&id.0);
            let ct = crypto::seal(&key, &record.id, &hex, &bytes)?;
            pending.push((id, ct));
            if pending.len() >= UPLOAD_CONCURRENCY {
                flush_batch(&client, base, token, &record.id, &mut pending).await?;
            }
        }
        if let Part::Node(_) = part {
            walk.enter(bytes).map_err(StoreError::from)?;
        }
    }
    if !pending.is_empty() {
        flush_batch(&client, base, token, &record.id, &mut pending).await?;
    }

    // Upload the encrypted manifest last to atomically activate the share on the relay.
    let manifest_json = serde_json::to_vec(&record.manifest())
        .map_err(|e| SendError::Verify(format!("manifest encode failed: {e}")))?;
    let manifest_ct = crypto::seal(&key, &record.id, "manifest", &manifest_json)?;

    let mut url = format!("{base}/v1/upload/{}/manifest", record.id);
    let mut query = Vec::new();
    if let Some(secs) = expires_secs {
        query.push(("expires_secs", secs.to_string()));
    }
    if let Some(max) = record.max_downloads {
        query.push(("max_downloads", max.to_string()));
    }
    if !query.is_empty() {
        let qs: Vec<String> = query.into_iter().map(|(k, v)| format!("{k}={v}")).collect();
        url.push('?');
        url.push_str(&qs.join("&"));
    }

    let resp = client
        .put(&url)
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/octet-stream")
        .body(manifest_ct)
        .send()
        .await
        .map_err(|e| SendError::Http(e.to_string()))?;
    check_status(resp, &url).await?;

    Ok(record.url(base))
}

/// Deletes a previously uploaded share from `relay_url`.
pub async fn delete_from_relay(
    relay_url: &str,
    token: &str,
    share_id: &str,
) -> Result<(), SendError> {
    let base = relay_url.trim_end_matches('/');
    let url = format!("{base}/v1/upload/{share_id}");
    let resp = http()?
        .delete(&url)
        .timeout(ANSWERS)
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .map_err(|e| SendError::Http(e.to_string()))?;
    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(());
    }
    check_status(resp, &url).await
}

/// How often a share on `relay_url` was downloaded, or `None` if the relay no longer has it.
pub async fn downloads_on_relay(
    relay_url: &str,
    token: &str,
    share_id: &str,
) -> Result<Option<u64>, SendError> {
    let base = relay_url.trim_end_matches('/');
    let url = format!("{base}/v1/upload/{share_id}");
    let resp = http()?
        .get(&url)
        .timeout(ANSWERS)
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .map_err(|e| SendError::Http(e.to_string()))?;
    match resp.status() {
        reqwest::StatusCode::NOT_FOUND => Ok(None),
        status if status.is_success() => {
            let state: UploadState = resp
                .json()
                .await
                .map_err(|e| SendError::Http(e.to_string()))?;
            Ok(Some(state.downloads))
        }
        status => Err(SendError::Http(format!("HTTP {status} from {url}"))),
    }
}

async fn flush_batch(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    share_id: &str,
    batch: &mut Vec<(Hash, Vec<u8>)>,
) -> Result<(), SendError> {
    let items = std::mem::take(batch);
    let futs = items.into_iter().map(|(id, ct)| {
        let hex = HEXLOWER.encode(&id.0);
        let url = format!("{base}/v1/upload/{share_id}/blob/{hex}");
        async move {
            let resp = client
                .put(&url)
                .header("Authorization", format!("Bearer {token}"))
                .header("Content-Type", "application/octet-stream")
                .body(ct)
                .send()
                .await
                .map_err(|e| SendError::Http(e.to_string()))?;
            check_status(resp, &url).await
        }
    });
    try_join_all(futs).await?;
    Ok(())
}

async fn check_status(resp: reqwest::Response, url: &str) -> Result<(), SendError> {
    let status = resp.status();
    if status.is_success() {
        return Ok(());
    }
    let body = resp.text().await.unwrap_or_default();
    if status == reqwest::StatusCode::INSUFFICIENT_STORAGE {
        return Err(SendError::QuotaExceeded);
    }
    Err(SendError::Http(format!("HTTP {status} from {url}: {body}")))
}
