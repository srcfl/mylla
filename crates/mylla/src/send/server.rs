//! HTTP gateway serving capability shares (`/s/<id>`, `/s/<id>/mylla.wasm`, `/s/<id>/manifest`,
//! `/s/<id>/download`, `/s/<id>/blob/<hash>`) and zero-knowledge relay upload endpoints (`/v1/upload/...`) for a
//! central Mylla VPS (such as `https://mylla.myllra.io`).

use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::{get, post, put},
};
use data_encoding::HEXLOWER;
use mylla_core::{
    chunk::MAX_CHUNK,
    id::{FolderId, Hash},
};
use serde::{Deserialize, Serialize};
use tokio::{net::TcpListener, task::JoinHandle, time::interval};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{
    CLIENT_HTML, COUNTS_HEADER, SendError, ShareManager, TICKET_HEADER, WASM_BYTES, crypto, now_ms,
    relay::{MAX_ENCRYPTED_BLOB, MAX_ENCRYPTED_MANIFEST, RelayStore},
};
use crate::store::ContentStore;

/// Callback to look up a folder's `ContentStore` by id without coupling `send` to `Daemon`.
pub type FolderStoreLookup = Arc<dyn Fn(FolderId) -> Option<Arc<dyn ContentStore>> + Send + Sync>;

const LANDING_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Mylla — Shared Folders &amp; Encrypted File Shares</title>
<style>
  body { margin:0; min-height:100vh; display:grid; place-items:center; padding:24px;
    background:#0e1116; color:#e6edf3; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; }
  .box { max-width:560px; background:#161b22; border:1px solid #2a3240; border-radius:14px; padding:28px; }
  h1 { margin:0 0 10px; font-size:22px; }
  p { color:#8b949e; line-height:1.6; font-size:14px; }
  pre { background:#0d1117; border:1px solid #2a3240; border-radius:8px; padding:12px;
    overflow:auto; font-size:12px; color:#3fb950; }
  a { color:#58a6ff; text-decoration:none; }
</style>
</head>
<body><div class="box">
  <h1>Mylla</h1>
  <p>Live, attributed shared folders for agents and people, plus zero-knowledge encrypted file sharing verified in WebAssembly.</p>
  <p>This node serves encrypted share links (<code>/s/&lt;id&gt;#&lt;key&gt;</code>) — decryption keys live solely in the URL fragment and are never sent to this server.</p>
  <pre>curl -fsSL https://raw.githubusercontent.com/srcfl/mylla/main/scripts/install.sh | sh</pre>
  <p><a href="https://github.com/srcfl/mylla">github.com/srcfl/mylla</a></p>
</div></body></html>"#;

/// Background cleanup interval for expired relayed shares.
const REAP_INTERVAL: Duration = Duration::from_secs(300);

#[derive(Clone)]
struct AppState {
    shares: Arc<ShareManager>,
    relay: Arc<RelayStore>,
    upload_token: Option<Arc<str>>,
    folder_store: FolderStoreLookup,
}

/// Configuration for [`ShareServer`].
pub struct ServerConfig {
    pub listen: SocketAddr,
    pub shares: Arc<ShareManager>,
    pub relay: Arc<RelayStore>,
    pub upload_token: Option<String>,
    pub folder_store: FolderStoreLookup,
}

/// Running share gateway handle.
pub struct ShareServer {
    addr: SocketAddr,
    task: JoinHandle<()>,
    reaper: JoinHandle<()>,
}

impl ShareServer {
    pub async fn start(config: ServerConfig, stop: CancellationToken) -> std::io::Result<Self> {
        let listener = TcpListener::bind(config.listen).await?;
        let addr = listener.local_addr()?;
        let relay = Arc::clone(&config.relay);
        let state = AppState {
            shares: config.shares,
            relay: config.relay,
            upload_token: config.upload_token.map(Arc::from),
            folder_store: config.folder_store,
        };
        let app = router(state);
        info!(%addr, "share gateway listening");

        let reaper_stop = stop.clone();
        let reaper = tokio::spawn(async move {
            let mut tick = interval(REAP_INTERVAL);
            loop {
                tokio::select! {
                    () = reaper_stop.cancelled() => break,
                    _ = tick.tick() => {
                        let relay = Arc::clone(&relay);
                        let removed = tokio::task::spawn_blocking(move || relay.reap_expired())
                            .await
                            .unwrap_or(0);
                        if removed > 0 {
                            info!(removed, "reaped expired relayed shares");
                        }
                    }
                }
            }
        });

        let task = tokio::spawn(async move {
            let serve = axum::serve(listener, app).with_graceful_shutdown(async move {
                stop.cancelled().await;
            });
            if let Err(error) = serve.await {
                warn!(%error, "share gateway stopped");
            }
        });
        Ok(Self { addr, task, reaper })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn base_url(&self) -> String {
        let host = if self.addr.ip().is_unspecified() {
            "127.0.0.1".to_owned()
        } else {
            self.addr.ip().to_string()
        };
        format!("http://{host}:{}", self.addr.port())
    }

    pub async fn stop(self) {
        let _ = self.task.await;
        let _ = self.reaper.await;
    }
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(landing))
        .route("/healthz", get(|| async { "ok" }))
        .route("/s/{id}", get(page))
        .route("/s/{id}/", get(page))
        .route("/s/{id}/mylla.wasm", get(wasm))
        .route("/s/{id}/manifest", get(manifest))
        .route(
            "/s/{id}/download",
            post(start_download).delete(end_download),
        )
        .route("/s/{id}/blob/{hash}", get(blob))
        .route(
            "/v1/upload/{id}/blob/{hash}",
            put(upload_blob).layer(DefaultBodyLimit::max(MAX_ENCRYPTED_BLOB + 1024)),
        )
        .route(
            "/v1/upload/{id}/manifest",
            put(upload_manifest).layer(DefaultBodyLimit::max(MAX_ENCRYPTED_MANIFEST + 1024)),
        )
        .route("/v1/upload/{id}", get(upload_state).delete(delete_upload))
        .with_state(state)
}

async fn landing() -> Response {
    let mut resp = Html(LANDING_HTML).into_response();
    resp.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

fn check_upload_auth(headers: &HeaderMap, state: &AppState) -> Result<(), Response> {
    let Some(expected) = state.upload_token.as_deref() else {
        return Err((StatusCode::FORBIDDEN, "relay uploads are disabled").into_response());
    };
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if provided.len() == expected.len()
        && provided
            .bytes()
            .zip(expected.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
    {
        Ok(())
    } else {
        Err((StatusCode::UNAUTHORIZED, "unauthorized").into_response())
    }
}

async fn upload_blob(
    headers: HeaderMap,
    Path((id, hash_hex)): Path<(String, String)>,
    State(state): State<AppState>,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_upload_auth(&headers, &state) {
        return resp;
    }
    if !is_valid_hex(&id, 32) || !is_valid_hex(&hash_hex, 64) {
        return (StatusCode::BAD_REQUEST, "invalid share id or blob hash").into_response();
    }
    let relay = Arc::clone(&state.relay);
    let res = tokio::task::spawn_blocking(move || relay.put_blob(&id, &hash_hex, &body)).await;
    match res {
        Ok(Ok(())) => StatusCode::NO_CONTENT.into_response(),
        Ok(Err(SendError::QuotaExceeded)) => (
            StatusCode::INSUFFICIENT_STORAGE,
            "relay storage quota exceeded",
        )
            .into_response(),
        Ok(Err(SendError::Verify(msg))) => (StatusCode::BAD_REQUEST, msg).into_response(),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "storage error").into_response(),
    }
}

#[derive(Deserialize)]
struct ManifestQuery {
    expires_secs: Option<u64>,
    max_downloads: Option<u64>,
}

async fn upload_manifest(
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<ManifestQuery>,
    State(state): State<AppState>,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_upload_auth(&headers, &state) {
        return resp;
    }
    if !is_valid_hex(&id, 32) {
        return (StatusCode::BAD_REQUEST, "invalid share id").into_response();
    }
    let relay = Arc::clone(&state.relay);
    let res = tokio::task::spawn_blocking(move || {
        relay.finalize_manifest(&id, &body, query.expires_secs, query.max_downloads)
    })
    .await;
    match res {
        Ok(Ok(_)) => StatusCode::CREATED.into_response(),
        Ok(Err(SendError::Verify(msg))) => (StatusCode::BAD_REQUEST, msg).into_response(),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "storage error").into_response(),
    }
}

/// What the sender of a relayed share may know about it.
#[derive(Debug, Serialize, Deserialize)]
pub struct UploadState {
    pub downloads: u64,
}

async fn upload_state(
    headers: HeaderMap,
    Path(id): Path<String>,
    State(state): State<AppState>,
) -> Response {
    if let Err(resp) = check_upload_auth(&headers, &state) {
        return resp;
    }
    let meta = match is_valid_hex(&id, 32) {
        true => state.relay.meta(&id),
        false => None,
    };
    match meta {
        Some(meta) => Json(UploadState {
            downloads: meta.downloads,
        })
        .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn delete_upload(
    headers: HeaderMap,
    Path(id): Path<String>,
    State(state): State<AppState>,
) -> Response {
    if let Err(resp) = check_upload_auth(&headers, &state) {
        return resp;
    }
    if !is_valid_hex(&id, 32) {
        return (StatusCode::BAD_REQUEST, "invalid share id").into_response();
    }
    let relay = Arc::clone(&state.relay);
    match tokio::task::spawn_blocking(move || relay.delete(&id)).await {
        Ok(Ok(true)) => StatusCode::NO_CONTENT.into_response(),
        Ok(Ok(false)) => StatusCode::NOT_FOUND.into_response(),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "delete failed").into_response(),
    }
}

fn has_share(state: &AppState, id: &str) -> bool {
    state.shares.get(id).is_some_and(|r| !r.revoked) || state.relay.meta(id).is_some()
}

async fn page(Path(id): Path<String>, State(state): State<AppState>) -> Response {
    let mut resp = Html(CLIENT_HTML).into_response();
    if !is_valid_hex(&id, 32) || !has_share(&state, &id) {
        // The page itself says to the recipient that the link no longer works.
        *resp.status_mut() = StatusCode::NOT_FOUND;
    }
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; script-src 'unsafe-inline' 'wasm-unsafe-eval'; \
             style-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:",
        ),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

async fn wasm() -> Response {
    let mut resp = WASM_BYTES.into_response();
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/wasm"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=31536000, immutable"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

async fn manifest(Path(id): Path<String>, State(state): State<AppState>) -> Response {
    if !is_valid_hex(&id, 32) {
        return (StatusCode::NOT_FOUND, "share not found").into_response();
    }
    // Check local shares first, then zero-knowledge relayed shares.
    let ct = match state.shares.view(&id) {
        Ok(record) => {
            let Ok(key) = record.key_bytes() else {
                return (StatusCode::INTERNAL_SERVER_ERROR, "corrupt share key").into_response();
            };
            let Ok(plain) = serde_json::to_vec(&record.manifest()) else {
                return (StatusCode::INTERNAL_SERVER_ERROR, "encode failed").into_response();
            };
            match crypto::seal(&key, &record.id, "manifest", &plain) {
                Ok(ct) => ct,
                Err(_) => {
                    return (StatusCode::INTERNAL_SERVER_ERROR, "encrypt failed").into_response();
                }
            }
        }
        Err(SendError::Gone) => {
            return (StatusCode::GONE, "share expired or exhausted").into_response();
        }
        Err(SendError::NotFound) => match state.relay.manifest(&id) {
            Ok(ct) => ct,
            Err(SendError::Gone) => {
                return (StatusCode::GONE, "share expired or exhausted").into_response();
            }
            Err(_) => return (StatusCode::NOT_FOUND, "not found").into_response(),
        },
        Err(_) => return (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response(),
    };
    let mut resp = ct.into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp.headers_mut()
        .insert(COUNTS_HEADER, HeaderValue::from_static("yes"));
    resp
}

/// Counts a download. The answer is its ticket, or empty if the share has no limit.
async fn start_download(Path(id): Path<String>, State(state): State<AppState>) -> Response {
    if !is_valid_hex(&id, 32) {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    let started = match state.shares.start_download(&id) {
        Err(SendError::NotFound) => state.relay.start_download(&id),
        started => started,
    };
    match started {
        Ok(ticket) => (
            [(header::CACHE_CONTROL, "no-store")],
            ticket.unwrap_or_default(),
        )
            .into_response(),
        Err(SendError::Gone) => (StatusCode::GONE, "share expired or exhausted").into_response(),
        Err(SendError::NotFound) => (StatusCode::NOT_FOUND, "not found").into_response(),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response(),
    }
}

/// The recipient has the whole file. A share that reached its limit can go then.
async fn end_download(
    headers: HeaderMap,
    Path(id): Path<String>,
    State(state): State<AppState>,
) -> Response {
    if let (true, Some(ticket)) = (is_valid_hex(&id, 32), ticket(&headers)) {
        let _ = match state.shares.end_download(&id, ticket) {
            Err(SendError::NotFound) => state.relay.end_download(&id, ticket),
            ended => ended,
        };
    }
    StatusCode::NO_CONTENT.into_response()
}

fn ticket(headers: &HeaderMap) -> Option<&str> {
    headers.get(TICKET_HEADER)?.to_str().ok()
}

async fn blob(
    headers: HeaderMap,
    Path((id, hash_hex)): Path<(String, String)>,
    State(state): State<AppState>,
) -> Response {
    if !is_valid_hex(&id, 32) || !is_valid_hex(&hash_hex, 64) {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    let ticket = ticket(&headers);
    // Local share path: verify D10 allowlist and encrypt on the fly.
    if let Some(record) = state.shares.get(&id) {
        if record.revoked {
            return (StatusCode::NOT_FOUND, "not found").into_response();
        }
        let now = now_ms();
        if record.is_expired(now) {
            return (StatusCode::GONE, "share expired or exhausted").into_response();
        }
        let Ok(raw_hash) = HEXLOWER.decode(hash_hex.as_bytes()) else {
            return (StatusCode::NOT_FOUND, "not found").into_response();
        };
        let Ok(arr): Result<[u8; 32], _> = raw_hash.try_into() else {
            return (StatusCode::NOT_FOUND, "not found").into_response();
        };
        let hash = Hash(arr);

        let store: Arc<dyn ContentStore> = match record.folder {
            Some(folder_id) => match (state.folder_store)(folder_id) {
                Some(store) => store,
                None => return (StatusCode::NOT_FOUND, "folder unavailable").into_response(),
            },
            None => match state.shares.standalone_store().await {
                Ok(store) => store,
                Err(_) => {
                    return (StatusCode::INTERNAL_SERVER_ERROR, "store error").into_response();
                }
            },
        };

        let Ok(allowed) = state.shares.allowed_blobs(&record, &*store).await else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "tree unavailable").into_response();
        };
        if !allowed.contains(&hash) {
            return (StatusCode::NOT_FOUND, "not found").into_response();
        }
        if !record.may_fetch(ticket, now) {
            return (StatusCode::GONE, "share expired or exhausted").into_response();
        }
        let max = MAX_CHUNK as u64;
        let Ok(Some(plain)) = store.get(hash, max).await else {
            return (StatusCode::NOT_FOUND, "blob missing").into_response();
        };
        let Ok(key) = record.key_bytes() else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "key error").into_response();
        };
        let Ok(ct) = crypto::seal(&key, &record.id, &hash_hex, &plain) else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "encrypt error").into_response();
        };
        return encrypted_blob_response(ct, ticket.is_some());
    }

    // Relayed share path: serve pre-encrypted ciphertext directly from `<home>/relay/<id>/blob/`.
    match state.relay.get_blob(&id, &hash_hex, ticket) {
        Ok(ct) => encrypted_blob_response(ct, ticket.is_some()),
        Err(SendError::Gone) => (StatusCode::GONE, "share expired or exhausted").into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}

/// What came for a ticket is for nobody else, so no cache on the way may keep it.
fn encrypted_blob_response(ct: Vec<u8>, has_ticket: bool) -> Response {
    let mut resp = ct.into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(match has_ticket {
            true => "no-store",
            false => "public, max-age=3600, immutable",
        }),
    );
    resp
}

fn is_valid_hex(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
