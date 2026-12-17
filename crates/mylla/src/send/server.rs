//! HTTP gateway serving capability shares (`/s/<id>`, `/s/<id>/mylla.wasm`, `/s/<id>/manifest`,
//! `/s/<id>/blob/<hash>`) to browsers and `mylla receive`.

use std::{net::SocketAddr, sync::Arc};

use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderValue, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use data_encoding::HEXLOWER;
use mylla_core::{
    chunk::MAX_CHUNK,
    id::{FolderId, Hash},
};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{CLIENT_HTML, SendError, ShareManager, WASM_BYTES, crypto, now_ms};
use crate::store::ContentStore;

/// Callback to look up a folder's `ContentStore` by id without coupling `send` to `Daemon`.
pub type FolderStoreLookup = Arc<dyn Fn(FolderId) -> Option<Arc<dyn ContentStore>> + Send + Sync>;

#[derive(Clone)]
struct AppState {
    shares: Arc<ShareManager>,
    folder_store: FolderStoreLookup,
}

/// Running share gateway handle.
pub struct ShareServer {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl ShareServer {
    pub async fn start(
        listen: SocketAddr,
        shares: Arc<ShareManager>,
        folder_store: FolderStoreLookup,
        stop: CancellationToken,
    ) -> std::io::Result<Self> {
        let listener = TcpListener::bind(listen).await?;
        let addr = listener.local_addr()?;
        let state = AppState {
            shares,
            folder_store,
        };
        let app = router(state);
        info!(%addr, "share gateway listening");
        let task = tokio::spawn(async move {
            let serve = axum::serve(listener, app).with_graceful_shutdown(async move {
                stop.cancelled().await;
            });
            if let Err(error) = serve.await {
                warn!(%error, "share gateway stopped");
            }
        });
        Ok(Self { addr, task })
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
    }
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/s/{id}", get(page))
        .route("/s/{id}/", get(page))
        .route("/s/{id}/mylla.wasm", get(wasm))
        .route("/s/{id}/manifest", get(manifest))
        .route("/s/{id}/blob/{hash}", get(blob))
        .with_state(state)
}

async fn page(Path(id): Path<String>, State(state): State<AppState>) -> Response {
    if !is_valid_hex(&id, 32) || state.shares.get(&id).is_none_or(|r| r.revoked) {
        return (StatusCode::NOT_FOUND, "share not found").into_response();
    }
    let mut resp = Html(CLIENT_HTML).into_response();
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

async fn wasm(Path(id): Path<String>, State(state): State<AppState>) -> Response {
    if !is_valid_hex(&id, 32) || state.shares.get(&id).is_none_or(|r| r.revoked) {
        return (StatusCode::NOT_FOUND, "share not found").into_response();
    }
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
    let record = match state.shares.record_download(&id) {
        Ok(rec) => rec,
        Err(SendError::NotFound) => return (StatusCode::NOT_FOUND, "not found").into_response(),
        Err(SendError::Gone) => {
            return (StatusCode::GONE, "share expired or exhausted").into_response();
        }
        Err(_) => return (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response(),
    };
    let Ok(key) = record.key_bytes() else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "corrupt share key").into_response();
    };
    let Ok(plain) = serde_json::to_vec(&record.manifest()) else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "encode failed").into_response();
    };
    let Ok(ct) = crypto::seal(&key, &record.id, "manifest", &plain) else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "encrypt failed").into_response();
    };
    let mut resp = ct.into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

async fn blob(
    Path((id, hash_hex)): Path<(String, String)>,
    State(state): State<AppState>,
) -> Response {
    if !is_valid_hex(&id, 32) || !is_valid_hex(&hash_hex, 64) {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    let Some(record) = state.shares.get(&id) else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };
    if record.revoked {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    if record.is_expired(now_ms()) {
        return (StatusCode::GONE, "expired").into_response();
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
            Err(_) => return (StatusCode::INTERNAL_SERVER_ERROR, "store error").into_response(),
        },
    };

    // Enforce D10: only blobs belonging to this exact share snapshot may ever be served.
    let Ok(allowed) = state.shares.allowed_blobs(&record, &*store).await else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "tree unavailable").into_response();
    };
    if !allowed.contains(&hash) {
        return (StatusCode::NOT_FOUND, "not found").into_response();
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

    let mut resp = ct.into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=3600, immutable"),
    );
    resp
}

fn is_valid_hex(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
