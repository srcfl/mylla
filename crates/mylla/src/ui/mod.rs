//! Local Web UI for humans (`mylla ui`): a live Dropbox-like dashboard served on loopback only.
//!
//! Security:
//! - Listens exclusively on `127.0.0.1` (never exposed to the network).
//! - Validates the `Host` header on every request to prevent DNS rebinding.
//! - Protects every `/api/*` route with a per-daemon 256-bit random bearer token delivered in the
//!   URL `#fragment` (`http://127.0.0.1:<port>/#token=<hex>`) by `mylla ui`.

use std::{convert::Infallible, net::SocketAddr};

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{
        Html, IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use data_encoding::HEXLOWER;
use rand::random;
use serde::Deserialize;
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::{
    api::types::{
        BlameRequest, DiffRequest, ReadRequest, RestoreRequest, RevokeSendRequest, SendRequest,
        Target, WriteRequest,
    },
    daemon::Daemon,
};

pub const DEFAULT_PORT: u16 = 47915;
const APP_HTML: &str = include_str!("app.html");

#[derive(Clone)]
struct UiState {
    daemon: Daemon,
    token: String,
    port: u16,
    stop: CancellationToken,
}

pub struct UiServer {
    addr: SocketAddr,
    token: String,
    task: JoinHandle<()>,
}

impl UiServer {
    pub async fn start(
        port: u16,
        daemon: Daemon,
        stop: CancellationToken,
    ) -> std::io::Result<Self> {
        let listen = SocketAddr::from(([127, 0, 0, 1], port));
        let listener = TcpListener::bind(listen).await?;
        let addr = listener.local_addr()?;
        let raw_token: [u8; 32] = random();
        let token = HEXLOWER.encode(&raw_token);
        let state = UiState {
            daemon,
            token: token.clone(),
            port: addr.port(),
            stop: stop.clone(),
        };
        let app = router(state);
        info!(%addr, "local web UI listening");
        let task = tokio::spawn(async move {
            let serve = axum::serve(listener, app).with_graceful_shutdown(async move {
                stop.cancelled().await;
            });
            if let Err(error) = serve.await {
                warn!(%error, "local web UI stopped");
            }
        });
        Ok(Self { addr, token, task })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn url(&self) -> String {
        format!(
            "http://127.0.0.1:{}/#token={}",
            self.addr.port(),
            self.token
        )
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    pub async fn stop(self) {
        let _ = self.task.await;
    }
}

fn router(state: UiState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/api/status", get(api_status))
        .route("/api/list", post(api_list))
        .route("/api/read", post(api_read))
        .route("/api/write", post(api_write))
        .route("/api/log", post(api_log))
        .route("/api/diff", post(api_diff))
        .route("/api/blame", post(api_blame))
        .route("/api/restore", post(api_restore))
        .route("/api/send", post(api_send))
        .route("/api/sends", get(api_sends))
        .route("/api/send/revoke", post(api_send_revoke))
        .route("/api/watch", get(api_watch))
        .with_state(state)
}

fn valid_host(headers: &HeaderMap, port: u16) -> bool {
    let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    host == format!("127.0.0.1:{port}") || host == format!("localhost:{port}")
}

fn check_auth(
    headers: &HeaderMap,
    state: &UiState,
    query_token: Option<&str>,
) -> Result<(), Response> {
    if !valid_host(headers, state.port) {
        return Err((StatusCode::FORBIDDEN, "invalid host header").into_response());
    }
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let provided = bearer.or(query_token).unwrap_or("");
    if provided.len() == state.token.len()
        && provided
            .bytes()
            .zip(state.token.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
    {
        Ok(())
    } else {
        Err((StatusCode::UNAUTHORIZED, "unauthorized").into_response())
    }
}

async fn index(headers: HeaderMap, State(state): State<UiState>) -> Response {
    if !valid_host(&headers, state.port) {
        return (StatusCode::FORBIDDEN, "invalid host header").into_response();
    }
    let mut resp = Html(APP_HTML).into_response();
    resp.headers_mut().insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; \
             connect-src 'self'; img-src 'self' data:",
        ),
    );
    resp.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

async fn api_status(headers: HeaderMap, State(state): State<UiState>) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.status().await {
        Ok(st) => Json(st).into_response(),
        Err(e) => e.into_response(),
    }
}

#[derive(Deserialize)]
struct ListBody {
    folder: Option<String>,
    #[serde(default)]
    prefix: String,
}

async fn api_list(
    headers: HeaderMap,
    State(state): State<UiState>,
    Json(body): Json<ListBody>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.list(body.folder, &body.prefix).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn api_read(
    headers: HeaderMap,
    State(state): State<UiState>,
    Json(req): Json<ReadRequest>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.read(req).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn api_write(
    headers: HeaderMap,
    State(state): State<UiState>,
    Json(req): Json<WriteRequest>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.write(req).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn api_log(
    headers: HeaderMap,
    State(state): State<UiState>,
    Json(req): Json<Target>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.log(req).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn api_diff(
    headers: HeaderMap,
    State(state): State<UiState>,
    Json(req): Json<DiffRequest>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.diff(req).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn api_blame(
    headers: HeaderMap,
    State(state): State<UiState>,
    Json(req): Json<BlameRequest>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.blame(req).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn api_restore(
    headers: HeaderMap,
    State(state): State<UiState>,
    Json(req): Json<RestoreRequest>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.restore(req).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn api_send(
    headers: HeaderMap,
    State(state): State<UiState>,
    Json(req): Json<SendRequest>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.send_file(req).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

#[derive(Deserialize)]
struct SendsQuery {
    /// Whether to ask the relay how often its shares were downloaded.
    #[serde(default)]
    relay: bool,
}

async fn api_sends(
    headers: HeaderMap,
    State(state): State<UiState>,
    Query(query): Query<SendsQuery>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    Json(match query.relay {
        true => state.daemon.refresh_sends().await,
        false => state.daemon.list_sends(),
    })
    .into_response()
}

async fn api_send_revoke(
    headers: HeaderMap,
    State(state): State<UiState>,
    Json(req): Json<RevokeSendRequest>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, None) {
        return r;
    }
    match state.daemon.revoke_send(&req.id).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

#[derive(Deserialize)]
struct WatchQuery {
    token: Option<String>,
    folder: Option<String>,
}

async fn api_watch(
    headers: HeaderMap,
    State(state): State<UiState>,
    Query(query): Query<WatchQuery>,
) -> Response {
    if let Err(r) = check_auth(&headers, &state, query.token.as_deref()) {
        return r;
    }
    match state.daemon.watch(query.folder) {
        Ok(rx) => {
            let ops = futures_util::StreamExt::take_until(
                ReceiverStream::new(rx),
                state.stop.clone().cancelled_owned(),
            );
            let stream = ops.map(|entry| {
                let data = serde_json::to_string(&entry).unwrap_or_default();
                Ok::<Event, Infallible>(Event::default().data(data))
            });
            Sse::new(stream)
                .keep_alive(KeepAlive::default())
                .into_response()
        }
        Err(e) => e.into_response(),
    }
}
