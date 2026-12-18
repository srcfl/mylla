//! The local agent API: JSON over HTTP on a unix socket, and the same as MCP tools (spec §5.2).
//!
//! Only this user can reach the socket: it is in the home directory of the daemon, which only this
//! user may open. So the API has no keys of its own.

mod client;
pub mod mcp;
pub mod types;

use std::{
    convert::Infallible,
    io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Query, State},
    http::StatusCode,
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use futures_util::Stream;
use serde::Deserialize;
use tokio::net::{UnixListener, UnixStream};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tokio_util::sync::CancellationToken;

pub use self::client::{Client, ClientError};
use self::types::{
    BlameRequest, CeremonyRequest, DiffRequest, ErrorBody, ErrorReply, JoinRequest, LeaseRequest,
    PairAcceptRequest, PairAnswerRequest, PairNextRequest, PairOfferRequest, PurgeRequest,
    ReadRequest, RegisterRequest, ReleaseRequest, RemoveRequest, RestoreRequest, ShareRequest,
    Target, WriteRequest,
};
use crate::daemon::{ApiError, Daemon};

/// A request body may hold a file of up to 64 MiB in base64.
const MAX_BODY: usize = 96 * 1024 * 1024;

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match self.code {
            "invalid" | "secret_in_text" | "ignored" => StatusCode::BAD_REQUEST,
            "not_found" => StatusCode::NOT_FOUND,
            "gone" => StatusCode::GONE,
            "conflict" | "not_empty" | "last_passkey" => StatusCode::CONFLICT,
            "forbidden" | "sign_in" => StatusCode::FORBIDDEN,
            "unavailable" | "paused" | "waiting" => StatusCode::SERVICE_UNAVAILABLE,
            "pair_failed" => StatusCode::UNPROCESSABLE_ENTITY,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let body = ErrorReply {
            error: ErrorBody {
                code: self.code.into(),
                message: self.message,
            },
        };
        (status, Json(body)).into_response()
    }
}

type Reply<T> = Result<Json<T>, ApiError>;

/// The routes, under `/v0`. Streams end when `stop` is cancelled.
pub fn router(daemon: Daemon, stop: CancellationToken) -> Router {
    Router::new()
        .route("/v0/status", get(status))
        .route("/v0/share", post(share))
        .route("/v0/join", post(join))
        .route("/v0/list", post(list))
        .route("/v0/read", post(read))
        .route("/v0/write", post(write))
        .route("/v0/restore", post(restore))
        .route("/v0/purge", post(purge))
        .route("/v0/log", post(log))
        .route("/v0/why", post(why))
        .route("/v0/diff", post(diff))
        .route("/v0/blame", post(blame))
        .route("/v0/lease", post(lease))
        .route("/v0/lease/release", post(release))
        .route("/v0/git/export", post(git_export))
        .route("/v0/watch", get(watch))
        .route("/v0/passkey/register", post(register_passkey))
        .route("/v0/passkey/login", post(login_passkey))
        .route("/v0/passkey/list", get(list_passkeys))
        .route("/v0/passkey/remove", post(remove_passkey))
        .route("/v0/login", post(login_myllra))
        .route("/v0/ceremony", post(ceremony))
        .route("/v0/pair/offer", post(pair_offer))
        .route("/v0/pair/next", post(pair_next))
        .route("/v0/pair/answer", post(pair_answer))
        .route("/v0/pair/accept", post(pair_accept))
        .route("/v0/member/remove", post(remove_member))
        .route("/v0/send", post(send_file))
        .route("/v0/sends", get(list_sends))
        .route("/v0/send/revoke", post(revoke_send))
        .route("/v0/ui", get(ui_info))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(Extension(Stop(stop)))
        .with_state(daemon)
}

/// When the server stops. It waits for open connections, so streams have to end then.
#[derive(Clone)]
struct Stop(CancellationToken);

/// Whether a unix socket can have this path. Its address has room for 103 bytes on macOS and 107 on
/// Linux, and a home that is deep enough leaves too few: say so, rather than that nothing answers.
pub fn check_socket(socket: &Path) -> io::Result<()> {
    match std::os::unix::net::SocketAddr::from_pathname(socket) {
        Ok(_) => Ok(()),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "the socket {} would have a path of {} bytes, too long for a unix socket on this \
                 system; give the daemon a home with a shorter path (--home or MYLLA_HOME)",
                socket.display(),
                socket.as_os_str().len()
            ),
        )),
    }
}

/// Answers on the socket until `cancel`. A socket that is left from a daemon that is gone is
/// replaced; one that answers is not.
pub async fn serve(daemon: Daemon, socket: &Path, cancel: CancellationToken) -> io::Result<()> {
    check_socket(socket)?;
    if UnixStream::connect(socket).await.is_ok() {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            format!("a daemon answers at {} already", socket.display()),
        ));
    }
    match std::fs::remove_file(socket) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    let listener = UnixListener::bind(socket)?;
    std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
    let _remove = Remove(socket.to_owned());
    axum::serve(listener, router(daemon, cancel.clone()))
        .with_graceful_shutdown(cancel.cancelled_owned())
        .await
}

/// Removes the socket when the server stops.
struct Remove(PathBuf);

impl Drop for Remove {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

async fn status(State(daemon): State<Daemon>) -> Reply<types::Status> {
    Ok(Json(daemon.status().await?))
}

async fn share(
    State(daemon): State<Daemon>,
    Json(r): Json<ShareRequest>,
) -> Reply<types::ShareReply> {
    Ok(Json(daemon.share(Path::new(&r.path), r.channel).await?))
}

async fn join(State(daemon): State<Daemon>, Json(r): Json<JoinRequest>) -> Reply<types::JoinReply> {
    let path = r.path.as_deref().map(Path::new);
    Ok(Json(daemon.join(&r.ticket, path, r.existing).await?))
}

#[derive(Deserialize)]
struct ListRequest {
    #[serde(default)]
    folder: Option<String>,
    #[serde(default)]
    prefix: String,
}

async fn list(State(daemon): State<Daemon>, Json(r): Json<ListRequest>) -> Reply<types::ListReply> {
    Ok(Json(daemon.list(r.folder, &r.prefix).await?))
}

async fn read(State(daemon): State<Daemon>, Json(r): Json<ReadRequest>) -> Reply<types::ReadReply> {
    Ok(Json(daemon.read(r).await?))
}

async fn write(
    State(daemon): State<Daemon>,
    Json(r): Json<WriteRequest>,
) -> Reply<types::WriteReply> {
    Ok(Json(daemon.write(r).await?))
}

async fn remove_member(
    State(daemon): State<Daemon>,
    Json(r): Json<types::MemberRemoveRequest>,
) -> Reply<types::MemberRemoveReply> {
    Ok(Json(daemon.remove_member(r).await?))
}

async fn purge(
    State(daemon): State<Daemon>,
    Json(r): Json<PurgeRequest>,
) -> Reply<types::PurgeReply> {
    Ok(Json(daemon.purge(r).await?))
}

async fn restore(
    State(daemon): State<Daemon>,
    Json(r): Json<RestoreRequest>,
) -> Reply<types::WriteReply> {
    Ok(Json(daemon.restore(r).await?))
}

async fn log(State(daemon): State<Daemon>, Json(r): Json<Target>) -> Reply<types::LogReply> {
    Ok(Json(daemon.log(r).await?))
}

async fn why(State(daemon): State<Daemon>, Json(r): Json<Target>) -> Reply<types::LogEntry> {
    Ok(Json(daemon.why(r).await?))
}

async fn diff(State(daemon): State<Daemon>, Json(r): Json<DiffRequest>) -> Reply<types::DiffReply> {
    Ok(Json(daemon.diff(r).await?))
}

async fn blame(
    State(daemon): State<Daemon>,
    Json(r): Json<BlameRequest>,
) -> Reply<types::BlameReply> {
    Ok(Json(daemon.blame(r).await?))
}

async fn lease(
    State(daemon): State<Daemon>,
    Json(r): Json<LeaseRequest>,
) -> Reply<types::LeaseReply> {
    Ok(Json(daemon.lease(r).await?))
}

async fn release(
    State(daemon): State<Daemon>,
    Json(r): Json<ReleaseRequest>,
) -> Reply<types::ReleaseReply> {
    Ok(Json(daemon.release(r).await?))
}

async fn git_export(
    State(daemon): State<Daemon>,
    Json(r): Json<types::GitExportRequest>,
) -> Reply<types::GitExportReply> {
    Ok(Json(daemon.git_export(r).await?))
}

async fn send_file(
    State(daemon): State<Daemon>,
    Json(r): Json<types::SendRequest>,
) -> Reply<types::SendReply> {
    Ok(Json(daemon.send_file(r).await?))
}

async fn list_sends(State(daemon): State<Daemon>) -> Reply<types::SendsReply> {
    Ok(Json(daemon.refresh_sends().await))
}

async fn revoke_send(
    State(daemon): State<Daemon>,
    Json(r): Json<types::RevokeSendRequest>,
) -> Reply<types::RevokeSendReply> {
    Ok(Json(daemon.revoke_send(&r.id).await?))
}

async fn ui_info(State(daemon): State<Daemon>) -> Reply<types::UiReply> {
    Ok(Json(daemon.ui_info().await?))
}

/// How long a call waits for a ceremony to end. The client asks again.
const CEREMONY_WAIT: std::time::Duration = std::time::Duration::from_secs(25);

async fn register_passkey(
    State(daemon): State<Daemon>,
    Json(r): Json<RegisterRequest>,
) -> Reply<types::CeremonyReply> {
    Ok(Json(daemon.register_passkey(r.label).await?))
}

async fn login_passkey(State(daemon): State<Daemon>) -> Reply<types::CeremonyReply> {
    Ok(Json(daemon.login_passkey().await?))
}

async fn list_passkeys(State(daemon): State<Daemon>) -> Reply<types::PasskeyList> {
    let passkeys = daemon.list_passkeys().await?;
    Ok(Json(types::PasskeyList { passkeys }))
}

async fn remove_passkey(
    State(daemon): State<Daemon>,
    Json(r): Json<RemoveRequest>,
) -> Reply<types::PasskeyInfo> {
    Ok(Json(daemon.remove_passkey(&r.passkey, r.last).await?))
}

async fn login_myllra(State(daemon): State<Daemon>) -> Reply<types::CeremonyReply> {
    Ok(Json(daemon.login_myllra().await?))
}

async fn ceremony(
    State(daemon): State<Daemon>,
    Json(r): Json<CeremonyRequest>,
) -> Reply<types::CeremonyOutcome> {
    Ok(Json(daemon.ceremony(&r.ceremony, CEREMONY_WAIT).await?))
}

async fn pair_offer(
    State(daemon): State<Daemon>,
    Json(r): Json<PairOfferRequest>,
) -> Reply<types::PairOfferReply> {
    Ok(Json(
        daemon.pair_offer(r.folder, r.reader, r.no_passkey).await?,
    ))
}

async fn pair_next(
    State(daemon): State<Daemon>,
    Json(r): Json<PairNextRequest>,
) -> Reply<types::PairState> {
    Ok(Json(daemon.pair_next(&r.offer, r.after).await?))
}

async fn pair_answer(
    State(daemon): State<Daemon>,
    Json(r): Json<PairAnswerRequest>,
) -> Reply<types::PairState> {
    Ok(Json(daemon.pair_answer(&r.offer, r.yes).await?))
}

/// Waits up to eleven minutes for the member's answer, so it ends when the server stops. The
/// member then hears that this device did not join.
async fn pair_accept(
    State(daemon): State<Daemon>,
    Extension(Stop(stop)): Extension<Stop>,
    Json(r): Json<PairAcceptRequest>,
) -> Reply<types::PairAcceptReply> {
    let path = r.path.as_deref().map(Path::new);
    let parent = r.parent.as_deref().map(Path::new);
    let accepted = daemon.pair_accept(&r.code, path, parent, r.existing);
    match stop.run_until_cancelled(accepted).await {
        Some(accepted) => Ok(Json(accepted?)),
        None => Err(ApiError::new("unavailable", "the daemon stopped")),
    }
}

#[derive(Deserialize)]
struct WatchQuery {
    folder: Option<String>,
}

/// New ops of a folder, or of all folders, as server-sent events, one `op` event each.
async fn watch(
    State(daemon): State<Daemon>,
    Extension(Stop(stop)): Extension<Stop>,
    Query(query): Query<WatchQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let ops = daemon.watch(query.folder)?;
    let ops = futures_util::StreamExt::take_until(ReceiverStream::new(ops), stop.cancelled_owned());
    let events = ops.map(|entry| {
        let event = Event::default().event("op");
        Ok(event
            .json_data(entry)
            .unwrap_or_else(|_| Event::default().comment("?")))
    });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}
