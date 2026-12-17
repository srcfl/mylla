//! Talks to a daemon over its socket. The command line and the MCP server use this.

use std::{path::Path, time::Duration};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;
use tokio::time::{Instant, timeout_at};

use super::types::{
    BlameReply, BlameRequest, CeremonyOutcome, CeremonyReply, CeremonyRequest, DiffReply,
    DiffRequest, ErrorReply, GitExportReply, GitExportRequest, JoinReply, JoinRequest, LeaseReply,
    LeaseRequest, ListReply, LogEntry, LogReply, MemberRemoveReply, MemberRemoveRequest,
    PairAcceptReply, PairAcceptRequest, PairAnswerRequest, PairNextRequest, PairOfferReply,
    PairOfferRequest, PairState, PasskeyInfo, PasskeyList, PurgeReply, PurgeRequest, ReadReply,
    ReadRequest, RegisterRequest, ReleaseReply, ReleaseRequest, RemoveRequest, RestoreRequest,
    ShareReply, ShareRequest, Status, Target, WriteReply, WriteRequest,
};

/// The host name in the URLs. The socket decides where they go.
const BASE: &str = "http://mylla";

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("no daemon answers at {0}; start one with `mylla daemon`")]
    NotRunning(String),
    /// No socket can be at that path.
    #[error("{0}")]
    BadSocket(String),
    #[error("{message}")]
    Api { code: String, message: String },
    #[error("the daemon: {0}")]
    Other(String),
}

impl ClientError {
    /// The code of the refusal, such as `not_found` or `secret_in_text`.
    pub fn code(&self) -> &str {
        match self {
            Self::Api { code, .. } => code,
            Self::NotRunning(_) => "not_running",
            Self::BadSocket(_) => "bad_socket",
            Self::Other(_) => "internal",
        }
    }
}

#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    socket: String,
}

impl Client {
    pub fn new(socket: &Path) -> Result<Self, ClientError> {
        super::check_socket(socket).map_err(|error| ClientError::BadSocket(error.to_string()))?;
        // Not used on the socket, but the client needs it.
        crate::install_crypto();
        let http = reqwest::Client::builder()
            .unix_socket(socket)
            .build()
            .map_err(|error| ClientError::Other(error.to_string()))?;
        Ok(Self {
            http,
            socket: socket.display().to_string(),
        })
    }

    fn failed(&self, error: reqwest::Error) -> ClientError {
        match error.is_connect() {
            true => ClientError::NotRunning(self.socket.clone()),
            false => ClientError::Other(error.without_url().to_string()),
        }
    }

    async fn answer<T: DeserializeOwned>(
        &self,
        response: Result<reqwest::Response, reqwest::Error>,
    ) -> Result<T, ClientError> {
        let response = response.map_err(|error| self.failed(error))?;
        if response.status().is_success() {
            return response.json().await.map_err(|error| self.failed(error));
        }
        let status = response.status();
        match response.json::<ErrorReply>().await {
            Ok(ErrorReply { error }) => Err(ClientError::Api {
                code: error.code,
                message: error.message,
            }),
            Err(_) => Err(ClientError::Other(format!("it answered {status}"))),
        }
    }

    async fn post<T: Serialize, R: DeserializeOwned>(
        &self,
        route: &str,
        body: &T,
    ) -> Result<R, ClientError> {
        let request = self.http.post(format!("{BASE}/v0/{route}")).json(body);
        self.answer(request.send().await).await
    }

    pub async fn status(&self) -> Result<Status, ClientError> {
        let request = self.http.get(format!("{BASE}/v0/status"));
        self.answer(request.send().await).await
    }

    pub async fn share(&self, request: &ShareRequest) -> Result<ShareReply, ClientError> {
        self.post("share", request).await
    }

    pub async fn join(&self, request: &JoinRequest) -> Result<JoinReply, ClientError> {
        self.post("join", request).await
    }

    pub async fn list(&self, folder: Option<&str>, prefix: &str) -> Result<ListReply, ClientError> {
        self.post("list", &json!({ "folder": folder, "prefix": prefix }))
            .await
    }

    pub async fn read(&self, request: &ReadRequest) -> Result<ReadReply, ClientError> {
        self.post("read", request).await
    }

    pub async fn write(&self, request: &WriteRequest) -> Result<WriteReply, ClientError> {
        self.post("write", request).await
    }

    pub async fn restore(&self, request: &RestoreRequest) -> Result<WriteReply, ClientError> {
        self.post("restore", request).await
    }

    pub async fn purge(&self, request: &PurgeRequest) -> Result<PurgeReply, ClientError> {
        self.post("purge", request).await
    }

    pub async fn git_export(
        &self,
        request: &GitExportRequest,
    ) -> Result<GitExportReply, ClientError> {
        self.post("git/export", request).await
    }

    pub async fn remove_member(
        &self,
        request: &MemberRemoveRequest,
    ) -> Result<MemberRemoveReply, ClientError> {
        self.post("member/remove", request).await
    }

    pub async fn log(&self, target: &Target) -> Result<LogReply, ClientError> {
        self.post("log", target).await
    }

    pub async fn why(&self, target: &Target) -> Result<LogEntry, ClientError> {
        self.post("why", target).await
    }

    pub async fn diff(&self, request: &DiffRequest) -> Result<DiffReply, ClientError> {
        self.post("diff", request).await
    }

    pub async fn blame(&self, request: &BlameRequest) -> Result<BlameReply, ClientError> {
        self.post("blame", request).await
    }

    pub async fn lease(&self, request: &LeaseRequest) -> Result<LeaseReply, ClientError> {
        self.post("lease", request).await
    }

    pub async fn release(&self, request: &ReleaseRequest) -> Result<ReleaseReply, ClientError> {
        self.post("lease/release", request).await
    }

    pub async fn register_passkey(&self, label: &str) -> Result<CeremonyReply, ClientError> {
        let request = RegisterRequest {
            label: label.into(),
        };
        self.post("passkey/register", &request).await
    }

    pub async fn login_passkey(&self) -> Result<CeremonyReply, ClientError> {
        self.post("passkey/login", &json!({})).await
    }

    pub async fn login_myllra(&self) -> Result<CeremonyReply, ClientError> {
        self.post("login", &json!({})).await
    }

    pub async fn passkeys(&self) -> Result<Vec<PasskeyInfo>, ClientError> {
        let request = self.http.get(format!("{BASE}/v0/passkey/list"));
        let list: PasskeyList = self.answer(request.send().await).await?;
        Ok(list.passkeys)
    }

    pub async fn remove_passkey(
        &self,
        request: &RemoveRequest,
    ) -> Result<PasskeyInfo, ClientError> {
        self.post("passkey/remove", request).await
    }

    /// Waits until a ceremony has ended.
    pub async fn ceremony(&self, ceremony: &str) -> Result<CeremonyOutcome, ClientError> {
        let request = CeremonyRequest {
            ceremony: ceremony.into(),
        };
        loop {
            match self.post("ceremony", &request).await {
                Err(error) if error.code() == "waiting" => continue,
                result => return result,
            }
        }
    }

    pub async fn pair_offer(
        &self,
        request: &PairOfferRequest,
    ) -> Result<PairOfferReply, ClientError> {
        self.post("pair/offer", request).await
    }

    /// The next step of a pairing after `after`, or the same if none came for a while.
    pub async fn pair_next(&self, offer: &str, after: u64) -> Result<PairState, ClientError> {
        let request = PairNextRequest {
            offer: offer.into(),
            after,
        };
        self.post("pair/next", &request).await
    }

    pub async fn pair_answer(&self, offer: &str, yes: bool) -> Result<PairState, ClientError> {
        let request = PairAnswerRequest {
            offer: offer.into(),
            yes,
        };
        self.post("pair/answer", &request).await
    }

    pub async fn pair_accept(
        &self,
        request: &PairAcceptRequest,
    ) -> Result<PairAcceptReply, ClientError> {
        self.post("pair/accept", request).await
    }

    pub async fn send_file(
        &self,
        request: &super::types::SendRequest,
    ) -> Result<super::types::SendReply, ClientError> {
        self.post("send", request).await
    }

    pub async fn sends(&self) -> Result<super::types::SendsReply, ClientError> {
        let request = self.http.get(format!("{BASE}/v0/sends"));
        self.answer(request.send().await).await
    }

    pub async fn revoke_send(
        &self,
        id: &str,
    ) -> Result<super::types::RevokeSendReply, ClientError> {
        let request = super::types::RevokeSendRequest { id: id.into() };
        self.post("send/revoke", &request).await
    }

    pub async fn ui(&self) -> Result<super::types::UiReply, ClientError> {
        let request = self.http.get(format!("{BASE}/v0/ui"));
        self.answer(request.send().await).await
    }

    /// The ops that come within `wait`. Returns soon after the first ones.
    pub async fn watch(
        &self,
        folder: Option<&str>,
        wait: Duration,
    ) -> Result<Vec<LogEntry>, ClientError> {
        let request = self.http.get(format!("{BASE}/v0/watch"));
        let request = match folder {
            Some(folder) => request.query(&[("folder", folder)]),
            None => request,
        };
        let response = request.send().await.map_err(|error| self.failed(error))?;
        if !response.status().is_success() {
            return self.answer(Ok(response)).await;
        }
        let mut deadline = Instant::now() + wait;
        let mut events = Vec::new();
        let mut response = response;
        // Bytes, since a character can be cut in two between chunks.
        let mut buffer = Vec::new();
        while let Ok(chunk) = timeout_at(deadline, response.chunk()).await {
            let Some(chunk) = chunk.map_err(|error| self.failed(error))? else {
                break;
            };
            buffer.extend_from_slice(&chunk);
            while let Some(end) = buffer.windows(2).position(|w| w == b"\n\n") {
                let event: Vec<u8> = buffer.drain(..end + 2).collect();
                let event = String::from_utf8_lossy(&event);
                let data = event.lines().filter_map(|line| line.strip_prefix("data:"));
                let data: String = data.map(str::trim_start).collect();
                if let Ok(entry) = serde_json::from_str(&data) {
                    events.push(entry);
                }
            }
            if !events.is_empty() {
                // Others that belong to the same change come right after.
                deadline = deadline.min(Instant::now() + Duration::from_millis(200));
            }
        }
        Ok(events)
    }
}
