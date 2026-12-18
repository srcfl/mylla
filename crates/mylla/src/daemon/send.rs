//! Daemon methods for capability file shares (`mylla send` / `mylla sends`) and the Local Web UI
//! (`mylla ui`).

use std::{
    fs::File,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use futures_util::{StreamExt, stream};
use mylla_core::id::FolderId;
use tokio::time::sleep;
use tracing::{debug, info, warn};

use super::{ApiError, Daemon, lock};
use crate::{
    api::types::{
        RevokeSendReply, SendReply, SendRequest, SendsReply, ShareSummary, Target, UiReply,
    },
    send::{
        DEFAULT_EXPIRES_SECS, DEFAULT_PORT, SendError, ShareRecord, collect_blobs, crypto,
        export_static, now_ms,
        relay::MAX_TTL_SECS,
        safe_filename,
        server::{FolderStoreLookup, ServerConfig, ShareServer},
        upload,
    },
    store::ContentStore,
    ui::{DEFAULT_PORT as UI_DEFAULT_PORT, UiServer},
};

/// How long until the relay is asked again to delete what was revoked while it could not be reached.
const REVOKE_AGAIN: Duration = Duration::from_secs(30);

/// Whether only this computer can open a link with this base.
fn is_local(base_url: &str) -> bool {
    let host = reqwest::Url::parse(base_url).ok();
    let host = host.as_ref().and_then(|url| url.host_str());
    host.is_some_and(|host| {
        let address = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>();
        host == "localhost" || address.is_ok_and(|address| address.is_loopback())
    })
}

impl Daemon {
    /// Starts the share HTTP gateway on demand (or returns its already-running base URL).
    pub(super) async fn ensure_share_server(&self) -> Result<String, ApiError> {
        let mut guard = self.0.share_server.lock().await;
        if let Some(server) = guard.as_ref() {
            return Ok(self
                .0
                .share_public_url
                .clone()
                .unwrap_or_else(|| server.base_url()));
        }
        let lookup = self.folder_store_lookup();
        let stop = self.0.cancel.clone();
        let make_cfg = |listen: SocketAddr| ServerConfig {
            listen,
            shares: Arc::clone(&self.0.shares),
            relay: Arc::clone(&self.0.relay_store),
            upload_token: self.0.share_upload_token.clone(),
            folder_store: Arc::clone(&lookup),
        };
        let server = match self.0.share_listen {
            Some(addr) => ShareServer::start(make_cfg(addr), stop)
                .await
                .map_err(ApiError::internal)?,
            None => {
                let preferred = SocketAddr::from(([127, 0, 0, 1], DEFAULT_PORT));
                match ShareServer::start(make_cfg(preferred), stop.clone()).await {
                    Ok(server) => server,
                    Err(_) => {
                        ShareServer::start(make_cfg(SocketAddr::from(([127, 0, 0, 1], 0))), stop)
                            .await
                            .map_err(ApiError::internal)?
                    }
                }
            }
        };
        let base = self
            .0
            .share_public_url
            .clone()
            .unwrap_or_else(|| server.base_url());
        *guard = Some(server);
        Ok(base)
    }

    /// Returns the running share gateway's bound address (useful in tests).
    pub async fn share_server_addr(&self) -> Option<SocketAddr> {
        self.0
            .share_server
            .lock()
            .await
            .as_ref()
            .map(ShareServer::addr)
    }

    fn folder_store_lookup(&self) -> FolderStoreLookup {
        let daemon = self.clone();
        Arc::new(move |id: FolderId| {
            lock(&daemon.0.folders)
                .get(&id)
                .map(|open| open.folder.store().clone())
        })
    }

    /// Starts the local Web UI on demand and returns its tokenized loopback URL.
    pub async fn ui_info(&self) -> Result<UiReply, ApiError> {
        let mut guard = self.0.ui_server.lock().await;
        if let Some(server) = guard.as_ref() {
            return Ok(UiReply {
                url: server.url(),
                port: server.addr().port(),
            });
        }
        let stop = self.0.cancel.clone();
        let server = match self.0.ui_port {
            Some(port) => UiServer::start(port, self.clone(), stop)
                .await
                .map_err(ApiError::internal)?,
            None => match UiServer::start(UI_DEFAULT_PORT, self.clone(), stop.clone()).await {
                Ok(server) => server,
                Err(_) => UiServer::start(0, self.clone(), stop)
                    .await
                    .map_err(ApiError::internal)?,
            },
        };
        let reply = UiReply {
            url: server.url(),
            port: server.addr().port(),
        };
        *guard = Some(server);
        Ok(reply)
    }

    /// Creates a zero-knowledge capability share for either a file in a Mylla folder or any file
    /// on disk. If `share_relay` is configured, encrypts locally and pushes ciphertext to the
    /// remote relay (e.g. `https://mylla.myllra.io`) so the link works even offline.
    pub async fn send_file(&self, request: SendRequest) -> Result<SendReply, ApiError> {
        if self.0.share_relay.is_some()
            && let Some(secs) = request.expires_secs
            && (secs == 0 || secs > MAX_TTL_SECS)
        {
            return Err(ApiError::invalid(
                "the share relay keeps a link for at most 30 days; let it expire by then, such as \
                 with --expires 30d",
            ));
        }
        let target = Target {
            folder: request.folder.clone(),
            path: request.path.clone(),
        };
        let (name, content, folder_id, store): (
            String,
            _,
            Option<FolderId>,
            Arc<dyn ContentStore>,
        ) = if let Ok((open, rel)) = self.locate(&target) {
            let at = rel.clone();
            let found = open
                .folder
                .view(move |engine| {
                    let state = engine.state();
                    let versions = state.tree_ref().get(&at)?;
                    let version = state.version(&versions[0])?;
                    version.content
                })
                .await?;
            let content = found
                .ok_or_else(|| ApiError::not_found(format!("there is no file {}", rel.as_str())))?;
            let name = safe_filename(rel.as_str());
            (name, content, Some(open.id()), open.folder.store().clone())
        } else {
            if request.folder.is_some() {
                return Err(ApiError::not_found(format!(
                    "file {} not found in folder",
                    request.path
                )));
            }
            let disk_path = PathBuf::from(&request.path);
            let meta = std::fs::metadata(&disk_path)
                .map_err(|e| ApiError::not_found(format!("{}: {e}", disk_path.display())))?;
            if !meta.is_file() {
                return Err(ApiError::invalid("only regular files can be sent"));
            }
            let name = safe_filename(&request.path);
            let store = self
                .0
                .shares
                .standalone_store()
                .await
                .map_err(ApiError::internal)?;
            let file = File::open(&disk_path).map_err(ApiError::internal)?;
            let content = store.import(Box::new(file), false).await?;
            (name, content, None, store)
        };

        let blobs = collect_blobs(&*store, &content)
            .await
            .map_err(ApiError::internal)?;
        let id = crypto::random_share_id();
        let key_bytes = crypto::random_key();
        let key_b64 = crypto::encode_key(&key_bytes);
        let created_ms = now_ms();
        let expires_ms = match request.expires_secs {
            Some(0) => None,
            Some(secs) => Some(created_ms.saturating_add((secs as i64).saturating_mul(1000))),
            None => {
                Some(created_ms.saturating_add((DEFAULT_EXPIRES_SECS as i64).saturating_mul(1000)))
            }
        };
        let mut record = ShareRecord {
            id: id.clone(),
            name: name.clone(),
            content,
            folder: folder_id,
            note: request.note.clone(),
            created_ms,
            expires_ms,
            max_downloads: request.max_downloads,
            downloads: 0,
            started: Vec::new(),
            revoked: false,
            revoke_pending: false,
            gone: false,
            key: key_b64,
            relay: None,
        };

        let exported_to = if let Some(export_dir) = request.export.as_deref() {
            let dir = export_static(&*store, &record, Path::new(export_dir))
                .await
                .map_err(ApiError::internal)?;
            Some(dir.display().to_string())
        } else {
            None
        };

        let url = if let Some(relay_url) = self.0.share_relay.as_deref() {
            let token = self.0.share_upload_token.as_deref().ok_or_else(|| {
                ApiError::invalid(
                    "share_relay is set, so share_upload_token (or MYLLA_SHARE_UPLOAD_TOKEN) is required",
                )
            })?;
            let url =
                upload::upload_to_relay(&*store, &record, relay_url, token, request.expires_secs)
                    .await
                    .map_err(|error| {
                        ApiError::internal(format!(
                            "the share relay {relay_url} did not take the file: {error}"
                        ))
                    })?;
            record.relay = Some(relay_url.trim_end_matches('/').to_owned());
            self.0
                .shares
                .insert(record.clone(), blobs)
                .map_err(ApiError::internal)?;
            url
        } else {
            self.0
                .shares
                .insert(record.clone(), blobs)
                .map_err(ApiError::internal)?;
            let base_url = self.ensure_share_server().await?;
            record.url(&base_url)
        };

        let local_only = record.relay.is_none() && is_local(&url);
        Ok(SendReply {
            id: record.id,
            name: record.name,
            size: record.content.size,
            root: record.content.root.to_string(),
            url,
            expires_ms: record.expires_ms,
            max_downloads: record.max_downloads,
            exported_to,
            local_only,
        })
    }

    /// Starts the share gateway if there are links that it has to answer, as after a restart.
    pub(super) async fn resume_shares(&self) -> Result<(), ApiError> {
        let now = now_ms();
        let shares = self.0.shares.list();
        if self.0.share_listen.is_some()
            || shares.iter().any(|r| r.relay.is_none() && r.is_active(now))
        {
            self.ensure_share_server().await?;
        }
        Ok(())
    }

    /// The shares, after asking the relay how often those on it were downloaded.
    pub async fn refresh_sends(&self) -> SendsReply {
        let now = now_ms();
        let token = self.0.share_upload_token.as_deref().unwrap_or_default();
        let shares = self.0.shares.list().into_iter();
        let asked: Vec<_> = shares
            // Also those that were gone: a relay that was set up wrong for a while has them again.
            .filter(|r| !r.revoked && !r.is_expired(now))
            .filter_map(|r| Some((r.id, r.relay?)))
            .collect();
        let mut answers = stream::iter(asked)
            .map(|(id, relay)| async move {
                let downloads = upload::downloads_on_relay(&relay, token, &id).await;
                (id, downloads)
            })
            .buffer_unordered(8);
        let mut relay_error = None;
        let mut said = Vec::new();
        while let Some((id, downloads)) = answers.next().await {
            match downloads {
                Ok(downloads) => said.push((id, downloads)),
                // The others would wait for the same relay.
                Err(error) => {
                    relay_error = Some(error.to_string());
                    break;
                }
            }
        }
        drop(answers);
        if let Err(error) = self.0.shares.relay_said(&said) {
            warn!(%error, "cannot keep what the relay said about shares");
        }
        SendsReply {
            relay_error,
            ..self.list_sends()
        }
    }

    pub fn list_sends(&self) -> SendsReply {
        let local_base = self.0.share_public_url.clone().or_else(|| {
            self.0
                .share_server
                .try_lock()
                .ok()
                .and_then(|g| g.as_ref().map(ShareServer::base_url))
        });
        let now = now_ms();
        let shares = self
            .0
            .shares
            .list()
            .into_iter()
            .map(|r| {
                let url = match (&r.relay, &local_base) {
                    (Some(relay), _) => r.url(relay),
                    (None, Some(b)) => r.url(b),
                    (None, None) => format!("/s/{}#{}", r.id, r.key),
                };
                ShareSummary {
                    id: r.id.clone(),
                    name: r.name.clone(),
                    size: r.content.size,
                    root: r.content.root.to_string(),
                    note: r.note.clone(),
                    url,
                    created_ms: r.created_ms,
                    expires_ms: r.expires_ms,
                    max_downloads: r.max_downloads,
                    downloads: r.downloads,
                    revoked: r.revoked,
                    // One that expired is gone from the relay all the same.
                    revoke_pending: r.revoke_pending && !r.is_expired(now),
                    expired: r.gone || r.is_expired(now) || r.is_exhausted(),
                }
            })
            .collect();
        SendsReply {
            shares,
            relay_error: None,
        }
    }

    pub async fn revoke_send(&self, id: &str) -> Result<RevokeSendReply, ApiError> {
        let rec = self
            .0
            .shares
            .revoke(id)
            .map_err(|_| ApiError::not_found(format!("no unique share matches {id}")))?;
        let pending = match self.revoke_on_relay(&rec).await {
            Ok(()) => None,
            Err(error) => {
                warn!(share = %rec.id, %error, "the relay has not deleted a revoked share yet");
                Some(error.to_string())
            }
        };
        Ok(RevokeSendReply {
            id: rec.id,
            name: rec.name,
            revoked: pending.is_none(),
            pending,
        })
    }

    /// Has the relay delete a revoked share, if it is on one.
    async fn revoke_on_relay(&self, rec: &ShareRecord) -> Result<(), SendError> {
        let Some(relay) = &rec.relay else {
            return Ok(());
        };
        let token = self.0.share_upload_token.as_deref();
        let token = token.ok_or_else(|| SendError::Http("share_upload_token is not set".into()))?;
        upload::delete_from_relay(relay, token, &rec.id).await?;
        self.0.shares.revoke_done(&rec.id)
    }

    /// Has the relay delete what was revoked while it could not be reached, for as long as the
    /// daemon runs.
    pub(super) async fn revoke_later(self) {
        loop {
            let now = now_ms();
            let shares = self.0.shares.list().into_iter();
            for rec in shares.filter(|r| r.revoke_pending && !r.is_expired(now)) {
                match self.revoke_on_relay(&rec).await {
                    Ok(()) => info!(share = %rec.id, "the relay has deleted a revoked share"),
                    Err(error) => debug!(share = %rec.id, %error, "a revoked share is still there"),
                }
            }
            sleep(REVOKE_AGAIN).await;
        }
    }
}
