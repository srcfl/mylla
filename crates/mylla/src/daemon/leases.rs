//! Advisory leases on the files of a folder, kept in Myllra (spec §3, story S2, and §4.4): an agent
//! that is about to change a file can say so, and others can hold off. Nothing stops a write without
//! one, and merges and conflict copies keep every change either way.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use mylla_core::{op::Genesis, path::RelPath};
use tokio::time::timeout;

use super::{
    Daemon, Open,
    ops::{ApiError, refuse_secrets},
};
use crate::{
    api::types::{LeaseInfo, LeaseReply, LeaseRequest, ReleaseReply, ReleaseRequest},
    myllra::{Identity, Lease, Leased, Myllra, MyllraError},
    time::now_ms,
};

/// How long a lease lasts if the caller does not say.
const TTL: Duration = Duration::from_secs(600);
/// The longest that a lease may last without being renewed.
const MAX_TTL: Duration = Duration::from_secs(86_400);
/// The longest note, in bytes.
const MAX_NOTE: usize = 256;
/// How long `read` and `status` wait for Myllra to say which leases are held.
const LOOK: Duration = Duration::from_secs(1);
/// How long what Myllra said is used before it is asked again.
const FRESH: Duration = Duration::from_secs(2);
/// How long a Myllra that failed, or did not answer in time, is left alone, so that reads on an
/// offline device are not held up again and again.
const QUIET: Duration = Duration::from_secs(30);

/// What Myllra last said about the leases on a folder's files, and when.
#[derive(Default)]
pub(super) struct Known(Option<(Instant, Result<Vec<Lease>, String>)>);

/// The start of the names of the leases on a folder's files: `mylla:<folder>/`, as in spec story
/// S2. Every member makes the same from the folder's genesis.
fn prefix(genesis: &Genesis) -> String {
    format!("mylla:{}/", genesis.name)
}

fn resource(genesis: &Genesis, path: &RelPath) -> String {
    prefix(genesis) + path.as_str()
}

fn info(path: &RelPath, lease: Lease, me: &Identity) -> LeaseInfo {
    LeaseInfo {
        path: path.as_str().to_owned(),
        mine: lease.holder.agent == me.agent,
        agent: lease.holder.agent,
        person: lease.holder.person,
        note: lease.note,
        expires_ms: lease.expires_ms,
    }
}

/// Why Myllra did not do it, for the caller.
fn refused(error: MyllraError) -> ApiError {
    match error {
        MyllraError::SecretInText(shape) => ApiError::new(
            "secret_in_text",
            format!("Myllra refuses a note that looks like a secret ({shape})"),
        ),
        MyllraError::Forbidden => ApiError::new(
            "forbidden",
            "Myllra refuses this: another agent may hold the lease",
        ),
        MyllraError::NotFound => ApiError::new(
            "unavailable",
            "this Myllra has no leases where Mylla looks for them (docs/OPEN-QUESTIONS.md, Q48)",
        ),
        MyllraError::Invalid(message) => ApiError::invalid(message),
        error => ApiError::new("unavailable", error.to_string()),
    }
}

impl Daemon {
    fn myllra_for_leases(&self) -> Result<Arc<dyn Myllra>, ApiError> {
        self.0.myllra.clone().ok_or_else(|| {
            ApiError::new(
                "unavailable",
                "leases are kept in Myllra, and this daemon has none (`myllra` in the config)",
            )
        })
    }

    /// Takes an advisory lease on a file, or renews this agent's. The file need not be there.
    pub async fn lease(&self, request: LeaseRequest) -> Result<LeaseReply, ApiError> {
        let (open, path) = self.locate(&request.target)?;
        let myllra = self.myllra_for_leases()?;
        let ttl = request.ttl_secs.map_or(TTL, Duration::from_secs);
        if ttl.is_zero() || ttl > MAX_TTL {
            return Err(ApiError::invalid("a lease lasts from 1 second to 1 day"));
        }
        let note = request.note.unwrap_or_default();
        if note.len() > MAX_NOTE {
            return Err(ApiError::invalid(format!(
                "a note has at most {MAX_NOTE} bytes"
            )));
        }
        refuse_secrets(None, vec![note.clone()]).await?;
        let resource = resource(&open.genesis, &path);
        let leased = myllra.lease(&resource, &note, ttl).await;
        open.leases.lock().await.0 = None;
        let me = self.me();
        let (taken, lease) = match leased.map_err(refused)? {
            Leased::Taken(lease) => (true, Some(lease)),
            Leased::Held(lease) => (false, lease),
        };
        Ok(LeaseReply {
            path: path.as_str().to_owned(),
            resource,
            taken,
            lease: lease.map(|lease| info(&path, lease, &me)),
        })
    }

    /// Lets this agent's lease on a file go.
    pub async fn release(&self, request: ReleaseRequest) -> Result<ReleaseReply, ApiError> {
        let (open, path) = self.locate(&request.target)?;
        let myllra = self.myllra_for_leases()?;
        let resource = resource(&open.genesis, &path);
        let released = myllra.release(&resource).await;
        open.leases.lock().await.0 = None;
        Ok(ReleaseReply {
            path: path.as_str().to_owned(),
            resource,
            released: released.map_err(refused)?,
        })
    }

    /// The leases that are held now on a folder's files, as Myllra said within the last
    /// [`FRESH`]. None without a Myllra. Waits for it for [`LOOK`] at most, and once it failed, asks
    /// again only after [`QUIET`], so that a Myllra that does not answer holds up no read for long.
    pub(super) async fn leases_of(&self, open: &Open) -> Result<Vec<LeaseInfo>, String> {
        let Some(myllra) = self.0.myllra.clone() else {
            return Ok(Vec::new());
        };
        let prefix = prefix(&open.genesis);
        let mut known = open.leases.lock().await;
        let is_fresh = |(at, said): &(Instant, Result<_, _>)| {
            at.elapsed() < if said.is_ok() { FRESH } else { QUIET }
        };
        let leases = match known.0.clone().filter(is_fresh) {
            Some((_, leases)) => leases,
            None => {
                let asked = match timeout(LOOK, myllra.leases(&prefix)).await {
                    Ok(asked) => asked.map_err(|error| error.to_string()),
                    Err(_) => Err("Myllra did not say in time which leases are held".into()),
                };
                known.0 = Some((Instant::now(), asked.clone()));
                asked
            }
        };
        drop(known);
        let (me, now) = (self.me(), now_ms());
        let held = leases?.into_iter().filter_map(|lease| {
            let path = RelPath::parse(lease.resource.strip_prefix(&prefix)?).ok()?;
            let is_held = lease.expires_ms.is_none_or(|ms| ms > now);
            is_held.then(|| info(&path, lease, &me))
        });
        Ok(held.collect())
    }
}
