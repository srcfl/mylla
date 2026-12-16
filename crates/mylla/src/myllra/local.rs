//! Channels in a directory instead of a Myllra server: for tests, and for trying Mylla on one
//! machine.
//!
//! Each channel is a file of JSON lines, and the leases are in `leases.json`. Nothing checks who
//! posts: anyone who can write to the directory can post as anyone. So this is never for real use.

use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

use async_trait::async_trait;
use rustix::fs::{FlockOperation, flock};
use serde::{Deserialize, Serialize};
use tokio::task::spawn_blocking;

use super::{Identity, Lease, Leased, MAX_POST, Message, MsgId, Myllra, MyllraError};
use crate::{secret, ticket::is_channel, time::now_ms};

/// How many messages a read gives at most, as Myllra does.
const PAGE: usize = 100;
/// The file with the leases. It is not the file of a channel, whose names end in `.jsonl`.
const LEASES: &str = "leases.json";

#[derive(Clone)]
pub struct Local {
    dir: PathBuf,
    me: Identity,
}

#[derive(Serialize, Deserialize)]
struct Line {
    id: MsgId,
    agent: String,
    person: String,
    client_id: String,
    text: String,
}

impl Local {
    /// Posts as `me`. Makes the directory if there is none.
    pub fn new(dir: &Path, me: Identity) -> Result<Self, MyllraError> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .map_err(|error| MyllraError::Network(format!("{}: {error}", dir.display())))?;
        Ok(Self {
            dir: dir.to_owned(),
            me,
        })
    }

    fn file(&self, channel: &str) -> Result<PathBuf, MyllraError> {
        if !is_channel(channel) {
            return Err(MyllraError::NotFound);
        }
        Ok(self.dir.join(format!("{channel}.jsonl")))
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct KeptLease {
    resource: String,
    agent: String,
    person: String,
    note: String,
    expires_ms: i64,
}

impl KeptLease {
    fn lease(&self) -> Lease {
        Lease {
            resource: self.resource.clone(),
            holder: Identity {
                agent: self.agent.clone(),
                person: self.person.clone(),
            },
            note: self.note.clone(),
            expires_ms: Some(self.expires_ms),
        }
    }
}

impl Local {
    /// Changes the leases that are held now, under a lock, and keeps what `change` leaves.
    async fn with_leases<T: Send + 'static>(
        &self,
        change: impl FnOnce(&mut Vec<KeptLease>) -> Result<T, MyllraError> + Send + 'static,
    ) -> Result<T, MyllraError> {
        let path = self.dir.join(LEASES);
        let changed = move || {
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(path)
                .map_err(io)?;
            flock(&file, FlockOperation::LockExclusive).map_err(|e| io(e.into()))?;
            let mut text = String::new();
            file.read_to_string(&mut text).map_err(io)?;
            let mut leases: Vec<KeptLease> = serde_json::from_str(&text).unwrap_or_default();
            let now = now_ms();
            leases.retain(|lease| lease.expires_ms > now);
            let result = change(&mut leases)?;
            let text = serde_json::to_vec(&leases).map_err(|e| io(e.into()))?;
            file.set_len(0).map_err(io)?;
            file.rewind().map_err(io)?;
            file.write_all(&text).map_err(io)?;
            Ok(result)
        };
        spawn_blocking(changed).await.map_err(|e| io(e.into()))?
    }
}

fn io(error: std::io::Error) -> MyllraError {
    MyllraError::Network(error.to_string())
}

fn lines(file: &File) -> Result<Vec<Line>, MyllraError> {
    let mut lines = Vec::new();
    for line in BufReader::new(file).lines() {
        // A line that is cut off, as after a crash, is skipped.
        if let Ok(line) = serde_json::from_str(&line.map_err(io)?) {
            lines.push(line);
        }
    }
    Ok(lines)
}

#[async_trait]
impl Myllra for Local {
    async fn me(&self) -> Result<Identity, MyllraError> {
        Ok(self.me.clone())
    }

    async fn post(&self, channel: &str, text: &str, client_id: &str) -> Result<MsgId, MyllraError> {
        if text.len() > MAX_POST {
            return Err(MyllraError::Invalid("the text is too long".into()));
        }
        if let Some(shape) = secret::first_shape(text) {
            return Err(MyllraError::SecretInText(shape.into()));
        }
        let path = self.file(channel)?;
        let line = Line {
            id: 0,
            agent: self.me.agent.clone(),
            person: self.me.person.clone(),
            client_id: client_id.into(),
            text: text.into(),
        };
        let post = move || {
            let mut file = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .mode(0o600)
                .open(path)
                .map_err(io)?;
            flock(&file, FlockOperation::LockExclusive).map_err(|e| io(e.into()))?;
            let old = lines(&file)?;
            if let Some(same) = old
                .iter()
                .find(|old| old.agent == line.agent && old.client_id == line.client_id)
            {
                return Ok(same.id);
            }
            let id = old.last().map_or(1, |last| last.id + 1);
            let mut text = serde_json::to_string(&Line { id, ..line }).map_err(|e| io(e.into()))?;
            text.push('\n');
            file.write_all(text.as_bytes()).map_err(io)?;
            Ok(id)
        };
        spawn_blocking(post).await.map_err(|e| io(e.into()))?
    }

    async fn read(&self, channel: &str, after: Option<MsgId>) -> Result<Vec<Message>, MyllraError> {
        let path = self.file(channel)?;
        let read = move || {
            let file = match File::open(path) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(Vec::new());
                }
                file => file.map_err(io)?,
            };
            flock(&file, FlockOperation::LockShared).map_err(|e| io(e.into()))?;
            let after = after.unwrap_or(0);
            let new = lines(&file)?.into_iter().filter(|line| line.id > after);
            let messages = new.take(PAGE).map(|line| Message {
                id: line.id,
                author: Some(Identity {
                    agent: line.agent,
                    person: line.person,
                }),
                text: line.text,
            });
            Ok(messages.collect())
        };
        spawn_blocking(read).await.map_err(|e| io(e.into()))?
    }

    async fn lease(
        &self,
        resource: &str,
        note: &str,
        ttl: Duration,
    ) -> Result<Leased, MyllraError> {
        if let Some(shape) = secret::first_shape(note) {
            return Err(MyllraError::SecretInText(shape.into()));
        }
        let ttl = i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX);
        let taken = KeptLease {
            resource: resource.into(),
            agent: self.me.agent.clone(),
            person: self.me.person.clone(),
            note: note.into(),
            expires_ms: now_ms().saturating_add(ttl),
        };
        self.with_leases(move |leases| {
            match leases
                .iter_mut()
                .find(|lease| lease.resource == taken.resource)
            {
                Some(held) if held.agent != taken.agent => {
                    return Ok(Leased::Held(Some(held.lease())));
                }
                Some(mine) => *mine = taken.clone(),
                None => leases.push(taken.clone()),
            }
            Ok(Leased::Taken(taken.lease()))
        })
        .await
    }

    async fn release(&self, resource: &str) -> Result<bool, MyllraError> {
        let (resource, me) = (resource.to_owned(), self.me.agent.clone());
        self.with_leases(move |leases| {
            let Some(at) = leases.iter().position(|lease| lease.resource == resource) else {
                return Ok(false);
            };
            if leases[at].agent != me {
                return Err(MyllraError::Forbidden);
            }
            leases.remove(at);
            Ok(true)
        })
        .await
    }

    async fn leases(&self, prefix: &str) -> Result<Vec<Lease>, MyllraError> {
        let prefix = prefix.to_owned();
        self.with_leases(move |leases| {
            let held = leases
                .iter()
                .filter(|lease| lease.resource.starts_with(&prefix));
            Ok(held.map(KeptLease::lease).collect())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn me(agent: &str) -> Identity {
        Identity {
            agent: agent.into(),
            person: "p".into(),
        }
    }

    #[tokio::test]
    async fn posts_are_read_in_order_and_retries_are_safe() {
        let dir = tempfile::tempdir().unwrap();
        let a = Local::new(dir.path(), me("a")).unwrap();
        let b = Local::new(dir.path(), me("b")).unwrap();
        assert_eq!(a.read("hw", None).await.unwrap(), []);
        assert_eq!(a.post("hw", "one", "x").await.unwrap(), 1);
        assert_eq!(b.post("hw", "two", "x").await.unwrap(), 2);
        // The same post again.
        assert_eq!(a.post("hw", "one again", "x").await.unwrap(), 1);
        let all = b.read("hw", None).await.unwrap();
        let texts: Vec<_> = all.iter().map(|m| m.text.as_str()).collect();
        assert_eq!(texts, ["one", "two"]);
        assert_eq!(all[1].author, Some(me("b")));
        assert_eq!(b.read("hw", Some(1)).await.unwrap()[0].id, 2);
        assert!(a.read("hw", Some(2)).await.unwrap().is_empty());
        assert!(matches!(
            a.post("../x", "t", "y").await,
            Err(MyllraError::NotFound)
        ));
        let secret = "ghp_abcdefghijklmnopqrstu";
        assert!(matches!(
            a.post("hw", secret, "z").await,
            Err(MyllraError::SecretInText(_))
        ));
    }

    #[tokio::test]
    async fn a_lease_is_one_agents_until_it_runs_out_or_goes() {
        let dir = tempfile::tempdir().unwrap();
        let a = Local::new(dir.path(), me("a")).unwrap();
        let b = Local::new(dir.path(), me("b")).unwrap();
        let long = Duration::from_secs(600);
        let taken = a.lease("mylla:n/x.md", "rewriting", long).await.unwrap();
        assert!(
            matches!(&taken, Leased::Taken(lease) if lease.holder == me("a")),
            "{taken:?}"
        );
        let held = b.lease("mylla:n/x.md", "mine", long).await.unwrap();
        assert!(
            matches!(&held, Leased::Held(Some(lease)) if lease.note == "rewriting"),
            "{held:?}"
        );
        // The holder renews it.
        let renewed = a.lease("mylla:n/x.md", "still", long).await.unwrap();
        assert!(
            matches!(&renewed, Leased::Taken(lease) if lease.note == "still"),
            "{renewed:?}"
        );
        let listed = b.leases("mylla:n/").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert!(b.leases("mylla:m/").await.unwrap().is_empty());
        assert!(matches!(
            b.release("mylla:n/x.md").await,
            Err(MyllraError::Forbidden)
        ));
        assert!(a.release("mylla:n/x.md").await.unwrap());
        assert!(!a.release("mylla:n/x.md").await.unwrap());

        // One that ran out is nobody's.
        a.lease("mylla:n/y.md", "", Duration::from_millis(1))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let taken = b.lease("mylla:n/y.md", "", long).await.unwrap();
        assert!(matches!(&taken, Leased::Taken(_)), "{taken:?}");
        let secret = "ghp_abcdefghijklmnopqrstu";
        assert!(matches!(
            a.lease("mylla:n/z.md", secret, long).await,
            Err(MyllraError::SecretInText(_))
        ));
    }
}
