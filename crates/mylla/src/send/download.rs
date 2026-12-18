//! CLI / programmatic receiver (`mylla receive <url> [<out>]`).
//!
//! Fetches encrypted manifest and chunks in parallel, decrypts via AES-256-GCM using the key from
//! the URL `#fragment`, verifies every tree node and chunk against BLAKE3 via `mylla-core`'s
//! `Walk`, verifies the whole-file BLAKE3 root, and writes the result atomically to disk.

use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
};

use bytes::Bytes;
use data_encoding::HEXLOWER;
use futures_util::future::try_join_all;
use mylla_core::{
    chunk::{Content, Part, Walk},
    id::Hash,
};

use super::{
    COUNTS_HEADER, SendError, TICKET_HEADER,
    crypto::{self, Manifest},
    safe_filename,
};

const PARALLEL_CHUNKS: usize = 8;

#[derive(Clone, Debug)]
pub struct Received {
    pub path: PathBuf,
    pub name: String,
    pub size: u64,
    pub root: Hash,
    pub note: Option<String>,
}

/// Parses `http(s)://.../s/<id>#<key>` into `(base_url, share_id, key_bytes)`.
pub fn parse_share_url(url: &str) -> Result<(String, String, [u8; 32]), SendError> {
    let (without_frag, frag) = url
        .split_once('#')
        .ok_or_else(|| SendError::BadUrl("missing #key fragment".into()))?;
    let key = crypto::decode_key(frag)?;
    let base = without_frag
        .trim_end_matches('/')
        .strip_suffix("/index.html")
        .unwrap_or(without_frag.trim_end_matches('/'));
    let share_id = base
        .rsplit('/')
        .next()
        .filter(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| SendError::BadUrl("expected URL ending in /s/<32-hex-id>#<key>".into()))?
        .to_ascii_lowercase();
    Ok((base.to_owned(), share_id, key))
}

/// Downloads, decrypts, BLAKE3-verifies, and atomically saves a shared file.
pub async fn receive(url: &str, out: Option<&Path>) -> Result<Received, SendError> {
    let (base, share_id, key) = parse_share_url(url)?;
    let client = reqwest::Client::builder()
        .build()
        .map_err(|e| SendError::Http(e.to_string()))?;

    let resp = get(&client, &format!("{base}/manifest"), None).await?;
    let counts = resp.headers().contains_key(COUNTS_HEADER);
    let man_ct = body(resp).await?;
    let man_plain = crypto::open(&key, &share_id, "manifest", &man_ct)?;
    let manifest: Manifest = serde_json::from_slice(&man_plain)
        .map_err(|e| SendError::Verify(format!("invalid manifest JSON: {e}")))?;
    if manifest.v != crypto::MANIFEST_VERSION {
        return Err(SendError::Verify(format!(
            "unsupported manifest version {}",
            manifest.v
        )));
    }

    let tree = parse_hash(&manifest.tree)?;
    let root = parse_hash(&manifest.root)?;
    let content = Content {
        size: manifest.size,
        exec: false,
        tree,
        root,
    };
    let mut walk = Walk::new(&content).map_err(|e| SendError::Verify(e.to_string()))?;

    let dest = match out {
        Some(path) if path.is_dir() => path.join(safe_filename(&manifest.name)),
        Some(path) => path.to_owned(),
        None => PathBuf::from(safe_filename(&manifest.name)),
    };
    // From here on it counts as a download.
    let ticket = match counts {
        true => start(&client, &base).await?,
        false => None,
    };
    let ticket = ticket.as_deref();
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let tmp_name = format!(
        ".mylla-recv-{}-{}.tmp",
        &share_id[..8],
        rand::random::<u32>()
    );
    let tmp_path = parent.join(tmp_name);

    let result = async {
        let mut file = File::create(&tmp_path)?;
        let mut hasher = blake3::Hasher::new();
        let mut written: u64 = 0;

        loop {
            let mut chunk_batch = Vec::with_capacity(PARALLEL_CHUNKS);
            let mut pending_node = None;
            while chunk_batch.len() < PARALLEL_CHUNKS {
                match walk.next_part() {
                    None => break,
                    Some(Part::Node(id)) => {
                        pending_node = Some(id);
                        break;
                    }
                    Some(Part::Chunk(id)) => chunk_batch.push(id),
                }
            }

            if !chunk_batch.is_empty() {
                let futs = chunk_batch.iter().map(|&id| {
                    let client = &client;
                    let base = &base;
                    let share_id = &share_id;
                    async move {
                        let hex = HEXLOWER.encode(&id.0);
                        let url = format!("{base}/blob/{hex}");
                        let ct = body(get(client, &url, ticket).await?).await?;
                        let plain = crypto::open(&key, share_id, &hex, &ct)?;
                        if Hash::of(&plain) != id {
                            return Err(SendError::Verify(format!("chunk hash mismatch for {id}")));
                        }
                        Ok::<Vec<u8>, SendError>(plain)
                    }
                });
                let plains = try_join_all(futs).await?;
                for plain in plains {
                    written = written
                        .checked_add(plain.len() as u64)
                        .filter(|&n| n <= manifest.size)
                        .ok_or_else(|| SendError::Verify("file exceeds declared size".into()))?;
                    hasher.update(&plain);
                    file.write_all(&plain)?;
                }
            }

            if let Some(node_id) = pending_node {
                let hex = HEXLOWER.encode(&node_id.0);
                let url = format!("{base}/blob/{hex}");
                let ct = body(get(&client, &url, ticket).await?).await?;
                let plain = crypto::open(&key, &share_id, &hex, &ct)?;
                walk.enter(Bytes::from(plain))
                    .map_err(|e| SendError::Verify(e.to_string()))?;
                continue;
            }

            if chunk_batch.is_empty() {
                break;
            }
        }

        let actual_root = Hash(hasher.finalize().into());
        if written != manifest.size || actual_root != root {
            return Err(SendError::Verify("whole-file BLAKE3 root mismatch".into()));
        }
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, &dest)?;
        Ok::<(), SendError>(())
    }
    .await;

    if let Err(err) = result {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    if let Some(ticket) = ticket {
        // The file is here, so it does not matter whether the server hears of it.
        let url = format!("{base}/download");
        let _ = client
            .delete(url)
            .header(TICKET_HEADER, ticket)
            .send()
            .await;
    }

    Ok(Received {
        path: dest,
        name: manifest.name,
        size: manifest.size,
        root,
        note: manifest.note,
    })
}

/// Starts a download, and returns its ticket if the share has a limit.
async fn start(client: &reqwest::Client, base: &str) -> Result<Option<String>, SendError> {
    let url = format!("{base}/download");
    let ticket = body(checked(client.post(&url).send().await, &url)?).await?;
    let ticket = String::from_utf8(ticket)
        .map_err(|_| SendError::Verify("the ticket of the download is not text".into()))?;
    Ok(Some(ticket).filter(|ticket| !ticket.is_empty()))
}

async fn get(
    client: &reqwest::Client,
    url: &str,
    ticket: Option<&str>,
) -> Result<reqwest::Response, SendError> {
    let request = client.get(url);
    let request = match ticket {
        Some(ticket) => request.header(TICKET_HEADER, ticket),
        None => request,
    };
    checked(request.send().await, url)
}

fn checked(
    resp: Result<reqwest::Response, reqwest::Error>,
    url: &str,
) -> Result<reqwest::Response, SendError> {
    let resp = resp.map_err(|e| SendError::Http(e.to_string()))?;
    match resp.status() {
        reqwest::StatusCode::OK => Ok(resp),
        reqwest::StatusCode::NOT_FOUND => Err(SendError::NotFound),
        reqwest::StatusCode::GONE => Err(SendError::Gone),
        other => Err(SendError::Http(format!("HTTP {other} from {url}"))),
    }
}

async fn body(resp: reqwest::Response) -> Result<Vec<u8>, SendError> {
    let bytes = resp.bytes().await;
    bytes
        .map(|b| b.to_vec())
        .map_err(|e| SendError::Http(e.to_string()))
}

fn parse_hash(hex: &str) -> Result<Hash, SendError> {
    let raw = HEXLOWER
        .decode(hex.as_bytes())
        .map_err(|_| SendError::Verify(format!("invalid hash {hex}")))?;
    let arr: [u8; 32] = raw
        .try_into()
        .map_err(|_| SendError::Verify(format!("invalid hash length {hex}")))?;
    Ok(Hash(arr))
}
