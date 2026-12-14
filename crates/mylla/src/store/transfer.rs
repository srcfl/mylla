//! One blob from one peer to another, over a stream of the caller.

use std::{fmt::Display, io, time::Duration};

use ::iroh::endpoint::{RecvStream, SendStream, VarInt};
use bytes::Bytes;
use iroh_blobs::{
    api::Store,
    get::fsm::{AtBlobHeaderNextError, AtConnected, ConnectedNext, RequestCounters},
    protocol::{self, GetRequest},
    provider::{StreamPair, events::EventSender, handle_get},
    util,
};
use mylla_core::{chunk::ContentError, id::Hash};
use tokio::time::{Instant, timeout};

use super::{Result, StoreError};

/// How long a peer may take to send its request, to say whether it has a blob, or to send one of no
/// size. Long, since much else can go first on a slow line.
const PATIENCE: Duration = Duration::from_secs(60);
/// A peer that sends fewer bytes in a second than this is of no use.
const SLOWEST: u64 = 8 * 1024;
/// The longest request. One for a whole blob has the kind, the hash and a few bytes more.
const MAX_REQUEST: usize = 64;

/// Asks a peer for a blob. Returns `None` if the peer does not have it. Refuses one longer than
/// `max`. Ends with an error if the peer takes too long.
pub async fn request(
    to: SendStream,
    from: RecvStream,
    id: Hash,
    max: u64,
) -> Result<Option<Bytes>> {
    request_and_listen(to, from, id, max, || ()).await
}

/// The same as [`request`], and calls `heard` whenever anything comes.
pub(crate) async fn request_and_listen(
    to: SendStream,
    from: RecvStream,
    id: Hash,
    max: u64,
    heard: impl Fn() + Send,
) -> Result<Option<Bytes>> {
    let request = GetRequest::blob(id.0);
    let start = AtConnected::new(
        Instant::now(),
        Listener { from, heard },
        to,
        request,
        RequestCounters::default(),
    );
    let header = async {
        match start.next().await.map_err(failed)? {
            ConnectedNext::StartRoot(start) => match start.next().next().await {
                Err(AtBlobHeaderNextError::NotFound { .. }) => Ok(None),
                header => header.map(Some).map_err(failed),
            },
            _ => unreachable!("the request is for one whole blob"),
        }
    };
    let Some((blob, size)) = timeout(PATIENCE, header).await.map_err(failed)?? else {
        return Ok(None);
    };
    if size > max {
        return Err(StoreError::TooLarge(max));
    }
    let patience = PATIENCE + Duration::from_secs(size / SLOWEST);
    // Checks what comes as it comes.
    let blob = timeout(patience, blob.concatenate_into_vec()).await;
    let (_, blob) = blob.map_err(failed)?.map_err(failed)?;
    match Hash::of(&blob) == id {
        true => Ok(Some(blob.into())),
        false => Err(ContentError::BadBlob(id).into()),
    }
}

/// A stream that tells when anything comes. A blob can take long on a slow line, and iroh-blobs only
/// shows every 16 KiB of it.
struct Listener<F> {
    from: RecvStream,
    heard: F,
}

impl<F: Fn() + Send> Listener<F> {
    /// Fills `target`, unless the stream ends before. Returns how much came.
    async fn fill(&mut self, target: &mut [u8]) -> io::Result<usize> {
        let mut len = 0;
        while len < target.len() {
            let read = self.from.read(&mut target[len..]).await;
            // The end is an answer as well: the peer does not have the blob.
            (self.heard)();
            match read? {
                Some(more) => len += more,
                None => break,
            }
        }
        Ok(len)
    }
}

impl<F: Fn() + Send> util::RecvStream for Listener<F> {
    async fn recv_bytes(&mut self, len: usize) -> io::Result<Bytes> {
        let mut bytes = vec![0; len];
        let len = self.fill(&mut bytes).await?;
        bytes.truncate(len);
        Ok(bytes.into())
    }

    async fn recv_bytes_exact(&mut self, len: usize) -> io::Result<Bytes> {
        let mut bytes = vec![0; len];
        self.recv_exact(&mut bytes).await?;
        Ok(bytes.into())
    }

    async fn recv_exact(&mut self, target: &mut [u8]) -> io::Result<()> {
        match self.fill(target).await? {
            len if len == target.len() => Ok(()),
            // iroh-blobs tells these two apart.
            0 => Err(io::ErrorKind::UnexpectedEof.into()),
            _ => Err(io::ErrorKind::InvalidData.into()),
        }
    }

    fn stop(&mut self, code: VarInt) -> io::Result<()> {
        Ok(self.from.stop(code)?)
    }

    fn id(&self) -> u64 {
        self.from.id().index()
    }
}

/// What a peer asked for with [`request`].
pub(super) struct Request(GetRequest);

impl Request {
    /// Refuses a long request without reading all of it, since a peer can send many at once
    /// (decision D13).
    pub(super) async fn read(mut from: RecvStream) -> Result<Self> {
        let request = timeout(PATIENCE, from.read_to_end(MAX_REQUEST)).await;
        Self::parse(request.map_err(failed)?.map_err(failed)?.into()).await
    }

    /// Takes only a request for one whole blob. With one for a list and all that is in it, the peer
    /// would get many blobs, and we look only once whether it may have them. Least of all may it
    /// push one into our store.
    async fn parse(mut request: Bytes) -> Result<Self> {
        match protocol::Request::read_async(&mut request).await {
            Ok((protocol::Request::Get(request), _))
                if request == GetRequest::blob(request.hash) =>
            {
                Ok(Self(request))
            }
            Ok(_) => Err(failed("a peer may only ask for one whole blob")),
            Err(error) => Err(failed(error)),
        }
    }

    pub(super) fn id(&self) -> Hash {
        Hash(*self.0.hash.as_bytes())
    }

    pub(super) async fn answer(self, to: SendStream, blobs: &Store) -> Result<()> {
        // All of the request was read. The number only shows up in events, and nobody listens to
        // these.
        let streams = StreamPair::new(0, Bytes::new(), to, EventSender::DEFAULT);
        let answer = handle_get(streams, blobs.clone(), self.0);
        answer.await.map_err(failed)
    }
}

fn failed(error: impl Display) -> StoreError {
    StoreError::Transfer(format!("{error:#}"))
}

#[cfg(test)]
mod tests {
    use iroh_blobs::protocol::{
        ChunkRanges, ChunkRangesExt, GetManyRequest, ObserveRequest, PushRequest,
    };

    use super::*;

    #[tokio::test]
    async fn a_peer_can_only_ask_for_one_whole_blob() {
        let hash = iroh_blobs::Hash::new(b"a blob");
        let parse = async |request: protocol::Request| {
            let bytes = postcard::to_stdvec(&request).unwrap();
            Request::parse(bytes.into()).await
        };
        let blob = GetRequest::blob(hash);
        assert!(postcard::to_stdvec(&blob).unwrap().len() < MAX_REQUEST);
        let request = parse(blob.into()).await.unwrap();
        assert_eq!(request.id(), Hash::of(b"a blob"));

        let part = GetRequest::blob_ranges(hash, ChunkRanges::chunk(0));
        let push = PushRequest::new(hash, GetRequest::blob(hash).ranges);
        for request in [
            GetRequest::all(hash).into(),
            part.into(),
            push.into(),
            GetManyRequest::from_iter([hash]).into(),
            ObserveRequest::new(hash).into(),
        ] {
            let name = format!("{request:?}");
            assert!(parse(request).await.is_err(), "{name}");
        }
    }
}
