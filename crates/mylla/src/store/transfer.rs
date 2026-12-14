//! One blob from one peer to another, over a stream of the caller.

use std::{fmt::Display, time::Duration};

use ::iroh::endpoint::{RecvStream, SendStream};
use bytes::Bytes;
use iroh_blobs::{
    api::Store,
    get::fsm::{AtBlobHeaderNextError, AtConnected, ConnectedNext, RequestCounters},
    protocol::{self, GetRequest},
    provider::{StreamPair, events::EventSender, handle_get},
};
use mylla_core::{chunk::ContentError, id::Hash};
use tokio::time::{Instant, timeout};

use super::{Result, StoreError};

/// How long a peer may take to say anything.
const PATIENCE: Duration = Duration::from_secs(30);
/// A peer that sends fewer bytes in a second than this is of no use.
const SLOWEST: u64 = 8 * 1024;

/// Asks a peer for a blob. Returns `None` if the peer does not have it. Refuses one longer than
/// `max`.
pub async fn request(
    to: SendStream,
    from: RecvStream,
    id: Hash,
    max: u64,
) -> Result<Option<Bytes>> {
    let request = GetRequest::blob(id.0);
    let start = AtConnected::new(
        Instant::now(),
        from,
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

/// What a peer asked for with [`request`].
pub(super) struct Request {
    streams: StreamPair,
    request: GetRequest,
}

impl Request {
    pub(super) async fn read(to: SendStream, from: RecvStream) -> Result<Self> {
        // The number only shows up in events, and nobody listens to these.
        let mut streams = StreamPair::new(0, from, to, EventSender::DEFAULT);
        let request = timeout(PATIENCE, streams.read_request()).await;
        match request.map_err(failed)?.map_err(failed)? {
            protocol::Request::Get(request) => Ok(Self { streams, request }),
            // Least of all a push, which would write to our store.
            _ => Err(failed("a peer may only ask for blobs")),
        }
    }

    pub(super) fn id(&self) -> Hash {
        Hash(*self.request.hash.as_bytes())
    }

    pub(super) async fn answer(self, blobs: &Store) -> Result<()> {
        let answer = handle_get(self.streams, blobs.clone(), self.request);
        answer.await.map_err(failed)
    }
}

fn failed(error: impl Display) -> StoreError {
    StoreError::Transfer(format!("{error:#}"))
}
