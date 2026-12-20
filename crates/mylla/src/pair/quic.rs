//! Two devices that pair over a QUIC connection, wherever the new device found the member: on the
//! local network ([`lan`](super::lan)) or at a relay ([`relay`](super::relay)). Each endpoint is
//! there for one pairing.

use std::{any::Any, time::Duration};

use async_trait::async_trait;
use iroh::{
    Endpoint,
    endpoint::{Connection, Incoming, RecvStream, SendStream},
};
use tokio::{
    task::{AbortHandle, JoinSet},
    time::timeout,
};
use tracing::debug;

use super::rendezvous::{MAX_MESSAGE, MeetError, Pipe};

/// What these endpoints speak. It names no folder (decision D15).
pub const ALPN: &[u8] = b"mylla-pair/1";
/// How long one connection may take, to the member and from it to its first message.
pub(super) const PATIENCE: Duration = Duration::from_secs(10);
/// The most connections that the member waits for at once, and the most announcers that the new
/// device tries to connect to (decision D13).
pub(super) const MAX_TRIES: usize = 16;
/// How long a side waits for what it sent last to arrive, before its endpoint closes.
const LINGER: Duration = Duration::from_secs(5);

fn failed(error: impl std::fmt::Display) -> MeetError {
    MeetError::Connection(error.to_string())
}

struct Streams {
    connection: Connection,
    to: SendStream,
    from: RecvStream,
}

/// One end of a pairing over QUIC. The member's has no streams until the first try comes.
pub(super) struct QuicPipe {
    endpoint: Endpoint,
    /// Where the two sides met, as it is shown.
    via: String,
    /// Lets the new device find the member, until the first try comes.
    announcement: Option<Box<dyn Any + Send + Sync>>,
    streams: Option<Streams>,
    /// Refuses whoever else connects, once the member has taken a try.
    refusing: Option<AbortHandle>,
}

impl QuicPipe {
    pub(super) fn member(
        endpoint: Endpoint,
        via: impl Into<String>,
        announcement: Option<Box<dyn Any + Send + Sync>>,
    ) -> Self {
        Self {
            endpoint,
            via: via.into(),
            announcement,
            streams: None,
            refusing: None,
        }
    }

    /// The new device's end, on a connection to the member. Nothing is sent yet, so no try is
    /// used. A member that lets no stream be opened holds it up for [`PATIENCE`] at most.
    pub(super) async fn new_device(
        endpoint: Endpoint,
        via: impl Into<String>,
        connection: Connection,
    ) -> Result<Self, MeetError> {
        let error = match timeout(PATIENCE, connection.open_bi()).await {
            Ok(Ok((to, from))) => {
                let streams = Streams {
                    connection,
                    to,
                    from,
                };
                let mut pipe = Self::member(endpoint, via, None);
                pipe.streams = Some(streams);
                return Ok(pipe);
            }
            Ok(Err(error)) => failed(error),
            Err(_) => failed("the member lets no stream be opened"),
        };
        endpoint.close().await;
        Err(error)
    }

    /// The member waits for the first connection that sends a whole message: that is the try.
    /// Others that came at the same time, or come later, are refused, and the announcement
    /// stops.
    async fn first(&mut self) -> Result<Vec<u8>, MeetError> {
        let mut waiting = JoinSet::new();
        let (streams, message) = loop {
            tokio::select! {
                incoming = self.endpoint.accept() => {
                    let Some(incoming) = incoming else {
                        return Err(MeetError::Gone);
                    };
                    match waiting.len() < MAX_TRIES {
                        true => drop(waiting.spawn(timeout(PATIENCE, first_message(incoming)))),
                        false => incoming.refuse(),
                    }
                }
                Some(done) = waiting.join_next() => match done {
                    Ok(Ok(Ok(first))) => break first,
                    Ok(Ok(Err(error))) => debug!(%error, "a try failed"),
                    _ => debug!("a try did not say anything in time"),
                },
            }
        };
        waiting.abort_all();
        self.announcement = None;
        let endpoint = self.endpoint.clone();
        let refusing = tokio::spawn(async move {
            while let Some(incoming) = endpoint.accept().await {
                incoming.refuse();
            }
        });
        self.refusing = Some(refusing.abort_handle());
        self.streams = Some(streams);
        Ok(message)
    }
}

async fn first_message(incoming: Incoming) -> Result<(Streams, Vec<u8>), MeetError> {
    let connection = incoming.await.map_err(failed)?;
    let (to, mut from) = connection.accept_bi().await.map_err(failed)?;
    let message = read(&mut from).await?;
    let streams = Streams {
        connection,
        to,
        from,
    };
    Ok((streams, message))
}

async fn read(from: &mut RecvStream) -> Result<Vec<u8>, MeetError> {
    let mut len = [0; 4];
    from.read_exact(&mut len)
        .await
        .map_err(|_| MeetError::Gone)?;
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_MESSAGE {
        return Err(MeetError::TooLong);
    }
    let mut message = vec![0; len];
    from.read_exact(&mut message)
        .await
        .map_err(|_| MeetError::Gone)?;
    Ok(message)
}

#[async_trait]
impl Pipe for QuicPipe {
    async fn send(&mut self, message: Vec<u8>) -> Result<(), MeetError> {
        if message.len() > MAX_MESSAGE {
            return Err(MeetError::TooLong);
        }
        // The member speaks only once a try has come.
        let streams = self.streams.as_mut().ok_or(MeetError::Nobody)?;
        let len = (message.len() as u32).to_be_bytes();
        let to = &mut streams.to;
        to.write_all(&len).await.map_err(|_| MeetError::Gone)?;
        to.write_all(&message).await.map_err(|_| MeetError::Gone)
    }

    async fn recv(&mut self) -> Result<Vec<u8>, MeetError> {
        match &mut self.streams {
            Some(streams) => read(&mut streams.from).await,
            None => self.first().await,
        }
    }

    fn via(&self) -> String {
        self.via.clone()
    }
}

/// The endpoint goes away with the pipe, and so does the announcement. What was sent last still
/// gets there, such as the new device's word that it joined.
impl Drop for QuicPipe {
    fn drop(&mut self) {
        self.announcement = None;
        if let Some(refusing) = self.refusing.take() {
            refusing.abort();
        }
        let (endpoint, streams) = (self.endpoint.clone(), self.streams.take());
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        runtime.spawn(async move {
            if let Some(mut streams) = streams
                && streams.to.finish().is_ok()
            {
                let _ = timeout(LINGER, streams.to.stopped()).await;
                drop(streams.connection);
            }
            endpoint.close().await;
        });
    }
}
