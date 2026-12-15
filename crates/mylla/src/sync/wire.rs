//! Messages on a stream: the length in 4 bytes, highest first, and then the message.

use iroh::endpoint::{
    Connection, ConnectionError, ReadExactError, RecvStream, SendStream, WriteError,
};
use mylla_core::proto::Open;
use serde::{Serialize, de::DeserializeOwned};

/// The longest [`Open`].
pub(super) const MAX_OPEN: usize = 64;

#[derive(Debug, thiserror::Error)]
pub(super) enum WireError {
    #[error("a message of {0} bytes is too long")]
    TooLong(usize),
    #[error("not a message: {0}")]
    Encoding(#[from] postcard::Error),
    #[error("more than one message where one was expected")]
    TrailingBytes,
    #[error(transparent)]
    Read(#[from] ReadExactError),
    #[error(transparent)]
    Write(#[from] WriteError),
    #[error(transparent)]
    Connection(#[from] ConnectionError),
    #[error("the stream is closed")]
    Closed,
}

/// Opens a stream and says what it is for. Waits for as long as the device does not let us.
pub(super) async fn open(
    connection: &Connection,
    open: &Open,
) -> Result<(SendStream, RecvStream), WireError> {
    let (mut to, from) = connection.open_bi().await?;
    write(&mut to, open, MAX_OPEN).await?;
    Ok((to, from))
}

pub(super) async fn write(
    to: &mut SendStream,
    message: &impl Serialize,
    max: usize,
) -> Result<(), WireError> {
    let message = postcard::to_stdvec(message)?;
    let len = u32::try_from(message.len()).ok();
    let len = len.filter(|len| *len as usize <= max);
    let len = len.ok_or(WireError::TooLong(message.len()))?;
    to.write_all(&len.to_be_bytes()).await?;
    Ok(to.write_all(&message).await?)
}

/// Refuses a message that is longer than `max`, before it reads it (decision D13).
pub(super) async fn read<T: DeserializeOwned>(
    from: &mut RecvStream,
    max: usize,
) -> Result<T, WireError> {
    let mut len = [0; 4];
    from.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len) as usize;
    if len > max {
        return Err(WireError::TooLong(len));
    }
    let mut message = vec![0; len];
    from.read_exact(&mut message).await?;
    match postcard::take_from_bytes(&message)? {
        (message, []) => Ok(message),
        _ => Err(WireError::TrailingBytes),
    }
}
