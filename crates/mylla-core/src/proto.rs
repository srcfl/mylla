//! What peers say to each other.
//!
//! Two devices have one connection, with many streams in it. A stream starts with an [`Open`], which
//! says what it is for. The streams are encrypted, so a relay sees neither folders nor files
//! (decision D15).

use std::collections::BTreeMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    id::{DeviceId, FolderId},
    op::{SignedOp, Tip},
};

/// The name of the protocol, with its version. A new version is needed when peers could no longer
/// understand each other or agree: if these messages, the ops, the way to cut files, their trees or
/// the way to merge them change.
pub const ALPN: &[u8] = b"mylla/1";
/// Earlier versions, which this program no longer speaks. A device that offers only one of them is
/// told why it is refused, instead of failing the handshake. `mylla/0`, before the first release,
/// named a flat list of chunks in the record of a file.
pub const OLD_ALPNS: [&[u8]; 1] = [b"mylla/0"];

/// The longest encoded message. Refuse a longer one before reading it (decision D13).
pub const MAX_MSG: usize = 1024 * 1024;
/// The most records in one [`Msg::Records`], and the longest one.
pub const MAX_RECORDS: usize = 256;
pub const MAX_RECORD: usize = 16 * 1024;

/// The start of a stream. If the device that gets it does not share the folder with the peer, it
/// ends the stream. The answer is the same if there is no such folder (decision D10).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Open {
    /// Both sides send [`Msg`]s about the folder, for as long as they are connected.
    Folder(FolderId),
    /// One request for a blob follows, in the protocol of the content store.
    Blob {
        folder: FolderId,
        priority: Priority,
    },
}

/// Which blobs go first if there is no room for all of them: ops go before them all, then small
/// files, then files that someone waits for, then the rest (spec §4.2). Among the small files,
/// those that someone waits for go first. See [`engine::priority`](crate::engine::priority).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Priority {
    /// For the history of a file.
    Old,
    Large,
    /// Someone is waiting for the file, which is not small.
    Asked,
    Small,
    /// Someone is waiting for the file, which is small.
    AskedSmall,
}

impl Priority {
    /// The most urgent. Ops go before it.
    pub const MOST: Self = Self::AskedSmall;
}

impl Open {
    pub fn folder(&self) -> FolderId {
        match self {
            Self::Folder(folder) | Self::Blob { folder, .. } => *folder,
        }
    }
}

/// The last ops of every writer that a device has. See
/// [`FolderState::frontier`](crate::state::FolderState::frontier).
pub type Frontier = BTreeMap<DeviceId, Vec<Tip>>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Msg {
    /// What the sender has. The other side answers with all ops that the sender lacks, and from then
    /// on passes on every op that it gets.
    ///
    /// The first message on a stream. It comes again if the sender had no room for some ops before.
    Have(Frontier),
    /// Each op comes after the ones that it builds on, as far as the sender knows what the other
    /// side has.
    Ops(Vec<SignedOp>),
    /// The sender is done with the ops of one [`Ops`](Self::Ops), so more can come.
    Ack,
    /// Signed records about the folder's members, such as invitations. The engine leaves them to
    /// whoever runs it, which checks them before it adds members. Sent when a stream starts, and
    /// again when the sender learns of a new one.
    Records(Vec<Bytes>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{Hash, OpId};

    /// If this test fails, the protocol has changed.
    #[test]
    fn encoding_is_fixed() {
        fn hex(message: &impl Serialize) -> String {
            let bytes = postcard::to_stdvec(message).unwrap();
            bytes.iter().map(|byte| format!("{byte:02x}")).collect()
        }
        let folder = FolderId(Hash([0xf0; 32]));
        assert_eq!(hex(&Open::Folder(folder)), format!("00{}", "f0".repeat(32)));
        for (priority, byte) in [
            (Priority::Old, "00"),
            (Priority::Large, "01"),
            (Priority::Asked, "02"),
            (Priority::Small, "03"),
            (Priority::AskedSmall, "04"),
        ] {
            let blob = Open::Blob { folder, priority };
            assert_eq!(hex(&blob), format!("01{}{byte}", "f0".repeat(32)));
        }

        let tip = Tip {
            seq: 300,
            op: OpId(Hash([0xa1; 32])),
        };
        let have = Msg::Have([(DeviceId([0xd1; 32]), vec![tip])].into());
        let expected = format!("0001{}01ac02{}", "d1".repeat(32), "a1".repeat(32));
        assert_eq!(hex(&have), expected);

        let mut sig = [0xb1; 64];
        sig[32..].fill(0xb2);
        let body = b"op".as_slice().into();
        let ops = Msg::Ops(vec![SignedOp { body, sig }]);
        let expected = format!("0101026f70{}{}", "b1".repeat(32), "b2".repeat(32));
        assert_eq!(hex(&ops), expected);
        assert_eq!(hex(&Msg::Ack), "02");
        let records = Msg::Records(vec![b"r".as_slice().into()]);
        assert_eq!(hex(&records), "03010172");

        for msg in [have, ops, Msg::Ack, records] {
            let bytes = postcard::to_stdvec(&msg).unwrap();
            assert_eq!(postcard::from_bytes::<Msg>(&bytes), Ok(msg));
        }
    }
}
