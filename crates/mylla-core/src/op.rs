//! Ops: the signed changes that make up a folder's history.
//!
//! Every device has its own log of ops, numbered without gaps and chained by hash. An op also names
//! the ops whose result its writer saw, so it says what was changed *from* (decision D2).

use std::fmt;

use bytes::Bytes;
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};

use crate::{
    chunk::Content,
    files::FilesChange,
    id::{DeviceId, FolderId, Hash, OpId, VersionId},
    member::MemberSet,
    path::RelPath,
};

/// What a folder starts from. Its hash is the id of the folder, so every member agrees on the owner.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Genesis {
    /// The version of this format, [`Genesis::VERSION`].
    pub v: u8,
    pub owner: DeviceId,
    pub name: String,
    /// Random, so that two folders with the same name and owner are still different folders.
    pub nonce: [u8; 16],
}

impl Genesis {
    pub const VERSION: u8 = 1;

    /// A genesis from a peer has to pass this, and its id has to be the folder that we asked for.
    pub fn check(&self) -> Result<(), GenesisError> {
        if self.v != Self::VERSION {
            return Err(GenesisError::OtherFormat(self.v));
        }
        // People see the name, and a new member may get a directory with that name. So it has to be
        // safe as one part of a path (decision D12).
        match RelPath::parse(&self.name) {
            Ok(path) if path.as_str() == self.name && !self.name.contains('/') => Ok(()),
            _ => Err(GenesisError::BadName),
        }
    }

    pub fn id(&self) -> FolderId {
        FolderId(Hash::of_record("mylla 2026-12-14 genesis", &encode(self)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum GenesisError {
    #[error("this program does not know format {0} of a folder")]
    OtherFormat(u8),
    #[error("the name of the folder cannot be a file name")]
    BadName,
}

/// One change to a folder, by one device.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Op {
    // These five come first, in this order, in every version of the format. See `Header`.
    pub v: u8,
    pub folder: FolderId,
    pub writer: DeviceId,
    /// 1, 2, 3 and so on, without gaps.
    pub seq: u64,
    /// The writer's op before this one. `None` only when `seq` is 1.
    pub prev: Option<OpId>,

    /// One more than the highest `lamport` of the ops that this one names. All peers check it, so
    /// nobody can win a conflict by picking a huge number (decision D5).
    pub lamport: u64,
    /// The writer's clock, in milliseconds since 1970. It is shown, names conflict copies, and says
    /// how long devices keep the content that the op replaced. It decides no head (decision D5).
    pub wall_ms: i64,
    pub kind: OpKind,
    /// The ops that made the versions which the writer saw at the paths it changes. Sorted.
    ///
    /// Ops and not versions, because two devices can do the same merge, at different lamport times.
    /// The state finds the versions.
    pub parents: Vec<OpId>,
    pub author: Author,
    pub precision: Precision,
    /// Why the change was made, in the author's words.
    pub why: Option<String>,
    /// The Myllra message or ask that led to the change.
    pub reference: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OpKind {
    Put {
        path: RelPath,
        content: Content,
    },
    Delete {
        path: RelPath,
    },
    /// One op, so that the file can never be gone from `from` without being at `to` (decision D7).
    Move {
        from: RelPath,
        to: RelPath,
        content: Content,
    },
    /// Brings back the content that the op `of` put somewhere, here or under an earlier name.
    Restore {
        path: RelPath,
        of: OpId,
        content: Content,
    },
    /// What the versions in `parents` give when a program merges them, by fixed rules. Two devices
    /// that do this make the same version, so there is nothing left to resolve.
    ///
    /// Only for that. If a person or an agent had a say in the content, it is a [`Put`](Self::Put):
    /// a write that is the same as another one is still a write of its own.
    Merge {
        path: RelPath,
        content: Content,
    },
    /// Removes the content that the op `of` put at `path` from every device, such as a secret that
    /// should never have been written (spec §4.8). Only the folder's owner can, and not for an empty
    /// file. It changes no file: the op stays in the log as a tombstone, and the content is never
    /// kept, sent or fetched again, whichever version has it.
    Purge {
        path: RelPath,
        of: OpId,
        content: Content,
    },
}

impl OpKind {
    /// What this op leaves at each path that it changes. `None` means deleted. A purge changes none.
    pub fn results(&self) -> impl Iterator<Item = (&RelPath, Option<&Content>)> {
        let (first, second) = match self {
            Self::Put { path, content }
            | Self::Restore { path, content, .. }
            | Self::Merge { path, content } => (Some((path, Some(content))), None),
            Self::Delete { path } => (Some((path, None)), None),
            Self::Move { from, to, content } => (Some((from, None)), Some((to, Some(content)))),
            Self::Purge { .. } => (None, None),
        };
        [first, second].into_iter().flatten()
    }

    /// The content that this op puts in the folder.
    pub fn content(&self) -> Option<&Content> {
        self.results().find_map(|(_, content)| content)
    }

    /// The content that this op removes from every device.
    pub fn purged(&self) -> Option<&Content> {
        match self {
            Self::Purge { content, .. } => Some(content),
            _ => None,
        }
    }
}

/// Who made a change, as their device tells it. People and agents go by their Myllra handles.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Author {
    pub person: String,
    pub agent: String,
    pub session: Option<String>,
    /// The program, such as `mcp` or `watcher`.
    pub client: Option<String>,
}

/// How sure the writer's device is about the author.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Precision {
    /// The author made the change through the agent API and said who they were.
    Exact,
    /// Someone changed a file. The author is the agent that the device belongs to.
    BestEffort,
}

impl fmt::Display for Precision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Exact => "exact",
            Self::BestEffort => "best effort",
        })
    }
}

impl Op {
    /// The version of the format. A new kind of op needs a new version.
    pub const VERSION: u8 = 1;
    /// The longest encoded op, in every version of the format.
    pub const MAX_LEN: usize = 8 * 1024;
    pub const MAX_PARENTS: usize = 16;
    pub const MAX_WHY: usize = 1024;
    pub const MAX_REFERENCE: usize = 256;
    /// The longest name in [`Author`].
    pub const MAX_NAME: usize = 128;

    /// The ops that this one builds on: the one before it in the log, the parents, and the one whose
    /// content it brings back or purges.
    pub fn names(&self) -> impl Iterator<Item = OpId> {
        let restored = match &self.kind {
            OpKind::Restore { of, .. } | OpKind::Purge { of, .. } => Some(of),
            _ => None,
        };
        let names = self.prev.iter().chain(&self.parents).chain(restored);
        names.copied()
    }

    /// The checks that need no other op.
    pub fn check(&self) -> Result<(), OpError> {
        let limit = |field, text: Option<&String>, max| match text {
            Some(text) if text.len() > max => Err(OpError::TooLong(field)),
            _ => Ok(()),
        };
        let Author {
            person,
            agent,
            session,
            client,
        } = &self.author;
        limit("person", Some(person), Self::MAX_NAME)?;
        limit("agent", Some(agent), Self::MAX_NAME)?;
        limit("session", session.as_ref(), Self::MAX_NAME)?;
        limit("client", client.as_ref(), Self::MAX_NAME)?;
        limit("why", self.why.as_ref(), Self::MAX_WHY)?;
        limit("reference", self.reference.as_ref(), Self::MAX_REFERENCE)?;

        if self.seq == 0 || (self.seq == 1) != self.prev.is_none() {
            return Err(OpError::BrokenChain);
        }
        if self.parents.len() > Self::MAX_PARENTS || !self.parents.is_sorted_by(|a, b| a < b) {
            return Err(OpError::BadParents);
        }
        if matches!(&self.kind, OpKind::Move { from, to, .. } if from == to) {
            return Err(OpError::MoveToItself);
        }
        if let Some(content) = self.kind.content().or(self.kind.purged()) {
            content.check().map_err(|_| OpError::BadContent)?;
        }
        // It would remove no bytes, and refuse every empty file from then on, for good.
        if self.kind.purged().is_some_and(|content| content.size == 0) {
            return Err(OpError::EmptyPurge);
        }
        Ok(())
    }
}

/// The start of every op, also in versions of the format that we do not know yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Header {
    pub v: u8,
    pub folder: FolderId,
    pub writer: DeviceId,
    pub seq: u64,
    pub prev: Option<OpId>,
}

/// An op as it is stored and sent. The bytes are kept as they came, since the id and the signature
/// cover exactly these.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedOp {
    pub body: Bytes,
    /// Ed25519, by the writer, of the op's id.
    #[serde(with = "signature")]
    pub sig: [u8; 64],
}

/// A signature as two halves, since serde knows arrays of at most 32.
mod signature {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(sig: &[u8; 64], to: S) -> Result<S::Ok, S::Error> {
        let (halves, _) = sig.as_chunks::<32>();
        [halves[0], halves[1]].serialize(to)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<[u8; 64], D::Error> {
        let halves = <[[u8; 32]; 2]>::deserialize(from)?;
        Ok(halves.as_flattened().try_into().expect("two halves"))
    }
}

impl SignedOp {
    /// The id covers every byte of the op except the signature.
    pub fn id(&self) -> OpId {
        OpId(Hash::of_record("mylla 2026-12-14 op", &self.body))
    }

    /// Reads the start of the op and checks nothing. Use it for ops that were checked before.
    pub fn header(&self) -> Result<Header, OpError> {
        match postcard::from_bytes::<Header>(&self.body) {
            Ok(header) if header.v > 0 => Ok(header),
            _ => Err(OpError::Malformed),
        }
    }

    /// Reads the op and checks nothing. Use it for ops that were checked before.
    pub fn read(&self) -> Result<Op, OpError> {
        postcard::from_bytes(&self.body).map_err(|_| OpError::Malformed)
    }

    /// Checks the signature, the encoding and the limits. What the op says about other ops is for
    /// [`FolderState`](crate::state::FolderState) to check.
    pub fn open(&self) -> Result<Op, OpError> {
        if self.body.len() > Op::MAX_LEN {
            return Err(OpError::TooLong("op"));
        }
        let header = self.header()?;
        VerifyingKey::from_bytes(&header.writer.0)
            .and_then(|key| key.verify_strict(self.id().as_ref(), &Signature::from(self.sig)))
            .map_err(|_| OpError::BadSignature)?;
        if header.v > Op::VERSION {
            return Err(OpError::Newer(header.v));
        }
        let op = self.read()?;
        // Postcard also reads longer forms of a number, and ignores bytes after the end.
        if encode(&op) != self.body {
            return Err(OpError::Malformed);
        }
        op.check()?;
        Ok(op)
    }
}

impl fmt::Debug for SignedOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SignedOp({})", self.id())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OpError {
    #[error("the encoding is not valid")]
    Malformed,
    #[error("format version {0} is newer than this program")]
    Newer(u8),
    #[error("the signature is not by the writer")]
    BadSignature,
    #[error("`{0}` is too long")]
    TooLong(&'static str),
    #[error("the number in the log does not follow the previous op")]
    BrokenChain,
    #[error("the parents are too many, not sorted, or not about the same path")]
    BadParents,
    #[error("a file cannot move to its own name")]
    MoveToItself,
    #[error("a merge needs two versions or more")]
    NothingToMerge,
    #[error("no file can have this content")]
    BadContent,
    #[error("the op is for another folder")]
    OtherFolder,
    #[error("the lamport time does not follow from the ops before it")]
    BadLamport,
    #[error("the restored op did not put this content anywhere")]
    BadRestore,
    #[error("only the folder's owner can purge content")]
    NotOwner,
    #[error("the purged op did not put this content at this path")]
    BadPurge,
    #[error("an empty file has nothing to purge")]
    EmptyPurge,
}

/// The position of an op in its writer's log. The hash shows when a log has forked, which a number
/// alone cannot (decision D8).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Tip {
    pub seq: u64,
    pub op: OpId,
}

/// A device's secret key. Signs its ops, and is the key of its iroh endpoint.
#[derive(Clone)]
pub struct DeviceKey(SigningKey);

impl DeviceKey {
    pub fn from_bytes(secret: &[u8; 32]) -> Self {
        Self(SigningKey::from_bytes(secret))
    }

    /// The secret itself. Only for storing it and for handing it to iroh.
    pub fn to_bytes(&self) -> [u8; 32] {
        self.0.to_bytes()
    }

    pub fn id(&self) -> DeviceId {
        DeviceId(self.0.verifying_key().to_bytes())
    }

    pub fn sign(&self, op: &Op) -> SignedOp {
        let mut signed = SignedOp {
            body: encode(op).into(),
            sig: [0; 64],
        };
        signed.sig = self.0.sign(signed.id().as_ref()).to_bytes();
        signed
    }

    /// Signs something that is not an op, such as a binding of this device to a folder. `context`
    /// names the kind of record and its format, so that no signature can pass for another kind.
    pub fn sign_record(&self, context: &str, record: &[u8]) -> [u8; 64] {
        self.0
            .sign(Hash::of_record(context, record).as_ref())
            .to_bytes()
    }
}

impl DeviceId {
    /// Whether this device signed the record with [`DeviceKey::sign_record`].
    pub fn has_signed(&self, context: &str, record: &[u8], sig: &[u8; 64]) -> bool {
        let id = Hash::of_record(context, record);
        VerifyingKey::from_bytes(&self.0)
            .and_then(|key| key.verify_strict(id.as_ref(), &Signature::from(*sig)))
            .is_ok()
    }
}

/// Leaves out the secret.
impl fmt::Debug for DeviceKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeviceKey({})", self.id())
    }
}

/// Where a device keeps the members and the ops of a folder, and what it knows of its files.
/// Synchronous on purpose.
pub trait OpStore {
    type Error;

    /// Adds what `members` knows to what is stored. Call this before adding ops that were accepted
    /// because of these members.
    fn add_members(&mut self, members: &MemberSet) -> Result<(), Self::Error>;

    /// Adds the ops and changes the files, all of it or nothing. If a file has become a version, its
    /// op and the version that it shows are stored at once. Otherwise, it would become another
    /// version after a crash.
    ///
    /// Returns when it would survive a power cut. Only then may a peer see the ops (decision D8). An
    /// op that is already there is left alone. An op that builds on one that is not there is an
    /// error, since the store could never be read back.
    ///
    /// After an error, the [`FolderState`](crate::state::FolderState) that admitted the ops is no
    /// longer of use: it would take them for duplicates when they come again, and they would never
    /// be stored. Throw it away and make a new one from the store.
    fn save(&mut self, ops: &[SignedOp], files: &FilesChange) -> Result<(), Self::Error>;

    /// Adds only ops.
    fn append(&mut self, ops: &[SignedOp]) -> Result<(), Self::Error> {
        self.save(ops, &FilesChange::default())
    }
}

impl VersionId {
    /// What the op `by` leaves at `path`. A write is a version of its own, also if someone else
    /// writes the same at the same time. Otherwise, whoever replaces one of the two would replace
    /// the other one without having seen it.
    ///
    /// A merge leaves out `by`. Nobody wrote anything, so nothing is lost if the same merge by
    /// someone else has been replaced.
    ///
    /// `parents` are sorted.
    pub(crate) fn of(
        path: &RelPath,
        content: Option<&Content>,
        parents: &[VersionId],
        by: Option<OpId>,
    ) -> Self {
        let record = encode(&(path, content, parents, by));
        Self(Hash::of_record("mylla 2026-12-14 version", &record))
    }
}

pub(crate) fn encode(record: &impl Serialize) -> Vec<u8> {
    postcard::to_stdvec(record).expect("writing to memory, and no record has a type that fails")
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn key() -> DeviceKey {
        DeviceKey::from_bytes(&[7; 32])
    }

    fn content() -> Content {
        Content {
            size: 5,
            exec: false,
            tree: Hash([0xc1; 32]),
            root: Hash([0xc2; 32]),
        }
    }

    /// An op with something in every field.
    fn op() -> Op {
        Op {
            v: 1,
            folder: FolderId(Hash([0xf0; 32])),
            writer: key().id(),
            seq: 2,
            prev: Some(OpId(Hash([0xa1; 32]))),
            lamport: 300,
            wall_ms: 1_797_262_200_000,
            kind: OpKind::Put {
                path: RelPath::parse("a/b.md").unwrap(),
                content: content(),
            },
            parents: vec![OpId(Hash([0xb1; 32])), OpId(Hash([0xb2; 32]))],
            author: Author {
                person: "alice".into(),
                agent: "alice-claude".into(),
                session: Some("s1".into()),
                client: None,
            },
            precision: Precision::Exact,
            why: Some("align with the spec".into()),
            reference: Some("412".into()),
        }
    }

    /// Signs any bytes, as a hostile member could.
    fn sign(body: Vec<u8>) -> SignedOp {
        let mut signed = SignedOp {
            body: body.into(),
            sig: [0; 64],
        };
        signed.sig = key().0.sign(signed.id().as_ref()).to_bytes();
        signed
    }

    /// If this test fails, the protocol has changed, and old ops cannot be read any more.
    ///
    /// The expected values here and in the next test come from a separate program, written from the
    /// specifications of BLAKE3, Ed25519 and Postcard.
    #[test]
    fn encoding_is_fixed() {
        let signed = key().sign(&op());
        let hex = |bytes: &[u8]| -> String { bytes.iter().map(|b| format!("{b:02x}")).collect() };
        let expected = [
            "01",                                                 // v
            &"f0".repeat(32),                                     // folder
            &hex(&key().id().0),                                  // writer
            "02",                                                 // seq
            &format!("01{}", "a1".repeat(32)),                    // prev
            "ac02",                                               // lamport
            "80b3e6d2ce68",                                       // wall_ms
            "00",                                                 // put
            "06612f622e6d64",                                     // path
            "0500",                                               // size, exec
            &"c1".repeat(32),                                     // chunks
            &"c2".repeat(32),                                     // root
            &format!("02{}{}", "b1".repeat(32), "b2".repeat(32)), // parents
            "05616c696365",                                       // person
            "0c616c6963652d636c61756465",                         // agent
            "01027331",                                           // session
            "00",                                                 // client
            "00",                                                 // precision
            "0113616c69676e2077697468207468652073706563",         // why
            "0103343132",                                         // reference
        ]
        .concat();
        assert_eq!(hex(&signed.body), expected);
        assert_eq!(
            signed.id().to_string(),
            "64296453075b28563e3f54d7057d770f9b9a379dd946b0abb90d48075a57050b"
        );
        assert_eq!(
            hex(&signed.sig),
            "e85b7e77ebaba57ad168223f561bd1a8889886e5145d8cf90c7930638dd260b0c3e6a54f67303ed1a27778114e91d8afe12c7ea6ca006b686ded381d792e520a"
        );
        assert_eq!(signed.open(), Ok(op()));
    }

    #[test]
    fn ids_are_fixed() {
        let genesis = Genesis {
            v: 1,
            owner: key().id(),
            name: "notes".into(),
            nonce: [9; 16],
        };
        assert_eq!(
            genesis.id().to_string(),
            "d577b80eb246c573587b46a59deab2f8b5d955bdbaf603972123e41c1ecc44ee"
        );

        let path = RelPath::parse("a/b.md").unwrap();
        let by = |n| Some(OpId(Hash([n; 32])));
        let first = VersionId::of(&path, Some(&content()), &[], by(0xb1));
        assert_eq!(
            first.to_string(),
            "9ba30d0a81d4e0e40e27eabaf75fe251a10db92852e1fb03beaab8169ddddb2b"
        );
        let deleted = VersionId::of(&path, None, &[first], by(0xb2));
        assert_eq!(
            deleted.to_string(),
            "bbfff784e964d9b5ed0bc201671e030c4c846836c8adee0dd154233aaf0e07a6"
        );
        let mut both = [first, deleted];
        both.sort();
        let merged = VersionId::of(&path, Some(&content()), &both, None);
        assert_eq!(
            merged.to_string(),
            "d38925b4fc4ad9b74bb7bbe894afb1c1175d81320f93c74508dfd8ae1685422f"
        );
    }

    #[test]
    fn a_genesis_from_a_peer_is_checked() {
        let with = |v, name: &str| {
            let genesis = Genesis {
                v,
                owner: key().id(),
                name: name.into(),
                nonce: [9; 16],
            };
            genesis.check()
        };
        for name in ["notes", "Säljmöten 2026", "a.b", &"x".repeat(255)] {
            assert_eq!(with(1, name), Ok(()), "{name}");
        }
        let long = "x".repeat(256);
        for name in [
            "",
            ".",
            "..",
            "../x",
            "/x",
            "a/b",
            "a\n",
            "\u{1b}[2J",
            ".git",
            "a\u{30a}",
            &long,
        ] {
            assert_eq!(with(1, name), Err(GenesisError::BadName), "{name:?}");
        }
        for v in [0, 2] {
            assert_eq!(with(v, "notes"), Err(GenesisError::OtherFormat(v)));
        }
    }

    /// The number of a kind is part of the encoding.
    #[test]
    fn kinds_keep_their_numbers() {
        let (path, of) = (RelPath::parse("a").unwrap(), OpId(Hash([0; 32])));
        let (to, content) = (RelPath::parse("b").unwrap(), content());
        let numbers = [
            OpKind::Put {
                path: path.clone(),
                content,
            },
            OpKind::Delete { path: path.clone() },
            OpKind::Move {
                from: path.clone(),
                to,
                content,
            },
            OpKind::Restore {
                path: path.clone(),
                of,
                content,
            },
            OpKind::Merge { path, content },
        ]
        .map(|kind| encode(&kind)[0]);
        assert_eq!(numbers, [0, 1, 2, 3, 4]);
    }

    /// Target T5 in docs/PLAN.md.
    #[test]
    fn an_op_is_small() {
        let mut op = op();
        op.why = None;
        op.kind = OpKind::Move {
            from: RelPath::parse(&"x".repeat(100)).unwrap(),
            to: RelPath::parse(&"y".repeat(100)).unwrap(),
            content: content(),
        };
        let len = key().sign(&op).body.len() + 64;
        assert!(len < 1024, "{len} bytes");
    }

    /// The limits of the fields must not add up to more than the limit of the whole.
    #[test]
    fn the_largest_op_is_accepted() {
        let path = |c: &str| RelPath::parse(&[c; 4].map(|c| c.repeat(255)).join("/")).unwrap();
        let name = "n".repeat(Op::MAX_NAME);
        let op = Op {
            seq: u64::MAX,
            lamport: u64::MAX,
            wall_ms: i64::MIN,
            kind: OpKind::Move {
                from: path("x"),
                to: path("y"),
                content: Content {
                    size: u64::MAX,
                    ..content()
                },
            },
            parents: (0..16).map(|i| OpId(Hash([i; 32]))).collect(),
            author: Author {
                person: name.clone(),
                agent: name.clone(),
                session: Some(name.clone()),
                client: Some(name),
            },
            why: Some("w".repeat(Op::MAX_WHY)),
            reference: Some("r".repeat(Op::MAX_REFERENCE)),
            ..op()
        };
        assert_eq!(key().sign(&op).open(), Ok(op));
    }

    #[test]
    fn refuses_any_changed_byte() {
        let signed = key().sign(&op());
        for i in 0..signed.body.len() {
            let mut body = signed.body.to_vec();
            body[i] ^= 1;
            let changed = SignedOp {
                body: body.into(),
                ..signed
            };
            assert!(changed.open().is_err(), "byte {i} of the body");
        }
        for i in 0..64 {
            let mut changed = signed.clone();
            changed.sig[i] ^= 1;
            assert_eq!(changed.open(), Err(OpError::BadSignature), "byte {i}");
        }
    }

    #[test]
    fn refuses_a_signature_by_someone_else() {
        let other = DeviceKey::from_bytes(&[8; 32]);
        assert_eq!(other.sign(&op()).open(), Err(OpError::BadSignature));
    }

    /// This key is a point of low order. Plain Ed25519 accepts this signature for every message.
    #[test]
    fn refuses_a_key_that_signs_everything() {
        let mut point = [0; 32];
        point[0] = 1;
        let mut signed = key().sign(&Op {
            writer: DeviceId(point),
            ..op()
        });
        signed.sig = [0; 64];
        signed.sig[0] = 1;
        let key = VerifyingKey::from_bytes(&point).unwrap();
        let sig = Signature::from(signed.sig);
        ed25519_dalek::Verifier::verify(&key, signed.id().as_ref(), &sig).unwrap();
        assert_eq!(signed.open(), Err(OpError::BadSignature));
    }

    /// Otherwise, one op could have many ids.
    #[test]
    fn refuses_a_second_way_to_write_the_same_op() {
        let body = key().sign(&op()).body;
        assert_eq!(sign(body.to_vec()).open(), Ok(op()));

        let trailing = [&body[..], &[0]].concat();
        assert_eq!(sign(trailing).open(), Err(OpError::Malformed));
        // `seq`, after the version, the folder and the writer: 2 in two bytes.
        assert_eq!(body[65], 2);
        let long = [&body[..65], &[0x82, 0], &body[66..]].concat();
        assert_eq!(postcard::from_bytes(&long), Ok(op()));
        assert_eq!(sign(long).open(), Err(OpError::Malformed));
    }

    #[test]
    fn newer_formats_are_told_apart_from_garbage() {
        let newer = [&[2], &key().sign(&op()).body[1..], b"and more"].concat();
        let signed = sign(newer.clone());
        assert_eq!(signed.open(), Err(OpError::Newer(2)));
        let header = signed.header().unwrap();
        assert_eq!((header.writer, header.seq), (key().id(), 2));

        let unsigned = SignedOp {
            body: newer.into(),
            sig: [0; 64],
        };
        assert_eq!(unsigned.open(), Err(OpError::BadSignature));
        let zero = [&[0], &key().sign(&op()).body[1..]].concat();
        assert_eq!(sign(zero).open(), Err(OpError::Malformed));
        assert_eq!(sign(vec![1, 2, 3]).open(), Err(OpError::Malformed));
        assert_eq!(sign(vec![0; 9000]).open(), Err(OpError::TooLong("op")));
    }

    #[test]
    fn limits() {
        let refused = |change: fn(&mut Op), error| {
            let mut op = op();
            change(&mut op);
            assert_eq!(key().sign(&op).open(), Err(error));
        };
        let long = OpError::TooLong;
        refused(|op| op.why = Some("x".repeat(1025)), long("why"));
        refused(|op| op.reference = Some("x".repeat(257)), long("reference"));
        refused(|op| op.author.person = "x".repeat(129), long("person"));
        refused(|op| op.author.agent = "x".repeat(129), long("agent"));
        refused(
            |op| op.author.session = Some("x".repeat(129)),
            long("session"),
        );
        refused(
            |op| op.author.client = Some("x".repeat(129)),
            long("client"),
        );
        refused(|op| op.seq = 0, OpError::BrokenChain);
        refused(|op| op.seq = 1, OpError::BrokenChain);
        refused(|op| op.prev = None, OpError::BrokenChain);
        refused(|op| op.parents.reverse(), OpError::BadParents);
        refused(|op| op.parents[1] = op.parents[0], OpError::BadParents);
        refused(
            |op| op.parents = (0..17).map(|i| OpId(Hash([i; 32]))).collect(),
            OpError::BadParents,
        );
        refused(
            |op| {
                let path = RelPath::parse("a").unwrap();
                op.kind = OpKind::Move {
                    from: path.clone(),
                    to: path,
                    content: content(),
                }
            },
            OpError::MoveToItself,
        );
        refused(
            |op| {
                op.kind = OpKind::Put {
                    path: RelPath::parse("a").unwrap(),
                    // An empty file has no tree.
                    content: Content {
                        size: 0,
                        ..content()
                    },
                }
            },
            OpError::BadContent,
        );
    }

    /// `RelPath` checks this when it is read. Here, that it does so inside an op.
    #[test]
    fn refuses_paths_out_of_the_folder() {
        let body = key().sign(&op()).body;
        let at = body.windows(6).position(|w| w == b"a/b.md").unwrap();
        for path in [b"../b.m", b"/b.md/", b"a/.git", b"a\0b.md"] {
            let mut body = body.to_vec();
            body[at..at + 6].copy_from_slice(path);
            assert_eq!(sign(body).open(), Err(OpError::Malformed), "{path:?}");
        }
    }

    #[test]
    fn precision_has_a_label() {
        let labels = [Precision::Exact, Precision::BestEffort].map(|p| p.to_string());
        assert_eq!(labels, ["exact", "best effort"]);
    }

    #[test]
    fn debug_output_has_no_secret() {
        assert_eq!(format!("{:?}", key()), format!("DeviceKey({})", key().id()));
    }

    proptest! {
        #[test]
        fn any_bytes_are_read_or_refused(
            start in 0..300usize,
            noise in prop::collection::vec(any::<u8>(), 0..300),
        ) {
            let body = key().sign(&op()).body;
            let body = [&body[..start.min(body.len())], &noise].concat();
            let signed = sign(body.clone());
            if let Ok(op) = signed.open() {
                prop_assert_eq!(encode(&op), body);
            }
        }
    }
}
