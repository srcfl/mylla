//! What the tests of the folder state share.
#![allow(dead_code, reason = "no test uses all of it")]

pub mod dir;

use std::convert::Infallible;

use mylla_core::{
    chunk::{Content, ContentError, split},
    engine::SMALL,
    files::{Files, FilesChange},
    id::{Hash, OpId, VersionId},
    member::{Member, MemberSet, Role},
    op::{Author, DeviceKey, Genesis, Op, OpKind, OpStore, Precision, SignedOp, Tip},
    path::RelPath,
    state::{Admit, Changes, DraftError, FolderState, LocalWrite},
};

pub const NOON: i64 = 1_797_249_600_000; // 2026-12-14 12:00 UTC

pub fn key(n: u32) -> DeviceKey {
    DeviceKey::from_bytes(&Hash::of(&n.to_le_bytes()).0)
}

pub fn path(path: &str) -> RelPath {
    RelPath::parse(path).unwrap()
}

/// What a text starts with that stands for a file of more than [`SMALL`] bytes. Its size decides
/// when it is fetched and written, and the tests need only that, not the bytes.
pub const LARGE: &str = "large\n";

pub fn content(text: &str) -> Content {
    #[derive(Debug)]
    struct Error;
    impl From<std::io::Error> for Error {
        fn from(_: std::io::Error) -> Self {
            Self
        }
    }
    impl From<ContentError> for Error {
        fn from(_: ContentError) -> Self {
            Self
        }
    }
    let content = split(text.as_bytes(), false, |_| Ok::<_, Error>(()))
        .unwrap()
        .0;
    match text.starts_with(LARGE) {
        true => Content {
            size: content.size + SMALL,
            ..content
        },
        false => content,
    }
}

/// A folder that device 0 owns.
pub fn genesis() -> Genesis {
    Genesis {
        v: 1,
        owner: key(0).id(),
        name: "notes".into(),
        nonce: [0; 16],
    }
}

pub fn member(n: u32, role: Role) -> Member {
    Member {
        role,
        person: format!("person{n}"),
        agent: format!("agent{n}"),
    }
}

/// Devices 0 to `count` as writers.
pub fn writers(count: u32) -> MemberSet {
    let mut members = MemberSet::new(&genesis());
    for n in 0..count {
        members.bind(key(n).id(), member(n, Role::Writer));
    }
    members
}

pub fn state(members: &MemberSet) -> FolderState {
    let mut state = FolderState::new(genesis());
    state.add_members(members.clone());
    state
}

pub fn put(at: &str, text: &str) -> OpKind {
    OpKind::Put {
        path: path(at),
        content: content(text),
    }
}

pub fn merge(at: &str, text: &str) -> OpKind {
    OpKind::Merge {
        path: path(at),
        content: content(text),
    }
}

pub fn delete(at: &str) -> OpKind {
    OpKind::Delete { path: path(at) }
}

pub fn rename(from: &str, to: &str, text: &str) -> OpKind {
    OpKind::Move {
        from: path(from),
        to: path(to),
        content: content(text),
    }
}

pub fn tip(op: &SignedOp) -> Tip {
    Tip {
        seq: op.header().unwrap().seq,
        op: op.id(),
    }
}

/// A change on device `n`, on top of the versions in `base`.
pub fn local_write(n: u32, kind: OpKind, base: Vec<VersionId>) -> LocalWrite {
    LocalWrite {
        kind,
        base,
        author: Author {
            person: format!("person{n}"),
            agent: format!("agent{n}"),
            ..Author::default()
        },
        precision: Precision::Exact,
        why: None,
        reference: None,
    }
}

/// All versions that a write to these files can replace.
pub fn heads(state: &FolderState, kind: &OpKind) -> Vec<VersionId> {
    let paths = kind.results().map(|(path, _)| path);
    let heads = paths.flat_map(|path| state.heads(path));
    heads.map(|head| head.id).collect()
}

/// What a device has stored. All else is gone after a restart.
#[derive(Clone)]
pub struct Disk {
    pub members: MemberSet,
    pub ops: Vec<SignedOp>,
    pub files: Files,
}

impl Disk {
    pub fn new(members: &MemberSet) -> Self {
        Self {
            members: members.clone(),
            ops: Vec::new(),
            files: Files::default(),
        }
    }

    pub fn load(&self) -> FolderState {
        let mut state = state(&self.members);
        for op in &self.ops {
            applied(state.admit(op.clone()));
        }
        state
    }

    pub fn has(&self, id: OpId) -> bool {
        self.ops.iter().any(|op| op.id() == id)
    }
}

impl OpStore for Disk {
    type Error = Infallible;

    fn add_members(&mut self, members: &MemberSet) -> Result<(), Infallible> {
        self.members.merge(members.clone());
        Ok(())
    }

    fn save(&mut self, ops: &[SignedOp], files: &FilesChange) -> Result<(), Infallible> {
        self.ops.extend_from_slice(ops);
        self.files.apply(files.clone());
        Ok(())
    }
}

/// A device with its own view of the folder.
pub struct Device {
    pub n: u32,
    pub key: DeviceKey,
    pub state: FolderState,
    pub now: i64,
}

impl Device {
    pub fn new(n: u32, members: &MemberSet) -> Self {
        Self {
            n,
            key: key(n),
            state: state(members),
            now: NOON,
        }
    }

    pub fn draft(&self, kind: OpKind, base: &[VersionId]) -> Result<Op, DraftError> {
        let write = local_write(self.n, kind, base.to_vec());
        self.state.draft(self.key.id(), self.now, write)
    }

    /// Writes on top of the versions in `base`.
    pub fn write_on(&mut self, kind: OpKind, base: &[VersionId]) -> SignedOp {
        let signed = self.key.sign(&self.draft(kind, base).unwrap());
        applied(self.state.admit(signed.clone()));
        signed
    }

    /// Writes on top of all that the device knows.
    pub fn write(&mut self, kind: OpKind) -> SignedOp {
        let base = heads(&self.state, &kind);
        self.write_on(kind, &base)
    }

    pub fn take<'a>(&mut self, ops: impl IntoIterator<Item = &'a SignedOp>) {
        for op in ops {
            self.state.admit(op.clone());
        }
    }

    /// The names on disk, each with the text in it.
    pub fn files(&self, texts: &[&str]) -> Vec<(String, String)> {
        let text = |content: Option<Content>| {
            let mut texts = texts
                .iter()
                .filter(|text| Some(self::content(text)) == content);
            texts.next().unwrap_or(&"?").to_string()
        };
        let files = self.state.tree().into_iter().map(|(path, versions)| {
            let version = self.state.version(&versions[0]).unwrap();
            (path.as_str().to_owned(), text(version.content))
        });
        files.collect()
    }
}

pub fn applied(admit: Admit) -> Changes {
    match admit {
        Admit::Applied(changes) => changes,
        other => panic!("{other:?}"),
    }
}
