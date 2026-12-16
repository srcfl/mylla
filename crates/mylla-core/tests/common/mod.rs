//! What the tests of the folder state share.
#![allow(dead_code, reason = "no test uses all of it")]

pub mod dir;

use std::{cell::RefCell, collections::BTreeMap, convert::Infallible, rc::Rc};

use bytes::Bytes;
use mylla_core::{
    chunk::{Content, Part, Walk, split},
    engine::SMALL,
    files::{Files, FilesChange},
    id::{Hash, OpId, VersionId},
    member::{Member, MemberSet, Role},
    merge::MAX_TEXT,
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

/// What a text starts with that stands for a file of more than [`SMALL`] bytes, which is still
/// merged as text. Its bytes are those of [`base`], with each further line of the text put in at a
/// place of its own, so a small change of the text is a small change of the bytes (see [`bytes`]).
pub const LARGE: &str = "large\n";
/// The same for a file that is too large to merge, with a deeper tree.
pub const HUGE: &str = "huge\n";

/// How far apart the lines of a large text are in its bytes.
const STRIDE: usize = 96 * 1024;

/// The bytes that a large text starts from: random, so that chunks fall as they do in real files.
fn base(size: usize) -> Vec<u8> {
    use rand::{Rng, SeedableRng, rngs::ChaCha8Rng};
    let mut bytes = vec![0; size];
    ChaCha8Rng::seed_from_u64(size as u64).fill_bytes(&mut bytes);
    bytes
}

/// The bytes of a file that a text stands for. A text that starts with [`LARGE`] or [`HUGE`] is a
/// large file, as in the description of [`LARGE`]; any other text is its own bytes.
pub fn bytes(text: &str) -> Vec<u8> {
    let size = match text {
        _ if text.starts_with(LARGE) => (SMALL as usize + MAX_TEXT as usize) / 2,
        _ if text.starts_with(HUGE) => 2 * MAX_TEXT as usize,
        _ => return text.as_bytes().to_vec(),
    };
    thread_local!(static BASES: RefCell<BTreeMap<usize, Rc<[u8]>>> = RefCell::default());
    let base = BASES.with_borrow_mut(|bases| {
        bases
            .entry(size)
            .or_insert_with(|| base(size).into())
            .clone()
    });
    let (mut bytes, mut at) = (Vec::with_capacity(size + text.len()), 0);
    for (n, line) in text.lines().skip(1).enumerate() {
        let to = ((n + 1) * STRIDE).min(size);
        bytes.extend_from_slice(&base[at..to]);
        bytes.extend_from_slice(line.as_bytes());
        bytes.push(b'\n');
        at = to;
    }
    bytes.extend_from_slice(&base[at..]);
    bytes
}

/// What the tests know of contents and their blobs, per thread. [`forget`] empties it.
#[derive(Default)]
struct Known {
    contents: BTreeMap<String, Content>,
    /// Every blob of every content: its chunks and the nodes of its tree.
    blobs: BTreeMap<Hash, Bytes>,
    parts: BTreeMap<Content, Rc<[Part]>>,
}

thread_local!(static KNOWN: RefCell<Known> = RefCell::default());

/// Forgets all contents and blobs, so that they take no more memory.
pub fn forget() {
    KNOWN.take();
}

/// The content of a file with this text, as [`bytes`] makes it. Its blobs are known from then on.
pub fn content(text: &str) -> Content {
    if let Some(content) = KNOWN.with_borrow(|known| known.contents.get(text).copied()) {
        return content;
    }
    let mut blobs = Vec::new();
    let sink = |blob: Bytes| {
        blobs.push((Hash::of(&blob), blob));
        Ok::<_, std::io::Error>(())
    };
    let content = split(&bytes(text)[..], false, sink).unwrap();
    KNOWN.with_borrow_mut(|known| {
        known.blobs.extend(blobs);
        known.contents.insert(text.to_owned(), content);
    });
    content
}

/// A blob of a content that [`content`] made.
pub fn blob(id: Hash) -> Bytes {
    KNOWN.with_borrow(|known| known.blobs[&id].clone())
}

/// The blobs of a content, as a walk of its tree comes to them: each node and each chunk.
pub fn parts(content: &Content) -> Rc<[Part]> {
    let content = without_exec(content);
    if let Some(parts) = KNOWN.with_borrow(|known| known.parts.get(&content).cloned()) {
        return parts;
    }
    let (mut walk, mut parts) = (Walk::new(&content).unwrap(), Vec::new());
    while let Some(part) = walk.next_part() {
        if let Part::Node(id) = part {
            walk.enter(blob(id)).unwrap();
        }
        parts.push(part);
    }
    let parts: Rc<[Part]> = parts.into();
    KNOWN.with_borrow_mut(|known| known.parts.insert(content, parts.clone()));
    parts
}

/// What the content store goes by.
pub fn without_exec(content: &Content) -> Content {
    Content {
        exec: false,
        ..*content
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
