//! Splits content into chunks, puts their ids in a tree, and checks it all when it is put back
//! together.
//!
//! Boundaries follow the content (FastCDC), so an insert moves one or two of them and leaves the
//! rest of the file alone. The sizes, the algorithm and its gear table are protocol constants:
//! peers that cut differently share nothing (decision D11).
//!
//! The ids of a file's chunks are the leaves of a tree. A node is a blob of its own: one byte for its
//! level, 0 for the nodes that list chunks, and then at most [`MAX_ENTRIES`] ids of the level below.
//! Where a node ends follows the ids, as chunk boundaries follow the bytes: after an id whose first
//! byte is a multiple of four, once the node has [`MIN_ENTRIES`]. So a changed chunk changes the
//! nodes on its way to the root and seldom one more, and a chunk more or less does not move the
//! nodes after it. The record of a file names the root. Splitting holds one node per level, and a
//! walk not much more, so a file has no size limit but `u64` and the disk.

use std::io::{self, Read};

use bytes::Bytes;
use fastcdc::v2020::StreamCDC;
use serde::{Deserialize, Serialize};

use crate::id::Hash;

/// A file smaller than this is one chunk.
pub const MIN_CHUNK: usize = 16 * 1024;
pub const AVG_CHUNK: usize = 64 * 1024;
pub const MAX_CHUNK: usize = 256 * 1024;

/// The fewest entries in a node that is not the last of its level, and the most in any. About seven
/// on average: small nodes, since a change fetches one per level, and few levels.
pub const MIN_ENTRIES: usize = 4;
pub const MAX_ENTRIES: usize = 32;
/// The longest node.
pub const MAX_NODE: usize = 1 + 32 * MAX_ENTRIES;
/// A node can end after an id whose first byte has none of these bits, one in four.
const ENDS: u8 = 0b11;

/// What a file holds. With its path, which the op carries, this is the file version record of
/// `docs/SPEC.md` §4.1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Content {
    pub size: u64,
    /// The executable bit, the only part of the file mode that syncs.
    pub exec: bool,
    /// The id of the root of the chunk tree, or of no bytes for an empty file.
    pub tree: Hash,
    /// The BLAKE3 hash of the whole file.
    pub root: Hash,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ContentError {
    /// The record itself is wrong, so fetching the tree again does not help.
    #[error("the chunk tree cannot belong to this content")]
    BadTree,
    /// This copy is damaged. Another may be fine.
    #[error("blob {0} does not match its hash")]
    BadBlob(Hash),
    #[error("the chunks do not add up to the file")]
    BadFile,
}

/// One blob of a file: a node of its tree, or a chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Part {
    Node(Hash),
    Chunk(Hash),
}

impl Part {
    pub fn id(self) -> Hash {
        match self {
            Self::Node(id) | Self::Chunk(id) => id,
        }
    }

    /// The most bytes that it can have. Ask a peer for no more.
    pub fn max_len(self) -> u64 {
        match self {
            Self::Node(_) => MAX_NODE as u64,
            Self::Chunk(_) => MAX_CHUNK as u64,
        }
    }
}

impl Content {
    /// Refuses a record that no tree can satisfy. Ops carry records, so every peer checks this.
    pub fn check(&self) -> Result<(), ContentError> {
        match (self.size == 0) == (self.tree == Hash::of(b"")) {
            true => Ok(()),
            false => Err(ContentError::BadTree),
        }
    }

    /// If this file fits in a single chunk, returns the exact 33-byte root node of its chunk tree
    /// (`[0, root...]`), verified against `self.tree`.
    ///
    /// Receivers can fetch `self.root` directly in one round trip and synthesize this node locally
    /// instead of fetching it over the network.
    pub fn single_chunk_node(&self) -> Option<Bytes> {
        if self.size == 0 || self.size > MAX_CHUNK as u64 {
            return None;
        }
        let mut node = [0u8; 33];
        node[1..].copy_from_slice(&self.root.0);
        (Hash::of(&node) == self.tree).then(|| Bytes::copy_from_slice(&node))
    }
}

/// Reads `source` to its end and hands every blob of the file to `sink`: each chunk, in order, and
/// each node of the tree after the ones below it.
pub fn split<E>(
    source: impl Read,
    exec: bool,
    mut sink: impl FnMut(Bytes) -> Result<(), E>,
) -> Result<Content, E>
where
    E: From<io::Error>,
{
    let (mut size, mut root, mut tree) = (0, blake3::Hasher::new(), Builder::default());
    for chunk in StreamCDC::new(Retry(source), MIN_CHUNK, AVG_CHUNK, MAX_CHUNK) {
        let data = chunk.map_err(io::Error::from)?.data;
        size += data.len() as u64;
        root.update(&data);
        let id = Hash::of(&data);
        sink(data.into())?;
        tree.add(0, id, &mut sink)?;
    }
    Ok(Content {
        size,
        exec,
        tree: tree.finish(&mut sink)?,
        root: Hash(root.finalize().into()),
    })
}

/// Tries again when a signal interrupts a read, which `StreamCDC` does not do.
struct Retry<R>(R);

impl<R: Read> Read for Retry<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            match self.0.read(buf) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => return result,
            }
        }
    }
}

/// Builds the tree while the chunks come, with the open node of each level.
#[derive(Default)]
struct Builder {
    /// From the chunks up. A level above the first is there once a node below it is done.
    open: Vec<Vec<Hash>>,
}

impl Builder {
    fn add<E>(
        &mut self,
        level: usize,
        id: Hash,
        sink: &mut impl FnMut(Bytes) -> Result<(), E>,
    ) -> Result<(), E> {
        if self.open.len() == level {
            self.open.push(Vec::new());
        }
        let node = &mut self.open[level];
        node.push(id);
        if node.len() == MAX_ENTRIES || (node.len() >= MIN_ENTRIES && id.0[0] & ENDS == 0) {
            let node = std::mem::take(node);
            let id = done(level, &node, sink)?;
            self.add(level + 1, id, sink)?;
        }
        Ok(())
    }

    /// Ends the last node of every level, and returns the root. That is the node of the lowest level
    /// that has only one.
    fn finish<E>(mut self, sink: &mut impl FnMut(Bytes) -> Result<(), E>) -> Result<Hash, E> {
        let mut level = 0;
        while level < self.open.len() {
            let node = std::mem::take(&mut self.open[level]);
            // No node of the top level is done yet, so this is its only one.
            if level + 1 == self.open.len() {
                return match node[..] {
                    [below] if level > 0 => Ok(below),
                    _ => done(level, &node, sink),
                };
            }
            if !node.is_empty() {
                let id = done(level, &node, sink)?;
                self.add(level + 1, id, sink)?;
            }
            level += 1;
        }
        Ok(Hash::of(b""))
    }
}

/// The level of a node and the ids that it lists, if it has the shape of a node. This follows from
/// its bytes alone, whichever file names it: at level 0 the ids are chunks, above it nodes.
pub fn read_node(node: &[u8]) -> Option<(u8, impl Iterator<Item = Hash> + '_)> {
    let (&level, ids) = node.split_first()?;
    let (ids, rest) = ids.as_chunks::<32>();
    let fits = (1..=MAX_ENTRIES).contains(&ids.len()) && rest.is_empty();
    fits.then(|| (level, ids.iter().map(|id| Hash(*id))))
}

fn done<E>(
    level: usize,
    ids: &[Hash],
    sink: &mut impl FnMut(Bytes) -> Result<(), E>,
) -> Result<Hash, E> {
    // A level holds at most a quarter of the one below, so no file has more than 32.
    let level = level as u8;
    let node: Bytes = std::iter::once(level)
        .chain(ids.iter().flat_map(|id| id.0))
        .collect();
    let id = Hash::of(&node);
    sink(node)?;
    Ok(id)
}

/// Goes through the tree of a file, from the start of the file to its end, and checks each node
/// before it uses it. It holds one node per level, never the whole tree, and the id of each node
/// that it went past until it comes back to them.
///
/// [`next_part`](Self::next_part) names the next node that it needs, or the next chunk. The caller
/// hands it that node with [`enter`](Self::enter), or goes on without it and what is below it with
/// [`skip`](Self::skip). A tree can name the same node any number of times, so the caller limits how
/// often it skips before it [`resume`](Self::resume)s (decision D13). With at most `n` skips each
/// time, the walk holds at most about `n` ids per level.
pub struct Walk {
    /// What is left to go through, the next last.
    todo: Vec<Todo>,
    /// The nodes that were skipped, in order, until [`resume`](Self::resume).
    skipped: Vec<(Hash, Option<u8>)>,
    /// How many more chunks and entries of nodes a file of this size can have, and the highest level
    /// of its root. A tree that has more is not the file's (decision D13).
    chunks: u64,
    entries: u64,
    top: u8,
}

enum Todo {
    /// A node that is needed next, with its level. That of the root is not known.
    Node(Hash, Option<u8>),
    /// A node that is here, from its entry `next` on.
    Entries { node: Bytes, next: usize },
}

impl Walk {
    pub fn new(content: &Content) -> Result<Self, ContentError> {
        content.check()?;
        let chunks = content.size.div_ceil(MIN_CHUNK as u64);
        // As many nodes as there can be when all but the last of each level have the fewest entries.
        let (mut top, mut count, mut entries) = (0, chunks, chunks);
        while count > 1 {
            let nodes = (count - 1) / MIN_ENTRIES as u64 + 1;
            if nodes == 1 {
                break;
            }
            (top, count, entries) = (top + 1, nodes, entries + nodes);
        }
        let todo = match content.size {
            0 => Vec::new(),
            _ => vec![Todo::Node(content.tree, None)],
        };
        Ok(Self {
            todo,
            skipped: Vec::new(),
            chunks,
            entries,
            top,
        })
    }

    /// The next node that the walk needs, or else the next chunk of the file. `None` at the end.
    pub fn next_part(&mut self) -> Option<Part> {
        loop {
            let (node, next) = match self.todo.last_mut()? {
                Todo::Node(id, _) => return Some(Part::Node(*id)),
                Todo::Entries { node, next } => (node, next),
            };
            let Some(&id) = node.get(1 + 32 * *next..).and_then(<[u8]>::first_chunk) else {
                self.todo.pop();
                continue;
            };
            *next += 1;
            match node[0].checked_sub(1) {
                None => return Some(Part::Chunk(Hash(id))),
                Some(below) => self.todo.push(Todo::Node(Hash(id), Some(below))),
            }
        }
    }

    /// Takes the node that [`next_part`](Self::next_part) asked for, and checks it.
    ///
    /// A node that does not match its id can be tried again, or skipped. One that matches and does
    /// not fit is the record's fault, and the walk is of no more use.
    pub fn enter(&mut self, node: Bytes) -> Result<(), ContentError> {
        let Some(&Todo::Node(id, level)) = self.todo.last() else {
            panic!("`next_part` asked for no node");
        };
        if Hash::of(&node) != id {
            return Err(ContentError::BadBlob(id));
        }
        let count = (node.len().saturating_sub(1) / 32) as u64;
        let fits = read_node(&node).is_some()
            && level.map_or(node[0] <= self.top, |level| node[0] == level);
        let chunks = match node.first() {
            Some(0) => count,
            _ => 0,
        };
        match (
            fits,
            self.entries.checked_sub(count),
            self.chunks.checked_sub(chunks),
        ) {
            (true, Some(entries), Some(chunks)) => {
                (self.entries, self.chunks) = (entries, chunks);
                *self.todo.last_mut().expect("it is a node") = Todo::Entries { node, next: 0 };
                Ok(())
            }
            _ => Err(ContentError::BadTree),
        }
    }

    /// Goes on without the node that [`next_part`](Self::next_part) asked for, and without what is
    /// below it.
    pub fn skip(&mut self) {
        match self.todo.pop() {
            Some(Todo::Node(id, level)) => self.skipped.push((id, level)),
            _ => panic!("`next_part` asked for no node"),
        }
    }

    /// Goes on without the node that [`next_part`](Self::next_part) asked for, and without what is
    /// below it, for good: unlike [`skip`](Self::skip), it does not come back to it.
    pub fn leave(&mut self) {
        match self.todo.pop() {
            Some(Todo::Node(..)) => {}
            _ => panic!("`next_part` asked for no node"),
        }
    }

    /// Goes through the nodes that were skipped first, once they are here.
    pub fn resume(&mut self) {
        let skipped = std::mem::take(&mut self.skipped).into_iter().rev();
        self.todo
            .extend(skipped.map(|(id, level)| Todo::Node(id, level)));
    }
}

/// Checks a file while it is put back together, before each chunk is used.
pub struct Verifier {
    content: Content,
    size: u64,
    root: blake3::Hasher,
}

impl Verifier {
    pub fn new(content: &Content) -> Self {
        Self {
            content: *content,
            size: 0,
            root: blake3::Hasher::new(),
        }
    }

    /// Checks the next chunk. Use `data` only if this returns `Ok`.
    ///
    /// Each chunk but the last has at least [`MIN_CHUNK`] bytes, as [`split`] cuts them, and none is
    /// empty. So whoever reads the start of a file reads no more chunks than its bytes need, however
    /// many the tree names (decision D13).
    pub fn chunk(&mut self, id: Hash, data: &[u8]) -> Result<(), ContentError> {
        if Hash::of(data) != id {
            return Err(ContentError::BadBlob(id));
        }
        self.size += data.len() as u64;
        let is_short = data.len() < MIN_CHUNK && self.size < self.content.size;
        if data.is_empty() || is_short || self.size > self.content.size {
            return Err(ContentError::BadFile);
        }
        self.root.update(data);
        Ok(())
    }

    /// Checks the file as a whole. Until this returns `Ok`, what was written is not the file.
    pub fn finish(self) -> Result<(), ContentError> {
        let root = Hash(self.root.finalize().into());
        if self.size != self.content.size || root != self.content.root {
            return Err(ContentError::BadFile);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use proptest::prelude::*;

    use super::*;

    type Error = Box<dyn std::error::Error>;
    /// A store in memory: each blob under its id.
    type Blobs = BTreeMap<Hash, Bytes>;

    /// Endless data that looks random and is the same every time.
    fn noise(seed: &str) -> blake3::OutputReader {
        blake3::Hasher::new().update(seed.as_bytes()).finalize_xof()
    }

    fn bytes(seed: &str, len: usize) -> Vec<u8> {
        let mut data = vec![0; len];
        noise(seed).fill(&mut data);
        data
    }

    fn cut(source: impl Read) -> (Content, Blobs) {
        let mut blobs = Blobs::new();
        let content = split(source, false, |blob| {
            blobs.insert(Hash::of(&blob), blob);
            Ok::<_, Error>(())
        })
        .unwrap();
        (content, blobs)
    }

    /// Every part of the file, in the order of a walk.
    fn parts(content: &Content, blobs: &Blobs) -> Result<Vec<Part>, ContentError> {
        let (mut walk, mut parts) = (Walk::new(content)?, Vec::new());
        while let Some(part) = walk.next_part() {
            if let Part::Node(id) = part {
                walk.enter(blobs[&id].clone())?;
            }
            parts.push(part);
        }
        Ok(parts)
    }

    fn chunks(content: &Content, blobs: &Blobs) -> Vec<Hash> {
        let parts = parts(content, blobs).unwrap().into_iter();
        let chunks = parts.filter_map(|part| match part {
            Part::Chunk(id) => Some(id),
            Part::Node(_) => None,
        });
        chunks.collect()
    }

    fn join(content: &Content, blobs: &Blobs) -> Result<Vec<u8>, ContentError> {
        let (mut walk, mut verifier, mut file) =
            (Walk::new(content)?, Verifier::new(content), Vec::new());
        while let Some(part) = walk.next_part() {
            let blob = blobs[&part.id()].clone();
            match part {
                Part::Node(_) => walk.enter(blob)?,
                Part::Chunk(id) => {
                    verifier.chunk(id, &blob)?;
                    file.extend_from_slice(&blob);
                }
            }
        }
        verifier.finish()?;
        Ok(file)
    }

    /// The tree over these chunk ids, as `split` makes it, and its nodes.
    fn tree(ids: impl IntoIterator<Item = Hash>) -> (Hash, Blobs) {
        let (mut builder, mut blobs) = (Builder::default(), Blobs::new());
        let mut sink = |node: Bytes| {
            assert!(node.len() <= MAX_NODE);
            blobs.insert(Hash::of(&node), node);
            Ok::<_, Error>(())
        };
        for id in ids {
            builder.add(0, id, &mut sink).unwrap();
            // Writing never holds the whole tree: one node per level.
            assert!(builder.open.iter().all(|node| node.len() < MAX_ENTRIES));
        }
        (builder.finish(&mut sink).unwrap(), blobs)
    }

    fn node(level: u8, ids: &[Hash]) -> Bytes {
        std::iter::once(level)
            .chain(ids.iter().flat_map(|id| id.0))
            .collect()
    }

    fn fake(count: u64) -> impl Iterator<Item = Hash> {
        (0..count).map(|i| Hash::of(&i.to_le_bytes()))
    }

    #[test]
    fn roundtrip() {
        for len in [
            0,
            1,
            MIN_CHUNK - 1,
            MIN_CHUNK,
            MIN_CHUNK + 1,
            MAX_CHUNK,
            3_000_001,
            30_000_000,
        ] {
            let data = bytes("roundtrip", len);
            let (content, blobs) = cut(&data[..]);
            assert_eq!(content.size, len as u64);
            assert_eq!(content.root, Hash::of(&data));
            assert_eq!(join(&content, &blobs), Ok(data));
        }
    }

    #[test]
    fn small_files_are_one_chunk() {
        let parts = |len| {
            let (content, blobs) = cut(&bytes("small", len)[..]);
            parts(&content, &blobs).unwrap()
        };
        assert_eq!(parts(0), []);
        let one = parts(1);
        assert!(
            matches!(one[..], [Part::Node(_), Part::Chunk(_)]),
            "{one:?}"
        );
        assert_eq!(parts(MIN_CHUNK - 1).len(), 2);
    }

    /// Target T2 in docs/PLAN.md: what another device that has the file fetches after an edit.
    #[test]
    fn one_byte_more_in_100_mb_changes_one_or_two_chunks_and_a_few_nodes() {
        const SIZE: u64 = 100_000_000;
        fn insert(at: u64, more: impl Read) -> impl Read {
            let mut rest = noise("large");
            rest.set_position(at);
            noise("large")
                .take(at)
                .chain(more)
                .chain(rest.take(SIZE - at))
        }
        let (before, had) = cut(noise("large").take(SIZE));
        let count = chunks(&before, &had).len();
        assert!((1_000..2_000).contains(&count), "{count} chunks");

        let mut edits = Vec::new();
        for at in [0, 1, SIZE / 3, SIZE / 2, SIZE - 1, SIZE] {
            edits.push((cut(insert(at, &b"x"[..])), 1..=2));
        }
        // Whole chunks more do not move the nodes after them.
        for at in [SIZE / 3, SIZE / 2] {
            edits.push((cut(insert(at, noise("new").take(300_000))), 4..=10));
        }
        for ((after, blobs), new_chunks) in edits {
            let parts = parts(&after, &blobs).unwrap();
            let new: BTreeSet<_> = parts
                .iter()
                .filter(|p| !had.contains_key(&p.id()))
                .collect();
            let new_nodes = new.iter().filter(|part| matches!(part, Part::Node(_)));
            let bytes: usize = new_nodes.map(|part| blobs[&part.id()].len()).sum();
            let chunks = new.iter().filter(|part| matches!(part, Part::Chunk(_)));
            let chunks = chunks.count();
            println!("{chunks} new chunks and {bytes} bytes of new nodes");
            assert!(new_chunks.contains(&chunks), "{chunks} new chunks");
            assert!(bytes < 2 * 1024, "{bytes} bytes of new nodes");
        }
    }

    /// Peers must cut and build at the same places. If this test fails, the protocol has changed.
    #[test]
    fn boundaries_are_fixed() {
        let (content, blobs) = cut(noise("golden").take(1_000_000));
        let lengths: Vec<_> = chunks(&content, &blobs)
            .iter()
            .map(|id| blobs[id].len())
            .collect();
        let expected = [
            71791, 89804, 36896, 71775, 95052, 38007, 117681, 73470, 72823, 83293, 65149, 130731,
            53528,
        ];
        assert_eq!(lengths, expected);
        assert_eq!(
            content.tree.to_string(),
            "108ea2edb7e41ebc383ed4e1deba125a89af7f85d7f7c1789154ab39a65bef30"
        );
        // Three levels.
        let (content, blobs) = cut(noise("golden").take(20_000_000));
        assert_eq!(blobs[&content.tree][0], 2);
        assert_eq!(
            content.tree.to_string(),
            "5a7fae90e66bcd1e76890c1985815b0ac161dec8efd688150ae3a23b8e3d587b"
        );
    }

    /// Ops carry this record, so its encoding is part of the protocol too.
    #[test]
    fn record_encoding_is_fixed() {
        let content = Content {
            size: 300,
            exec: true,
            tree: Hash([0xaa; 32]),
            root: Hash([0xbb; 32]),
        };
        let bytes = postcard::to_stdvec(&content).unwrap();
        assert_eq!(
            bytes,
            [&[0xac, 0x02, 1][..], &[0xaa; 32], &[0xbb; 32]].concat()
        );
        assert_eq!(postcard::from_bytes::<Content>(&bytes), Ok(content));
    }

    #[test]
    fn short_reads_do_not_move_boundaries() {
        struct Trickle<R>(R);
        impl<R: Read> Read for Trickle<R> {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let len = buf.len().min(1_000);
                self.0.read(&mut buf[..len])
            }
        }
        let source = || noise("trickle").take(1_000_000);
        assert_eq!(cut(Trickle(source())).0, cut(source()).0);
    }

    /// A signal may interrupt any read. The `Read` contract is to try again.
    #[test]
    fn interrupted_reads_are_retried() {
        struct Interrupted<R>(R, bool);
        impl<R: Read> Read for Interrupted<R> {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                self.1 = !self.1;
                match self.1 {
                    true => Err(io::ErrorKind::Interrupted.into()),
                    false => self.0.read(buf),
                }
            }
        }
        let source = || noise("signal").take(1_000_000);
        assert_eq!(cut(Interrupted(source(), false)).0, cut(source()).0);
    }

    #[test]
    fn a_read_error_or_a_full_sink_gives_no_content() {
        struct Broken;
        impl Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("disk on fire"))
            }
        }
        let source = noise("broken").take(1_000_000).chain(Broken);
        let error = split(source, false, |_| Ok::<_, Error>(())).unwrap_err();
        assert_eq!(error.to_string(), "disk on fire");

        let error = split(noise("full").take(10), false, |_| Err(Error::from("full")));
        assert_eq!(error.unwrap_err().to_string(), "full");
    }

    #[test]
    fn refuses_corrupt_chunks() {
        let (content, mut blobs) = cut(noise("corrupt").take(1_000_000));
        let id = chunks(&content, &blobs)[3];
        let mut bad = blobs[&id].to_vec();
        bad[17] ^= 1;
        blobs.insert(id, bad.into());
        assert_eq!(join(&content, &blobs), Err(ContentError::BadBlob(id)));
    }

    /// Damaged, or a mistake by whoever sent it. Another copy may be fine.
    #[test]
    fn refuses_a_damaged_node() {
        let (content, mut blobs) = cut(noise("node").take(3_000_000));
        let mut nodes = parts(&content, &blobs).unwrap().into_iter();
        let ids: Vec<_> = nodes
            .by_ref()
            .filter(|part| matches!(part, Part::Node(_)))
            .collect();
        assert!(ids.len() > 2, "{ids:?}");
        for part in ids {
            let id = part.id();
            let good = blobs[&id].clone();
            blobs.insert(id, good.slice(1..));
            assert_eq!(join(&content, &blobs), Err(ContentError::BadBlob(id)));
            blobs.insert(id, good);
        }
        assert!(join(&content, &blobs).is_ok());
    }

    /// The hash is right, but the tree can never be the file's. No other copy will help.
    #[test]
    fn refuses_a_tree_for_something_else() {
        let ids: Vec<_> = fake(3).collect();
        let size = 3 * MIN_CHUNK as u64;
        let refused = |root: Bytes, size: u64| {
            let mut blobs = Blobs::new();
            let content = Content {
                size,
                exec: false,
                tree: Hash::of(&root),
                root: Hash::of(b"file"),
            };
            blobs.insert(content.tree, root);
            parts(&content, &blobs).map(|_| ())
        };
        assert_eq!(refused(node(0, &ids), size), Ok(()));
        let bad = [
            // No ids, or part of one.
            (node(0, &[]), size),
            (node(0, &ids).slice(..64), size),
            (Bytes::from_static(b""), size),
            // More than a node can hold.
            (
                node(0, &fake(MAX_ENTRIES as u64 + 1).collect::<Vec<_>>()),
                u64::MAX,
            ),
            // More chunks than the file can have.
            (node(0, &ids), 2 * MIN_CHUNK as u64),
            // A level that no file of this size has.
            (node(1, &ids), size),
        ];
        for (root, size) in bad {
            assert_eq!(refused(root, size), Err(ContentError::BadTree), "{size}");
        }

        // Below a node, the level is one less.
        let leaf = node(0, &ids);
        let content = Content {
            size: 100 * MIN_CHUNK as u64,
            exec: false,
            tree: Hash::of(b"file"),
            root: Hash::of(b"file"),
        };
        for (level, expected) in [(1, Ok(())), (2, Err(ContentError::BadTree))] {
            let root = node(level, &[Hash::of(&leaf)]);
            let blobs = Blobs::from([
                (Hash::of(&leaf), leaf.clone()),
                (Hash::of(&root), root.clone()),
            ]);
            let content = Content {
                tree: Hash::of(&root),
                ..content
            };
            assert_eq!(parts(&content, &blobs).map(|_| ()), expected, "{level}");
        }

        // An empty file has no tree, and any other file has one.
        for (size, tree) in [(0, Hash::of(&node(0, &ids))), (1, Hash::of(b""))] {
            let content = Content {
                size,
                tree,
                ..content
            };
            assert_eq!(content.check(), Err(ContentError::BadTree));
            assert!(Walk::new(&content).is_err());
        }
    }

    /// Every chunk is genuine, but together they are not the file that the record promises.
    #[test]
    fn refuses_genuine_chunks_that_are_not_the_file() {
        let (content, mut blobs) = cut(noise("file").take(1_000_000));
        let refused = Err(ContentError::BadFile);

        let mut ids = chunks(&content, &blobs);
        ids.swap(0, 1);
        let (tree, nodes) = tree(ids);
        blobs.extend(nodes);
        let swapped = Content { tree, ..content };
        assert_eq!(join(&swapped, &blobs), refused);

        for size in [content.size - 1, content.size + 1] {
            let content = Content { size, ..swapped };
            assert_eq!(join(&content, &blobs), refused);
        }
    }

    /// `split` cuts no empty chunk, and no short one but the last. A tree that names such chunks,
    /// as a writer can make one, is not the file. Otherwise a tree of a few nodes over the empty
    /// blob, which every store has, would keep whoever reads the start of the file going for good,
    /// and with any number of short chunks it would read far more chunks than bytes (D13).
    #[test]
    fn refuses_empty_chunks_and_short_ones_before_the_end() {
        let refused = Err(ContentError::BadFile);
        let (empty, mut blobs) = (Hash::of(b""), Blobs::new());
        blobs.insert(empty, Bytes::new());
        let mut below = empty;
        for level in 0..=6 {
            let node = node(level, &[below; 32]);
            below = Hash::of(&node);
            blobs.insert(below, node);
        }
        let content = Content {
            size: u64::MAX,
            exec: false,
            tree: below,
            root: Hash::of(b"file"),
        };
        assert_eq!(join(&content, &blobs), refused);

        // An empty chunk after the last byte.
        let (content, mut blobs) = cut(noise("whole").take(1_000_000));
        assert!(join(&content, &blobs).is_ok());
        let (root, nodes) = tree(chunks(&content, &blobs).into_iter().chain([empty]));
        blobs.extend(nodes);
        blobs.insert(empty, Bytes::new());
        let content = Content {
            tree: root,
            ..content
        };
        assert_eq!(join(&content, &blobs), refused);

        // A short chunk before the last, for a size that has room for two.
        let (first, second) = (bytes("first", 100), bytes("second", MIN_CHUNK));
        let ids = [&first, &second].map(|chunk| Hash::of(chunk));
        let (root, nodes) = tree(ids);
        blobs.extend(nodes);
        blobs.extend(
            ids.into_iter()
                .zip([&first, &second].map(|c| c.clone().into())),
        );
        let content = Content {
            size: (MIN_CHUNK + 100) as u64,
            exec: false,
            tree: root,
            root: Hash::of(&[first, second].concat()),
        };
        assert_eq!(join(&content, &blobs), refused);
    }

    /// No size limit: a file of more than 64 GiB, which v0 refused before it had a tree.
    #[test]
    fn a_tree_over_a_million_chunks_is_walked_one_node_per_level_at_a_time() {
        const COUNT: u64 = 1_100_000;
        let (tree, blobs) = tree(fake(COUNT));
        let content = Content {
            size: COUNT * AVG_CHUNK as u64,
            exec: false,
            tree,
            root: Hash::of(b"file"),
        };
        assert!(content.size > 64 << 30);
        let (mut walk, mut expected, mut levels) = (Walk::new(&content).unwrap(), fake(COUNT), 0);
        while let Some(part) = walk.next_part() {
            levels = levels.max(walk.todo.len());
            match part {
                Part::Node(id) => walk.enter(blobs[&id].clone()).unwrap(),
                Part::Chunk(id) => assert_eq!(Some(id), expected.next()),
            }
        }
        assert_eq!(expected.next(), None);
        // A node of each level, and the next one.
        println!("{levels} at most");
        assert!(levels <= 10, "{levels} at most");
        let size = blobs.values().map(Bytes::len).sum::<usize>() as u64;
        assert!(size < COUNT * 40, "{size} bytes of nodes");

        // A file of any size can be walked.
        let content = Content {
            size: u64::MAX,
            ..content
        };
        assert!(Walk::new(&content).is_ok());
    }

    /// Fetching goes on past a node that is not here, and comes back to it once it is.
    #[test]
    fn a_walk_comes_back_to_what_it_skipped() {
        let (content, blobs) = cut(noise("skip").take(5_000_000));
        let all = parts(&content, &blobs).unwrap();
        let mut walk = Walk::new(&content).unwrap();
        let (mut parts, mut here, mut rounds) = (Vec::new(), BTreeSet::new(), 0);
        loop {
            let mut skipped = Vec::new();
            while let Some(part) = walk.next_part() {
                match part {
                    Part::Node(id) if here.contains(&id) => walk.enter(blobs[&id].clone()).unwrap(),
                    Part::Node(id) => {
                        walk.skip();
                        skipped.push(id);
                    }
                    Part::Chunk(_) => parts.push(part),
                }
            }
            if skipped.is_empty() {
                break;
            }
            here.extend(skipped);
            walk.resume();
            rounds += 1;
        }
        let chunks: Vec<_> = all
            .into_iter()
            .filter(|p| matches!(p, Part::Chunk(_)))
            .collect();
        assert_eq!(parts, chunks);
        // One round for each level.
        assert!((2..=4).contains(&rounds), "{rounds} rounds");
    }

    /// A tree that names one node 32 times on every level, as a writer could make it. Skipping a
    /// window of places at a time, a walk holds about a window per level, and never the 32^n places
    /// of a level.
    #[test]
    fn a_walk_past_a_node_named_many_times_holds_a_window_per_level() {
        const WINDOW: usize = 64;
        const LEVELS: u8 = 6;
        let (mut blobs, mut below) = (Blobs::new(), Hash::of(b"chunk"));
        for level in 0..=LEVELS {
            let node = node(level, &[below; 32]);
            below = Hash::of(&node);
            blobs.insert(below, node);
        }
        let content = Content {
            size: u64::MAX,
            exec: false,
            tree: below,
            root: Hash::of(b"file"),
        };
        let (mut walk, mut here, mut most) = (Walk::new(&content).unwrap(), BTreeSet::new(), 0);
        for _ in 0..=LEVELS {
            let (mut skips, mut missing) = (0, BTreeSet::new());
            while skips < WINDOW
                && let Some(Part::Node(id)) = walk.next_part()
            {
                match here.contains(&id) {
                    true => walk.enter(blobs[&id].clone()).unwrap(),
                    false => {
                        walk.skip();
                        skips += 1;
                        missing.insert(id);
                    }
                }
            }
            assert_eq!(missing.len(), 1);
            here.extend(missing);
            walk.resume();
            most = most.max(walk.todo.len());
        }
        assert!(most <= (WINDOW + 2) * LEVELS as usize, "{most}");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn chunks_keep_their_limits(
            len in 0..2_000_000usize,
            // From all zeros, which never gives a boundary, to noise.
            mask in prop::sample::select(vec![0x00, 0x01, 0x0f, 0xff]),
        ) {
            let mut data = bytes("limits", len);
            data.iter_mut().for_each(|byte| *byte &= mask);
            let (content, blobs) = cut(&data[..]);
            let ids = chunks(&content, &blobs);
            let chunks: Vec<_> = ids.iter().map(|id| &blobs[id]).collect();
            if let Some((last, others)) = chunks.split_last() {
                prop_assert!((1..=MAX_CHUNK).contains(&last.len()));
                prop_assert!(others.iter().all(|c| (MIN_CHUNK..=MAX_CHUNK).contains(&c.len())));
            }
            prop_assert_eq!(join(&content, &blobs), Ok(data));
        }

        /// The same ids in a row, as in a file of zeros, end every node or none.
        #[test]
        fn trees_keep_their_limits(
            count in 1..3_000u64,
            same in prop::sample::select(vec![None, Some(0u8), Some(1)]),
        ) {
            let ids: Vec<_> = match same {
                None => fake(count).collect(),
                Some(first) => vec![Hash([first; 32]); count as usize],
            };
            let (tree, blobs) = tree(ids.iter().copied());
            let content = Content {
                size: count * MIN_CHUNK as u64,
                exec: false,
                tree,
                root: Hash::of(b"file"),
            };
            let parts = parts(&content, &blobs).unwrap();
            let walked: Vec<_> = parts.iter().filter_map(|part| match part {
                Part::Chunk(id) => Some(*id),
                Part::Node(_) => None,
            }).collect();
            prop_assert_eq!(walked, ids);
            // Each node but the last of its level has at least the fewest entries.
            let mut levels = BTreeMap::<u8, Vec<usize>>::new();
            for part in parts.iter().filter(|part| matches!(part, Part::Node(_))) {
                let node = &blobs[&part.id()];
                levels.entry(node[0]).or_default().push((node.len() - 1) / 32);
            }
            for counts in levels.values() {
                let (_, others) = counts.split_last().unwrap();
                prop_assert!(others.iter().all(|n| (MIN_ENTRIES..=MAX_ENTRIES).contains(n)));
            }
            // Only the root is alone on its level.
            let top = levels.last_key_value().unwrap().1.len();
            prop_assert_eq!(top, 1);
            prop_assert!(levels.values().rev().skip(1).all(|nodes| nodes.len() > 1));
        }
    }
}
