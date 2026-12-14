//! Splits content into chunks, and checks it when it is put back together.
//!
//! Boundaries follow the content (FastCDC), so an insert moves one or two of them and leaves the
//! rest of the file alone. The sizes, the algorithm and its gear table are protocol constants:
//! peers that cut differently share nothing (decision D11).

use std::io::{self, Read};

use bytes::Bytes;
use fastcdc::v2020::StreamCDC;
use serde::{Deserialize, Serialize};

use crate::id::Hash;

/// A file smaller than this is one chunk.
pub const MIN_CHUNK: usize = 16 * 1024;
pub const AVG_CHUNK: usize = 64 * 1024;
pub const MAX_CHUNK: usize = 256 * 1024;
/// The largest file we take. It bounds the chunk list of a file, which is held in memory, to
/// 128 MiB.
pub const MAX_FILE: u64 = 64 * 1024 * 1024 * 1024;

/// What a file holds. With its path, which the op carries, this is the file version record of
/// `docs/SPEC.md` §4.1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Content {
    pub size: u64,
    /// The executable bit, the only part of the file mode that syncs.
    pub exec: bool,
    /// The id of the chunk list.
    pub chunks: Hash,
    /// The BLAKE3 hash of the whole file.
    pub root: Hash,
}

/// The ids of a file's chunks, in order. An empty file has none.
///
/// Encoded, it is an iroh-blobs `HashSeq`: 32 bytes for each id and nothing else.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkList(Vec<Hash>);

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ContentError {
    #[error("the file is larger than {MAX_FILE} bytes")]
    FileTooLarge,
    /// The record itself is wrong, so fetching the list again does not help.
    #[error("the chunk list cannot belong to this content")]
    BadChunkList,
    /// This copy is damaged. Another may be fine.
    #[error("blob {0} does not match its hash")]
    BadBlob(Hash),
    #[error("the chunks do not add up to the file")]
    BadFile,
}

/// Reads `source` to its end and hands every chunk to `sink`, in order.
///
/// A file over [`MAX_FILE`] is refused only when the limit is reached. If its size is known, check
/// that first.
pub fn split<E>(
    source: impl Read,
    exec: bool,
    sink: impl FnMut(Bytes) -> Result<(), E>,
) -> Result<(Content, ChunkList), E>
where
    E: From<io::Error> + From<ContentError>,
{
    split_up_to(MAX_FILE, source, exec, sink)
}

fn split_up_to<E>(
    limit: u64,
    source: impl Read,
    exec: bool,
    mut sink: impl FnMut(Bytes) -> Result<(), E>,
) -> Result<(Content, ChunkList), E>
where
    E: From<io::Error> + From<ContentError>,
{
    let (mut size, mut root, mut ids) = (0, blake3::Hasher::new(), Vec::new());
    for chunk in StreamCDC::new(Retry(source), MIN_CHUNK, AVG_CHUNK, MAX_CHUNK) {
        let data = chunk.map_err(io::Error::from)?.data;
        size += data.len() as u64;
        if size > limit {
            return Err(ContentError::FileTooLarge.into());
        }
        root.update(&data);
        ids.push(Hash::of(&data));
        sink(data.into())?;
    }
    let list = ChunkList(ids);
    let chunks = Hash::of(&list.encode());
    Ok((
        Content {
            size,
            exec,
            chunks,
            root: Hash(root.finalize().into()),
        },
        list,
    ))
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

impl ChunkList {
    /// The longest encoded list that a file of this size can have. Ask before fetching one, since
    /// this also refuses records that no list can satisfy.
    pub fn max_len(content: &Content) -> Result<usize, ContentError> {
        if content.size > MAX_FILE {
            return Err(ContentError::FileTooLarge);
        }
        if content.size == 0 && content.chunks != Hash::of(b"") {
            return Err(ContentError::BadChunkList);
        }
        Ok(content.size.div_ceil(MIN_CHUNK as u64) as usize * 32)
    }

    pub fn encode(&self) -> Bytes {
        self.0.iter().flat_map(|id| id.0).collect()
    }

    /// Reads the list that `content` names.
    pub fn decode(content: &Content, bytes: &[u8]) -> Result<Self, ContentError> {
        let max = Self::max_len(content)?;
        if Hash::of(bytes) != content.chunks {
            return Err(ContentError::BadBlob(content.chunks));
        }
        let (ids, rest) = bytes.as_chunks::<32>();
        if bytes.len() > max || !rest.is_empty() {
            return Err(ContentError::BadChunkList);
        }
        Ok(Self(ids.iter().copied().map(Hash).collect()))
    }

    pub fn ids(&self) -> &[Hash] {
        &self.0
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
    pub fn chunk(&mut self, id: Hash, data: &[u8]) -> Result<(), ContentError> {
        if Hash::of(data) != id {
            return Err(ContentError::BadBlob(id));
        }
        self.size += data.len() as u64;
        if self.size > self.content.size {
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
    use std::collections::BTreeSet;

    use proptest::prelude::*;

    use super::*;

    type Error = Box<dyn std::error::Error>;

    /// Endless data that looks random and is the same every time.
    fn noise(seed: &str) -> blake3::OutputReader {
        blake3::Hasher::new().update(seed.as_bytes()).finalize_xof()
    }

    fn bytes(seed: &str, len: usize) -> Vec<u8> {
        let mut data = vec![0; len];
        noise(seed).fill(&mut data);
        data
    }

    fn cut(source: impl Read) -> (Content, ChunkList, Vec<Bytes>) {
        let mut chunks = Vec::new();
        let (content, list) = split(source, false, |data| {
            chunks.push(data);
            Ok::<_, Error>(())
        })
        .unwrap();
        (content, list, chunks)
    }

    fn join(content: &Content, list: &[u8], chunks: &[Bytes]) -> Result<Vec<u8>, ContentError> {
        let list = ChunkList::decode(content, list)?;
        let mut verifier = Verifier::new(content);
        let mut file = Vec::new();
        for (id, data) in list.ids().iter().zip(chunks) {
            verifier.chunk(*id, data)?;
            file.extend_from_slice(data);
        }
        verifier.finish()?;
        Ok(file)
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
        ] {
            let data = bytes("roundtrip", len);
            let (content, list, chunks) = cut(&data[..]);
            assert_eq!(content.size, len as u64);
            assert_eq!(content.root, Hash::of(&data));
            assert_eq!(join(&content, &list.encode(), &chunks), Ok(data));
        }
    }

    #[test]
    fn small_files_are_one_chunk() {
        let count = |len| cut(&bytes("small", len)[..]).1.ids().len();
        assert_eq!(count(0), 0);
        assert_eq!(count(1), 1);
        assert_eq!(count(MIN_CHUNK - 1), 1);
    }

    /// Target T2 in docs/PLAN.md.
    #[test]
    fn one_byte_more_in_100_mb_changes_at_most_two_chunks() {
        const SIZE: u64 = 100_000_000;
        let ids = |source: &mut dyn Read| cut(source).1.ids().to_vec();

        let before = ids(&mut noise("large").take(SIZE));
        let before_set: BTreeSet<_> = before.iter().collect();
        assert!(
            (1_000..2_000).contains(&before.len()),
            "{} chunks",
            before.len()
        );

        for at in [0, 1, SIZE / 3, SIZE / 2, SIZE - 1, SIZE] {
            let mut rest = noise("large");
            rest.set_position(at);
            let mut edited = noise("large")
                .take(at)
                .chain(&b"x"[..])
                .chain(rest.take(SIZE - at));
            let after = ids(&mut edited);
            let new = after.iter().filter(|id| !before_set.contains(id)).count();
            assert!(
                (1..=2).contains(&new),
                "{new} new chunks after an insert at {at}"
            );
        }
    }

    /// Peers must cut at the same places. If this test fails, the protocol has changed.
    #[test]
    fn boundaries_are_fixed() {
        let (content, _, chunks) = cut(noise("golden").take(1_000_000));
        let lengths: Vec<_> = chunks.iter().map(Bytes::len).collect();
        let expected = [
            71791, 89804, 36896, 71775, 95052, 38007, 117681, 73470, 72823, 83293, 65149, 130731,
            53528,
        ];
        assert_eq!(lengths, expected);
        assert_eq!(
            content.chunks.to_string(),
            "f05502147ff99692c68d8e55fa4fa9c540f2235469d1c1ca6d452b65179d021e"
        );
    }

    /// Ops carry this record, so its encoding is part of the protocol too.
    #[test]
    fn record_encoding_is_fixed() {
        let content = Content {
            size: 300,
            exec: true,
            chunks: Hash([0xaa; 32]),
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
        let (content, list, mut chunks) = cut(noise("corrupt").take(1_000_000));
        let mut bad = chunks[3].to_vec();
        bad[17] ^= 1;
        chunks[3] = bad.into();
        let expected = Err(ContentError::BadBlob(list.ids()[3]));
        assert_eq!(join(&content, &list.encode(), &chunks), expected);
    }

    #[test]
    fn refuses_a_chunk_list_for_something_else() {
        let (content, list, _) = cut(noise("list").take(1_000_000));
        let list = list.encode();

        // Damaged, or a mistake by whoever sent it. Another copy may be fine.
        assert_eq!(
            ChunkList::decode(&content, &list[32..]),
            Err(ContentError::BadBlob(content.chunks))
        );
        // The hash is right, but the length can never be. No other copy will help.
        for (size, bytes) in [(1_000_000, &list[1..]), (1, &list[..]), (0, &list[..])] {
            let content = Content {
                size,
                chunks: Hash::of(bytes),
                ..content
            };
            let refused = ChunkList::decode(&content, bytes);
            assert_eq!(refused, Err(ContentError::BadChunkList), "size {size}");
        }
    }

    /// Every chunk is genuine, but together they are not the file that the record promises.
    #[test]
    fn refuses_genuine_chunks_that_are_not_the_file() {
        let (content, list, mut chunks) = cut(noise("file").take(1_000_000));
        let refused = Err(ContentError::BadFile);

        let mut ids = list.ids().to_vec();
        ids.swap(0, 1);
        chunks.swap(0, 1);
        let list = ChunkList(ids).encode();
        let swapped = Content {
            chunks: Hash::of(&list),
            ..content
        };
        assert_eq!(join(&swapped, &list, &chunks), refused);

        let shorter = Content {
            size: content.size - 1,
            ..swapped
        };
        assert_eq!(join(&shorter, &list, &chunks), refused);
        let longer = Content {
            size: content.size + 1,
            ..swapped
        };
        assert_eq!(join(&longer, &list, &chunks), refused);
    }

    #[test]
    fn refuses_files_over_the_limit() {
        const LIMIT: u64 = 1_000_000;
        let cut = |len| {
            let mut stored = 0;
            let cut = split_up_to(LIMIT, noise("limit").take(len), false, |chunk| {
                stored += chunk.len() as u64;
                Ok::<_, Error>(())
            });
            assert!(stored <= LIMIT, "{stored} bytes stored");
            cut.map(|(content, _)| content.size)
        };
        assert_eq!(cut(LIMIT).unwrap(), LIMIT);
        let error = cut(LIMIT + 1).unwrap_err();
        assert_eq!(error.to_string(), ContentError::FileTooLarge.to_string());
    }

    #[test]
    fn refuses_huge_files_before_reading_their_list() {
        let content = Content {
            size: MAX_FILE,
            ..cut(io::empty()).0
        };
        assert_eq!(ChunkList::max_len(&content), Ok(128 * 1024 * 1024));
        let content = Content {
            size: MAX_FILE + 1,
            ..content
        };
        assert_eq!(
            ChunkList::max_len(&content),
            Err(ContentError::FileTooLarge)
        );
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
            let (content, list, chunks) = cut(&data[..]);
            if let Some((last, others)) = chunks.split_last() {
                prop_assert!((1..=MAX_CHUNK).contains(&last.len()));
                prop_assert!(others.iter().all(|c| (MIN_CHUNK..=MAX_CHUNK).contains(&c.len())));
            }
            prop_assert_eq!(join(&content, &list.encode(), &chunks), Ok(data));
        }
    }
}
