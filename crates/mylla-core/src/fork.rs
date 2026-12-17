//! Versions that were made at the same time, and how to put them together.

use std::collections::BTreeMap;

use crate::{
    chunk::Content,
    engine::{Effect, Engine, WriteError, blobs},
    id::VersionId,
    merge::MAX_TEXT,
    op::{Op, OpKind, OpStore, Precision},
    path::RelPath,
    project::files_of,
    state::{LocalWrite, Version},
};

/// How many files of one path we try to put together, the winner first. A member could make any number
/// of versions.
const MAX_FILES: usize = 16;

/// Whether two files of one path may become one.
enum Chance {
    Now(Box<Fork>),
    /// Once the content is here.
    Later,
    Never,
}

/// Two files that may become one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fork {
    pub path: RelPath,
    pub how: How,
    /// The versions that the merged one replaces.
    parents: Vec<VersionId>,
    exec: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum How {
    /// Nobody has to read them. Only one of the two has changed the content, or both did the same.
    Known(Content),
    /// With [`merge3`](crate::merge::merge3), in this order.
    Texts {
        base: Content,
        ours: Content,
        theirs: Content,
    },
}

impl<S: OpStore> Engine<S> {
    /// Two versions that may become one, if there are any, and all that is needed for it is here.
    /// All peers would merge the same two, so wait a moment and look if someone else did.
    ///
    /// Put them together and call [`merged`](Self::merged).
    pub fn next_merge(&self) -> Option<Fork> {
        self.can_write().ok()?;
        self.forks().find_map(|path| match self.merge_at(path) {
            Chance::Now(fork) => Some(*fork),
            Chance::Later | Chance::Never => None,
        })
    }

    /// The paths with versions that may become one, and whether this device can do it now. If not, it
    /// lacks some content, or another device has to do it.
    ///
    /// Conflict copies that are gone in a second only confuse people. So leave these files alone for
    /// a while, with [`Skip::Merging`](crate::files::Skip::Merging).
    pub fn merging(&self) -> BTreeMap<RelPath, bool> {
        let can_write = self.can_write().is_ok();
        let merging = self.forks().filter_map(|path| match self.merge_at(path) {
            Chance::Now(_) => Some((path.clone(), can_write)),
            Chance::Later => Some((path.clone(), false)),
            Chance::Never => None,
        });
        merging.collect()
    }

    /// Says how that went: the content, which has to be in the content store, or `None` for a
    /// conflict. Then both files will be shown. So they are if the owner purged the content that
    /// the merge came out as, since nobody may write that again.
    pub fn merged(
        &mut self,
        wall_ms: i64,
        fork: Fork,
        result: Option<Content>,
    ) -> Result<Vec<Effect>, WriteError<S::Error>> {
        let Some(content) = result.filter(|content| !self.state.is_purged(content)) else {
            self.conflicts.insert(fork.parents);
            return Ok(Vec::new());
        };
        let heads = self.state.heads(&fork.path);
        let is_head = |id: &VersionId| heads.iter().any(|head| head.id == *id);
        // Someone may have been faster, or may have changed one of them.
        if !fork.parents.iter().all(is_head) {
            return Ok(Vec::new());
        }
        let write = LocalWrite {
            kind: OpKind::Merge {
                path: fork.path,
                content: Content {
                    exec: fork.exec,
                    ..content
                },
            },
            base: fork.parents,
            author: self.author("merge"),
            precision: Precision::BestEffort,
            why: None,
            reference: None,
        };
        let (_, effects) = self.write(wall_ms, write)?;
        Ok(effects)
    }

    fn forks(&self) -> impl Iterator<Item = &RelPath> {
        let paths = self.state.paths.iter();
        let forks = paths.filter(|(_, state)| state.heads.len() > 1);
        forks.map(|(path, _)| path)
    }

    fn merge_at(&self, path: &RelPath) -> Chance {
        let mut files = files_of(self.state.heads(path));
        files.truncate(MAX_FILES);
        let mut result = Chance::Never;
        for (i, a) in files.iter().enumerate() {
            for b in &files[i + 1..] {
                match self.merge_of(path, a, b) {
                    now @ Chance::Now(_) => return now,
                    Chance::Later => result = Chance::Later,
                    Chance::Never => {}
                }
            }
        }
        result
    }

    /// Looks at two files of one path. Peers have to choose the same versions and the same order.
    fn merge_of(&self, path: &RelPath, a: &[&Version], b: &[&Version]) -> Chance {
        // One version stands for all with the same content.
        let last = |file: &[&Version]| {
            let versions = file.iter().map(|version| (version.order, version.id));
            let last = versions.max().expect("a file has a version");
            (last, file[0].content.expect("it is a file"))
        };
        let mut pair = [last(a), last(b)];
        pair.sort();
        let [((_, our_id), ours), ((_, their_id), theirs)] = pair;

        let others = a.iter().chain(b).map(|version| version.id);
        let others = others.filter(|id| *id != our_id && *id != their_id);
        let parents = [our_id, their_id].into_iter().chain(others);
        let mut parents: Vec<_> = parents.take(Op::MAX_PARENTS).collect();
        parents.sort();
        if self.conflicts.contains(&parents) {
            return Chance::Never;
        }

        let base = self.state.merge_base(&our_id, &their_id);
        let base = base.and_then(|id| self.state.version(&id)?.content);
        let exec = match base {
            _ if ours.exec == theirs.exec => ours.exec,
            // One of them has changed it.
            Some(base) => !base.exec,
            None => true,
        };
        let [our_blobs, their_blobs] = [ours, theirs].map(|content| blobs(&content));
        let (how, needed) = match base {
            _ if our_blobs == their_blobs => (How::Known(ours), vec![ours]),
            // Two files that happen to have the same name, or one that was deleted in between.
            None => return Chance::Never,
            Some(base) if blobs(&base) == our_blobs => (How::Known(theirs), vec![theirs]),
            Some(base) if blobs(&base) == their_blobs => (How::Known(ours), vec![ours]),
            Some(base) => (How::Texts { base, ours, theirs }, vec![base, ours, theirs]),
        };
        if matches!(how, How::Texts { .. }) && needed.iter().any(|it| it.size >= MAX_TEXT) {
            return Chance::Never;
        }
        if !needed.iter().all(|content| self.has(content)) {
            return Chance::Later;
        }
        Chance::Now(Box::new(Fork {
            path: path.clone(),
            how,
            parents,
            exec,
        }))
    }
}
