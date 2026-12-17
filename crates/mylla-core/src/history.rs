//! What changed in a file, and who wrote each of its lines. This is for people and agents to read.
//! Unlike [`merge`](crate::merge), nothing here is part of the protocol.

use std::collections::{BTreeMap, BTreeSet};

use similar::{DiffOp, TextDiff};

use crate::{id::VersionId, merge::MAX_LINES};

/// The text of a file, if it is one: UTF-8 without NUL, and not too many lines to compare.
pub fn text(content: &[u8]) -> Option<&str> {
    let text = std::str::from_utf8(content).ok()?;
    let is_text = !text.contains('\0') && text.split_inclusive('\n').count() <= MAX_LINES;
    is_text.then_some(text)
}

/// A unified diff from `old` to `new`, with three lines around each change. `None` if one of them
/// is not text. An empty string if they are the same.
pub fn diff(old_name: &str, new_name: &str, old: &[u8], new: &[u8]) -> Option<String> {
    let (old, new) = (text(old)?, text(new)?);
    let diff = TextDiff::from_lines(old, new);
    if diff
        .ops()
        .iter()
        .all(|op| matches!(op, DiffOp::Equal { .. }))
    {
        return Some(String::new());
    }
    let mut unified = diff.unified_diff();
    Some(unified.header(old_name, new_name).to_string())
}

/// How many lines were added and removed from `old` to `new`. `None` if one of them is not text.
pub fn changed_lines(old: &[u8], new: &[u8]) -> Option<(usize, usize)> {
    let (old, new) = (text(old)?, text(new)?);
    let (mut added, mut removed) = (0, 0);
    for op in TextDiff::from_lines(old, new).ops() {
        match *op {
            DiffOp::Equal { .. } => {}
            DiffOp::Delete { old_len, .. } => removed += old_len,
            DiffOp::Insert { new_len, .. } => added += new_len,
            DiffOp::Replace {
                old_len, new_len, ..
            } => (removed, added) = (removed + old_len, added + new_len),
        }
    }
    Some((added, removed))
}

/// One version, as [`blame`] needs it.
pub struct Blamed<'a> {
    /// The versions that this one was made from: those of the same path, and for a move or a
    /// restore, the one it came from.
    pub parents: Vec<VersionId>,
    /// `None` for a deletion, or for content that is not text or not here.
    pub text: Option<&'a str>,
}

/// For each line of `target`, the version that wrote it, and the line.
///
/// A line belongs to the oldest version in which it already stood where it stands now. Through a
/// merge, it is followed into the version that it came from, so a program that merged two texts is
/// never the author of a line. When a line is in several parents, the first one counts. Versions
/// that are not in `versions` are taken as unknown: their lines are written by the first version
/// that is.
///
/// `None` if the target is not in `versions` or has no text.
pub fn blame<'a>(
    target: VersionId,
    versions: &BTreeMap<VersionId, Blamed<'a>>,
) -> Option<Vec<(VersionId, &'a str)>> {
    versions.get(&target)?.text?;
    // Parents before the versions made from them. The DAG has no cycles, since a version's id
    // covers its parents, but a caller could still pass one, so each is visited once.
    let mut order = Vec::new();
    let mut seen = BTreeSet::new();
    let mut stack = vec![(target, false)];
    while let Some((id, is_done)) = stack.pop() {
        if is_done {
            order.push(id);
            continue;
        }
        let Some(version) = versions.get(&id) else {
            continue;
        };
        if !seen.insert(id) {
            continue;
        }
        stack.push((id, true));
        let parents = version.parents.iter().rev();
        stack.extend(parents.filter(|p| !seen.contains(*p)).map(|p| (*p, false)));
    }

    let mut blamed: BTreeMap<VersionId, Vec<VersionId>> = BTreeMap::new();
    for id in order {
        let version = &versions[&id];
        let Some(text) = version.text else {
            continue;
        };
        let lines: Vec<_> = text.split_inclusive('\n').collect();
        let mut owners: Vec<Option<VersionId>> = vec![None; lines.len()];
        for parent in &version.parents {
            let (Some(owners_before), Some(before)) = (
                blamed.get(parent),
                versions.get(parent).and_then(|v| v.text),
            ) else {
                continue;
            };
            let before: Vec<_> = before.split_inclusive('\n').collect();
            for op in TextDiff::from_slices(&before, &lines).ops() {
                if let DiffOp::Equal {
                    old_index,
                    new_index,
                    len,
                } = *op
                {
                    for i in 0..len {
                        let owner = &mut owners[new_index + i];
                        owner.get_or_insert(owners_before[old_index + i]);
                    }
                }
            }
        }
        blamed.insert(id, owners.into_iter().map(|o| o.unwrap_or(id)).collect());
    }
    let text = versions[&target].text?;
    let owners = blamed.remove(&target)?;
    Some(owners.into_iter().zip(text.split_inclusive('\n')).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::Hash;

    fn id(n: u8) -> VersionId {
        VersionId(Hash([n; 32]))
    }

    fn version(parents: &[u8], text: &'static str) -> Blamed<'static> {
        Blamed {
            parents: parents.iter().map(|n| id(*n)).collect(),
            text: Some(text),
        }
    }

    #[test]
    fn a_diff_shows_the_change_with_its_names() {
        let diff = diff("a/notes.md", "b/notes.md", b"one\ntwo\n", b"one\n2\n").unwrap();
        assert_eq!(
            diff,
            "--- a/notes.md\n+++ b/notes.md\n@@ -1,2 +1,2 @@\n one\n-two\n+2\n"
        );
        assert_eq!(diff_of(b"same\n", b"same\n"), Some(String::new()));
        assert_eq!(diff_of(b"\xff", b"text"), None);
        assert_eq!(diff_of(b"a\0b", b"text"), None);
    }

    fn diff_of(old: &[u8], new: &[u8]) -> Option<String> {
        diff("old", "new", old, new)
    }

    #[test]
    fn changed_lines_are_counted() {
        assert_eq!(changed_lines(b"a\nb\nc\n", b"a\nB\nc\nd\n"), Some((2, 1)));
        assert_eq!(changed_lines(b"", b"a\nb\n"), Some((2, 0)));
        assert_eq!(changed_lines(b"a\n", b"\xff"), None);
    }

    #[test]
    fn each_line_belongs_to_the_version_that_wrote_it() {
        let versions = BTreeMap::from([
            (id(1), version(&[], "title\nfirst\n")),
            (id(2), version(&[1], "title\nfirst\nsecond\n")),
            (id(3), version(&[2], "Title\nfirst\nsecond\n")),
        ]);
        let lines = blame(id(3), &versions).unwrap();
        assert_eq!(
            lines,
            [(id(3), "Title\n"), (id(1), "first\n"), (id(2), "second\n")]
        );
    }

    /// A program that merged two texts wrote none of their lines.
    #[test]
    fn a_merge_passes_on_the_lines_of_both_sides() {
        let versions = BTreeMap::from([
            (id(1), version(&[], "a\nb\n")),
            (id(2), version(&[1], "a\nb\nfrom two\n")),
            (id(3), version(&[1], "from three\na\nb\n")),
            (id(4), version(&[2, 3], "from three\na\nb\nfrom two\n")),
        ]);
        let lines = blame(id(4), &versions).unwrap();
        let owners: Vec<_> = lines.iter().map(|(owner, _)| *owner).collect();
        assert_eq!(owners, [id(3), id(1), id(1), id(2)]);
    }

    #[test]
    fn what_cannot_be_read_counts_as_unknown() {
        let deleted = Blamed {
            parents: vec![id(1)],
            text: None,
        };
        let versions = BTreeMap::from([
            (id(1), version(&[], "old\n")),
            (id(2), deleted),
            (id(3), version(&[2, 9], "old\nnew\n")),
        ]);
        let lines = blame(id(3), &versions).unwrap();
        assert_eq!(lines, [(id(3), "old\n"), (id(3), "new\n")]);
        assert_eq!(blame(id(2), &versions), None);
        assert_eq!(blame(id(9), &versions), None);
    }

    #[test]
    fn a_cycle_from_the_caller_ends() {
        let versions = BTreeMap::from([
            (id(1), version(&[2], "a\n")),
            (id(2), version(&[1], "a\nb\n")),
        ]);
        assert_eq!(blame(id(2), &versions).unwrap().len(), 2);
    }
}
