//! File names inside a folder.

use std::{borrow::Borrow, sync::Arc};

use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use unicode_normalization::{UnicodeNormalization, is_nfc};

/// A path inside a folder, such as `notes/today.md`.
///
/// Another member chose it, so it is treated as an attack until it has been checked (decision
/// D12). [`RelPath::parse`] is the only way to make one.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelPath(Arc<str>);

impl Serialize for RelPath {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl RelPath {
    pub const MAX_LEN: usize = 1024;
    pub const MAX_PART_LEN: usize = 255;
    /// Our own temporary files, which never sync.
    pub const TEMP_PREFIX: &str = ".mylla~";

    /// Checks a path. A name from a Mac can be in decomposed form, so the result is normalized.
    pub fn parse(path: &str) -> Result<Self, PathError> {
        let path: String = path.nfc().collect();
        check(&path)?;
        Ok(Self(Arc::from(path)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn clone_arc(&self) -> Arc<str> {
        Arc::clone(&self.0)
    }

    /// Whether this is the file `place`, or is in the directory `place`. All files are in the empty one.
    pub fn is_under(&self, place: &str) -> bool {
        let rest = self.0.strip_prefix(place);
        rest.is_some_and(|rest| place.is_empty() || rest.is_empty() || rest.starts_with('/'))
    }

    /// Puts `mark` before the extension, for the name of a conflict copy. If the result would be
    /// too long, the name is cut, and if need be the file goes in a directory further up.
    ///
    /// `mark` is ASCII, short, and has no `/`.
    pub(crate) fn with_mark(&self, mark: &str) -> Self {
        let (mut dir, name) = self.0.rsplit_once('/').unwrap_or(("", &self.0));
        let (stem, ext) = match name.rfind('.') {
            // Not for `.gitignore`, nor for a dot in the middle of a sentence.
            Some(dot) if dot > 0 && name.len() - dot <= 16 => name.split_at(dot),
            _ => (name, ""),
        };
        let room = |dir: &str| Self::MAX_LEN.saturating_sub(dir.len() + 1 + mark.len() + ext.len());
        while room(dir) < 4 {
            dir = dir.rsplit_once('/').map_or("", |(parent, _)| parent);
        }
        let room = room(dir).min(Self::MAX_PART_LEN - mark.len() - ext.len());
        let stem = &stem[..stem.floor_char_boundary(room)];
        let slash = if dir.is_empty() { "" } else { "/" };
        Self(Arc::from(format!("{dir}{slash}{stem}{mark}{ext}")))
    }
}

/// For looking up names in a map. Both are compared byte by byte.
impl Borrow<str> for RelPath {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/// Stricter than [`RelPath::parse`]: a peer has one way to write a path.
impl<'de> Deserialize<'de> for RelPath {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let path = String::deserialize(deserializer)?;
        check(&path).map_err(D::Error::custom)?;
        Ok(Self(Arc::from(path)))
    }
}

fn check(path: &str) -> Result<(), PathError> {
    if path.len() > RelPath::MAX_LEN {
        return Err(PathError::TooLong);
    }
    if !is_nfc(path) {
        return Err(PathError::NotNormalized);
    }
    if path.contains(char::is_control) {
        return Err(PathError::Control);
    }
    for part in path.split('/') {
        if matches!(part, "" | "." | "..") {
            return Err(PathError::NotRelative);
        }
        if part.len() > RelPath::MAX_PART_LEN {
            return Err(PathError::PartTooLong);
        }
        if is_dot_git(part) {
            return Err(PathError::Git);
        }
        if part.starts_with(RelPath::TEMP_PREFIX) {
            return Err(PathError::Temp);
        }
    }
    Ok(())
}

/// Whether some file system opens `.git` when it is asked for `part`. Git refuses the same names,
/// since a hook in there runs as the user.
fn is_dot_git(part: &str) -> bool {
    // HFS+ skips these code points when it compares names.
    let ignored = |c| matches!(c, '\u{200c}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{206a}'..='\u{206f}' | '\u{feff}');
    part.replace(ignored, "").eq_ignore_ascii_case(".git")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PathError {
    #[error("the path is longer than {} bytes", RelPath::MAX_LEN)]
    TooLong,
    #[error("a part of the path is longer than {} bytes", RelPath::MAX_PART_LEN)]
    PartTooLong,
    #[error("the path has an empty, `.` or `..` part")]
    NotRelative,
    #[error("the path has a control character")]
    Control,
    #[error("`.git` is never synced")]
    Git,
    #[error("names that start with `{}` are temporary files", RelPath::TEMP_PREFIX)]
    Temp,
    #[error("the path is not in Unicode normalization form C")]
    NotNormalized,
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn accepts_ordinary_names() {
        for path in [
            "a",
            "notes/today.md",
            "räksmörgås/日本語 🎉.txt",
            "a b/...",
            ".gitignore",
            ".github/workflows/ci.yml",
            "x.git/config",
            ".mylla",
            "back\\slash",
        ] {
            assert_eq!(RelPath::parse(path).unwrap().as_str(), path);
        }
    }

    #[test]
    fn refuses_paths_that_leave_the_folder() {
        for path in [
            "",
            "/",
            "/etc/passwd",
            "a/",
            "a//b",
            ".",
            "..",
            "../x",
            "a/../../x",
            "a/./b",
        ] {
            assert_eq!(
                RelPath::parse(path),
                Err(PathError::NotRelative),
                "{path:?}"
            );
        }
    }

    #[test]
    fn refuses_git_directories_in_any_disguise() {
        for path in [
            ".git",
            ".git/hooks/post-checkout",
            "sub/.git/config",
            ".GIT/config",
            ".Git",
            // HFS+ ignores these code points, so it opens `.git` for both names.
            ".g\u{200c}it/config",
            "\u{feff}.git/config",
        ] {
            assert_eq!(RelPath::parse(path), Err(PathError::Git), "{path:?}");
        }
    }

    #[test]
    fn refuses_our_temporary_files() {
        assert_eq!(RelPath::parse("a/.mylla~1f"), Err(PathError::Temp));
    }

    #[test]
    fn refuses_control_characters() {
        for path in ["a\0b", "a\nb", "\u{1b}[2Jx", "a\u{7f}", "a\u{9b}31m"] {
            assert_eq!(RelPath::parse(path), Err(PathError::Control), "{path:?}");
        }
    }

    #[test]
    fn limits_lengths() {
        let part = "x".repeat(255);
        assert!(RelPath::parse(&part).is_ok());
        assert_eq!(
            RelPath::parse(&format!("{part}x")),
            Err(PathError::PartTooLong)
        );

        let path = format!("{part}/{part}/{part}/{part}");
        assert_eq!(path.len(), 1023);
        assert!(RelPath::parse(&path).is_ok());
        assert_eq!(
            RelPath::parse(&format!("{path}/x")),
            Err(PathError::TooLong)
        );
    }

    #[test]
    fn normalizes_local_names_but_not_names_from_peers() {
        let (composed, decomposed) = ("\u{e5}.md", "a\u{30a}.md");
        assert_eq!(RelPath::parse(decomposed).unwrap().as_str(), composed);

        let decode = |path: &str| {
            postcard::from_bytes::<RelPath>(&postcard::to_stdvec(path).unwrap())
                .map(|p| p.as_str().to_owned())
        };
        assert_eq!(decode(composed).unwrap(), composed);
        assert!(decode(decomposed).is_err());
        assert!(decode("../x").is_err());
    }

    #[test]
    fn marks_go_before_the_extension() {
        let marked = |path: &str| {
            RelPath::parse(path)
                .unwrap()
                .with_mark(".conflict-x")
                .as_str()
                .to_owned()
        };
        assert_eq!(marked("notes.md"), "notes.conflict-x.md");
        assert_eq!(marked("a.b/notes.tar.gz"), "a.b/notes.tar.conflict-x.gz");
        assert_eq!(marked("a.b/Makefile"), "a.b/Makefile.conflict-x");
        assert_eq!(marked(".gitignore"), ".gitignore.conflict-x");
        let sentence = "v1. The plan for next week";
        assert_eq!(marked(sentence), format!("{sentence}.conflict-x"));
    }

    #[test]
    fn marked_names_are_not_too_long() {
        let mark = format!(".conflict-{}", "x".repeat(60));
        let deep = [&*"d".repeat(255), &*"e".repeat(255), &*"f".repeat(255)].join("/");
        for path in [
            format!("{}.md", "å".repeat(126)),
            format!("{deep}/{}.md", "n".repeat(250)),
            // No room for the mark in this directory.
            format!("{deep}/{}/{}.md", "g".repeat(225), "n".repeat(20)),
        ] {
            let marked = RelPath::parse(&path).unwrap().with_mark(&mark);
            assert_eq!(RelPath::parse(&marked.0), Ok(marked.clone()));
            assert!(marked.0.ends_with(&format!("{mark}.md")), "{marked:?}");
            let (dir, _) = marked.0.rsplit_once('/').unwrap_or_default();
            assert!(path.starts_with(dir));
        }
    }

    proptest! {
        #[test]
        fn any_path_can_be_marked(path in "[a-zå🎉./]{1,30}", times in 1..60usize) {
            if let Ok(path) = RelPath::parse(&path.repeat(times)) {
                let marked = path.with_mark(&format!(".conflict-{}", "x".repeat(60)));
                prop_assert_eq!(RelPath::parse(&marked.0), Ok(marked));
            }
        }

        #[test]
        fn any_string_is_parsed_or_refused(path in "(\\PC|[./~\\x00-\\x1f]|\\.git|\\.\\./){0,40}") {
            if let Ok(parsed) = RelPath::parse(&path) {
                prop_assert_eq!(RelPath::parse(parsed.as_str()), Ok(parsed.clone()));
                let bytes = postcard::to_stdvec(&parsed).unwrap();
                prop_assert_eq!(postcard::from_bytes::<RelPath>(&bytes).unwrap(), parsed);
            }
        }
    }
}
