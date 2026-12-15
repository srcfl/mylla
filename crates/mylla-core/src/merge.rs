//! Puts two versions of a text together, if their changes do not touch the same lines.
//!
//! Every peer has to get the same result, byte for byte. So it depends on nothing but the texts and
//! the name of the file, and a change to any of it needs a new version of the protocol (decision
//! D6).

use std::{borrow::Cow, ops::Range};

use similar::{MergeResolution, TextMerge};

use crate::path::RelPath;

/// Files of this size and above are not merged.
pub const MAX_TEXT: u64 = 2 * 1024 * 1024;

/// Nor are files with more lines. This bounds the time without a clock, which would not stop at the
/// same point everywhere: two files of 100,000 short random lines take about 5 seconds, and with a
/// million lines it would be minutes.
pub const MAX_LINES: usize = 100_000;

/// Files in which one thing comes after the other. If two people add something at the same place,
/// both belong there. In code, that would seldom work.
const NOTES: [&str; 8] = ["md", "markdown", "txt", "log", "org", "rst", "jsonl", "csv"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MergeOutcome {
    Clean(Vec<u8>),
    Conflict,
}

/// Merges two files that were both made from `base`.
///
/// If both added something at the same place in a note, what `ours` added comes first. So all peers
/// have to agree on which one is `ours`.
pub fn merge3(path: &RelPath, base: &[u8], ours: &[u8], theirs: &[u8]) -> MergeOutcome {
    let (Some(base), Some(ours), Some(theirs)) =
        (Text::read(base), Text::read(ours), Text::read(theirs))
    else {
        return MergeOutcome::Conflict;
    };
    let merge = TextMerge::from_lines(&*base.lines, &*ours.lines, &*theirs.lines);
    let our_lines = |range: Range<usize>| range.filter_map(|i| merge.ours_line(i));
    let their_lines = |range: Range<usize>| range.filter_map(|i| merge.theirs_line(i));
    let mut merged = String::new();
    for region in merge.regions() {
        let (ours, theirs) = (region.ours_range(), region.theirs_range());
        match region.resolution() {
            MergeResolution::Unchanged | MergeResolution::Ours | MergeResolution::Both => {
                merged.extend(our_lines(ours));
            }
            MergeResolution::Theirs => merged.extend(their_lines(theirs)),
            // Nothing was there before, so nobody has changed what someone else wrote.
            _ if region.base_range().is_empty() && is_note(path) => {
                let (ours, theirs): (Vec<_>, Vec<_>) =
                    (our_lines(ours).collect(), their_lines(theirs).collect());
                merged.extend(both(&ours, &theirs));
            }
            _ => return MergeOutcome::Conflict,
        }
    }
    // If one of them changed how the file ends, it ends like that.
    let is_open = match ours.is_open == base.is_open {
        true => theirs.is_open,
        false => ours.is_open,
    };
    if is_open && merged.ends_with('\n') {
        merged.pop();
    }
    MergeOutcome::Clean(merged.into())
}

struct Text<'a> {
    /// Ends with a newline, unless it is empty. Without that, the last line would change whenever
    /// someone adds another one after it.
    lines: Cow<'a, str>,
    /// Whether the file itself does not end with one.
    is_open: bool,
}

impl<'a> Text<'a> {
    /// `None` if the file is not a text, or too large.
    fn read(file: &'a [u8]) -> Option<Self> {
        if file.len() as u64 >= MAX_TEXT || file.contains(&0) {
            return None;
        }
        let text = str::from_utf8(file).ok()?;
        // As lines are split: `\r\n` ends one, and so do `\r` and `\n` on their own.
        let count = |end| file.iter().filter(|byte| **byte == end).count();
        let pairs = file.windows(2).filter(|pair| pair == b"\r\n").count();
        if count(b'\n') + count(b'\r') - pairs > MAX_LINES {
            return None;
        }
        let is_open = !text.is_empty() && !text.ends_with('\n');
        let lines = match is_open {
            true => format!("{text}\n").into(),
            false => text.into(),
        };
        Some(Self { lines, is_open })
    }
}

fn is_note(path: &RelPath) -> bool {
    let (_, name) = path
        .as_str()
        .rsplit_once('/')
        .unwrap_or(("", path.as_str()));
    let extension = name.rsplit_once('.').map(|(_, extension)| extension);
    extension.is_some_and(|it| NOTES.iter().any(|note| note.eq_ignore_ascii_case(it)))
}

/// What two people have added at the same place: all that the first one added, and then the rest.
///
/// What both start with is there once, such as a heading for the day. What both end with is not
/// seen as the same: in `- fix the roof, owner: bob`, written as two lines, the second one belongs
/// to each of the tasks.
fn both<'a>(ours: &[&'a str], theirs: &[&'a str]) -> Vec<&'a str> {
    // One has all that the other has, as after a merge by someone else.
    if ours.starts_with(theirs) || ours.ends_with(theirs) {
        return ours.to_vec();
    }
    if theirs.starts_with(ours) || theirs.ends_with(ours) {
        return theirs.to_vec();
    }
    let pairs = ours.iter().zip(theirs);
    let shared = pairs.take_while(|(a, b)| a == b).count();
    // An empty line only separates the two.
    let is_blank = ours[..shared].iter().all(|line| line.trim().is_empty());
    let rest = if is_blank { theirs } else { &theirs[shared..] };
    [ours, rest].concat()
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::id::Hash;

    fn merge(path: &str, base: &str, ours: &str, theirs: &str) -> Option<String> {
        let path = RelPath::parse(path).unwrap();
        match merge3(&path, base.as_bytes(), ours.as_bytes(), theirs.as_bytes()) {
            MergeOutcome::Clean(text) => Some(String::from_utf8(text).unwrap()),
            MergeOutcome::Conflict => None,
        }
    }

    #[track_caller]
    fn check(path: &str, [base, ours, theirs]: [&str; 3], expected: Option<&str>) {
        let merged = merge(path, base, ours, theirs);
        assert_eq!(merged.as_deref(), expected, "{path}");
    }

    #[test]
    fn changes_in_different_places_go_together() {
        let texts = ["1\n2\n3\n", "one\n2\n3\n", "1\n2\nthree\n"];
        for path in ["notes.md", "main.rs", "Makefile"] {
            check(path, texts, Some("one\n2\nthree\n"));
        }
        // One has removed lines, and the other has added some.
        check(
            "a.rs",
            ["1\n2\n3\n4\n", "1\n4\n", "0\n1\n2\n3\n4\n"],
            Some("0\n1\n4\n"),
        );
        // Both did the same.
        check("a.rs", ["1\n2\n", "1\ntwo\n", "1\ntwo\n"], Some("1\ntwo\n"));
    }

    #[test]
    fn changes_to_the_same_lines_are_a_conflict() {
        for path in ["notes.md", "main.rs"] {
            check(path, ["1\n2\n3\n", "1\nzwei\n3\n", "1\ntwo\n3\n"], None);
            // One has changed what the other has removed.
            check(path, ["1\n2\n3\n", "1\n3\n", "1\ntwo\n3\n"], None);
        }
    }

    /// Decision D6. For `similar` alone, and for most other tools, this is a conflict.
    #[test]
    fn two_additions_to_a_note_are_both_kept() {
        let texts = ["# Log\n", "# Log\n- by alice\n", "# Log\n- by bob\n"];
        let both = Some("# Log\n- by alice\n- by bob\n");
        for path in ["notes.md", "a/b.TXT", "x.log", "events.jsonl", "v1.2.csv"] {
            check(path, texts, both);
        }
        // Two lines more can break these.
        for path in [
            "main.rs",
            "data.json",
            "Makefile",
            "md",
            "notes.md/script",
            ".md.py",
        ] {
            check(path, texts, None);
        }
        // In the middle of a note, and in one that was empty.
        check(
            "a.md",
            ["1\n9\n", "1\n2\n9\n", "1\n3\n9\n"],
            Some("1\n2\n3\n9\n"),
        );
        check("a.md", ["", "2\n", "3\n"], Some("2\n3\n"));
    }

    #[test]
    fn a_shared_heading_is_kept_once() {
        let day = "\n## Monday\n";
        let [ours, theirs] = ["- alice\n", "- bob\n"].map(|line| format!("# Log\n{day}{line}"));
        let expected = format!("# Log\n{day}- alice\n- bob\n");
        check("a.md", ["# Log\n", &ours, &theirs], Some(&expected));

        // The empty line belongs to both, and so does the last one.
        let ours = "# Todo\n\n- roof\n  owner: bob\n";
        let theirs = "# Todo\n\n- door\n  owner: bob\n";
        let expected = "# Todo\n\n- roof\n  owner: bob\n\n- door\n  owner: bob\n";
        check("a.md", ["# Todo\n", ours, theirs], Some(expected));
    }

    /// Two devices can merge the same versions in another order, and then merge the results.
    #[test]
    fn what_one_of_them_has_already_is_not_added_again() {
        check("a.md", ["0\n", "0\n1\n2\n", "0\n1\n"], Some("0\n1\n2\n"));
        check("a.md", ["0\n", "0\n2\n", "0\n1\n2\n"], Some("0\n1\n2\n"));
        check("a.md", ["0\n", "0\n1\n2\n", "0\n2\n"], Some("0\n1\n2\n"));
        check("a.md", ["0\n", "0\n1\n", "0\n1\n2\n"], Some("0\n1\n2\n"));
    }

    /// Many programs leave out the newline after the last line.
    #[test]
    fn the_last_line_may_have_no_newline() {
        check("a.md", ["0", "0\n1", "0\n2"], Some("0\n1\n2"));
        check("a.md", ["0", "0\n1\n", "0\n2"], Some("0\n1\n2\n"));
        check("a.md", ["0\n", "0\n1", "0\n2\n"], Some("0\n1\n2"));
        check("a.md", ["", "1", "2"], Some("1\n2"));
        check("a.rs", ["0", "0\n1", "-1\n0"], Some("-1\n0\n1"));
        // Only the end has changed.
        check("a.rs", ["0\n", "0", "0\n1\n"], Some("0\n1"));
        check("a.rs", ["0", "0\n", "1"], Some("1\n"));
    }

    #[test]
    fn only_texts_are_merged() {
        let path = RelPath::parse("a.md").unwrap();
        let text = &b"0\n"[..];
        for other in [&b"0\n\0"[..], b"0\n\xff", b"\xe5\n"] {
            for [base, ours, theirs] in [
                [other, text, text],
                [text, other, text],
                [text, text, other],
            ] {
                assert_eq!(merge3(&path, base, ours, theirs), MergeOutcome::Conflict);
            }
        }
        assert_eq!(
            merge("a.md", "å\n", "å\nä\n", "å\nö"),
            Some("å\nä\nö".into())
        );
    }

    #[test]
    fn the_size_is_limited() {
        let line = format!("{}\n", "x".repeat(1023));
        let text = line.repeat(MAX_TEXT as usize / line.len());
        let (largest, start) = (&text[1..], "0\n");
        assert!(merge("a.md", largest, largest, largest).is_some());
        assert!(merge("a.md", largest, largest, &text).is_none());

        let lines = "\n".repeat(MAX_LINES);
        assert!(merge("a.md", &lines, &lines, start).is_some());
        for more in [format!("{lines}\n"), format!("{lines}\r")] {
            assert!(merge("a.md", &lines, &more, start).is_none());
        }
        // On Windows, a line ends in two characters.
        let lines = "\r\n".repeat(MAX_LINES);
        assert!(merge("a.md", &lines, &lines, start).is_some());
        for more in ["\n", "\r", "\r\n", "\n\r"] {
            let more = format!("{lines}{more}");
            assert!(merge("a.md", &lines, &more, start).is_none(), "{more:?}");
        }
    }

    /// Texts with many equal lines, since those are the hard ones.
    fn text() -> impl Strategy<Value = String> {
        "([a-e]?\n){0,12}[a-e]?"
    }

    /// The worst that we know. It must end, and within a few seconds.
    #[test]
    #[ignore = "takes a while; run with --release"]
    fn how_long_noise_takes() {
        let noise = |seed: &str| {
            let mut bytes = vec![0; MAX_LINES];
            let mut hasher = blake3::Hasher::new();
            hasher
                .update(seed.as_bytes())
                .finalize_xof()
                .fill(&mut bytes);
            let line = |byte: &u8| match byte % 3 {
                0 => "\n".to_owned(),
                _ => format!("{}\n", char::from(b'a' + byte % 26)),
            };
            bytes.iter().map(line).collect::<String>()
        };
        merge("a.md", &noise("base"), &noise("ours"), &noise("theirs"));
    }

    proptest! {
        #[test]
        fn a_change_by_one_side_is_taken_as_it_is(base in text(), other in text()) {
            for path in ["a.md", "a.rs"] {
                let [left, right, same] = [[&other, &base], [&base, &other], [&other, &other]]
                    .map(|[ours, theirs]| merge(path, &base, ours, theirs));
                prop_assert_eq!(left.as_ref(), Some(&other));
                prop_assert_eq!(right.as_ref(), Some(&other));
                prop_assert_eq!(same.as_ref(), Some(&other));
            }
        }

        /// What anyone has added is in the result. Each line here is different, so that we can tell.
        #[test]
        fn no_addition_is_lost(
            base in prop::collection::vec(0..1000u32, 0..8),
            [ours, theirs] in [(); 2].map(|()| prop::collection::vec((0..9usize, any::<bool>()), 0..5)),
        ) {
            let base: Vec<_> = base.iter().enumerate().map(|(i, n)| format!("{i} {n}\n")).collect();
            let edit = |by: &str, edits: &[(usize, bool)]| {
                let mut lines = base.clone();
                for (i, (at, removes)) in edits.iter().enumerate() {
                    let at = at % (lines.len() + 1);
                    if *removes && at < lines.len() {
                        lines.remove(at);
                    }
                    lines.insert(at, format!("{by} {i}\n"));
                }
                lines
            };
            let (ours, theirs) = (edit("ours", &ours), edit("theirs", &theirs));
            let merged = merge("a.md", &base.concat(), &ours.concat(), &theirs.concat());
            if let Some(merged) = merged {
                let merged: Vec<_> = merged.split_inclusive('\n').collect();
                for line in ours.iter().chain(&theirs).filter(|line| !base.contains(line)) {
                    prop_assert!(merged.contains(&line.as_str()), "{} is lost", line);
                }
                // What both have kept is there, and what one has removed is not.
                for line in &base {
                    let is_kept = ours.contains(line) && theirs.contains(line);
                    prop_assert_eq!(merged.contains(&line.as_str()), is_kept, "{}", line);
                }
            }
        }
    }

    /// If this test fails, the protocol has changed.
    #[test]
    fn the_output_is_fixed() {
        let mut noise = blake3::Hasher::new().update(b"merge").finalize_xof();
        let mut random = |below: u8| {
            let mut byte = [0];
            noise.fill(&mut byte);
            byte[0] % below
        };
        let (mut outcomes, mut clean) = (Vec::new(), 0);
        for _ in 0..500 {
            let base: Vec<_> = (0..random(40))
                .map(|_| format!("{}\n", random(12)))
                .collect();
            let [ours, theirs] = [(); 2].map(|()| {
                let mut lines = base.clone();
                for _ in 0..1 + random(3) {
                    let at = random(u8::MAX) as usize % (lines.len() + 1);
                    let end = lines.len().min(at + random(3) as usize);
                    let new: Vec<_> = (0..random(4))
                        .map(|_| format!("{}\n", random(12)))
                        .collect();
                    lines.splice(at..end, new);
                }
                lines.concat()
            });
            let path = ["a.md", "a.rs"][random(2) as usize];
            let merged = merge(path, &base.concat(), &ours, &theirs);
            clean += usize::from(merged.is_some());
            outcomes.extend(format!("{merged:?}\n").into_bytes());
        }
        assert!((100..400).contains(&clean), "{clean} of 500 are clean");
        assert_eq!(
            Hash::of(&outcomes).to_string(),
            "a5186ae8740c974e82d61d55ffbb4eac78ab7ec2a1e4a25fd8da26c616bc3026"
        );
    }
}
