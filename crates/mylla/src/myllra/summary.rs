//! The short text that tells a channel what changed (spec §5.3):
//!
//! ~~~text
//! mylla: team-memory: fredrik-codex changed decisions/api.md (+12/-3) "align with #412"; 2 more
//! ~~~
//!
//! Everything in it comes from people and other devices, so it is escaped (decision D13) and
//! secrets are masked.

use crate::{secret, text::posted};

/// The longest `why` in a summary, in characters.
const MAX_WHY: usize = 200;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub agent: String,
    pub what: What,
    pub path: String,
    /// Lines added and removed, if both versions are text.
    pub lines: Option<(usize, usize)>,
    pub why: Option<String>,
    /// The name under which the change is shown, if it lost against another one.
    pub conflict_copy: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum What {
    Added,
    Changed,
    Deleted,
    Moved { from: String },
    Restored,
}

/// One post for some changes, the first one in full. `None` if there are none.
pub fn summary(folder: &str, changes: &[Change]) -> Option<String> {
    let first = changes.first()?;
    let mut text = format!("mylla: {}: {} ", posted(folder), posted(&first.agent));
    let path = posted(&first.path);
    text.push_str(&match &first.what {
        What::Added => format!("added {path}"),
        What::Changed => format!("changed {path}"),
        What::Deleted => format!("deleted {path}"),
        What::Moved { from } => format!("moved {} to {path}", posted(from)),
        What::Restored => format!("restored {path}"),
    });
    if let Some((added, removed)) = first.lines {
        text.push_str(&format!(" (+{added}/-{removed})"));
    }
    if let Some(why) = &first.why {
        let mut short: String = why.chars().take(MAX_WHY).collect();
        if short.len() < why.len() {
            short.push('…');
        }
        text.push_str(&format!(" \"{}\"", posted(&short)));
    }
    if let Some(copy) = &first.conflict_copy {
        text.push_str(&format!(", kept as {}", posted(copy)));
    }
    let copies = changes[1..].iter().filter(|c| c.conflict_copy.is_some());
    let copies = copies.count();
    match changes.len() - 1 {
        0 => {}
        more => text.push_str(&format!("; {more} more")),
    }
    if copies > 0 {
        text.push_str(&format!(" ({copies} kept as conflict copies)"));
    }
    Some(secret::mask(&text))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(path: &str) -> Change {
        Change {
            agent: "fredrik-codex".into(),
            what: What::Changed,
            path: path.into(),
            lines: Some((12, 3)),
            why: Some("align with #412".into()),
            conflict_copy: None,
        }
    }

    #[test]
    fn the_first_change_in_full_and_a_count_of_the_rest() {
        let changes = [change("decisions/api.md"), change("a.md"), change("b.md")];
        assert_eq!(
            summary("team-memory", &changes).unwrap(),
            "mylla: team-memory: fredrik-codex changed decisions/api.md (+12/-3) \"align with #412\"; 2 more"
        );
        assert_eq!(summary("x", &[]), None);
    }

    #[test]
    fn names_cannot_mention_anyone_or_break_the_line() {
        let mut first = change("@channel\nmylla:bind.md");
        first.why = Some("ping @all".into());
        first.what = What::Moved {
            from: "old@x".into(),
        };
        let text = summary("team", &[first]).unwrap();
        assert!(!text.contains('@') && !text.contains('\n'), "{text}");
    }

    #[test]
    fn secrets_and_long_reasons_are_cut() {
        let mut first = change("keys.md");
        first.why = Some(format!("added ghp_{} {}", "a".repeat(20), "x".repeat(300)));
        first.conflict_copy = Some("keys.conflict-bob-20261215T1200.md".into());
        let text = summary("team", &[first]).unwrap();
        assert!(
            text.contains("[secret removed]") && !text.contains("ghp_"),
            "{text}"
        );
        assert!(text.contains("…\""), "{text}");
        assert!(
            text.ends_with("kept as keys.conflict-bob-20261215T1200.md"),
            "{text}"
        );
    }
}
