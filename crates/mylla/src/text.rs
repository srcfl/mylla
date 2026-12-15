//! Text from people and other devices, made safe to show (decision D13).
//!
//! File names, `why` texts and the names of agents come from anyone who can write to a folder. In a
//! terminal, an escape sequence in a file name could hide other files or forge a line of output. In
//! a channel, `@name` would mention someone, and a line break could make a post look like another
//! one.

use std::{borrow::Cow, fmt::Write};

/// Escapes what a terminal would act on: control characters, line breaks and the characters that
/// change the direction of text. A backslash is escaped too, so that nobody can write what looks
/// like an escape.
pub fn shown(text: &str) -> Cow<'_, str> {
    if !text.chars().any(needs_escape) {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len() + 8);
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            c if needs_escape(c) => {
                let _ = write!(out, "\\u{{{:x}}}", c as u32);
            }
            c => out.push(c),
        }
    }
    Cow::Owned(out)
}

/// The same for a post in a channel, where `@` would also mention someone. It becomes a full-width
/// `＠`, which reads the same and mentions nobody.
pub fn posted(text: &str) -> String {
    shown(text).replace('@', "\u{ff20}")
}

fn needs_escape(c: char) -> bool {
    c == '\\'
        || c.is_control()
        // Arabic letter mark, left-to-right and right-to-left marks, embeddings and overrides, isolates.
        || matches!(c, '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        // Line and paragraph separators.
        || matches!(c, '\u{2028}' | '\u{2029}')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_text_is_left_alone() {
        assert!(matches!(shown("notes/plan ä 日本.md"), Cow::Borrowed(_)));
    }

    #[test]
    fn a_file_name_cannot_drive_the_terminal() {
        assert_eq!(shown("a\x1b[2Jb"), "a\\u{1b}[2Jb");
        assert_eq!(shown("one\ntwo\r"), "one\\u{a}two\\u{d}");
        assert_eq!(shown("\u{202e}dm.exe"), "\\u{202e}dm.exe");
        assert_eq!(shown("\u{9b}31m"), "\\u{9b}31m");
        // Nobody can write what looks like one of our escapes.
        assert_eq!(shown("a\\u{1b}"), "a\\\\u{1b}");
    }

    #[test]
    fn a_post_cannot_mention_anyone_or_start_a_line() {
        let post = posted("@channel hi\nmylla:bind folder=x");
        assert!(!post.contains('@'));
        assert!(!post.contains('\n'));
        assert_eq!(post, "\u{ff20}channel hi\\u{a}mylla:bind folder=x");
    }
}
