//! Which files stay on this device.

use ignore::{
    Match,
    gitignore::{Gitignore, GitignoreBuilder},
};

/// The file with rules of the folder's own, in the form of a `.gitignore`. It is at the top of the
/// folder and is synced like any other file.
pub const RULES: &str = ".myllaignore";
/// More than anyone needs. What comes after it does not count.
pub const MAX_RULES: u64 = 64 * 1024;

/// Secrets and other people's code (decision D12). No rule in the folder can let these in, since
/// any member can write it.
const ALWAYS: [&str; 3] = [".env*", "*.pem", ".git"];

/// What a folder does without, unless its rules say otherwise, as in `!target/`.
const DEFAULTS: [&str; 3] = ["node_modules/", ".DS_Store", "target/"];

pub struct Ignore {
    always: Gitignore,
    /// One for each version of the rules that counts.
    rules: Vec<Gitignore>,
    /// Lines that mean nothing.
    pub errors: Vec<String>,
}

impl Default for Ignore {
    fn default() -> Self {
        Self::new("")
    }
}

impl Ignore {
    pub fn new(rules: &str) -> Self {
        Self::all(&[rules])
    }

    /// Several versions of the rules, as when two devices have changed them at the same time. What
    /// one of them ignores is ignored.
    pub fn all(versions: &[impl AsRef<str>]) -> Self {
        let mut errors = Vec::new();
        let mut build = |lines: &mut dyn Iterator<Item = &str>, ignores_case| {
            let mut builder = GitignoreBuilder::new("");
            builder
                .case_insensitive(ignores_case)
                .expect("no pattern has been added yet");
            for line in lines {
                let error = builder.add_line(None, line).err();
                let error = error.map(|error| error.to_string());
                errors.extend(error.filter(|error| !errors.contains(error)));
            }
            builder.build().unwrap_or_else(|error| {
                errors.push(error.to_string());
                Gitignore::empty()
            })
        };
        // On a Mac, `.ENV` is the same file.
        let always = build(&mut ALWAYS.into_iter(), true);
        let mut rules: Vec<_> = versions
            .iter()
            .map(|rules| {
                build(
                    &mut DEFAULTS.into_iter().chain(rules.as_ref().lines()),
                    false,
                )
            })
            .collect();
        if rules.is_empty() {
            rules.push(build(&mut DEFAULTS.into_iter(), false));
        }
        Self {
            always,
            rules,
            errors,
        }
    }

    /// What no rule can let in: a directory that has nothing else is empty.
    pub fn always() -> Self {
        Self {
            rules: vec![Gitignore::empty()],
            ..Self::default()
        }
    }

    /// Also if it is in a directory that is ignored. Never the rules themselves: ignored, they
    /// would stop syncing, and the other devices would publish what they keep out.
    pub fn is_ignored(&self, path: &str, is_dir: bool) -> bool {
        let is_ignored = |rules: &Gitignore| {
            matches!(
                rules.matched_path_or_any_parents(path, is_dir),
                Match::Ignore(_)
            )
        };
        !path.is_empty()
            && path != RULES
            && (is_ignored(&self.always) || self.rules.iter().any(is_ignored))
    }
}

/// A hash of all that decides what [`Ignore::all`] ignores with these versions of the rules: also
/// the rules that are Mylla's own, which a later version of Mylla may change.
pub fn key(versions: &[impl AsRef<str>]) -> String {
    let mut hasher = blake3::Hasher::new_derive_key("mylla 2026-12-16 ignore rules");
    let lists = [ALWAYS.join("\n"), DEFAULTS.join("\n")];
    let texts = lists.iter().map(String::as_str);
    for text in texts.chain(versions.iter().map(AsRef::as_ref)) {
        hasher.update(&(text.len() as u64).to_le_bytes());
        hasher.update(text.as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

/// The rules at the start of a file of `size` bytes. Only the first [`MAX_RULES`] count, and if that
/// cuts off a line, the rest of it does not count either.
pub fn rules_in(start: &[u8], size: u64) -> String {
    let start = &start[..start.len().min(MAX_RULES as usize)];
    let end = match size > MAX_RULES {
        true => start
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |at| at + 1),
        false => start.len(),
    };
    String::from_utf8_lossy(&start[..end]).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[track_caller]
    fn check(rules: &str, ignored: &[&str], kept: &[&str]) {
        let ignore = Ignore::new(rules);
        for path in ignored {
            assert!(ignore.is_ignored(path, false), "{path}");
        }
        for path in kept {
            assert!(!ignore.is_ignored(path, false), "{path}");
        }
    }

    #[test]
    fn without_rules() {
        check(
            "",
            &[
                ".env",
                ".env.local",
                "app/.envrc",
                ".ENV",
                "keys/server.pem",
                "SERVER.PEM",
                ".git/config",
                "a/.git/hooks/pre-commit",
                ".GIT/config",
                "node_modules/a/index.js",
                "a/.DS_Store",
                "target/debug/a",
                ".env/settings",
            ],
            &[
                "env",
                "notes.md",
                ".gitignore",
                ".myllaignore",
                "targets/a",
                "pem",
                "a.pem.md",
                "",
            ],
        );
        let ignore = Ignore::new("");
        assert!(ignore.is_ignored("target", true));
        // This one is a file.
        assert!(!ignore.is_ignored("target", false));
    }

    #[test]
    fn with_rules() {
        let rules = "# drafts\ndrafts/\n*.tmp\n!keep.tmp\n/top.md\n!target/\n";
        check(
            rules,
            &["drafts/a.md", "a/drafts/b", "x.tmp", "top.md"],
            &["keep.tmp", "a/top.md", "target/a"],
        );
    }

    /// Any member can write them, and one of them may be careless.
    #[test]
    fn no_rule_lets_secrets_in() {
        let rules = "!.env\n!.env*\n!*.pem\n!.git\n!*\n!**\n!/.env\n";
        check(rules, &[".env", "a.pem", ".git/config", "a/.env.x"], &[]);
    }

    #[test]
    fn several_versions_of_the_rules() {
        let ignore = Ignore::all(&["a/\n!target/\n", "b/\n", "a{\n", "a{\n"]);
        for path in ["a/x", "b/x", "target/x", ".env", "node_modules/x"] {
            assert!(ignore.is_ignored(path, false), "{path}");
        }
        assert!(!ignore.is_ignored("c/x", false));
        assert_eq!(ignore.errors.len(), 1, "{:?}", ignore.errors);
        let none = Ignore::all(&[] as &[&str]);
        assert!(none.is_ignored("target/x", false));
        assert!(!none.is_ignored("a/x", false));
    }

    /// Ignored, the rules would stop syncing, in both directions, and the other devices would
    /// publish what they keep out.
    #[test]
    fn the_rules_never_ignore_themselves() {
        for rules in [
            ".*\n",
            "*\n!*.md\n",
            "/*\n!/notes/\n",
            ".myllaignore\n",
            "*\n",
        ] {
            let ignore = Ignore::new(rules);
            assert!(!ignore.is_ignored(RULES, false), "{rules:?}");
            assert!(!ignore.is_ignored(RULES, true), "{rules:?}");
        }
        let both = Ignore::all(&[".*\n", "*\n!*.md\n"]);
        assert!(!both.is_ignored(RULES, false));
        // Only the file at the top.
        let ignore = Ignore::new(".*\n");
        assert!(ignore.is_ignored("a/.myllaignore", false));
        assert!(ignore.is_ignored(".other", false));
    }

    #[test]
    fn what_no_rule_can_let_in() {
        let ignore = Ignore::always();
        for path in [".env", "a.pem", ".git/config"] {
            assert!(ignore.is_ignored(path, false), "{path}");
        }
        for path in ["target/x", "node_modules/x", ".DS_Store", "a.md"] {
            assert!(!ignore.is_ignored(path, false), "{path}");
        }
    }

    /// A line that the limit cuts off is not a rule. `later.md.bak` would be `later.md`.
    #[test]
    fn only_whole_lines_count() {
        let mut rules = vec![b'#'; MAX_RULES as usize - 9];
        rules.extend(b"\nlater.md.bak\n");
        assert_eq!(rules_in(&rules, rules.len() as u64).lines().count(), 1);
        let short = b"a/\nb/";
        assert_eq!(rules_in(short, short.len() as u64), "a/\nb/");
        assert_eq!(rules_in(b"a/\nb/", MAX_RULES + 1), "a/\n");
        assert_eq!(rules_in(b"b/", MAX_RULES + 1), "");
    }

    #[test]
    fn a_bad_line_does_not_matter() {
        let ignore = Ignore::new("a{\n[z-a]\n*.tmp\n");
        assert!(!ignore.errors.is_empty());
        assert!(ignore.is_ignored("x.tmp", false));
        assert!(ignore.is_ignored(".env", false));
    }
}
