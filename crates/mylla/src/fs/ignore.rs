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
    rules: Gitignore,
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
        let mut errors = Vec::new();
        let mut build = |lines: &mut dyn Iterator<Item = &str>, ignores_case| {
            let mut builder = GitignoreBuilder::new("");
            builder
                .case_insensitive(ignores_case)
                .expect("no pattern has been added yet");
            for line in lines {
                let added = builder.add_line(None, line).map(drop);
                errors.extend(added.err().map(|error| error.to_string()));
            }
            builder.build().unwrap_or_else(|error| {
                errors.push(error.to_string());
                Gitignore::empty()
            })
        };
        // On a Mac, `.ENV` is the same file.
        let always = build(&mut ALWAYS.into_iter(), true);
        let rules = build(&mut DEFAULTS.into_iter().chain(rules.lines()), false);
        Self {
            always,
            rules,
            errors,
        }
    }

    /// Also if it is in a directory that is ignored.
    pub fn is_ignored(&self, path: &str, is_dir: bool) -> bool {
        let is_ignored = |rules: &Gitignore| {
            matches!(
                rules.matched_path_or_any_parents(path, is_dir),
                Match::Ignore(_)
            )
        };
        !path.is_empty() && (is_ignored(&self.always) || is_ignored(&self.rules))
    }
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
    fn a_bad_line_does_not_matter() {
        let ignore = Ignore::new("a{\n[z-a]\n*.tmp\n");
        assert!(!ignore.errors.is_empty());
        assert!(ignore.is_ignored("x.tmp", false));
        assert!(ignore.is_ignored(".env", false));
    }
}
