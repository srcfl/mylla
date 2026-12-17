//! Names the commit that the binary is built from, for `mylla --version`: `MYLLA_COMMIT` if it is
//! set, as for a build from a source archive, or else what Git says. `unknown` without either.

use std::process::Command;

fn main() {
    println!("cargo::rerun-if-env-changed=MYLLA_COMMIT");
    let commit = std::env::var("MYLLA_COMMIT")
        .ok()
        .filter(|commit| !commit.is_empty())
        .or_else(from_git);
    let commit = commit.as_deref().unwrap_or("unknown");
    println!("cargo::rustc-env=MYLLA_COMMIT={commit}");
}

fn from_git() -> Option<String> {
    let commit = git(&["rev-parse", "--short=12", "HEAD"])?;
    // Build again when HEAD moves: to another branch, or along this one.
    let mut watched = vec![git(&["rev-parse", "--git-path", "HEAD"])?];
    watched.extend(git(&["rev-parse", "--git-path", "packed-refs"]));
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watched.extend(git(&["rev-parse", "--git-path", &branch]));
    }
    for path in watched {
        // A path that is not there would run this script for every build.
        if std::path::Path::new(&path).exists() {
            println!("cargo::rerun-if-changed={path}");
        }
    }
    Some(commit)
}

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    let text = String::from_utf8(output.stdout).ok()?;
    output.status.success().then(|| text.trim().to_owned())
}
