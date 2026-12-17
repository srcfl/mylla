//! Which file belongs at which name on disk.
//!
//! When a path has several heads, the winner gets the name. The others are shown next to it as
//! conflict copies. These are worked out from the state and are not in the log, so they cannot
//! spread (decision D4).

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use caseless::Caseless;
use unicode_normalization::UnicodeNormalization;

use crate::{
    id::VersionId,
    path::RelPath,
    state::{FolderState, Version},
};

/// Heads of one path with the same content, highest first.
pub(crate) type File<'a> = Vec<&'a Version>;

/// Cached projected tree of a [`FolderState`].
///
/// Built lazily on first read. When `simple` is true (no conflict copies, no case collisions, and
/// no file/directory collisions), small batches of path updates modify `tree` incrementally in
/// O(log N) instead of recomputing all paths. Any conflict or collision invalidates the cache so
/// the next read runs the exact full projection.
pub(crate) struct TreeCache {
    tree: BTreeMap<RelPath, Vec<VersionId>>,
    /// Folded name -> live path (populated only while `simple` is true).
    folded: BTreeMap<Arc<str>, RelPath>,
    /// Folded directory prefix -> count of live files beneath it (populated only while `simple`).
    dirs: BTreeMap<Arc<str>, usize>,
    /// True iff `tree` has no conflict copies and no case or directory collisions.
    simple: bool,
}

impl FolderState {
    /// All files of the folder, conflict copies included. The same on every peer.
    ///
    /// Each file comes with the versions that it shows, highest first: all heads of one path with
    /// the same content. Whoever saves or deletes the file has seen them all, so all of them are
    /// the base of that write (decision D2). If one is left out, it comes back as a conflict copy.
    ///
    /// The names fit on every file system we know: no two differ only in letter case, as in
    /// `Notes.md` and `notes.md`, and no file has the name of a directory.
    pub fn tree(&self) -> BTreeMap<RelPath, Vec<VersionId>> {
        self.tree_ref().clone()
    }

    /// Borrowed view of [`Self::tree`], cached across reads and updated incrementally when there
    /// are no conflicts or name collisions.
    pub fn tree_ref(&self) -> &BTreeMap<RelPath, Vec<VersionId>> {
        &self.cached_tree().tree
    }

    /// Whether any file in the folder is currently shown as a conflict copy.
    pub fn has_conflicts(&self) -> bool {
        let cache = self.cached_tree();
        if cache.simple {
            return false;
        }
        cache.tree.iter().any(|(name, versions)| {
            self.version(&versions[0])
                .is_some_and(|version| version.path != *name)
        })
    }

    /// The names of all conflict copies currently shown in the folder. O(1) when there are none.
    pub fn conflict_names(&self) -> Vec<RelPath> {
        let cache = self.cached_tree();
        if cache.simple {
            return Vec::new();
        }
        cache
            .tree
            .iter()
            .filter(|(name, versions)| {
                self.version(&versions[0])
                    .is_some_and(|version| version.path != **name)
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    fn cached_tree(&self) -> &TreeCache {
        self.tree_cache.get_or_init(|| self.build_tree_cache())
    }

    /// Incrementally updates the cached tree for a batch of changed paths, or invalidates it to
    /// trigger a full rebuild if conflicts or collisions may exist.
    pub(crate) fn update_tree_cache(&mut self, changed: &BTreeSet<RelPath>) {
        if changed.is_empty() {
            return;
        }
        let Some(simple) = self.tree_cache.get().map(|cache| cache.simple) else {
            return;
        };
        if !simple || changed.len() > 64 {
            self.tree_cache.take();
            return;
        }

        // First collect the desired new state for each changed path, and verify simplicity.
        let mut updates = Vec::with_capacity(changed.len());
        for path in changed {
            let new_ids = match self.paths.get(path) {
                None => None,
                Some(state) => {
                    let heads = self.ranked(state);
                    let wins = heads.first().is_some_and(|head| head.content.is_some());
                    let files = files_of(heads);
                    if files.is_empty() {
                        None
                    } else if files.len() == 1 && wins {
                        Some(files[0].iter().map(|version| version.id).collect())
                    } else {
                        // A conflict copy is needed: fall back to full projection.
                        self.tree_cache.take();
                        return;
                    }
                }
            };
            updates.push((path, fold_arc(path), new_ids));
        }

        let Some(cache) = self.tree_cache.get_mut() else {
            return;
        };

        // Apply deletions first so a rename across letter case (e.g. Notes.md -> notes.md) or
        // file/directory replacement frees the old folded slot before the new one is checked.
        for &(path, ref name, ref new_ids) in &updates {
            if new_ids.is_none() && cache.tree.remove(path).is_some() {
                cache.folded.remove(name);
                for (i, _) in name.match_indices('/') {
                    let dir = &name[..i];
                    if let Some(count) = cache.dirs.get_mut(dir) {
                        *count -= 1;
                        if *count == 0 {
                            cache.dirs.remove(dir);
                        }
                    }
                }
            }
        }

        // Now apply insertions/updates, checking for case or file/directory collisions.
        for (path, name, new_ids) in updates {
            let Some(ids) = new_ids else {
                continue;
            };
            // Fast path: path is already present in `cache.tree`; folded name and parent dirs are
            // unchanged, so only its version list needs updating.
            if let Some(slot) = cache.tree.get_mut(path) {
                *slot = ids;
                continue;
            }
            // Check for case collision or file-vs-directory collision.
            if cache.folded.contains_key(&name)
                || cache.dirs.contains_key(&name)
                || name
                    .match_indices('/')
                    .any(|(i, _)| cache.folded.contains_key(&name[..i]))
            {
                self.tree_cache.take();
                return;
            }
            cache.tree.insert(path.clone(), ids);
            cache.folded.insert(Arc::clone(&name), path.clone());
            for (i, _) in name.match_indices('/') {
                let dir = &name[..i];
                if let Some(count) = cache.dirs.get_mut(dir) {
                    *count += 1;
                } else {
                    cache.dirs.insert(Arc::from(dir), 1);
                }
            }
        }
    }

    fn build_tree_cache(&self) -> TreeCache {
        // Names that are in use, folded: of directories first, then of files.
        let mut taken: BTreeSet<Arc<str>> = BTreeSet::new();
        let mut dirs: BTreeMap<Arc<str>, usize> = BTreeMap::new();
        let mut winners: BTreeMap<Arc<str>, Vec<File>> = BTreeMap::new();
        let mut copies = Vec::new();
        for (path, state) in &self.paths {
            let heads = self.ranked(state);
            let wins = heads.first().is_some_and(|head| head.content.is_some());
            let files = files_of(heads);
            if files.is_empty() {
                continue;
            }
            let name = fold_arc(path);
            for (i, _) in name.match_indices('/') {
                let dir = &name[..i];
                if let Some(count) = dirs.get_mut(dir) {
                    *count += 1;
                } else {
                    let dir_arc: Arc<str> = Arc::from(dir);
                    taken.insert(Arc::clone(&dir_arc));
                    dirs.insert(dir_arc, 1);
                }
            }
            let mut files = files.into_iter();
            if wins {
                winners.entry(name).or_default().extend(files.next());
            }
            copies.extend(files);
        }

        let ids = |file: File| file.iter().map(|version| version.id).collect();
        let mut tree = BTreeMap::new();
        let mut folded = BTreeMap::new();
        let mut simple = copies.is_empty();
        for (name, mut files) in winners {
            if files.len() > 1 {
                simple = false;
            }
            files.sort_by_cached_key(|file| self.rank(file[0]));
            if !taken.contains(&name)
                && let Some(winner) = files.pop()
            {
                let path = winner[0].path.clone();
                tree.insert(path.clone(), ids(winner));
                if simple {
                    folded.insert(Arc::clone(&name), path);
                }
                taken.insert(name);
            } else {
                simple = false;
            }
            copies.extend(files);
        }
        if !copies.is_empty() {
            simple = false;
        }
        for file in copies {
            let mut names = (0..).map(|attempt| self.copy_name(file[0], attempt));
            let name = names.find(|name| taken.insert(fold_arc(name)));
            tree.extend(name.map(|name| (name, ids(file))));
        }
        if !simple {
            folded.clear();
            dirs.clear();
        }
        TreeCache {
            tree,
            folded,
            dirs,
            simple,
        }
    }

    /// `notes.md` becomes `notes.conflict-bob-20261214T1530.md`, with the agent and the time of the
    /// version. In case that is taken, attempt 1 adds the start of the version's id, and the ones
    /// after it also add their number.
    fn copy_name(&self, version: &Version, attempt: u32) -> RelPath {
        let (_, op) = self.maker(version);
        // A peer chose the name of the agent, and a file name must not be more than one part.
        let safe = |c: char| if c.is_ascii_alphanumeric() { c } else { '-' };
        let agent: String = op.author.agent.chars().take(32).map(safe).collect();
        let mut mark = format!(".conflict-{agent}-{}", minute(op.wall_ms));
        if attempt > 0 {
            mark.extend(["-", &version.id.to_string()[..4]]);
        }
        if attempt > 1 {
            mark.extend(["-", &attempt.to_string()]);
        }
        version.path.with_mark(&mark)
    }
}

/// Puts the heads of one path that have the same content together. `heads` are in order, the winner
/// first, and so are the files.
pub(crate) fn files_of(heads: Vec<&Version>) -> Vec<File<'_>> {
    let mut files: Vec<File> = Vec::new();
    for head in heads.into_iter().filter(|head| head.content.is_some()) {
        match files.iter_mut().find(|f| f[0].content == head.content) {
            Some(file) => file.push(head),
            None => files.push(vec![head]),
        }
    }
    files
}

/// Whether `name` is already in canonical folded form (pure ASCII with no uppercase letters).
fn is_already_folded(name: &str) -> bool {
    name.bytes()
        .all(|b| b.is_ascii() && !b.is_ascii_uppercase())
}

/// Folded path sharing the `RelPath` allocation when already folded (the common ASCII lowercase
/// case).
fn fold_arc(path: &RelPath) -> Arc<str> {
    if is_already_folded(path.as_str()) {
        path.clone_arc()
    } else {
        Arc::from(fold(path.as_str()))
    }
}

/// Two names that are the same file on a Mac, and on other systems that ignore letter case, fold to
/// the same string. This is canonical caseless matching, from section 3.13 of the Unicode standard.
///
/// Every peer needs the same tables, so they come from crates with a fixed version. Those in `std`
/// change with the compiler.
pub(crate) fn fold(name: &str) -> String {
    if is_already_folded(name) {
        return name.to_owned();
    }
    name.nfd().default_case_fold().nfd().collect()
}

/// A time as `yyyymmddThhmm`, in UTC.
fn minute(ms: i64) -> String {
    /// The days from 1970 to the end of the year 9999.
    const DAYS: i64 = 2_932_897;
    // A peer chose the time, so it can be anything.
    let minutes = ms.div_euclid(60_000).clamp(0, DAYS * 1440 - 1);
    let (days, minutes) = (minutes / 1440, minutes % 1440);
    // From http://howardhinnant.github.io/date_algorithms.html#civil_from_days, for days after
    // 1970. Years start in March, so that the leap day comes last.
    let days = days + 719_468;
    let era = days / 146_097;
    let day_of_era = days % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}",
        minutes / 60,
        minutes % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_that_are_one_file_on_a_mac() {
        for (a, b) in [
            ("Notes.MD", "notes.md"),
            ("ÅÄÖ", "åäö"),
            ("STRASSE", "straße"),
            ("ẞ", "ß"),
            ("ΟΔΟΣ", "οδος"),
            ("οδοσ", "οδος"),
            ("\u{212a}elvin", "kelvin"),
            ("\u{17f}", "s"),
        ] {
            assert_eq!(fold(a), fold(b), "{a} and {b}");
        }
        // Two spellings that are the same letters once the case is gone.
        for (a, b) in [
            ("\u{1fb3}", "\u{1fbc}"),
            ("\u{390}", "\u{1fd3}"),
            ("\u{1f0}\u{323}", "J\u{323}\u{30c}"),
            ("\u{3b1}\u{345}\u{301}", "\u{391}\u{301}\u{345}"),
        ] {
            assert_eq!(fold(a), fold(b), "{a:?} and {b:?}");
        }
        // Two Turkish words: a border and a nerve.
        assert_ne!(fold("sınır"), fold("sinir"));
        assert_ne!(fold("a"), fold("å"));
    }

    /// Peers with other tables would show other files. So if this test fails, the protocol has
    /// changed. It covers the tables of both crates, also what [`RelPath`] uses.
    #[test]
    fn the_unicode_tables_are_fixed() {
        let mut all = String::new();
        for c in '\0'..=char::MAX {
            all += &fold(c.encode_utf8(&mut [0; 4]));
            all.extend(c.nfc());
            all.push('\n');
        }
        let hash = crate::id::Hash::of(all.as_bytes()).to_string();
        assert_eq!(
            hash,
            "2611287e8b15c92de16e24fb77cd9ce54c5ff5b3841edf1ec726ab1a67053672"
        );
    }

    #[test]
    fn minutes() {
        for (seconds, expected) in [
            (0, "19700101T0000"),
            (951_782_399, "20000228T2359"),
            (951_782_400, "20000229T0000"),
            (951_868_800, "20000301T0000"),
            (1_735_689_599, "20241231T2359"),
            (1_797_249_659, "20261214T1200"),
            (4_107_542_400, "21000301T0000"),
            (253_402_300_799, "99991231T2359"),
        ] {
            assert_eq!(minute(seconds * 1000), expected);
        }
        assert_eq!(minute(i64::MIN), "19700101T0000");
        assert_eq!(minute(i64::MAX), "99991231T2359");
    }
}
