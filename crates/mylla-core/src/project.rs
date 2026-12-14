//! Which file belongs at which name on disk.
//!
//! When a path has several heads, the winner gets the name. The others are shown next to it as
//! conflict copies. These are worked out from the state and are not in the log, so they cannot
//! spread (decision D4).

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    id::VersionId,
    path::RelPath,
    state::{FolderState, Version},
};

impl FolderState {
    /// All files of the folder, conflict copies included. The same on every peer.
    ///
    /// It fits on every file system we know: no two names differ only in letter case, as in
    /// `Notes.md` and `notes.md`, and no file has the name of a directory.
    ///
    /// It goes through all paths, since a file can take the name of another path's conflict copy.
    /// Call it once for a batch of ops.
    pub fn tree(&self) -> BTreeMap<RelPath, VersionId> {
        // Names that are in use, folded: of directories first, then of files.
        let mut taken = BTreeSet::new();
        let mut winners: BTreeMap<String, Vec<&Version>> = BTreeMap::new();
        let mut copies = Vec::new();
        for (path, state) in &self.paths {
            let heads = self.ranked(state);
            if heads.iter().all(|head| head.content.is_none()) {
                continue;
            }
            let name = fold(path.as_str());
            let parents = name.match_indices('/').map(|(i, _)| name[..i].to_owned());
            taken.extend(parents);
            for (i, head) in heads.iter().enumerate() {
                if i == 0 && head.content.is_some() {
                    winners.entry(name.clone()).or_default().push(head);
                // The same content again is nothing to look at.
                } else if head.content.is_some()
                    && heads[..i].iter().all(|other| other.content != head.content)
                {
                    copies.push(*head);
                }
            }
        }

        let mut tree = BTreeMap::new();
        for (name, mut versions) in winners {
            versions.sort_by_cached_key(|version| self.rank(version));
            if !taken.contains(&name)
                && let Some(winner) = versions.pop()
            {
                tree.insert(winner.path.clone(), winner.id);
                taken.insert(name);
            }
            copies.extend(versions);
        }
        for version in copies {
            let mut names = (0..).map(|attempt| self.copy_name(version, attempt));
            let name = names.find(|name| taken.insert(fold(name.as_str())));
            tree.extend(name.map(|name| (name, version.id)));
        }
        tree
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

/// Two names that are the same file on a Mac, and on other systems that ignore letter case, fold to
/// the same string.
fn fold(name: &str) -> String {
    let mut folded = String::with_capacity(name.len());
    for c in name.chars() {
        match c {
            // Its capital is `I`, like that of `i`, but the two are different letters.
            'ı' => folded.push(c),
            // Down, up and down again, so that `ß` meets `ẞ` and `ss`, and `σ` meets `ς`.
            _ => folded.extend(
                c.to_lowercase()
                    .flat_map(char::to_uppercase)
                    .flat_map(char::to_lowercase),
            ),
        }
    }
    folded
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
        // Two Turkish words: a border and a nerve.
        assert_ne!(fold("sınır"), fold("sinir"));
        assert_ne!(fold("a"), fold("å"));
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
