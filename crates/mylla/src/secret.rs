//! Text that looks like a secret. The same shapes as Myllra's `secret_in_text` check, so that what
//! one refuses the other refuses too (spec §4.7).
//!
//! A shape names the kind of secret, never the secret, so it is safe to show.

/// The fewest token characters (`A-Z a-z 0-9 _ -`) after a known prefix for it to count.
const MIN_TOKEN_TAIL: usize = 16;

/// The prefixes of tokens that services hand out, in the order they are tried. Each counts only when
/// enough token characters follow it and no letter or digit comes right before it, so prose that
/// names the format, such as "keys start with myllra_sk_", passes.
const PREFIXES: [&str; 29] = [
    "myllra_sk_",
    "myllra_in_",
    "myllra_wh_",
    "myller_sk_",
    "myller_in_",
    "myller_wh_",
    "sk-ant-",
    "sk-proj-",
    "sk-svcacct-",
    "sk-admin-",
    "xai-",
    "ghp_",
    "github_pat_",
    "gho_",
    "ghs_",
    "ghu_",
    "ghr_",
    "sk_live_",
    "rk_live_",
    "xoxb-",
    "xoxp-",
    "xapp-",
    "xoxe-",
    "sbp_",
    "hf_",
    "npm_",
    "pypi-",
    "gsk_",
    // Not in Myllra's list, but just as much a key.
    "myllra_oa_",
];

/// Keys whose prefix is followed by a fixed number of capitals and digits.
const FIXED: [(&str, &str); 2] = [
    ("AKIA", "AWS access key id (AKIA...)"),
    ("ASIA", "AWS STS access key id (ASIA...)"),
];
const FIXED_TAIL: usize = 16;
const GOOGLE: &str = "AIza";
const GOOGLE_TAIL: usize = 35;
const GOOGLE_SHAPE: &str = "Google API key (AIza...)";
const DB_SHAPE: &str = "database URL with password";
const DB_SCHEMES: [&str; 7] = [
    "postgres://",
    "postgresql://",
    "mysql://",
    "redis://",
    "rediss://",
    "mongodb://",
    "mongodb+srv://",
];
const PEM_BEGIN: &str = "-----BEGIN ";
const PEM_DASHES: &str = "-----";
const PEM_SHAPE: &str = "PEM private key";
/// The longest label between `-----BEGIN ` and `PRIVATE KEY-----` worth looking at.
const PEM_MAX_LABEL: usize = 40;

/// The kind of the first secret in `text`, if there is one.
pub fn first_shape(text: &str) -> Option<&'static str> {
    next(text, 0).map(|found| found.2)
}

/// `text` with each secret replaced.
pub fn mask(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    while let Some((start, end, _)) = next(text, at) {
        out.push_str(&text[at..start]);
        out.push_str("[secret removed]");
        at = end;
    }
    out.push_str(&text[at..]);
    out
}

/// Lookup table of ASCII bytes that can start any secret shape, so non-matching bytes are skipped
/// without checking every prefix.
const START_BYTES: [bool; 256] = {
    let mut table = [false; 256];
    let mut i = 0;
    while i < PREFIXES.len() {
        table[PREFIXES[i].as_bytes()[0] as usize] = true;
        i += 1;
    }
    let mut i = 0;
    while i < FIXED.len() {
        table[FIXED[i].0.as_bytes()[0] as usize] = true;
        i += 1;
    }
    table[GOOGLE.as_bytes()[0] as usize] = true;
    let mut i = 0;
    while i < DB_SCHEMES.len() {
        table[DB_SCHEMES[i].as_bytes()[0] as usize] = true;
        i += 1;
    }
    table[PEM_BEGIN.as_bytes()[0] as usize] = true;
    table
};

/// The first secret that starts at or after byte `from`: its range and its shape.
fn next(text: &str, from: usize) -> Option<(usize, usize, &'static str)> {
    let bytes = text.as_bytes();
    for i in from..bytes.len() {
        let first = bytes[i];
        if !START_BYTES[first as usize] {
            continue;
        }
        // Only PEM headers may start immediately after an alphanumeric byte.
        if first != b'-' && i > 0 && bytes[i - 1].is_ascii_alphanumeric() {
            continue;
        }
        if let Some((len, shape)) = match_at(text, i) {
            return Some((i, i + len, shape));
        }
    }
    None
}

/// The length and shape of the secret that starts at byte `i`, if one does. Every shape starts with
/// ASCII, so an `i` in the middle of a character matches nothing.
fn match_at(text: &str, i: usize) -> Option<(usize, &'static str)> {
    let bytes = text.as_bytes();
    let rest = &bytes[i..];
    let first = rest[0];
    if first == b'-' {
        let after = rest.strip_prefix(PEM_BEGIN.as_bytes())?;
        // Only as far as a label can go, so that many headers without labels cost no more than
        // their length.
        let near = &after[..after.len().min(PEM_MAX_LABEL + PEM_DASHES.len())];
        let closing = find(near, PEM_DASHES.as_bytes()).filter(|at| *at <= PEM_MAX_LABEL)?;
        let label = &after[..closing];
        if !label.ends_with(b"PRIVATE KEY")
            || !label.iter().all(|b| is_upper_or_digit(b) || *b == b' ')
        {
            return None;
        }
        // The block runs to its footer, or to the end of the text when there is none.
        let header_end = PEM_BEGIN.len() + closing + PEM_DASHES.len();
        let mut footer = b"-----END ".to_vec();
        footer.extend_from_slice(label);
        footer.extend_from_slice(PEM_DASHES.as_bytes());
        return match find(&rest[header_end..], &footer) {
            Some(at) => Some((header_end + at + footer.len(), PEM_SHAPE)),
            None => Some((rest.len(), PEM_SHAPE)),
        };
    }
    if i == 0 || !bytes[i - 1].is_ascii_alphanumeric() {
        for prefix in PREFIXES {
            if prefix.as_bytes()[0] == first
                && let Some(tail) = rest.strip_prefix(prefix.as_bytes())
            {
                let run = token_run(tail);
                if run >= MIN_TOKEN_TAIL {
                    return Some((prefix.len() + run, prefix));
                }
            }
        }
        if first == b'A' {
            for (prefix, shape) in FIXED {
                if let Some(tail) = rest.strip_prefix(prefix.as_bytes())
                    && tail.len() >= FIXED_TAIL
                    && tail[..FIXED_TAIL].iter().all(is_upper_or_digit)
                {
                    return Some((prefix.len() + FIXED_TAIL, shape));
                }
            }
            if let Some(tail) = rest.strip_prefix(GOOGLE.as_bytes()) {
                let run = token_run(tail);
                if run >= GOOGLE_TAIL {
                    return Some((GOOGLE.len() + run, GOOGLE_SHAPE));
                }
            }
        }
        for scheme in DB_SCHEMES {
            if scheme.as_bytes()[0] == first
                && rest.starts_with(scheme.as_bytes())
                && let Some(end) = db_url_with_password(&text[i..], scheme.len())
            {
                return Some((end, DB_SHAPE));
            }
        }
    }
    None
}

/// The length of the `scheme://user:pass@host...` at the start of `s`, if it has a password before
/// the `@` of its authority that is neither empty nor all `*`.
///
/// Only the authority is looked at before the password is found. It ends at the next `/`, so a long
/// run of schemes, each with its `//`, costs no more than its length.
fn db_url_with_password(s: &str, scheme_len: usize) -> Option<usize> {
    let is_end = |c: char| c.is_whitespace() || "\"'<>)]".contains(c);
    let rest = &s[scheme_len..];
    let authority_end = rest
        .find(|c: char| is_end(c) || "/?#".contains(c))
        .unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let at = authority.rfind('@')?;
    let (_, password) = authority[..at].split_once(':')?;
    if password.trim_matches('*').is_empty() {
        return None;
    }
    let tail = &rest[authority_end..];
    let end = authority_end + tail.find(is_end).unwrap_or(tail.len());
    Some(scheme_len + end)
}

fn token_run(s: &[u8]) -> usize {
    let is_token = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-';
    s.iter().take_while(|b| is_token(b)).count()
}

fn is_upper_or_digit(b: &u8) -> bool {
    b.is_ascii_uppercase() || b.is_ascii_digit()
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TAIL: &str = "abcdefghijklmnop0123";

    #[test]
    fn tokens_with_known_prefixes_are_found() {
        for prefix in PREFIXES {
            let text = format!("key: {prefix}{TAIL} end");
            assert_eq!(first_shape(&text), Some(prefix), "{prefix}");
        }
    }

    #[test]
    fn prose_about_the_format_passes() {
        assert_eq!(first_shape("keys start with myllra_sk_ and more"), None);
        assert_eq!(first_shape(&format!("xmyllra_sk_{TAIL}")), None);
        assert_eq!(first_shape("ghp_short"), None);
        assert_eq!(first_shape("postgres://user@host/db"), None);
        assert_eq!(first_shape("postgres://user:***@host/db"), None);
        assert_eq!(first_shape("-----BEGIN PUBLIC KEY-----"), None);
    }

    #[test]
    fn other_shapes_are_found() {
        let aws = "id AKIAABCDEFGHIJKLMNOP";
        assert_eq!(first_shape(aws), Some("AWS access key id (AKIA...)"));
        let google = format!("AIza{}", "x".repeat(35));
        assert_eq!(first_shape(&google), Some(GOOGLE_SHAPE));
        let db = "url=postgres://me:hunter2@db.example.com/x";
        assert_eq!(first_shape(db), Some(DB_SHAPE));
        let pem = "-----BEGIN OPENSSH PRIVATE KEY-----\nabc\n-----END OPENSSH PRIVATE KEY-----";
        assert_eq!(first_shape(pem), Some(PEM_SHAPE));
        assert_eq!(
            first_shape("-----BEGIN RSA PRIVATE KEY-----\n"),
            Some(PEM_SHAPE)
        );
    }

    #[test]
    fn masking_keeps_the_rest() {
        let text = format!("a sk-ant-{TAIL} b ghp_{TAIL}");
        assert_eq!(mask(&text), "a [secret removed] b [secret removed]");
        assert_eq!(mask("nothing here ä"), "nothing here ä");
    }

    #[test]
    fn the_whole_url_is_masked() {
        let text = "a postgres://me:pw@db/x?y=1 b";
        assert_eq!(mask(text), "a [secret removed] b");
        assert_eq!(mask("(mysql://u:p@h)"), "([secret removed])");
    }

    /// Text up to 64 MiB is scanned, so no shape may look at the rest of it from every place.
    #[test]
    fn long_runs_of_almost_secrets_take_no_longer_than_their_length() {
        for unit in [
            "postgres://",
            "postgres://a:",
            "-----BEGIN ",
            "-----BEGIN A",
        ] {
            let text = unit.repeat(256 * 1024 / unit.len());
            let start = std::time::Instant::now();
            assert_eq!(first_shape(&text), None, "{unit}");
            assert_eq!(mask(&text).len(), text.len());
            let took = start.elapsed();
            assert!(
                took < std::time::Duration::from_secs(10),
                "{unit}: {took:?}"
            );
        }
    }

    #[test]
    fn text_around_multibyte_characters_is_safe() {
        assert_eq!(first_shape("ä日本ghp_"), None);
        assert_eq!(first_shape(&format!("日ghp_{TAIL}")), Some("ghp_"));
    }
}
