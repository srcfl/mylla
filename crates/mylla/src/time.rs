//! Times as people and Myllra write them, always in UTC.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The latest time that is shown or read: the end of the year 9999, in milliseconds.
const MAX_MS: i64 = 253_402_300_799_999;

/// Now, in milliseconds since 1970, as this machine's clock has it.
pub fn now_ms() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

/// A time in milliseconds since 1970, to the second: `2026-12-15 12:00:00Z`.
pub fn shown(wall_ms: i64) -> String {
    let secs = wall_ms.div_euclid(1000);
    let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let (year, month, day) = civil(days);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}Z",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60
    )
}

/// Reads `2026-12-15`, `2026-12-15T12:00:00Z`, or RFC 3339 with an offset and parts of a second,
/// such as `2026-12-15T13:00:00.5+01:00`. A space may stand for the `T`. Milliseconds since 1970.
pub fn parse(text: &str) -> Option<i64> {
    let text = text.trim();
    let (date, rest) = match text.find(['T', 't', ' ']) {
        Some(at) => (&text[..at], Some(&text[at + 1..])),
        None => (text, None),
    };
    let mut parts = date.splitn(3, '-');
    let year: i64 = number(parts.next()?, 4)?;
    let month: i64 = number(parts.next()?, 2)?;
    let day: i64 = number(parts.next()?, 2)?;
    if !(1..=12).contains(&month) || day < 1 || day > days_in(year, month) {
        return None;
    }
    let mut ms = days(year, month, day) * 86_400_000;
    if let Some(rest) = rest {
        let (clock, offset) = rest.split_at(rest.find(['Z', 'z', '+', '-'])?);
        let (clock, fraction) = clock.split_once('.').unwrap_or((clock, ""));
        let mut clock = clock.split(':');
        let hour: i64 = number(clock.next()?, 2)?;
        let minute: i64 = number(clock.next()?, 2)?;
        let second: i64 = clock.next().map_or(Some(0), |s| number(s, 2))?;
        if clock.next().is_some() || hour > 23 || minute > 59 || second > 60 {
            return None;
        }
        if !fraction.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let millis = format!("{fraction:0<3}");
        let millis: i64 = millis.get(..3)?.parse().ok()?;
        ms += ((hour * 60 + minute) * 60 + second) * 1000 + millis;
        ms -= match offset {
            "Z" | "z" => 0,
            offset => {
                let sign = if offset.starts_with('-') { -1 } else { 1 };
                let (hours, minutes) = offset[1..].split_once(':')?;
                let minutes = number(hours, 2)? * 60 + number(minutes, 2)?;
                sign * minutes * 60_000
            }
        };
    }
    (0..=MAX_MS).contains(&ms).then_some(ms)
}

/// Reads a length of time such as `90s`, `5m`, `2h` or `1d`. A number alone is seconds.
pub fn parse_duration(text: &str) -> Option<Duration> {
    let text = text.trim();
    let (number, unit) = match text.find(|c: char| !c.is_ascii_digit()) {
        Some(at) => text.split_at(at),
        None => (text, "s"),
    };
    let number: u64 = number.parse().ok()?;
    let unit = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        _ => return None,
    };
    Some(Duration::from_secs(number.checked_mul(unit)?))
}

/// A number of exactly `digits` digits.
fn number(text: &str, digits: usize) -> Option<i64> {
    let is_number = text.len() == digits && text.bytes().all(|b| b.is_ascii_digit());
    is_number.then(|| text.parse().ok()).flatten()
}

fn days_in(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Howard Hinnant's days-from-civil: the days since 1970-01-01.
fn days(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// And the other way: year, month and day.
fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_utc() {
        assert_eq!(shown(0), "1970-01-01 00:00:00Z");
        assert_eq!(shown(1_765_800_000_000), "2025-12-15 12:00:00Z");
        assert_eq!(shown(951_782_400_000), "2000-02-29 00:00:00Z");
        assert_eq!(shown(-1000), "1969-12-31 23:59:59Z");
    }

    #[test]
    fn times_are_read_as_they_are_shown() {
        for ms in [0, 951_782_400_000, 1_765_800_000_000, 4_102_444_799_000] {
            let text = shown(ms);
            assert_eq!(parse(&text), Some(ms), "{text}");
        }
        assert_eq!(parse("2025-12-15"), Some(1_765_756_800_000));
        assert_eq!(parse("2025-12-15T12:00:00Z"), Some(1_765_800_000_000));
        assert_eq!(
            parse("2025-12-15T13:00:00.25+01:00"),
            Some(1_765_800_000_250)
        );
        assert_eq!(parse("2025-12-15T11:30:00-00:30"), Some(1_765_800_000_000));
        assert_eq!(parse("2025-12-15t12:00z"), Some(1_765_800_000_000));
        for bad in [
            "",
            "yesterday",
            "2025-13-01",
            "2025-02-29",
            "2025-12-15T12:00:00",
            "2025-12-15T25:00:00Z",
            "25-12-15",
            "1969-12-31",
            "2025-12-15T12:00:00+0100",
        ] {
            assert_eq!(parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn durations_have_a_unit() {
        assert_eq!(parse_duration("90"), Some(Duration::from_secs(90)));
        assert_eq!(parse_duration("5m"), Some(Duration::from_secs(300)));
        assert_eq!(parse_duration("2h"), Some(Duration::from_secs(7200)));
        assert_eq!(parse_duration("1d"), Some(Duration::from_secs(86_400)));
        for bad in ["", "m", "5 m", "5w", "-5m", "99999999999999999999d"] {
            assert_eq!(parse_duration(bad), None, "{bad}");
        }
    }
}
