//! Timestamp data type implementation

use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

use super::date::{is_digits, parse_date_part};

/// Timestamp data type (microseconds since Unix epoch)
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timestamp {
    /// Microseconds since Unix epoch
    micros: i64,
}

impl Timestamp {
    /// Create a timestamp from microseconds
    pub fn from_micros(micros: i64) -> Self {
        Self { micros }
    }

    /// Create a timestamp from milliseconds (saturating on overflow)
    pub fn from_millis(millis: i64) -> Self {
        Self {
            micros: millis.saturating_mul(1000),
        }
    }

    /// Create a timestamp from seconds (saturating on overflow)
    pub fn from_secs(secs: i64) -> Self {
        Self {
            micros: secs.saturating_mul(1_000_000),
        }
    }

    /// Get current timestamp
    pub fn now() -> Self {
        let duration = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();

        Self {
            micros: duration.as_micros() as i64,
        }
    }

    /// Get timestamp in microseconds
    pub fn as_micros(&self) -> i64 {
        self.micros
    }

    /// Get timestamp as u64 for indexing, clamping negative values to 0.
    /// Pre-epoch timestamps don't exist in practice, but this prevents
    /// silent corruption if a negative value leaks through.
    pub fn as_micros_u64(&self) -> u64 {
        self.micros.max(0) as u64
    }

    /// Get timestamp in milliseconds
    pub fn as_millis(&self) -> i64 {
        self.micros / 1000
    }

    /// Get timestamp in seconds
    pub fn as_secs(&self) -> i64 {
        self.micros / 1_000_000
    }

    /// Get raw value (microseconds) - used for generic access
    pub fn value(&self) -> i64 {
        self.micros
    }

    /// Check if timestamp is in range
    pub fn in_range(&self, start: Timestamp, end: Timestamp) -> bool {
        self.micros >= start.micros && self.micros <= end.micros
    }

    /// Parse an ISO 8601 date/datetime string into a Timestamp.
    /// Supports: "2024-01-15", "2024-01-15 10:30:00", "2024-01-15T10:30:00",
    /// and integer microseconds. Returns None if the string doesn't match.
    /// Used for comparing TIMESTAMP columns against text literals in WHERE
    /// clauses (e.g. `WHERE ts > '2024-01-01'`).
    /// Render as `YYYY-MM-DD HH:MM:SS[.ffffff]` — the inverse of
    /// [`Timestamp::parse_iso`] (fractional part only when non-zero).
    /// div_euclid/rem_euclid keep pre-epoch (negative) times correct.
    /// 🔴 round-21: existed as the CAST(x AS TEXT) escape hatch before this
    /// — that path fell back to Rust's `{:?}` Debug output.
    pub fn to_iso(&self) -> String {
        let day = self.micros.div_euclid(86_400_000_000);
        let rest = self.micros.rem_euclid(86_400_000_000);
        let date = super::Date::from_days(day as i32).to_iso();
        let h = rest / 3_600_000_000;
        let m = (rest % 3_600_000_000) / 60_000_000;
        let s = (rest % 60_000_000) / 1_000_000;
        let us = rest % 1_000_000;
        if us == 0 {
            format!("{date} {h:02}:{m:02}:{s:02}")
        } else {
            format!("{date} {h:02}:{m:02}:{s:02}.{us:06}")
        }
    }

    /// Parse a timestamp the way every layer of the engine spells one: SQL
    /// literals on both sides of a write, WHERE comparisons, CAST, and the
    /// storage encoders' last line of defence.
    ///
    /// Accepted forms:
    /// * integer microseconds since the epoch (`1767225605000000`, `-5`);
    /// * `YYYY-MM-DD` (midnight);
    /// * `YYYY-MM-DD[T ]HH:MM[:SS[.fffffffff]]` — seconds and fraction optional;
    /// * any of those date forms may end with a zone — `Z`, `+HH:MM`,
    ///   `-HH:MM`, `+HHMM` or `+HH` — and then denotes the same instant in UTC.
    ///
    /// Every field is checked (the calendar day, hour < 24, minute and second
    /// < 60) and nothing may follow the zone, so `'2024-02-30'`,
    /// `'2024-01-15 25:00'` and `'not a timestamp'` are `None` instead of a
    /// silently wrong instant. The inverse of [`Timestamp::to_iso`].
    pub fn parse_iso(s: &str) -> Option<Timestamp> {
        // Numeric timestamps first.
        let s = s.trim();
        if let Ok(micros) = s.parse::<i64>() {
            return Some(Timestamp::from_micros(micros));
        }
        let (date_part, time_part) = match s.find(['T', ' ']) {
            Some(idx) => (&s[..idx], Some(&s[idx + 1..])),
            None => (s, None),
        };
        let days = parse_date_part(date_part)?.days() as i64;
        let (hour, minute, second, micros, zone_offset) = match time_part {
            Some(t) => {
                let (t, zone_offset) = split_zone(t)?;
                let (hour, minute, second, micros) = parse_time(t)?;
                (hour, minute, second, micros, zone_offset)
            }
            None => (0, 0, 0, 0, 0),
        };
        let local = days * 86_400_000_000
            + hour * 3_600_000_000
            + minute * 60_000_000
            + second * 1_000_000
            + micros;
        Some(Timestamp::from_micros(local.checked_sub(zone_offset)?))
    }
}

/// Split a trailing zone off the time part of a datetime: the local time,
/// and the offset to subtract from it in microseconds (zero for no zone and
/// for `Z`). A zone only follows a time — never a bare date, whose own
/// separators are minus signs.
fn split_zone(t: &str) -> Option<(&str, i64)> {
    if let Some(local) = t.strip_suffix(['Z', 'z']) {
        return Some((local, 0));
    }
    // A time has no sign of its own, so the last one starts the zone.
    let Some(sign_at) = t
        .char_indices()
        .filter(|(_, c)| *c == '+' || *c == '-')
        .map(|(i, _)| i)
        .next_back()
    else {
        return Some((t, 0));
    };
    let (local, zone) = (&t[..sign_at], &t[sign_at + 1..]);
    let sign = if t[sign_at..].starts_with('+') { 1 } else { -1 };
    Some((local, sign * parse_zone_offset(zone)?))
}

/// `HH:MM`, `HHMM` or `HH` after a sign, as microseconds east of UTC.
fn parse_zone_offset(s: &str) -> Option<i64> {
    let (hours, minutes) = match s.split_once(':') {
        Some((h, m)) => (field(h)?, field(m)?),
        None => {
            // `HH` or `HHMM` — nothing in between.
            if s.len() != 2 && s.len() != 4 {
                return None;
            }
            let (h, m) = if s.len() == 2 {
                (s, "0")
            } else {
                s.split_at(s.len() - 2)
            };
            (field(h)?, field(m)?)
        }
    };
    (hours <= 23 && minutes <= 59).then(|| (hours * 3600 + minutes * 60) * 1_000_000)
}

/// `HH:MM`, `HH:MM:SS` or `HH:MM:SS.fraction` — up to nine fraction digits,
/// cut to microseconds. Returns (hour, minute, second, microsecond).
fn parse_time(t: &str) -> Option<(i64, i64, i64, i64)> {
    let mut parts = t.split(':');
    let hour = field(parts.next()?)?;
    let minute = field(parts.next()?)?;
    let (second, micros) = match parts.next() {
        Some(token) => {
            let (sec, frac) = match token.split_once('.') {
                Some((_sec, "")) => return None, // a dangling '.'
                Some((sec, frac)) => (sec, frac),
                None => (token, ""),
            };
            let micros = if frac.is_empty() {
                0
            } else {
                if !is_digits(frac, 9) {
                    return None;
                }
                let mut nanos: i64 = frac.parse().ok()?;
                for _ in frac.len()..9 {
                    nanos *= 10;
                }
                nanos / 1_000
            };
            (field(sec)?, micros)
        }
        None => (0, 0),
    };
    if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    Some((hour, minute, second, micros))
}

/// A one- or two-digit unsigned field.
fn field(s: &str) -> Option<i64> {
    if is_digits(s, 2) {
        s.parse().ok()
    } else {
        None
    }
}

impl Default for Timestamp {
    fn default() -> Self {
        Self::now()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_timestamp_creation() {
        let ts = Timestamp::from_secs(1000);
        assert_eq!(ts.as_secs(), 1000);
        assert_eq!(ts.as_millis(), 1_000_000);
        assert_eq!(ts.as_micros(), 1_000_000_000);
    }

    #[test]
    fn test_timestamp_ordering() {
        let ts1 = Timestamp::from_secs(100);
        let ts2 = Timestamp::from_secs(200);

        assert!(ts1 < ts2);
        assert!(ts2 > ts1);
    }

    #[test]
    fn test_timestamp_range() {
        let start = Timestamp::from_secs(100);
        let end = Timestamp::from_secs(200);
        let middle = Timestamp::from_secs(150);
        let before = Timestamp::from_secs(50);

        assert!(middle.in_range(start, end));
        assert!(!before.in_range(start, end));
    }

    #[test]
    fn test_timestamp_now() {
        let ts = Timestamp::now();
        assert!(ts.as_secs() > 0);
    }

    fn micros(s: &str) -> Option<i64> {
        Timestamp::parse_iso(s).map(|t| t.as_micros())
    }

    #[test]
    fn zone_suffixes_name_the_same_instant() {
        let utc = micros("2024-01-15 10:30:00").unwrap();
        for spelling in [
            "2024-01-15T10:30:00Z",
            "2024-01-15T10:30:00z",
            "2024-01-15T10:30:00+00:00",
            "2024-01-15T10:30:00-00:00",
            "2024-01-15 12:30:00+02:00",
            "2024-01-15 12:30:00+0200",
            "2024-01-15 12:30:00+02",
            "2024-01-15T05:30:00-05:00",
            "2024-01-15T05:30:00-0500",
            "2024-01-15T05:30:00-05",
            "2024-01-15T16:00:00+05:30",
            "2024-01-15T16:00:00+0530",
        ] {
            assert_eq!(micros(spelling), Some(utc), "{spelling}");
        }
        // A zone needs a time to belong to.
        assert_eq!(micros("2024-01-15Z"), None);
        assert_eq!(micros("2024-01-15+01:00"), None);
    }

    #[test]
    fn every_field_is_checked() {
        // The old parser fell back to 0 for whatever it could not read and
        // never looked at the calendar: 2024-02-30 became March 1, 25:00 became
        // an overflow into the next day, and any text after the seconds was ignored.
        for bad in [
            "not a timestamp",
            "",
            "2024-02-30",
            "2024-02-30 10:00:00",
            "2023-02-29",
            "2024-13-01",
            "2024-00-10",
            "2024-01-00",
            "2024-01-32",
            "2024-1",
            "2024-01-15-07",
            "2024/01/15",
            "+2024-01-15",
            "2024-01-15 25:00:00",
            "2024-01-15 24:00:01",
            "2024-01-15 10:60",
            "2024-01-15 10:30:60",
            "2024-01-15 10:30:60.5",
            "2024-01-15 10",
            "2024-01-15 10:30:00:",
            "2024-01-15 10:30:00.5:1",
            "2024-01-15 10:30:00.",
            "2024-01-15 10:30:00.1234567890",
            "2024-01-15 10:30:00.abc",
            "2024-01-15 10:30:00 GMT",
            "2024-01-15T10:30:00Zulu",
            "2024-01-15T10:30:00+25:00",
            "2024-01-15T10:30:00+02:60",
            "2024-01-15T10:30:00+2:3:4",
            "2024-01-15T10:30:00+020",
            "2024-01-15T10:30:00++02:00",
            "2024-01-15T",
            "9999999-01-01",
            "9223372036854775808",
        ] {
            assert!(Timestamp::parse_iso(bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn fractions_nines_and_padding() {
        assert_eq!(
            micros("2024-01-15 10:30:00.5"),
            micros("2024-01-15 10:30:00.500000")
        );
        assert_eq!(
            micros("2024-01-15 10:30:00.123456789"),
            micros("2024-01-15 10:30:00.123456")
        );
        assert_eq!(
            micros("2024-01-15 10:30:00.000001"),
            micros("2024-01-15 10:30:00").map(|m| m + 1)
        );
        assert_eq!(micros("2024-1-5 9:7:3"), micros("2024-01-05 09:07:03"));
        assert_eq!(micros("2024-01-15T10:30"), micros("2024-01-15 10:30:00"));
        assert_eq!(micros("1767225605000000"), Some(1_767_225_605_000_000));
        assert_eq!(micros(" -5 "), Some(-5));
        assert_eq!(
            micros("2024-01-15 08:30:00.5+02:00"),
            micros("2024-01-15 06:30:00.5")
        );
    }

    #[test]
    fn to_iso_round_trips_including_before_the_epoch() {
        for s in [
            "1970-01-01 00:00:00",
            "2024-01-15 10:30:00",
            "2024-01-15 10:30:00.000001",
            "2024-01-15 10:30:00.123456",
            "1969-12-31 23:59:59.999999",
            "0001-01-01 00:00:00",
            "9999-12-31 23:59:59.999999",
        ] {
            let ts = Timestamp::parse_iso(s).unwrap();
            assert_eq!(ts.to_iso(), s);
            assert_eq!(Timestamp::parse_iso(&ts.to_iso()), Some(ts));
        }
    }
}
