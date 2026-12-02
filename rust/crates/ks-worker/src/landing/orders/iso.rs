//! `datetime.fromisoformat` as CPython 3.14 runs it: the C module
//! (`Modules/_datetimemodule.c`), not `_pydatetime`, which reads some
//! strings differently. Ported function for function, over the string's
//! UTF-8 bytes with the terminating NUL the C code reads: `datetime_fromisoformat`,
//! `_find_isoformat_datetime_separator`, `parse_isoformat_date`,
//! `iso_to_ymd`, `parse_isoformat_time`, `parse_hh_mm_ss_ff`, the offset's
//! bound (`new_timezone`) and the date and time checks the constructor makes.
//!
//! Every error is `None`: the order parse catches `ValueError` and keeps no
//! timestamp. The contract holds this module to CPython on a few hundred
//! strings (`iso_cases` in `contract/orders.json`).

use chrono::{Datelike, Duration, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

/// What CPython makes of a string: the datetime's fields, and its offset
/// when the string carries one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Parsed {
    pub local: NaiveDateTime,
    /// The offset from UTC in microseconds; `None` for a naive datetime.
    pub offset_us: Option<i64>,
}

impl Parsed {
    /// The instant, for a datetime with an offset: the local time less the
    /// offset, as `astimezone(utc)` computes it.
    pub fn instant(&self) -> Option<NaiveDateTime> {
        let offset = self.offset_us?;
        self.local
            .checked_sub_signed(Duration::microseconds(offset))
    }

    /// `datetime.isoformat()`: the microseconds when there are any, the
    /// offset as `+HH:MM`, with seconds and microseconds when they are not
    /// zero.
    pub fn isoformat(&self) -> String {
        let mut text = format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
            self.local.year(),
            self.local.month(),
            self.local.day(),
            self.local.hour(),
            self.local.minute(),
            self.local.second()
        );
        let micros = self.local.nanosecond() / 1_000;
        if micros != 0 {
            text.push_str(&format!(".{micros:06}"));
        }
        if let Some(offset) = self.offset_us {
            let sign = if offset < 0 { '-' } else { '+' };
            let offset = offset.unsigned_abs();
            let (seconds, micros) = (offset / 1_000_000, offset % 1_000_000);
            text.push_str(&format!(
                "{sign}{:02}:{:02}",
                seconds / 3600,
                seconds / 60 % 60
            ));
            if seconds % 60 != 0 || micros != 0 {
                text.push_str(&format!(":{:02}", seconds % 60));
            }
            if micros != 0 {
                text.push_str(&format!(".{micros:06}"));
            }
        }
        text
    }
}

/// The byte at `i`, and the terminating NUL past the end.
fn at(bytes: &[u8], i: usize) -> u8 {
    bytes.get(i).copied().unwrap_or(0)
}

fn is_digit(c: u8) -> bool {
    c.is_ascii_digit()
}

/// `parse_digits`: `count` digits from `p` into `value`, or `None`.
fn parse_digits(bytes: &[u8], p: usize, value: &mut i64, count: usize) -> Option<usize> {
    for i in 0..count {
        let c = at(bytes, p + i);
        if !is_digit(c) {
            return None;
        }
        *value = *value * 10 + i64::from(c - b'0');
    }
    Some(p + count)
}

/// `_find_isoformat_datetime_separator`, -1 included.
fn separator(bytes: &[u8]) -> i64 {
    let len = bytes.len() as i64;
    if len == 7 {
        return 7;
    }
    if at(bytes, 4) == b'-' {
        if at(bytes, 5) == b'W' {
            if len < 8 {
                return -1;
            }
            if len > 8 && at(bytes, 8) == b'-' {
                if len == 9 {
                    return -1;
                }
                if len > 10 && is_digit(at(bytes, 10)) {
                    return 8;
                }
                return 10;
            }
            return 8;
        }
        return 10;
    }
    if at(bytes, 4) == b'W' {
        let mut idx = 7usize;
        while (idx as i64) < len && is_digit(at(bytes, idx)) {
            idx += 1;
        }
        if idx < 9 {
            return idx as i64;
        }
        return if idx.is_multiple_of(2) { 7 } else { 8 };
    }
    8
}

/// `is_leap`, for any year the parse can produce (0 included).
fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// `ymd_to_ord`: 0001-01-01 is day 1.
fn ymd_to_ord(year: i64, month: i64, day: i64) -> i64 {
    let before = year - 1;
    let days_before_year = before * 365 + before / 4 - before / 100 + before / 400;
    let days_before_month: i64 = (1..month).map(|m| days_in_month(year, m)).sum();
    days_before_year + days_before_month + day
}

/// `iso_to_ymd`, or `None` where it refuses.
fn iso_to_ymd(iso_year: i64, iso_week: i64, iso_day: i64) -> Option<(i64, i64, i64)> {
    if !(1..=9999).contains(&iso_year) {
        return None;
    }
    if iso_week <= 0 || iso_week >= 53 {
        let first_weekday = (ymd_to_ord(iso_year, 1, 1) + 6) % 7;
        let long_year = first_weekday == 3 || (first_weekday == 2 && is_leap(iso_year));
        if !(iso_week == 53 && long_year) {
            return None;
        }
    }
    if iso_day <= 0 || iso_day >= 8 {
        return None;
    }
    let first_day = ymd_to_ord(iso_year, 1, 1);
    let first_weekday = (first_day + 6) % 7;
    let mut week1_monday = first_day - first_weekday;
    if first_weekday > 3 {
        week1_monday += 7;
    }
    let ordinal = week1_monday + (iso_week - 1) * 7 + iso_day - 1;
    let date = NaiveDate::from_num_days_from_ce_opt(i32::try_from(ordinal).ok()?)?;
    Some((
        i64::from(date.year()),
        i64::from(date.month()),
        i64::from(date.day()),
    ))
}

/// `parse_isoformat_date`, the date running up to `len` (the separator,
/// which is -1 where the C code passes `(size_t)-1`). `(year, month, day)`,
/// or `None` where the C function fails.
fn parse_date(bytes: &[u8], len: i64) -> Option<(i64, i64, i64)> {
    let mut year = 0;
    let mut p = parse_digits(bytes, 0, &mut year, 4)?;
    let uses_separator = at(bytes, p) == b'-';
    if uses_separator {
        p += 1;
    }
    if at(bytes, p) == b'W' {
        p += 1;
        let (mut week, mut day) = (0, 0);
        p = parse_digits(bytes, p, &mut week, 2)?;
        if (p as i64) < len || len < 0 {
            if uses_separator {
                let c = at(bytes, p);
                p += 1;
                if c != b'-' {
                    return None;
                }
            }
            p = parse_digits(bytes, p, &mut day, 1)?;
        } else {
            day = 1;
        }
        if p as i64 != len {
            return None;
        }
        return iso_to_ymd(year, week, day);
    }
    let (mut month, mut day) = (0, 0);
    p = parse_digits(bytes, p, &mut month, 2)?;
    if uses_separator {
        let c = at(bytes, p);
        p += 1;
        if c != b'-' {
            return None;
        }
    }
    p = parse_digits(bytes, p, &mut day, 2)?;
    if p as i64 != len {
        return None;
    }
    Some((year, month, day))
}

/// `parse_hh_mm_ss_ff` over `start..end`: its return code (0 at the end,
/// 1 with more after it, negative on failure) and
/// `[hour, minute, second, microsecond]`.
fn hh_mm_ss_ff(bytes: &[u8], start: usize, end: usize) -> (i32, [i64; 4]) {
    let mut values = [0i64; 4];
    let mut p = start;
    let mut has_separator = true;
    for i in 0..3 {
        match parse_digits(bytes, p, &mut values[i], 2) {
            Some(next) => p = next,
            None => return (-3, values),
        }
        let c = at(bytes, p);
        p += 1;
        if i == 0 {
            has_separator = c == b':';
        }
        if c == b'.' || c == b',' {
            if i < 2 || p >= end {
                return (-3, values);
            }
            break;
        } else if p >= end {
            return (i32::from(c != 0), values);
        } else if has_separator && c == b':' {
            if i == 2 {
                return (-4, values);
            }
        } else if !has_separator {
            p -= 1;
        } else {
            return (-4, values);
        }
    }
    let to_parse = end.saturating_sub(p).min(6);
    match parse_digits(bytes, p, &mut values[3], to_parse) {
        Some(next) => p = next,
        None => return (-3, values),
    }
    // At least one digit is left here on every path the C code takes.
    if let Some(scale) = [100_000, 10_000, 1_000, 100, 10].get(to_parse.wrapping_sub(1)) {
        values[3] *= scale;
    }
    while is_digit(at(bytes, p)) {
        p += 1;
    }
    (i32::from(at(bytes, p) != 0), values)
}

/// `parse_isoformat_time` from `start` over `len` bytes: the return code
/// (0 naive, 1 with an offset, negative on failure), the time and the
/// offset in microseconds.
fn parse_time(bytes: &[u8], start: usize, len: usize) -> (i32, [i64; 4], i64) {
    let end = start + len;
    // The C loop reads its first byte before it tests the end, and stops
    // one past it.
    let mut tz = start;
    loop {
        let c = at(bytes, tz);
        if c == b'Z' || c == b'+' || c == b'-' {
            break;
        }
        tz += 1;
        if tz >= end {
            break;
        }
    }
    let (rv, time) = hh_mm_ss_ff(bytes, start, tz);
    if rv < 0 {
        return (rv, time, 0);
    }
    if tz == end {
        return (if rv == 1 { -5 } else { 0 }, time, 0);
    }
    if at(bytes, tz) == b'Z' {
        return (if at(bytes, tz + 1) != 0 { -5 } else { 1 }, time, 0);
    }
    let sign = if at(bytes, tz) == b'-' { -1 } else { 1 };
    let (rv, offset) = hh_mm_ss_ff(bytes, tz + 1, end);
    let seconds = sign * (offset[0] * 3600 + offset[1] * 60 + offset[2]);
    let micros = sign * offset[3];
    (
        if rv != 0 { -5 } else { 1 },
        time,
        seconds * 1_000_000 + micros,
    )
}

/// `datetime.fromisoformat(text)`, or `None` where CPython raises.
pub fn fromisoformat(text: &str) -> Option<Parsed> {
    // `_sanitize_isoformat_str`: under seven characters is invalid. A lone
    // surrogate, the other thing it handles, never reaches a Rust string.
    if text.chars().count() < 7 {
        return None;
    }
    let bytes = text.as_bytes();
    let len = bytes.len();
    let sep = separator(bytes);
    let (mut year, mut month, mut day) = parse_date(bytes, sep)?;
    let (mut time, mut offset) = ([0i64; 4], None);
    if (len as i64) > sep {
        // The separator may be any character: skip it by its lead byte.
        let mut p = usize::try_from(sep).ok()?;
        let lead = at(bytes, p);
        p += if lead & 0x80 == 0 {
            1
        } else {
            match lead & 0xf0 {
                0xe0 => 3,
                0xf0 => 4,
                _ => 2,
            }
        };
        let (rv, parsed, tz) = parse_time(bytes, p, len.checked_sub(p)?);
        if rv < 0 {
            return None;
        }
        time = parsed;
        if rv == 1 {
            // `new_timezone`: strictly inside a day either way.
            if tz <= -86_400_000_000 || tz >= 86_400_000_000 {
                return None;
            }
            offset = Some(tz);
        }
    }
    let [mut hour, minute, second, microsecond] = time;
    if hour == 24 && (1..=12).contains(&month) && day <= days_in_month(year, month) {
        if minute != 0 || second != 0 || microsecond != 0 {
            return None;
        }
        hour = 0;
        day += 1;
        if day > days_in_month(year, month) {
            day = 1;
            month += 1;
            if month > 12 {
                month = 1;
                year += 1;
            }
        }
    }
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return None;
    }
    if !(1..=days_in_month(year, month)).contains(&day) {
        return None;
    }
    if !(0..=23).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0..=59).contains(&second)
        || !(0..=999_999).contains(&microsecond)
    {
        return None;
    }
    let date = NaiveDate::from_ymd_opt(year as i32, month as u32, day as u32)?;
    let time = NaiveTime::from_hms_micro_opt(
        hour as u32,
        minute as u32,
        second as u32,
        microsecond as u32,
    )?;
    Some(Parsed {
        local: NaiveDateTime::new(date, time),
        offset_us: offset,
    })
}

#[cfg(test)]
mod tests {
    //! The shapes KeyCRM serves, and the corners the C code takes; the
    //! contract holds the rest to CPython.

    use super::*;

    fn iso(text: &str) -> Option<String> {
        fromisoformat(text).map(|parsed| parsed.isoformat())
    }

    #[test]
    fn keycrms_shapes() {
        assert_eq!(
            iso("2026-09-07T14:31:22+04:00").as_deref(),
            Some("2026-09-07T14:31:22+04:00")
        );
        assert_eq!(
            iso("2026-09-07 14:31:22+00:00").as_deref(),
            Some("2026-09-07T14:31:22+00:00")
        );
        assert_eq!(
            iso("2026-09-07T14:31:22.000000+00:00").as_deref(),
            Some("2026-09-07T14:31:22+00:00")
        );
        assert_eq!(
            iso("2026-09-07T14:31:22.5Z").as_deref(),
            Some("2026-09-07T14:31:22.500000+00:00")
        );
        assert_eq!(iso("2026-09-07").as_deref(), Some("2026-09-07T00:00:00"));
    }

    #[test]
    fn the_corners_of_the_c_parser() {
        // Basic formats, week dates and a separator of any character.
        assert_eq!(iso("20260907").as_deref(), Some("2026-09-07T00:00:00"));
        assert_eq!(iso("2026-W01-1").as_deref(), Some("2025-12-29T00:00:00"));
        assert_eq!(iso("2026W011").as_deref(), Some("2025-12-29T00:00:00"));
        assert_eq!(
            iso("2026-09-07é10:00").as_deref(),
            Some("2026-09-07T10:00:00")
        );
        // More than six fraction digits are cut, not rounded.
        assert_eq!(
            iso("2026-09-07T10:00:00.1234569").as_deref(),
            Some("2026-09-07T10:00:00.123456")
        );
        // Hour 24 is the next midnight, and only with nothing after it.
        assert_eq!(
            iso("2026-12-31T24:00").as_deref(),
            Some("2027-01-01T00:00:00")
        );
        assert_eq!(iso("2026-12-31T24:00:01"), None);
        // An offset is only bounded as a whole.
        assert_eq!(
            iso("2026-09-07T10:00+05:99").as_deref(),
            Some("2026-09-07T10:00:00+06:39")
        );
        assert_eq!(iso("2026-09-07T10:00+24:00"), None);
        assert_eq!(
            iso("2026-09-07T10:00-00:00:01.5").as_deref(),
            Some("2026-09-07T10:00:00-00:00:01.500000")
        );
        assert_eq!(iso("2026-02-30T10:00"), None);
        assert_eq!(iso("2026-09-07T10:00x"), None);
        assert_eq!(iso("short"), None);
        assert_eq!(iso("0000-01-01"), None);
    }

    #[test]
    fn the_instant_is_the_local_time_less_the_offset() {
        let parsed = fromisoformat("2026-09-07T14:31:22+04:00").unwrap();
        assert_eq!(parsed.instant().unwrap().to_string(), "2026-09-07 10:31:22");
        assert_eq!(
            fromisoformat("2026-09-07T14:31:22").unwrap().instant(),
            None
        );
    }
}
