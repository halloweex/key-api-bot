//! Python's own answers for the values a KeyCRM payload carries, where
//! Rust's would differ: what К2's landing ports need to read a payload as
//! the Python app reads it, in one place for all of them (the buyers, the
//! orders, the stock levels). Each function is one CPython 3.14 behaviour,
//! held to the interpreter's own answers by the contracts under `contract/`
//! (`buyers.json`, `orders.json`, `stocks.json`).
//!
//! - [`fromisoformat`]: `datetime.fromisoformat`, as the C implementation
//!   (`_datetime`) answers it. That is the one CPython runs; the
//!   pure-Python `_pydatetime` beside it parts from it on strings KeyCRM
//!   never serves, and the C one decides.
//! - [`float_of_text`]: `float(str)`, the value or the error it raises.
//! - [`float_repr`]: `repr(float)`, which `str()` of a float is, and
//!   [`repr_digits`], its digits, which `Decimal(str(f))` reads.
//! - [`decimal_text`]: what `decimal.Decimal(str)` reads, up to the number.
//! - [`isspace`] and [`strip`]: `str.isspace()` and `str.strip()`.
//!
//! Each builtin reads whitespace and underscores by rules of its own, and
//! they stay apart here: `float()` takes an underscore only between digits,
//! `Decimal()` drops every one wherever it stands.

use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, TimeDelta, Utc};

/// `str.isspace()`: CPython's `Py_UNICODE_ISSPACE`, which 3.14 answers true
/// for these code points and no other: Unicode's White_Space, and the four
/// ASCII separators U+001C..U+001F that Rust's `char::is_whitespace` leaves
/// out.
pub fn isspace(c: char) -> bool {
    matches!(
        c,
        '\t'..='\r'
            | '\u{1c}'..='\u{20}'
            | '\u{85}'
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202f}'
            | '\u{205f}'
            | '\u{3000}'
    )
}

/// `str.strip()` with no argument.
pub fn strip(text: &str) -> &str {
    text.trim_matches(isspace)
}

/// `repr(x)`, CPython's `float_repr_style == 'short'`: the fewest digits
/// that read back as `x`, in plain notation while the decimal point sits
/// between the 4th place after it and the 16th before it, otherwise as
/// `d.ddde±XX` with at least two exponent digits; `.0` on a whole number.
pub fn float_repr(x: f64) -> String {
    let sign = if x.is_sign_negative() { "-" } else { "" };
    if x == 0.0 {
        return format!("{sign}0.0");
    }
    let Some((digits, exponent)) = repr_digits(x) else {
        return if x.is_nan() {
            "nan"
        } else if x > 0.0 {
            "inf"
        } else {
            "-inf"
        }
        .to_owned();
    };
    // Python's `decpt`: the value is 0.DIGITS × 10^decpt.
    let decpt = exponent + 1;
    if decpt <= -4 || decpt > 16 {
        let (first, rest) = digits.split_at(1);
        let point = if rest.is_empty() { "" } else { "." };
        let shown = decpt - 1;
        let exponent_sign = if shown < 0 { '-' } else { '+' };
        format!(
            "{sign}{first}{point}{rest}e{exponent_sign}{:02}",
            shown.abs()
        )
    } else if decpt <= 0 {
        let zeros = "0".repeat(decpt.unsigned_abs() as usize);
        format!("{sign}0.{zeros}{digits}")
    } else {
        let decpt = decpt.unsigned_abs() as usize;
        if decpt >= digits.len() {
            let zeros = "0".repeat(decpt - digits.len());
            format!("{sign}{digits}{zeros}.0")
        } else {
            format!("{sign}{}.{}", &digits[..decpt], &digits[decpt..])
        }
    }
}

/// The digits `repr(x)` writes, without the point, and the power of ten of
/// the first of them, for a finite `x`: `1.5e-7` is `("15", -7)`,
/// `380501234567.0` is `("380501234567", 11)`, zero `("0", 0)`. These are
/// the digits `Decimal(str(x))` holds. `None` for an infinity or NaN.
pub fn repr_digits(x: f64) -> Option<(String, i32)> {
    if !x.is_finite() {
        return None;
    }
    if x == 0.0 {
        return Some(("0".to_owned(), 0));
    }
    // Rust's `{:e}` writes as few digits as Python's dtoa does: `1.2345e3`,
    // `5e-324`. Where two strings of that length read back as `x` and `x`
    // lies exactly between them, dtoa takes the even last digit and Rust may
    // take the odd: the nearest string of that length, rounded half to even
    // (`{:.N e}`), is Python's whenever it reads back as `x`.
    let shortest = format!("{:e}", x.abs());
    let significant = shortest.split_once('e').map_or(1, |(mantissa, _)| {
        mantissa.chars().filter(char::is_ascii_digit).count()
    });
    let nearest = format!("{:.*e}", significant.saturating_sub(1), x.abs());
    let chosen = if nearest.parse::<f64>() == Ok(x.abs()) {
        nearest
    } else {
        shortest
    };
    let (mantissa, exponent) = chosen.split_once('e')?;
    let exponent: i32 = exponent.parse().ok()?;
    Some((mantissa.chars().filter(|c| *c != '.').collect(), exponent))
}

/// What `float(text)` answers.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FloatText {
    /// The float Python makes of it, an infinity or NaN included.
    Value(f64),
    /// Python's `ValueError`.
    NotAFloat,
    /// Text whose only characters outside ASCII are numeric or whitespace,
    /// one numeric at least: Python's `float()` reads every Unicode decimal
    /// digit (`float('١٢')` is 12.0), and this port knows which characters
    /// are numeric but not their digits' values, so it says so instead of
    /// guessing. Python raises on such text when a character is numeric
    /// without being a decimal digit (`½`, `Ⅷ`).
    NotPorted,
}

/// `float(text)`: CPython's `PyFloat_FromString`, step by step.
pub fn float_of_text(text: &str) -> FloatText {
    // `_PyUnicode_TransformDecimalAndSpaceToASCII`: an ASCII string is used
    // as it is; in any other, whitespace becomes a space, a decimal digit
    // its ASCII digit, and the first other character ends the string as
    // `?`, which no float reads.
    let mut ascii: Vec<u8> = Vec::with_capacity(text.len());
    if text.is_ascii() {
        ascii.extend_from_slice(text.as_bytes());
    } else {
        let foreign = |c: &char| !c.is_ascii() && !isspace(*c);
        if text.chars().filter(foreign).any(|c| !c.is_numeric()) {
            return FloatText::NotAFloat;
        }
        if text.chars().any(|c| foreign(&c)) {
            return FloatText::NotPorted;
        }
        ascii.extend(
            text.chars()
                .map(|c| if c.is_ascii() { c as u8 } else { b' ' }),
        );
    }
    // `_Py_string_to_number_with_underscores_or_error`. Its search for an
    // underscore is `strchr`, which stops at a NUL.
    let nul = ascii.iter().position(|&b| b == 0).unwrap_or(ascii.len());
    let text = if ascii[..nul].contains(&b'_') {
        let mut kept = Vec::with_capacity(ascii.len());
        let mut previous = 0u8;
        for &byte in &ascii[..nul] {
            if byte == b'_' {
                // Only after a digit.
                if !previous.is_ascii_digit() {
                    return FloatText::NotAFloat;
                }
            } else {
                kept.push(byte);
                // Only before one.
                if previous == b'_' && !byte.is_ascii_digit() {
                    return FloatText::NotAFloat;
                }
            }
            previous = byte;
        }
        // Not at the end, and no NUL inside.
        if previous == b'_' || nul != ascii.len() {
            return FloatText::NotAFloat;
        }
        kept
    } else {
        ascii
    };
    // `float_from_string_inner`: C's own whitespace, then the number, which
    // must end where the text does.
    let space = |b: u8| matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r');
    let mut start = 0;
    let mut end = text.len();
    while start < end && space(text[start]) {
        start += 1;
    }
    if start == end {
        return FloatText::NotAFloat;
    }
    while start < end - 1 && space(text[end - 1]) {
        end -= 1;
    }
    let body = &text[start..end];
    let read = decimal_prefix(body);
    if read == body.len() {
        // ASCII by construction, and the grammar Rust's parser also reads:
        // both round correctly, so the float is the same.
        return std::str::from_utf8(body)
            .ok()
            .and_then(|body| body.parse::<f64>().ok())
            .map_or(FloatText::NotAFloat, FloatText::Value);
    }
    if read > 0 {
        return FloatText::NotAFloat;
    }
    infinity_or_nan(body).map_or(FloatText::NotAFloat, FloatText::Value)
}

/// How much of `s` `_Py_dg_strtod` reads: a sign, digits with at most one
/// point among or after them (one digit at least), and an exponent only
/// when digits follow its `e`. Zero when it reads nothing.
fn decimal_prefix(s: &[u8]) -> usize {
    let at = |i: usize| s.get(i).copied().unwrap_or(0);
    let mut i = 0;
    if matches!(at(i), b'+' | b'-') {
        i += 1;
    }
    let whole = i;
    while at(i).is_ascii_digit() {
        i += 1;
    }
    let mut digits = i - whole;
    if at(i) == b'.' {
        i += 1;
        let fraction = i;
        while at(i).is_ascii_digit() {
            i += 1;
        }
        digits += i - fraction;
    }
    if digits == 0 {
        return 0;
    }
    if matches!(at(i), b'e' | b'E') {
        let mut j = i + 1;
        if matches!(at(j), b'+' | b'-') {
            j += 1;
        }
        let exponent = j;
        while at(j).is_ascii_digit() {
            j += 1;
        }
        if j > exponent {
            i = j;
        }
    }
    i
}

/// `_Py_parse_inf_or_nan`, for the whole text: a sign, then `inf`,
/// `infinity` or `nan` in any case.
fn infinity_or_nan(s: &[u8]) -> Option<f64> {
    let (negative, word) = match s.first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    let word = word.to_ascii_lowercase();
    let value = match word.as_slice() {
        b"inf" | b"infinity" => f64::INFINITY,
        b"nan" => f64::NAN,
        _ => return None,
    };
    Some(if negative { -value } else { value })
}

/// What `decimal.Decimal(text)` reads in a str, up to the number: CPython
/// 3.14's C `_decimal`, measured on the interpreter, not read off PEP 515.
/// The whitespace around the text is stripped, then every underscore is
/// dropped wherever it stands, inside `NaN` and the exponent included
/// (`1__0` is 10, `N_a_N` is NaN), then it is a sign and digits with a point
/// and an exponent, or `Inf`, `Infinity`, `NaN` or `sNaN` in any case, NaN
/// with digits after it. What a number then is (a context's precision, a
/// column's, asyncpg's limits) is each caller's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecimalText {
    /// A finite number, as written.
    Number(DecimalNumber),
    Infinity {
        negative: bool,
    },
    /// `NaN`, or `sNaN` when signaling.
    NaN {
        signaling: bool,
    },
    /// Python raises `InvalidOperation`.
    Invalid,
    /// Text outside ASCII. Python reads its Unicode digits and whitespace,
    /// and this port does not: it says so instead.
    NotPorted,
}

/// A finite number as `Decimal` reads it from text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecimalNumber {
    pub negative: bool,
    /// The digits before the point, and after it: one of the two at least.
    pub whole: String,
    pub fraction: String,
    /// What follows the `e`: a sign or none, then digits; `None` without
    /// an `e`.
    pub exponent: Option<String>,
}

/// `Decimal(text)` up to the number: [`DecimalText`].
pub fn decimal_text(text: &str) -> DecimalText {
    if !text.is_ascii() {
        return DecimalText::NotPorted;
    }
    let body = strip(text)
        .chars()
        .filter(|c| *c != '_')
        .collect::<String>()
        .to_ascii_lowercase();
    let negative = body.starts_with('-');
    let unsigned = body.strip_prefix(['+', '-']).unwrap_or(&body);
    let digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    for (nan, signaling) in [("snan", true), ("nan", false)] {
        if let Some(payload) = unsigned.strip_prefix(nan) {
            return if digits(payload) {
                DecimalText::NaN { signaling }
            } else {
                DecimalText::Invalid
            };
        }
    }
    if unsigned == "inf" || unsigned == "infinity" {
        return DecimalText::Infinity { negative };
    }
    let (mantissa, exponent) = match unsigned.split_once('e') {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (unsigned, None),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let exponent_reads = exponent.is_none_or(|exponent| {
        let magnitude = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        !magnitude.is_empty() && digits(magnitude)
    });
    if !digits(whole) || !digits(fraction) || (whole.is_empty() && fraction.is_empty()) {
        return DecimalText::Invalid;
    }
    if !exponent_reads {
        return DecimalText::Invalid;
    }
    DecimalText::Number(DecimalNumber {
        negative,
        whole: whole.to_owned(),
        fraction: fraction.to_owned(),
        exponent: exponent.map(str::to_owned),
    })
}

/// A `datetime` as `fromisoformat` makes it: the fields, and the zone's
/// offset from UTC in microseconds, `None` for a naive one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PyDateTime {
    pub year: i32,
    pub month: u32,
    pub day: u32,
    pub hour: u32,
    pub minute: u32,
    pub second: u32,
    pub microsecond: u32,
    pub offset_us: Option<i64>,
}

impl PyDateTime {
    /// The fields as a naive date and time. Always one: `fromisoformat`
    /// makes no datetime outside years 1..9999.
    pub fn local(&self) -> Option<chrono::NaiveDateTime> {
        NaiveDate::from_ymd_opt(self.year, self.month, self.day)?.and_hms_micro_opt(
            self.hour,
            self.minute,
            self.second,
            self.microsecond,
        )
    }

    /// The instant of an aware datetime: the local time less the offset, as
    /// `astimezone(utc)` computes it, a year outside 1..9999 included (what
    /// asyncpg does with one is the caller's, [`PyDateTime::utc`]). `None`
    /// for a naive datetime.
    pub fn instant(&self) -> Option<NaiveDateTime> {
        let offset = self.offset_us?;
        self.local()?
            .checked_sub_signed(TimeDelta::microseconds(offset))
    }

    /// `self.astimezone(timezone.utc)` for an aware datetime, which is what
    /// asyncpg's timestamptz encoder sends: `None` when the instant falls
    /// outside Python's years 1..9999, where Python raises `OverflowError`
    /// and asyncpg a `DataError`. A naive datetime is `None` here too: its
    /// meaning is the Python process's local zone, which this port does not
    /// know (`landing::buyers`' docs).
    pub fn utc(&self) -> Option<DateTime<Utc>> {
        let instant = self.instant()?;
        (1..=9999)
            .contains(&instant.year())
            .then(|| instant.and_utc())
    }

    /// `datetime.isoformat()`: the microseconds when there are any, the
    /// offset as `+HH:MM`, with its seconds and microseconds when they are
    /// not zero.
    pub fn isoformat(&self) -> String {
        let mut text = format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
            self.year, self.month, self.day, self.hour, self.minute, self.second
        );
        if self.microsecond != 0 {
            text.push_str(&format!(".{:06}", self.microsecond));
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

/// `datetime.fromisoformat(text)`, or `None` where it raises `ValueError`.
///
/// CPython 3.14's C parser, which reads the string's UTF-8 bytes up to the
/// terminating NUL, step by step:
///
/// - the date is `YYYY-MM-DD`, `YYYYMMDD`, `YYYY-Www[-D]` or `YYYYWww[D]`,
///   and where it ends is decided by the characters at 4, 5, 8 and 10;
/// - the separator after it is any one character: `T`, a space, `é`, an
///   emoji or a NUL;
/// - the time is `HH[[:]MM[[:]SS[{.,}f…]]]`; up to six fraction digits are
///   read and the rest dropped, and without the colons a digit after the
///   seconds starts the fraction (`100000123` is 10:00:00.123);
/// - the zone is the first `Z`, `+` or `-` in the time. One character other
///   than `.` or `,` may stand between the time and it (`10:00:00 +04:00`),
///   and so may anything after six fraction digits; with no zone the time
///   must end where the text does;
/// - after the zone, and after a time with none, a NUL ends the text as C's
///   terminator would (`10:00:00+04:00\0x` is refused, `…+04:00\0` is not);
/// - the zone's offset is `HH[[:]MM[[:]SS[{.,}f…]]]` with nothing after it,
///   strictly inside ±24 h, its minutes and seconds not range-checked
///   (`+00:60` is an hour);
/// - `24:00`, with no minute, second or fraction, is midnight of the next
///   day;
/// - every field is then checked: years 1..9999, the month's own days.
pub fn fromisoformat(text: &str) -> Option<PyDateTime> {
    // `_sanitize_isoformat_str` counts characters, not bytes.
    if text.chars().count() < 7 {
        return None;
    }
    let bytes = text.as_bytes();
    let separator = separator_at(bytes)?;
    let (mut year, mut month, mut day) = date_part(bytes, separator)?;
    let mut time = Time::default();
    if bytes.len() > separator {
        // The separator is one character, however many bytes it takes. The
        // date before it was all ASCII, so it starts on a character.
        let width = text
            .get(separator..)
            .and_then(|rest| rest.chars().next())
            .map_or(1, char::len_utf8);
        time = time_part(bytes.get(separator + width..)?)?;
    }
    if let Some(offset) = time.offset_us
        && offset.unsigned_abs() >= 86_400_000_000
    {
        return None;
    }
    if time.hour == 24 && (1..=12).contains(&month) {
        let days = days_in_month(year, month);
        if day <= days {
            if time.minute != 0 || time.second != 0 || time.microsecond != 0 {
                return None;
            }
            time.hour = 0;
            day += 1;
            if day > days {
                day = 1;
                month += 1;
                if month > 12 {
                    month = 1;
                    year += 1;
                }
            }
        }
    }
    let valid = (1..=9999).contains(&year)
        && (1..=12).contains(&month)
        && (1..=days_in_month(year, month)).contains(&day)
        && time.hour <= 23
        && time.minute <= 59
        && time.second <= 59;
    valid.then_some(PyDateTime {
        year,
        month,
        day,
        hour: time.hour,
        minute: time.minute,
        second: time.second,
        microsecond: time.microsecond,
        offset_us: time.offset_us,
    })
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Time {
    hour: u32,
    minute: u32,
    second: u32,
    microsecond: u32,
    offset_us: Option<i64>,
}

/// A byte of the text, or C's terminator past its end.
fn byte(bytes: &[u8], at: usize) -> u8 {
    bytes.get(at).copied().unwrap_or(0)
}

/// `parse_digits`: `count` ASCII digits from `at`, and where they end.
fn digits(bytes: &[u8], at: usize, count: usize) -> Option<(u32, usize)> {
    let mut value = 0u32;
    for i in 0..count {
        let digit = byte(bytes, at + i);
        if !digit.is_ascii_digit() {
            return None;
        }
        value = value * 10 + u32::from(digit - b'0');
    }
    Some((value, at + count))
}

/// `_find_isoformat_datetime_separator`, on bytes.
fn separator_at(bytes: &[u8]) -> Option<usize> {
    let len = bytes.len();
    if len == 7 {
        return Some(7);
    }
    if byte(bytes, 4) == b'-' {
        if byte(bytes, 5) == b'W' {
            if len > 8 && byte(bytes, 8) == b'-' {
                if len == 9 {
                    return None;
                }
                if len > 10 && byte(bytes, 10).is_ascii_digit() {
                    return Some(8);
                }
                return Some(10);
            }
            return Some(8);
        }
        return Some(10);
    }
    if byte(bytes, 4) == b'W' {
        let mut at = 7;
        while at < len && byte(bytes, at).is_ascii_digit() {
            at += 1;
        }
        if at < 9 {
            return Some(at);
        }
        return Some(if at % 2 == 0 { 7 } else { 8 });
    }
    Some(8)
}

/// `parse_isoformat_date`, the date running up to the separator.
fn date_part(bytes: &[u8], len: usize) -> Option<(i32, u32, u32)> {
    let (year, mut at) = digits(bytes, 0, 4)?;
    let dashes = byte(bytes, at) == b'-';
    if dashes {
        at += 1;
    }
    if byte(bytes, at) == b'W' {
        let (week, after) = digits(bytes, at + 1, 2)?;
        at = after;
        let weekday = if at < len {
            if dashes {
                if byte(bytes, at) != b'-' {
                    return None;
                }
                at += 1;
            }
            digits(bytes, at, 1)?.0
        } else {
            1
        };
        return iso_to_ymd(year, week, weekday);
    }
    let (month, after) = digits(bytes, at, 2)?;
    at = after;
    if dashes {
        if byte(bytes, at) != b'-' {
            return None;
        }
        at += 1;
    }
    let (day, _) = digits(bytes, at, 2)?;
    Some((i32::try_from(year).ok()?, month, day))
}

/// `iso_to_ymd`: an ISO year, week and weekday as a date of the calendar,
/// which may lie in the year beside it.
fn iso_to_ymd(year: u32, week: u32, weekday: u32) -> Option<(i32, u32, u32)> {
    let year = i32::try_from(year)
        .ok()
        .filter(|y| (1..=9999).contains(y))?;
    let january_first = NaiveDate::from_ymd_opt(year, 1, 1)?.num_days_from_ce();
    if week == 0 || week >= 53 {
        // 53 weeks in a year starting on a Thursday, or a leap year starting
        // on a Wednesday: C's `ymd_to_ord(...) % 7`, Sunday 0.
        let first = january_first % 7;
        if !(week == 53 && (first == 4 || (first == 3 && is_leap(year)))) {
            return None;
        }
    }
    if !(1..=7).contains(&weekday) {
        return None;
    }
    // `iso_week1_monday`: the Monday at or before 1 January, or the next one
    // when 1 January is a Friday, Saturday or Sunday.
    let first_weekday = (january_first + 6) % 7;
    let mut monday = january_first - first_weekday;
    if first_weekday > 3 {
        monday += 7;
    }
    let ordinal = monday + i32::try_from((week - 1) * 7 + weekday - 1).ok()?;
    let date = NaiveDate::from_num_days_from_ce_opt(ordinal)?;
    Some((date.year(), date.month(), date.day()))
}

fn is_leap(year: i32) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// `parse_isoformat_time`: the time, then the zone.
fn time_part(bytes: &[u8]) -> Option<Time> {
    let end = bytes.len();
    // A do-while from the first byte: an empty time leaves the mark one
    // past its end, where the time's own digits are then not found.
    let mut zone = 0;
    loop {
        if matches!(byte(bytes, zone), b'Z' | b'+' | b'-') {
            break;
        }
        zone += 1;
        if zone >= end {
            break;
        }
    }
    let (trailing, [hour, minute, second, microsecond]) = clock(bytes, 0, zone)?;
    let mut time = Time {
        hour,
        minute,
        second,
        microsecond,
        offset_us: None,
    };
    if zone == end {
        return (!trailing).then_some(time);
    }
    if byte(bytes, zone) == b'Z' {
        time.offset_us = Some(0);
        return (byte(bytes, zone + 1) == 0).then_some(time);
    }
    let sign: i64 = if byte(bytes, zone) == b'-' { -1 } else { 1 };
    let (trailing, [hours, minutes, seconds, fraction]) = clock(bytes, zone + 1, end)?;
    if trailing {
        return None;
    }
    let whole = i64::from(hours) * 3600 + i64::from(minutes) * 60 + i64::from(seconds);
    time.offset_us = Some(sign * (whole * 1_000_000 + i64::from(fraction)));
    Some(time)
}

/// `parse_hh_mm_ss_ff` over `bytes[from..end]`, though its digits and the
/// byte after them may be read past `end`, as C reads them: the hour,
/// minute, second and microsecond, and whether anything was left over (C's
/// return value 1). `None` is C's negative return.
fn clock(bytes: &[u8], from: usize, end: usize) -> Option<(bool, [u32; 4])> {
    let mut fields = [0u32; 4];
    let mut at = from;
    let mut colons = true;
    for (i, field) in fields.iter_mut().take(3).enumerate() {
        let (value, after) = digits(bytes, at, 2)?;
        *field = value;
        let next = byte(bytes, after);
        at = after + 1;
        if i == 0 {
            colons = next == b':';
        }
        if next == b'.' || next == b',' {
            // A decimal mark on the hour or the minute.
            if i < 2 {
                return None;
            }
            break;
        } else if at >= end {
            return Some((next != 0, fields));
        } else if colons && next == b':' {
            // A colon after the seconds.
            if i == 2 {
                return None;
            }
        } else if !colons {
            at -= 1;
        } else {
            return None;
        }
    }
    // After the decimal mark, or without colons at the byte after the
    // seconds: the fraction, of which nothing is a refusal.
    let count = end.saturating_sub(at).min(6);
    if count == 0 {
        return None;
    }
    let (value, after) = digits(bytes, at, count)?;
    let scale = [100_000, 10_000, 1_000, 100, 10, 1][count - 1];
    fields[3] = value * scale;
    let mut at = after;
    while byte(bytes, at).is_ascii_digit() {
        at += 1;
    }
    Some((byte(bytes, at) != 0, fields))
}

#[cfg(test)]
mod tests {
    //! The cases the module's docs name; the contract holds the rest to
    //! Python's own answers.

    use super::*;

    type Fields = (i32, u32, u32, u32, u32, u32, u32, Option<i64>);

    fn parsed(text: &str) -> Option<Fields> {
        fromisoformat(text).map(|d| {
            (
                d.year,
                d.month,
                d.day,
                d.hour,
                d.minute,
                d.second,
                d.microsecond,
                d.offset_us,
            )
        })
    }

    #[test]
    fn the_shapes_keycrm_serves() {
        assert_eq!(
            parsed("2026-09-07T14:31:22.000000+00:00"),
            Some((2026, 9, 7, 14, 31, 22, 0, Some(0)))
        );
        assert_eq!(
            parsed("2026-09-07T14:31:22+04:00"),
            Some((2026, 9, 7, 14, 31, 22, 0, Some(14_400_000_000)))
        );
        assert_eq!(
            parsed("2026-09-07T14:31:22"),
            Some((2026, 9, 7, 14, 31, 22, 0, None))
        );
        assert_eq!(parsed("2026-09-07"), Some((2026, 9, 7, 0, 0, 0, 0, None)));
    }

    #[test]
    fn what_the_c_parser_accepts_beyond_the_pure_python_one() {
        let plus_4 = Some(14_400_000_000);
        assert_eq!(
            parsed("2024-01-05T10:00:00 +04:00"),
            Some((2024, 1, 5, 10, 0, 0, 0, plus_4))
        );
        assert_eq!(
            parsed("2024-01-05T10:00:00+04:00\0"),
            Some((2024, 1, 5, 10, 0, 0, 0, plus_4))
        );
        assert_eq!(parsed("2024-01-05T10:00:00+04:00\0x"), None);
        assert_eq!(
            parsed("2024-01-05é10:00"),
            Some((2024, 1, 5, 10, 0, 0, 0, None))
        );
        assert_eq!(parsed("2024-01-05T10:00:00.+04:00"), None);
        assert_eq!(
            parsed("2024-01-05T24:00"),
            Some((2024, 1, 6, 0, 0, 0, 0, None))
        );
        assert_eq!(parsed("2024-01-05T10:00:00+24:00"), None);
        assert_eq!(
            parsed("2024-01-05T10:00:00+00:60"),
            Some((2024, 1, 5, 10, 0, 0, 0, Some(3_600_000_000)))
        );
    }

    #[test]
    fn an_aware_instant_outside_years_1_to_9999_is_asyncpgs_data_error() {
        let early = fromisoformat("0001-01-01T00:00:00+04:00").unwrap();
        assert_eq!(early.utc(), None);
        let late = fromisoformat("9999-12-31T23:00:00-02:00").unwrap();
        assert_eq!(late.utc(), None);
        let naive = fromisoformat("2024-01-05T10:00:00").unwrap();
        assert_eq!(naive.utc(), None);
        let fine = fromisoformat("2024-01-05T10:00:00+02:00").unwrap();
        assert_eq!(
            fine.utc().unwrap().to_rfc3339(),
            "2024-01-05T08:00:00+00:00"
        );
    }

    #[test]
    fn float_of_text_reads_as_python_reads() {
        let value = |text| match float_of_text(text) {
            FloatText::Value(v) => Some(v),
            _ => None,
        };
        assert_eq!(value(" 12.5 "), Some(12.5));
        assert_eq!(value("1_000"), Some(1000.0));
        assert_eq!(value("1__0"), None);
        assert_eq!(value("1e400"), Some(f64::INFINITY));
        assert!(value("-NaN").unwrap().is_nan());
        assert_eq!(value("\u{a0}12\u{a0}"), Some(12.0));
        assert_eq!(value("\u{1c}12"), None);
        assert_eq!(value("1."), Some(1.0));
        assert_eq!(value("."), None);
        assert_eq!(float_of_text("١٢"), FloatText::NotPorted);
        assert_eq!(float_of_text("١٫٥"), FloatText::NotAFloat);
    }

    #[test]
    fn float_repr_is_pythons() {
        for (x, repr) in [
            (1e16, "1e+16"),
            (1e15, "1000000000000000.0"),
            (1e-5, "1e-05"),
            (1e-4, "0.0001"),
            (1.5e-7, "1.5e-07"),
            (123_456_789_012_345_680.0, "1.2345678901234568e+17"),
            (-0.0, "-0.0"),
            (380_501_234_567.0, "380501234567.0"),
            (1e22, "1e+22"),
            (5e-324, "5e-324"),
            (0.1, "0.1"),
            (2.675, "2.675"),
            (1.5e16, "1.5e+16"),
            (1.2345e-7, "1.2345e-07"),
            (1e100, "1e+100"),
            (123_456.789, "123456.789"),
            // Exactly between …333.2 and …333.3: dtoa's even digit.
            (1_767_992_716_437_333.2, "1767992716437333.2"),
            (2_113_587_819_602.906_2, "2113587819602.9062"),
            (f64::NEG_INFINITY, "-inf"),
            (f64::NAN, "nan"),
        ] {
            assert_eq!(float_repr(x), repr);
        }
    }

    #[test]
    fn repr_digits_are_the_digits_repr_writes() {
        let digits = repr_digits;
        assert_eq!(digits(1.5e-7), Some(("15".to_owned(), -7)));
        assert_eq!(
            digits(380_501_234_567.0),
            Some(("380501234567".to_owned(), 11))
        );
        assert_eq!(digits(-2.675), Some(("2675".to_owned(), 0)));
        assert_eq!(digits(0.0), Some(("0".to_owned(), 0)));
        assert_eq!(
            digits(2_113_587_819_602.906_2),
            Some(("21135878196029062".to_owned(), 12))
        );
        assert_eq!(digits(f64::INFINITY), None);
        assert_eq!(digits(f64::NAN), None);
    }

    #[test]
    fn decimal_text_drops_every_underscore_and_reads_the_rest_as_written() {
        let number = |text| match decimal_text(text) {
            DecimalText::Number(n) => Some((n.negative, n.whole, n.fraction, n.exponent)),
            _ => None,
        };
        let some = |negative, whole: &str, fraction: &str, exponent: Option<&str>| {
            Some((
                negative,
                whole.to_owned(),
                fraction.to_owned(),
                exponent.map(str::to_owned),
            ))
        };
        assert_eq!(number(" 409.00 "), some(false, "409", "00", None));
        assert_eq!(number("1__0"), some(false, "10", "", None));
        assert_eq!(number("_-1_.5_e+0_7"), some(true, "1", "5", Some("+07")));
        assert_eq!(number("\u{1c}.5\u{1f}"), some(false, "", "5", None));
        assert_eq!(number("5."), some(false, "5", "", None));
        assert_eq!(number("1E-5"), some(false, "1", "", Some("-5")));
        assert_eq!(decimal_text("N_a_N"), DecimalText::NaN { signaling: false });
        assert_eq!(
            decimal_text("-sNaN007"),
            DecimalText::NaN { signaling: true }
        );
        assert_eq!(
            decimal_text("in_f"),
            DecimalText::Infinity { negative: false }
        );
        assert_eq!(
            decimal_text("-Infinity"),
            DecimalText::Infinity { negative: true }
        );
        for invalid in [
            "", " ", "_", ".", "-", "1e", "e5", "1e+", "--1", "1 0", "_ 1", "nanx", "nan1.5",
            "infinit", "1e5e5", "1\0", "0x10",
        ] {
            assert_eq!(decimal_text(invalid), DecimalText::Invalid, "{invalid:?}");
        }
        assert_eq!(decimal_text("\u{a0}1"), DecimalText::NotPorted);
        assert_eq!(decimal_text("１２"), DecimalText::NotPorted);
    }

    #[test]
    fn the_instant_and_isoformat_are_pythons() {
        let at = |text| fromisoformat(text).unwrap();
        assert_eq!(
            at("2026-02-01T10:00:00+04:00")
                .instant()
                .map(|i| i.to_string()),
            Some("2026-02-01 06:00:00".to_owned())
        );
        assert_eq!(
            at("0001-01-01T00:00:00+04:00").instant().map(|i| i.year()),
            Some(0),
            "past year 1, which only `utc` refuses"
        );
        assert_eq!(at("2026-02-01T10:00:00").instant(), None);
        assert_eq!(
            at("2026-02-01T10:00:00.5-00:00:01.5").isoformat(),
            "2026-02-01T10:00:00.500000-00:00:01.500000"
        );
        assert_eq!(
            at("20260201T100000Z").isoformat(),
            "2026-02-01T10:00:00+00:00"
        );
        assert_eq!(at("2026-02-01").isoformat(), "2026-02-01T00:00:00");
    }

    // The orders' own port of `fromisoformat` held these, as `isoformat()`
    // shows them; they hold the shared one now.

    fn iso(text: &str) -> Option<String> {
        fromisoformat(text).map(|parsed| parsed.isoformat())
    }

    #[test]
    fn keycrms_shapes_as_isoformat_writes_them() {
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

    #[test]
    fn strip_is_pythons() {
        assert_eq!(strip("\u{1c} a \u{3000}"), "a");
        assert_eq!(strip("\u{180e}a"), "\u{180e}a");
    }
}
