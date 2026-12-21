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
//! - [`int_of_text`]: `int(str)`, base 10.
//! - [`isspace`] and [`strip`]: `str.isspace()` and `str.strip()`.
//! - `str.title()`: [`title`], by CPython's casing; `str.lower()`:
//!   [`lower`], by the same.
//! - `str.isdigit()`: [`isdigit`].
//! - For К3's UTM parse ([`crate::utm`]), what `re` reads in a `str`
//!   pattern: [`is_word`] is `\w` (and so `\b`), [`isspace`] is `\s` too,
//!   and [`matches_ignoring_case`] a letter under `(?i:…)`.
//!
//! Each builtin reads whitespace and underscores by rules of its own, and
//! they stay apart here: `float()` and `int()` take an underscore only
//! between digits, `Decimal()` drops every one wherever it stands. Each
//! reads a Unicode decimal digit as its ASCII one, by CPython's own table of
//! them, and `str.title()` cases by CPython's own casing: both are
//! `contract/py.json`, which `tests/rust_py_contract.py` exports from the
//! interpreter and this module embeds ([`Unicode`]).

use std::collections::HashMap;
use std::sync::{LazyLock, OnceLock};

use chrono::{
    DateTime, Datelike, NaiveDate, NaiveDateTime, Offset, TimeDelta, TimeZone, Timelike, Utc,
};
use chrono_tz::Tz;
use serde_json::Value;

/// The file, as built into this binary.
pub const PY_JSON: &str = include_str!("../../../contract/py.json");

/// CPython 3.14's Unicode facts the builtins here read
/// (`tests/rust_py_contract.py`): read once, never a second copy by hand.
#[derive(Debug)]
pub struct Unicode {
    /// `unicodedata.unidata_version` of the Python that wrote the file.
    pub unicode_version: String,
    /// The first code point of each run of ten decimal digits, 0 to 9.
    decimal_runs: Vec<u32>,
    cased: Vec<(u32, u32)>,
    case_ignorable: Vec<(u32, u32)>,
    lower: HashMap<char, String>,
    title: HashMap<char, String>,
    /// What `re` matches `\w` with in a `str` pattern.
    word: Vec<(u32, u32)>,
    /// The characters `str.isdigit()` takes.
    digit: Vec<(u32, u32)>,
    /// Each letter `core/utm_classify.py` reads under `(?i:…)`, and every
    /// character `re` matches it with.
    ignorecase: HashMap<char, Vec<char>>,
}

impl Unicode {
    /// The tables of `text`, the file's JSON, or what in it is not theirs.
    pub fn read(text: &str) -> Result<Unicode, String> {
        let json: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
        let list = |key: &str| {
            json.get(key)
                .and_then(Value::as_array)
                .ok_or_else(|| format!("{key} is not a list"))
        };
        let strings = |key: &str| -> Result<Vec<&str>, String> {
            list(key)?
                .iter()
                .map(|item| {
                    item.as_str()
                        .ok_or_else(|| format!("{key}: {item} is not text"))
                })
                .collect()
        };
        let code = |hex: &str| u32::from_str_radix(hex, 16).map_err(|error| error.to_string());
        let ranges = |key: &str| -> Result<Vec<(u32, u32)>, String> {
            strings(key)?
                .into_iter()
                .map(|range| {
                    let (first, last) = range
                        .split_once('-')
                        .ok_or_else(|| format!("{key}: {range} is not a range"))?;
                    Ok((code(first)?, code(last)?))
                })
                .collect()
        };
        let mapping = |key: &str| -> Result<HashMap<char, String>, String> {
            strings(key)?
                .into_iter()
                .map(|entry| {
                    let (from, to) = entry
                        .split_once(':')
                        .ok_or_else(|| format!("{key}: {entry} is not CODE:MAPPING"))?;
                    let from = char::from_u32(code(from)?)
                        .ok_or_else(|| format!("{key}: {entry} is not a character"))?;
                    Ok((from, to.to_owned()))
                })
                .collect()
        };
        let decimal_runs = list("decimal_runs")?
            .iter()
            .map(|start| {
                start
                    .as_u64()
                    .and_then(|start| u32::try_from(start).ok())
                    .ok_or_else(|| format!("decimal_runs: {start} is not a code point"))
            })
            .collect::<Result<Vec<u32>, String>>()?;
        let ignorecase = json
            .get("ignorecase")
            .and_then(Value::as_object)
            .ok_or("ignorecase is not an object")?
            .iter()
            .map(|(letter, matched)| {
                let mut letters = letter.chars();
                let (Some(letter), None) = (letters.next(), letters.next()) else {
                    return Err(format!("ignorecase: {letter} is not one letter"));
                };
                let matched = matched
                    .as_array()
                    .ok_or_else(|| format!("ignorecase: {letter} is not a list"))?
                    .iter()
                    .map(|hex| {
                        hex.as_str()
                            .ok_or_else(|| format!("ignorecase: {hex} is not text"))
                            .and_then(code)
                            .and_then(|code| {
                                char::from_u32(code)
                                    .ok_or_else(|| format!("ignorecase: {code:X} is no character"))
                            })
                    })
                    .collect::<Result<Vec<char>, String>>()?;
                Ok((letter, matched))
            })
            .collect::<Result<HashMap<char, Vec<char>>, String>>()?;
        Ok(Unicode {
            unicode_version: json
                .get("unicode_version")
                .and_then(Value::as_str)
                .ok_or("unicode_version is not text")?
                .to_owned(),
            decimal_runs,
            cased: ranges("cased")?,
            case_ignorable: ranges("case_ignorable")?,
            lower: mapping("lower")?,
            title: mapping("title")?,
            word: ranges("word")?,
            digit: ranges("digit")?,
            ignorecase,
        })
    }

    /// The tables built into this binary.
    pub fn embedded() -> &'static Unicode {
        &UNICODE
    }
}

static UNICODE: LazyLock<Unicode> = LazyLock::new(|| {
    // Read and held to the interpreter by the contract test: a file that
    // does not read is a defect of the build, never of a payload.
    Unicode::read(PY_JSON).expect("contract/py.json is the tables CPython exported")
});

/// Whether `code` lies in one of `ranges`, sorted and inclusive.
fn in_ranges(ranges: &[(u32, u32)], code: u32) -> bool {
    let at = ranges.partition_point(|&(first, _)| first <= code);
    at > 0 && code <= ranges[at - 1].1
}

/// `Py_UNICODE_TODECIMAL`: the value of a Unicode decimal digit.
pub fn decimal_value(c: char) -> Option<u8> {
    let code = u32::from(c);
    let runs = &UNICODE.decimal_runs;
    let at = runs.partition_point(|&start| start <= code);
    let start = *runs.get(at.checked_sub(1)?)?;
    u8::try_from(code - start).ok().filter(|value| *value < 10)
}

/// `_PyUnicode_IsCased`.
pub fn is_cased(c: char) -> bool {
    in_ranges(&UNICODE.cased, u32::from(c))
}

/// `_PyUnicode_IsCaseIgnorable`.
pub fn is_case_ignorable(c: char) -> bool {
    in_ranges(&UNICODE.case_ignorable, u32::from(c))
}

/// `str.title()`: CPython's `do_title`. A character after a cased one is
/// lowercased (a capital sigma by the final-sigma rule,
/// `handle_capital_sigma`), any other titlecased, each by its full mapping
/// (`ß` titlecases to `Ss`, `ﬁ` to `Fi`).
pub fn title(text: &str) -> String {
    const CAPITAL_SIGMA: char = '\u{3a3}';
    let chars: Vec<char> = text.chars().collect();
    let mut titled = String::with_capacity(text.len());
    let mut previous_is_cased = false;
    for (at, &c) in chars.iter().enumerate() {
        if previous_is_cased && c == CAPITAL_SIGMA {
            titled.push(final_sigma(&chars, at));
        } else {
            let mapping = if previous_is_cased {
                &UNICODE.lower
            } else {
                &UNICODE.title
            };
            match mapping.get(&c) {
                Some(mapped) => titled.push_str(mapped),
                None => titled.push(c),
            }
        }
        previous_is_cased = is_cased(c);
    }
    titled
}

/// `handle_capital_sigma`: `ς` where the sigma ends a word — a cased
/// character before it, past the case-ignorable ones, and none after.
fn final_sigma(chars: &[char], at: usize) -> char {
    let before = chars[..at].iter().rev().find(|c| !is_case_ignorable(**c));
    let mut final_ = before.is_some_and(|c| is_cased(*c));
    if final_ {
        let after = chars[at + 1..].iter().find(|c| !is_case_ignorable(**c));
        final_ = after.is_none_or(|c| !is_cased(*c));
    }
    if final_ { '\u{3c2}' } else { '\u{3c3}' }
}

/// `str.lower()`: CPython's `do_lower`. Each character by its full mapping
/// (`İ` lowercases to `i̇`, two characters), a capital sigma by the
/// final-sigma rule (`handle_capital_sigma`).
pub fn lower(text: &str) -> String {
    const CAPITAL_SIGMA: char = '\u{3a3}';
    if text.is_ascii() {
        return text.to_ascii_lowercase();
    }
    let chars: Vec<char> = text.chars().collect();
    let mut lowered = String::with_capacity(text.len());
    for (at, &c) in chars.iter().enumerate() {
        if c == CAPITAL_SIGMA {
            lowered.push(final_sigma(&chars, at));
        } else {
            match UNICODE.lower.get(&c) {
                Some(mapped) => lowered.push_str(mapped),
                None => lowered.push(c),
            }
        }
    }
    lowered
}

/// `\w` in a `str` pattern (`SRE_UNI_IS_WORD`: `str.isalnum()` or `_`), as
/// `re` itself matches it. Not Rust's `\w`, which takes the combining marks,
/// the joiners and every connector punctuation and leaves out `½` and `²`.
pub fn is_word(c: char) -> bool {
    in_ranges(&UNICODE.word, u32::from(c))
}

/// `str.isdigit()`: one character or more, each a digit (a decimal one, or
/// one like `²` or `①` that `int()` does not read).
pub fn isdigit(text: &str) -> bool {
    !text.is_empty()
        && text
            .chars()
            .all(|c| in_ranges(&UNICODE.digit, u32::from(c)))
}

/// Whether `re` matches `c` with the letter `letter` under `(?i:…)` in a
/// `str` pattern: `i` takes `İ` and `ı` as well as `I`. Answered only for
/// the letters `core/utm_classify.py` reads so (the contract's
/// `ignorecase`); any other is matched as itself.
pub fn matches_ignoring_case(letter: char, c: char) -> bool {
    match UNICODE.ignorecase.get(&letter) {
        Some(matched) => matched.contains(&c),
        None => c == letter,
    }
}

/// The letters [`matches_ignoring_case`] answers from the interpreter.
pub fn letters_ignoring_case() -> Vec<char> {
    let mut letters: Vec<char> = UNICODE.ignorecase.keys().copied().collect();
    letters.sort_unstable();
    letters
}

/// `_PyUnicode_TransformDecimalAndSpaceToASCII`, which `float()` and
/// `int()` read a text through: an ASCII text as it is; in any other, a
/// character below U+007F kept, whitespace a space, a decimal digit its
/// ASCII digit, and the first other character the end of it, written `?`,
/// which no number reads.
fn decimal_and_space_to_ascii(text: &str) -> Vec<u8> {
    if text.is_ascii() {
        return text.as_bytes().to_vec();
    }
    let mut ascii = Vec::with_capacity(text.len());
    for c in text.chars() {
        if u32::from(c) < 0x7f {
            ascii.push(u8::try_from(u32::from(c)).unwrap_or(b'?'));
        } else if isspace(c) {
            ascii.push(b' ');
        } else if let Some(digit) = decimal_value(c) {
            ascii.push(b'0' + digit);
        } else {
            ascii.push(b'?');
            break;
        }
    }
    ascii
}

/// `sys.get_int_max_str_digits()`'s default: `int()` of a text with more
/// digits raises.
pub const INT_MAX_STR_DIGITS: usize = 4300;

/// `int(text)`, base 10: CPython's `PyLong_FromUnicodeObject`, the text
/// through [`decimal_and_space_to_ascii`] and then `PyLong_FromString`: C's
/// whitespace, a sign, digits with one underscore at most between two of
/// them, C's whitespace, the end. Whether it is negative and its digits as
/// written, or `None` where Python raises `ValueError` — a NUL anywhere, and
/// more than [`INT_MAX_STR_DIGITS`] digits, included.
pub fn int_of_text(text: &str) -> Option<(bool, String)> {
    let ascii = decimal_and_space_to_ascii(text);
    let space = |b: u8| matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r');
    let at = |i: usize| ascii.get(i).copied().unwrap_or(0);
    let mut i = 0;
    while space(at(i)) {
        i += 1;
    }
    let negative = match at(i) {
        b'-' => {
            i += 1;
            true
        }
        b'+' => {
            i += 1;
            false
        }
        _ => false,
    };
    if at(i) == b'_' {
        return None;
    }
    let mut digits = String::new();
    let mut previous = 0u8;
    while at(i).is_ascii_digit() || at(i) == b'_' {
        if at(i) == b'_' {
            if previous == b'_' {
                return None;
            }
        } else {
            digits.push(char::from(at(i)));
        }
        previous = at(i);
        i += 1;
    }
    if previous == b'_' || digits.is_empty() || digits.len() > INT_MAX_STR_DIGITS {
        return None;
    }
    while space(at(i)) {
        i += 1;
    }
    // The C string ends at a NUL; Python then raises unless it was the end.
    (i == ascii.len()).then_some((negative, digits))
}

/// The zone a naive datetime means to Python: the web process's local zone
/// (`TZ=Europe/Kyiv` in production), in which asyncpg's encoder reads one
/// (`datetime.astimezone`). Set once by the worker's `main` from the
/// worker's own `TZ` ([`zone_of`]), which docker-compose.yml holds equal to
/// web's. Unset, as in the tests, it is UTC: the zone CI's Python runs in,
/// and the contracts are generated in. `None` is a zone this build cannot
/// name, in which a naive datetime is not read.
static LOCAL_ZONE: OnceLock<Option<Tz>> = OnceLock::new();

/// Python's local zone from here on; false when it was already set.
pub fn set_local_zone(zone: Option<Tz>) -> bool {
    LOCAL_ZONE.set(zone).is_ok()
}

/// Python's local zone ([`LOCAL_ZONE`]).
pub fn local_zone() -> Option<Tz> {
    *LOCAL_ZONE.get().unwrap_or(&Some(Tz::UTC))
}

/// The zone glibc reads for a process, from its `TZ` and `/etc/localtime`'s
/// link: `TZ` set and empty is UTC; a name, with POSIX's optional leading
/// colon, is that zone; unset, the zone `/etc/localtime` links to, and UTC
/// without one. `None` where neither names a zone this build knows (a POSIX
/// rule string, a copied file).
pub fn zone_of(
    tz: Option<&str>,
    localtime_link: Option<&str>,
    localtime_exists: bool,
) -> Option<Tz> {
    match tz {
        Some("") => Some(Tz::UTC),
        Some(name) => name.strip_prefix(':').unwrap_or(name).parse().ok(),
        None => match localtime_link {
            Some(target) => target
                .rsplit_once("zoneinfo/")
                .and_then(|(_, name)| name.parse().ok()),
            None if localtime_exists => None,
            None => Some(Tz::UTC),
        },
    }
}

/// The zone this process's C library reads ([`zone_of`]), from `TZ` and
/// `/etc/localtime`: Python's local zone in a process set as web's is. The
/// worker sets it once at start ([`set_local_zone`]).
pub fn process_zone() -> Option<Tz> {
    let tz = std::env::var("TZ").ok();
    let localtime = std::path::Path::new("/etc/localtime");
    let link = std::fs::read_link(localtime).ok();
    zone_of(
        tz.as_deref(),
        link.as_deref().and_then(std::path::Path::to_str),
        localtime.exists(),
    )
}

/// `datetime.astimezone(utc)` of a naive datetime in `zone`, as CPython
/// computes it: `local_timezone_from_local`, whose `local_to_seconds` (fold
/// 0, as `fromisoformat` makes every datetime) finds the instant whose local
/// time is the datetime's — in a gap, the later of the two candidates, in a
/// fold the earlier — then the offset in force at that instant subtracted
/// from the datetime, its microseconds kept. `local(u)` is what
/// `localtime()` answers, the zone's offset at `u`.
pub fn naive_instant(local: NaiveDateTime, zone: Tz) -> Option<NaiveDateTime> {
    const MAX_FOLD_SECONDS: i64 = 24 * 3600;
    let offset_at = |u: i64| -> Option<i64> {
        let instant = DateTime::from_timestamp(u, 0)?.naive_utc();
        Some(i64::from(
            zone.offset_from_utc_datetime(&instant)
                .fix()
                .local_minus_utc(),
        ))
    };
    let local_of = |u: i64| -> Option<i64> { Some(u + offset_at(u)?) };
    // The datetime's fields to the second, counted as if they were UTC.
    let t = local.with_nanosecond(0)?.and_utc().timestamp();
    let a = local_of(t)? - t;
    let u1 = t - a;
    let t1 = local_of(u1)?;
    let b = if t1 == t {
        // One answer found; an earlier one, a fold before it, is looked for.
        let u2 = u1 - MAX_FOLD_SECONDS;
        let b = local_of(u2)? - u2;
        if a == b {
            return local.checked_sub_signed(TimeDelta::seconds(offset_at(u1)?));
        }
        b
    } else {
        t1 - u1
    };
    let u2 = t - b;
    let t2 = local_of(u2)?;
    let u = if t2 == t {
        u2
    } else if t1 == t {
        u1
    } else {
        // In the gap.
        u1.max(u2)
    };
    local.checked_sub_signed(TimeDelta::seconds(offset_at(u)?))
}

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
}

/// `float(text)`: CPython's `PyFloat_FromString`, step by step.
pub fn float_of_text(text: &str) -> FloatText {
    // `_PyUnicode_TransformDecimalAndSpaceToASCII`: a Unicode decimal digit
    // is read as its ASCII one (`float('١٢')` is 12.0), and any other
    // character outside ASCII and whitespace ends the text as `?`.
    let ascii = decimal_and_space_to_ascii(text);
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

/// `Decimal(text)` up to the number: [`DecimalText`]. The text is first
/// `numeric_as_ascii(text, strip_ws=1, ignore_underscores=1)`: whitespace
/// stripped from both ends, every underscore dropped, a character up to
/// U+007F kept, whitespace a space, a Unicode decimal digit its ASCII one,
/// and anything else (a NUL included) the whole text unreadable.
pub fn decimal_text(text: &str) -> DecimalText {
    let mut ascii = String::with_capacity(text.len());
    for c in strip(text).chars().filter(|c| *c != '_') {
        if ('\u{1}'..='\u{7f}').contains(&c) {
            ascii.push(c);
        } else if isspace(c) {
            ascii.push(' ');
        } else if let Some(digit) = decimal_value(c) {
            ascii.push(char::from(b'0' + digit));
        } else {
            return DecimalText::Invalid;
        }
    }
    let body = ascii.to_ascii_lowercase();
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

    /// The instant `astimezone(utc)` computes, a year outside 1..9999
    /// included (what asyncpg does with one is the caller's,
    /// [`PyDateTime::utc`]): an aware datetime's local time less its offset,
    /// and a naive one's read in Python's local zone ([`local_zone`]) as
    /// CPython reads it ([`naive_instant`]). `None` only for a naive one
    /// when that zone is not one this build can name.
    pub fn instant(&self) -> Option<NaiveDateTime> {
        match self.offset_us {
            Some(offset) => self
                .local()?
                .checked_sub_signed(TimeDelta::microseconds(offset)),
            None => naive_instant(self.local()?, local_zone()?),
        }
    }

    /// `core.pg_orders_write._as_utc`, the instant an order's decision and
    /// an expense's comparison read: an aware datetime's, and a naive one's
    /// wall time as though it were UTC, where asyncpg sends it in Python's
    /// local zone ([`PyDateTime::instant`]).
    pub fn as_utc(&self) -> Option<NaiveDateTime> {
        match self.offset_us {
            Some(_) => self.instant(),
            None => self.local(),
        }
    }

    /// `self.astimezone(timezone.utc)`, which is what asyncpg's
    /// timestamptz encoder sends: `None` when the instant falls outside
    /// Python's years 1..9999, where Python raises `OverflowError` and
    /// asyncpg a `DataError`, and for a naive datetime in a zone this build
    /// cannot name ([`PyDateTime::instant`]).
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
///   day, of a day that exists: CPython 3.14.11 refuses `2024-01-00T24:00`,
///   which 3.14.10 read as 1 January;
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
        if (1..=days).contains(&day) {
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
        // Day 00 has no next day: CPython 3.14.11 refuses it, 3.14.10 did not.
        assert_eq!(parsed("2024-01-00T24:00"), None);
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
        // A naive one in the local zone, UTC unless the worker set one.
        let naive = fromisoformat("2024-01-05T10:00:00").unwrap();
        assert_eq!(
            naive.utc().map(|at| at.to_rfc3339()).as_deref(),
            Some("2024-01-05T10:00:00+00:00")
        );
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
        // `_PyUnicode_TransformDecimalAndSpaceToASCII`: Unicode digits and
        // whitespace are ASCII's; any other character outside ASCII refuses.
        assert_eq!(value("١٢"), Some(12.0));
        assert_eq!(value("\u{3000}１.５"), Some(1.5));
        assert_eq!(float_of_text("١٫٥"), FloatText::NotAFloat);
        assert_eq!(float_of_text("½"), FloatText::NotAFloat);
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
        // `numeric_as_ascii`: Unicode whitespace stripped, Unicode digits
        // ASCII's, every underscore dropped.
        assert_eq!(decimal_text("\u{a0}1"), decimal_text("1"));
        assert_eq!(decimal_text("１２"), decimal_text("12"));
        assert_eq!(decimal_text("١_٢"), decimal_text("12"));
        assert_eq!(decimal_text("1\u{a0}2"), DecimalText::Invalid);
        assert_eq!(decimal_text("½"), DecimalText::Invalid);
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
        assert_eq!(
            at("2026-02-01T10:00:00").instant().map(|i| i.to_string()),
            Some("2026-02-01 10:00:00".to_owned()),
            "a naive one in the local zone, UTC here"
        );
        assert_eq!(
            at("2026-02-01T10:00:00").as_utc(),
            at("2026-02-01T10:00:00+00:00").instant(),
            "`_as_utc`: its wall time as though UTC"
        );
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
            fromisoformat("2026-09-07T14:31:22")
                .unwrap()
                .instant()
                .map(|i| i.to_string()),
            Some("2026-09-07 14:31:22".to_owned()),
            "a naive one in the local zone, UTC here"
        );
    }

    #[test]
    fn strip_is_pythons() {
        assert_eq!(strip("\u{1c} a \u{3000}"), "a");
        assert_eq!(strip("\u{180e}a"), "\u{180e}a");
    }
}
