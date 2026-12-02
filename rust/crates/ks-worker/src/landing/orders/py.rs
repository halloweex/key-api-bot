//! The builtins the order parse calls on a payload's values, as CPython 3.14
//! runs them on what `json.loads` makes: `int()`, `float()`,
//! `decimal.Decimal()` through `core.models.optional_decimal`, `repr()` of a
//! float, and `json.dumps` as `core.landing_rows.discount_data_json` calls
//! it. Each answers what Python answers, or names what Python raises, or
//! says that this port does not read the value (a [`Raise::Gap`]).
//!
//! WHAT IS NOT PORTED
//!
//! Text with an underscore, or with a character outside ASCII, given to
//! `int()`, `float()` or `Decimal()`. CPython reads grouping underscores,
//! Unicode digits and Unicode whitespace there, each builtin by rules of its
//! own; KeyCRM serves numbers as JSON numbers or plain ASCII text. And in
//! `discount_data`: `-0`, an integral number of 2^63 or more, and two keys
//! that become one once NUL is taken out of them. serde_json has read the
//! first two as floats, where Python may hold an int, and keeps no key
//! order to say which of the two Python keeps.

use std::collections::BTreeMap;
use std::str::FromStr;

use rust_decimal::Decimal;
use serde_json::{Map, Number, Value};

/// Why a builtin gave no value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Raise {
    /// It raises what the order parse catches (`TypeError`, `ValueError`,
    /// `KeyError`, `AttributeError`, `ArithmeticError`): the order is
    /// unparseable.
    Caught,
    /// CPython reads the value and this port does not: the batch is refused.
    Gap(&'static str),
}

/// ASCII whitespace as `int()` and `float()` strip it (`Py_ISSPACE`).
const C_SPACE: &[char] = &[' ', '\t', '\n', '\x0b', '\x0c', '\r'];
/// ASCII whitespace as `str.strip()` strips it: `Py_ISSPACE` and the four
/// separators U+001C..U+001F.
const STR_SPACE: &[char] = &[
    ' ', '\t', '\n', '\x0b', '\x0c', '\r', '\x1c', '\x1d', '\x1e', '\x1f',
];
/// `sys.get_int_max_str_digits()`'s default.
pub const INT_MAX_STR_DIGITS: usize = 4300;

/// Text this port reads: ASCII, and no underscore.
fn readable(text: &str, gap: &'static str) -> Result<(), Raise> {
    if text.is_ascii() && !text.contains('_') {
        Ok(())
    } else {
        Err(Raise::Gap(gap))
    }
}

/// A Python int, by its canonical decimal text: no leading zeros, `-` for
/// a negative, and `0` for zero.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Int(String);

impl Int {
    pub fn of_i128(n: i128) -> Int {
        Int(n.to_string())
    }

    /// The canonical form of `[+-]?[0-9]+`.
    fn of_digits(negative: bool, digits: &str) -> Int {
        let digits = digits.trim_start_matches('0');
        if digits.is_empty() {
            Int("0".to_owned())
        } else if negative {
            Int(format!("-{digits}"))
        } else {
            Int(digits.to_owned())
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        self.0.parse().ok()
    }

    pub fn text(&self) -> &str {
        &self.0
    }
}

/// `int(f)` for a finite float: toward zero, exactly. Rust's fixed-point
/// formatting writes a float's exact value.
pub fn float_int(f: f64) -> Int {
    let text = format!("{:.0}", f.trunc());
    match text.strip_prefix('-') {
        Some(digits) => Int::of_digits(true, digits),
        None => Int::of_digits(false, &text),
    }
}

/// A JSON number as Python's `json` reads it: an int when serde_json kept
/// one, else a float.
fn number_int(number: &Number) -> Int {
    if let Some(n) = number.as_i64() {
        Int::of_i128(i128::from(n))
    } else if let Some(n) = number.as_u64() {
        Int::of_i128(i128::from(n))
    } else {
        float_int(number.as_f64().unwrap_or(0.0))
    }
}

/// `int(value)`.
pub fn int(value: &Value) -> Result<Int, Raise> {
    match value {
        Value::Bool(b) => Ok(Int::of_i128(i128::from(*b))),
        Value::Number(number) => Ok(number_int(number)),
        Value::String(text) => int_text(text),
        Value::Null | Value::Array(_) | Value::Object(_) => Err(Raise::Caught),
    }
}

/// `int(text)`: ASCII whitespace round an optional sign and digits.
fn int_text(text: &str) -> Result<Int, Raise> {
    readable(text, "int() of text with an underscore or outside ASCII")?;
    let body = text.trim_matches(C_SPACE);
    let (negative, digits) = match body.as_bytes().first() {
        Some(b'-') => (true, &body[1..]),
        Some(b'+') => (false, &body[1..]),
        _ => (false, body),
    };
    if digits.is_empty()
        || !digits.bytes().all(|c| c.is_ascii_digit())
        || digits.len() > INT_MAX_STR_DIGITS
    {
        return Err(Raise::Caught);
    }
    Ok(Int::of_digits(negative, digits))
}

/// `_int_or_none`: `int(value)`, or `None` for what raises `TypeError` or
/// `ValueError`.
pub fn int_or_none(value: &Value) -> Result<Option<Int>, Raise> {
    match int(value) {
        Ok(n) => Ok(Some(n)),
        Err(Raise::Caught) => Ok(None),
        Err(gap) => Err(gap),
    }
}

/// `float(value)`.
pub fn float(value: &Value) -> Result<f64, Raise> {
    match value {
        Value::Bool(b) => Ok(if *b { 1.0 } else { 0.0 }),
        // An int is rounded to the nearest float, ties to even, by both.
        Value::Number(number) => Ok(number.as_f64().unwrap_or(0.0)),
        Value::String(text) => float_text(text),
        Value::Null | Value::Array(_) | Value::Object(_) => Err(Raise::Caught),
    }
}

/// `[+-]?(inf|infinity|nan)` or `[+-]?(digits[.digits*]|.digits)([eE][+-]?digits)?`,
/// the whole text: what `_Py_dg_strtod` and `_Py_parse_inf_or_nan` accept.
fn float_grammar(text: &str) -> bool {
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let lower = unsigned.to_ascii_lowercase();
    if matches!(lower.as_str(), "inf" | "infinity" | "nan") {
        return true;
    }
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], Some(&unsigned[at + 1..])),
        None => (unsigned, None),
    };
    let (whole, fraction) = match mantissa.split_once('.') {
        Some((whole, fraction)) => (whole, fraction),
        None => (mantissa, ""),
    };
    let digits = |part: &str| part.bytes().all(|c| c.is_ascii_digit());
    let mantissa_ok =
        digits(whole) && digits(fraction) && !(whole.is_empty() && fraction.is_empty());
    let exponent_ok = match exponent {
        None => true,
        Some(exponent) => {
            let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            !exponent.is_empty() && digits(exponent)
        }
    };
    mantissa_ok && exponent_ok
}

/// `float(text)`: ASCII whitespace round the grammar above, correctly
/// rounded by both.
fn float_text(text: &str) -> Result<f64, Raise> {
    readable(text, "float() of text with an underscore or outside ASCII")?;
    let body = text.trim_matches(C_SPACE);
    if !float_grammar(body) {
        return Err(Raise::Caught);
    }
    f64::from_str(body).map_err(|_| Raise::Caught)
}

/// A decimal number as Python's `Decimal` holds it: a sign, the
/// coefficient's digits without leading zeros (`0` for zero), and the
/// exponent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dec {
    pub negative: bool,
    pub digits: String,
    pub exponent: i64,
}

impl Dec {
    fn new(negative: bool, digits: &str, exponent: i64) -> Dec {
        let digits = digits.trim_start_matches('0');
        Dec {
            negative,
            digits: if digits.is_empty() {
                "0".to_owned()
            } else {
                digits.to_owned()
            },
            exponent,
        }
    }

    /// `Decimal(str(f))` for a finite float.
    pub fn of_float(f: f64) -> Dec {
        let (negative, digits, exponent) = shortest(f);
        let exponent = exponent - (digits.len() as i64 - 1);
        Dec::new(negative, &digits, exponent)
    }

    /// `Decimal(str(n))` for an int.
    pub fn of_int(n: &Int) -> Dec {
        match n.text().strip_prefix('-') {
            Some(digits) => Dec::new(true, digits, 0),
            None => Dec::new(false, n.text(), 0),
        }
    }

    /// `Decimal.adjusted()`.
    pub fn adjusted(&self) -> i64 {
        self.exponent + self.digits.len() as i64 - 1
    }

    fn is_zero(&self) -> bool {
        self.digits == "0"
    }

    /// `quantize(Decimal(1).scaleb(-scale), ROUND_HALF_UP)`: away from zero
    /// on a tie. The sign stays, as Python keeps `-0.00`.
    pub fn quantize(&self, scale: u32) -> Dec {
        let target = -i64::from(scale);
        if self.exponent >= target {
            let zeros = usize::try_from(self.exponent - target).unwrap_or(0);
            return Dec::new(
                self.negative,
                &format!("{}{}", self.digits, "0".repeat(zeros)),
                target,
            );
        }
        // Digits to drop from the right.
        let drop = usize::try_from(target - self.exponent).unwrap_or(usize::MAX);
        let (kept, first_dropped) = if drop > self.digits.len() {
            (String::new(), b'0')
        } else {
            let split = self.digits.len() - drop;
            (
                self.digits[..split].to_owned(),
                self.digits.as_bytes()[split],
            )
        };
        let mut kept = if kept.is_empty() {
            "0".to_owned()
        } else {
            kept
        };
        if first_dropped >= b'5' {
            kept = increment(&kept);
        }
        Dec::new(self.negative, &kept, target)
    }

    /// `core.pg_numeric.refusal` for `NUMERIC(precision, scale)`: whether
    /// the number fits. Its magnitude first, as Python asks it.
    pub fn fits(&self, precision: u32, scale: u32) -> bool {
        let whole = i64::from(precision - scale);
        if self.adjusted() >= whole {
            return false;
        }
        let rounded = self.quantize(scale);
        rounded.is_zero() || rounded.adjusted() < whole
    }

    /// The number for Postgres, once quantized: at most `precision` digits.
    /// Zero is sent unsigned, as Postgres stores it.
    pub fn to_decimal(&self) -> Option<Decimal> {
        let scale = u32::try_from(-self.exponent).ok()?;
        let mantissa = i128::from_str(&self.digits).ok()?;
        let mut number = Decimal::try_from_i128_with_scale(mantissa, scale).ok()?;
        if self.negative && !self.is_zero() {
            number.set_sign_negative(true);
        }
        Some(number)
    }

    /// `str(Decimal)` of a quantized number: plain notation, its scale's
    /// places, the sign of a negative zero kept.
    pub fn python_text(&self) -> String {
        let sign = if self.negative { "-" } else { "" };
        if self.exponent >= 0 {
            let zeros = usize::try_from(self.exponent).unwrap_or(0);
            return format!("{sign}{}{}", self.digits, "0".repeat(zeros));
        }
        let places = usize::try_from(-self.exponent).unwrap_or(0);
        let padded = if self.digits.len() <= places {
            format!(
                "{}{}",
                "0".repeat(places + 1 - self.digits.len()),
                self.digits
            )
        } else {
            self.digits.clone()
        };
        let split = padded.len() - places;
        format!("{sign}{}.{}", &padded[..split], &padded[split..])
    }
}

/// A run of decimal digits plus one.
fn increment(digits: &str) -> String {
    let mut bytes = digits.as_bytes().to_vec();
    for byte in bytes.iter_mut().rev() {
        if *byte == b'9' {
            *byte = b'0';
        } else {
            *byte += 1;
            return String::from_utf8(bytes).unwrap_or_default();
        }
    }
    format!("1{}", String::from_utf8(bytes).unwrap_or_default())
}

/// The shortest digits that read back as `f`, and the exponent that puts
/// the decimal point after the first of them: what `repr(f)` writes.
/// Rust's `{:e}` writes the same shortest digits.
fn shortest(f: f64) -> (bool, String, i64) {
    let text = format!("{:e}", f.abs());
    let (mantissa, exponent) = text.split_once('e').unwrap_or((&text, "0"));
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    (f.is_sign_negative(), digits, exponent.parse().unwrap_or(0))
}

/// `repr(f)` for a finite float: the shortest digits, in plain notation
/// from 1e-4 to under 1e16 with `.0` on a whole number, else `d.ddde±XX`.
pub fn float_repr(f: f64) -> String {
    let (negative, digits, exponent) = shortest(f);
    let sign = if negative { "-" } else { "" };
    if f == 0.0 {
        return format!("{sign}0.0");
    }
    // `decpt`: the value is 0.digits × 10^decpt.
    let decpt = exponent + 1;
    let len = digits.len() as i64;
    if decpt <= -4 || decpt > 16 {
        let (first, rest) = digits.split_at(1);
        let mantissa = if rest.is_empty() {
            first.to_owned()
        } else {
            format!("{first}.{rest}")
        };
        let exp_sign = if exponent < 0 { '-' } else { '+' };
        return format!("{sign}{mantissa}e{exp_sign}{:02}", exponent.abs());
    }
    if decpt <= 0 {
        let zeros = usize::try_from(-decpt).unwrap_or(0);
        return format!("{sign}0.{}{digits}", "0".repeat(zeros));
    }
    if decpt >= len {
        let zeros = usize::try_from(decpt - len).unwrap_or(0);
        return format!("{sign}{digits}{}.0", "0".repeat(zeros));
    }
    let (whole, fraction) = digits.split_at(usize::try_from(decpt).unwrap_or(0));
    format!("{sign}{whole}.{fraction}")
}

/// `core.models.optional_decimal`: a number or text as a `Decimal`, or
/// `None` for anything it cannot read and for an infinity or NaN.
pub fn optional_decimal(value: &Value) -> Result<Option<Dec>, Raise> {
    match value {
        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => Ok(None),
        Value::Number(number) if number.is_i64() || number.is_u64() => {
            Ok(Some(Dec::of_int(&number_int(number))))
        }
        Value::Number(number) => Ok(number.as_f64().map(Dec::of_float)),
        Value::String(text) => decimal_text(text),
    }
}

/// `Decimal(text.strip())`, finite or `None`.
fn decimal_text(text: &str) -> Result<Option<Dec>, Raise> {
    readable(
        text,
        "Decimal() of text with an underscore or outside ASCII",
    )?;
    let body = text.trim_matches(STR_SPACE);
    let (negative, unsigned) = match body.as_bytes().first() {
        Some(b'-') => (true, &body[1..]),
        Some(b'+') => (false, &body[1..]),
        _ => (false, body),
    };
    // The specials are not finite, and nothing else outside the grammar
    // reads: `None` either way.
    let lower = unsigned.to_ascii_lowercase();
    if !float_grammar(unsigned)
        || unsigned.starts_with(['+', '-'])
        || lower.starts_with("inf")
        || lower.starts_with("nan")
    {
        return Ok(None);
    }
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], &unsigned[at + 1..]),
        None => (unsigned, "0"),
    };
    // Past a billion either way the exponent is no longer one Python reads
    // exactly: its context's limits apply.
    let exponent = match i64::from_str(exponent) {
        Ok(exponent) if exponent.abs() < 1_000_000_000 => exponent,
        _ => {
            return Err(Raise::Gap(
                "Decimal() of text with an exponent of 10^9 or more",
            ));
        }
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    Ok(Some(Dec::new(
        negative,
        &format!("{whole}{fraction}"),
        exponent - fraction.len() as i64,
    )))
}

/// `core.landing_rows._discount`: the figure quantized to the column's
/// scale, or `None` when it cannot be read or does not fit.
pub fn discount(value: &Value, precision: u32, scale: u32) -> Result<Option<Dec>, Raise> {
    Ok(optional_decimal(value)?
        .filter(|number| number.fits(precision, scale))
        .map(|number| number.quantize(scale)))
}

/// `core.landing_rows.discount_data_json`: the JSON text Postgres is sent,
/// or `None` for anything empty or not a list or an object.
pub fn discount_data_json(value: &Value) -> Result<Option<String>, Raise> {
    let empty = match value {
        Value::Array(items) => items.is_empty(),
        Value::Object(fields) => fields.is_empty(),
        _ => true,
    };
    if empty {
        return Ok(None);
    }
    let mut text = String::new();
    dump(&json_safe(value)?, &mut text)?;
    Ok(Some(text))
}

/// `_json_safe`: NUL out of every string, keys included. Two keys that
/// become one are a gap (the module's docs).
fn json_safe(value: &Value) -> Result<Value, Raise> {
    Ok(match value {
        Value::String(text) => Value::String(text.replace('\0', "")),
        Value::Array(items) => Value::Array(items.iter().map(json_safe).collect::<Result<_, _>>()?),
        Value::Object(fields) => {
            let mut clean = Map::new();
            for (key, item) in fields {
                if clean
                    .insert(key.replace('\0', ""), json_safe(item)?)
                    .is_some()
                {
                    return Err(Raise::Gap(
                        "discount_data: two keys that are one without NUL",
                    ));
                }
            }
            Value::Object(clean)
        }
        other => other.clone(),
    })
}

/// `json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)`.
fn dump(value: &Value, out: &mut String) -> Result<(), Raise> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(number) if number.is_i64() || number.is_u64() => {
            out.push_str(&number.to_string());
        }
        Value::Number(number) => {
            let f = number.as_f64().unwrap_or(0.0);
            if f == 0.0 && f.is_sign_negative() {
                return Err(Raise::Gap("discount_data: -0, an int or a float"));
            }
            if f.fract() == 0.0 && f.abs() >= 9_223_372_036_854_775_808.0 {
                return Err(Raise::Gap(
                    "discount_data: an integral number of 2^63 or more",
                ));
            }
            out.push_str(&float_repr(f));
        }
        Value::String(text) => dump_text(text, out),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                dump(item, out)?;
            }
            out.push(']');
        }
        Value::Object(fields) => {
            // Code-point order, which is the order of UTF-8 bytes.
            let sorted: BTreeMap<&String, &Value> = fields.iter().collect();
            out.push('{');
            for (i, (key, item)) in sorted.into_iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                dump_text(key, out);
                out.push_str(": ");
                dump(item, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// `py_encode_basestring`: the quote, the backslash and every control
/// character escaped, the rest as it is.
fn dump_text(text: &str, out: &mut String) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    //! The corners; the contract holds the rest to CPython.

    use super::*;
    use serde_json::json;

    #[test]
    fn int_reads_what_python_reads() {
        let text = |v: Value| int(&v).map(|n| n.text().to_owned());
        assert_eq!(text(json!(7)), Ok("7".to_owned()));
        assert_eq!(text(json!(7.9)), Ok("7".to_owned()));
        assert_eq!(text(json!(-7.9)), Ok("-7".to_owned()));
        assert_eq!(text(json!(true)), Ok("1".to_owned()));
        assert_eq!(text(json!(" -007 ")), Ok("-7".to_owned()));
        assert_eq!(text(json!("+0")), Ok("0".to_owned()));
        assert_eq!(text(json!("7.0")), Err(Raise::Caught));
        assert_eq!(text(json!("")), Err(Raise::Caught));
        assert_eq!(text(json!("\x1c7")), Err(Raise::Caught));
        assert_eq!(text(Value::Null), Err(Raise::Caught));
        assert_eq!(text(json!([7])), Err(Raise::Caught));
        assert!(matches!(text(json!("1_0")), Err(Raise::Gap(_))));
        assert!(matches!(text(json!("٧")), Err(Raise::Gap(_))));
        assert_eq!(text(json!("1".repeat(4301))), Err(Raise::Caught));
        assert_eq!(text(json!(1e20)), Ok("100000000000000000000".to_owned()));
        assert_eq!(
            float_int(1e23).text(),
            "99999999999999991611392",
            "the float's exact value"
        );
    }

    #[test]
    fn float_reads_what_python_reads() {
        assert_eq!(float(&json!("1.")), Ok(1.0));
        assert_eq!(float(&json!(".5")), Ok(0.5));
        assert_eq!(float(&json!(" 2.5e1 ")), Ok(25.0));
        assert!(float(&json!("-Infinity")).unwrap().is_infinite());
        assert!(float(&json!("nAn")).unwrap().is_nan());
        assert_eq!(float(&json!("1e")), Err(Raise::Caught));
        assert_eq!(float(&json!(".")), Err(Raise::Caught));
        assert_eq!(float(&json!("0x10")), Err(Raise::Caught));
        assert_eq!(float(&json!("infinit")), Err(Raise::Caught));
        assert_eq!(float(&json!(false)), Ok(0.0));
    }

    #[test]
    fn repr_is_pythons() {
        for (f, text) in [
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.0, "1.0"),
            (0.1, "0.1"),
            (2.675, "2.675"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1.5e16, "1.5e+16"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (1.2345e-7, "1.2345e-07"),
            (1e100, "1e+100"),
            (123456.789, "123456.789"),
        ] {
            assert_eq!(float_repr(f), text, "{f:e}");
        }
    }

    #[test]
    fn decimals_round_half_away_from_zero_and_keep_the_sign() {
        let d = |v: Value, p, s| {
            discount(&v, p, s)
                .unwrap()
                .map(|number| number.python_text())
        };
        assert_eq!(d(json!("409.005"), 12, 2), Some("409.01".to_owned()));
        assert_eq!(d(json!(2.675), 12, 2), Some("2.68".to_owned()));
        assert_eq!(d(json!(-0.001), 12, 2), Some("-0.00".to_owned()));
        assert_eq!(d(json!("1e-50"), 12, 4), Some("0.0000".to_owned()));
        assert_eq!(d(json!("9999999999.995"), 12, 2), None);
        assert_eq!(d(json!("0e20"), 12, 2), None);
        assert_eq!(d(json!(" 12 "), 12, 4), Some("12.0000".to_owned()));
        assert_eq!(d(json!("Infinity"), 12, 2), None);
        assert_eq!(d(json!("abc"), 12, 2), None);
        assert_eq!(d(json!(true), 12, 2), None);
        assert_eq!(d(json!(10_000_000_000_i64), 12, 2), None);
        assert!(matches!(discount(&json!("1_0"), 12, 2), Err(Raise::Gap(_))));
    }

    #[test]
    fn discount_data_is_pythons_text() {
        let dumped = |v: Value| discount_data_json(&v);
        assert_eq!(dumped(json!([])), Ok(None));
        assert_eq!(dumped(json!({})), Ok(None));
        assert_eq!(dumped(json!("x")), Ok(None));
        assert_eq!(
            dumped(json!({"b": [1, 2.0, "щ\n\u{1}"], "a\u{0}": null, "c": true})),
            Ok(Some(
                "{\"a\": null, \"b\": [1, 2.0, \"щ\\n\\u0001\"], \"c\": true}".to_owned()
            ))
        );
        assert!(matches!(
            dumped(json!({"a": 1, "a\u{0}": 2})),
            Err(Raise::Gap(_))
        ));
        let minus_zero: Value = serde_json::from_str("{\"a\": -0}").unwrap();
        assert!(matches!(dumped(minus_zero), Err(Raise::Gap(_))));
    }
}
