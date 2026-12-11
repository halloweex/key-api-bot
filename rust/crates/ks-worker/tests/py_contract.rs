//! The shared CPython builtins (`ks_worker::py`) against CPython's own
//! answers.
//!
//! `contract/py.json` is exported from CPython by `tests/rust_py_contract.py`
//! (the Python image CI uses), and `tests/unit/test_rust_py_contract.py`
//! fails the Python suite the day the Python there reads a text otherwise.
//! The module carries the file's Unicode tables; this holds what it makes of
//! them to CPython's answers: `int(str)`, `float(str)`, `Decimal(str)` and
//! `str.title()` over text outside ASCII, where К2 step 5a closed the gaps
//! the landings named.

use ks_worker::py::{self, DecimalText, FloatText};
use serde_json::{Value, json};

fn contract() -> Value {
    serde_json::from_str(py::PY_JSON).expect("contract/py.json is JSON")
}

fn cases<'a>(contract: &'a Value, key: &str) -> &'a Vec<Value> {
    let cases = contract[key].as_array().expect("the cases");
    assert!(cases.len() >= 40, "the contract lost its {key}");
    cases
}

fn given(case: &Value) -> &str {
    case[0].as_str().expect("a text in the contract")
}

#[test]
fn int_of_text_is_cpythons() {
    let contract = contract();
    for case in cases(&contract, "int_cases") {
        let ours = match py::int_of_text(given(case)) {
            Some((negative, digits)) => {
                let digits = digits.trim_start_matches('0');
                let digits = if digits.is_empty() { "0" } else { digits };
                let sign = if negative && digits != "0" { "-" } else { "" };
                json!(format!("{sign}{digits}"))
            }
            None => json!({ "error": "ValueError" }),
        };
        assert_eq!(ours, case[1], "int({:?})", given(case));
    }
}

#[test]
fn float_of_text_is_cpythons() {
    let contract = contract();
    for case in cases(&contract, "float_cases") {
        let ours = match py::float_of_text(given(case)) {
            FloatText::Value(value) => json!(py::float_repr(value)),
            FloatText::NotAFloat => json!({ "error": "ValueError" }),
        };
        assert_eq!(ours, case[1], "float({:?})", given(case));
    }
}

#[test]
fn decimal_of_text_is_cpythons() {
    let contract = contract();
    for case in cases(&contract, "decimal_cases") {
        let ours = match py::decimal_text(given(case)) {
            DecimalText::Number(number) => {
                let all = format!("{}{}", number.whole, number.fraction);
                let digits = all.trim_start_matches('0');
                let shift = number
                    .exponent
                    .as_deref()
                    .map_or(0, |e| e.parse::<i64>().expect("an exponent in i64"));
                let places = i64::try_from(number.fraction.len()).expect("places");
                json!({
                    "negative": number.negative,
                    "digits": if digits.is_empty() { "0" } else { digits },
                    "exponent": shift - places,
                })
            }
            DecimalText::NaN { signaling } => json!(if signaling { "sNaN" } else { "NaN" }),
            DecimalText::Infinity { negative } => {
                json!(if negative { "-Infinity" } else { "Infinity" })
            }
            DecimalText::Invalid => json!({ "error": "InvalidOperation" }),
        };
        assert_eq!(ours, case[1], "Decimal({:?})", given(case));
    }
}

#[test]
fn title_is_cpythons() {
    let contract = contract();
    let cases = contract["title_cases"].as_array().expect("the cases");
    assert!(cases.len() >= 40, "the contract lost its titles");
    for case in cases {
        let titled = case[1].as_str().expect("a title in the contract");
        assert_eq!(py::title(given(case)), titled, "{:?}.title()", given(case));
    }
}

#[test]
fn lower_is_cpythons() {
    let contract = contract();
    let cases = contract["lower_cases"].as_array().expect("the cases");
    assert!(cases.len() >= 25, "the contract lost its lowercase texts");
    for case in cases {
        let lowered = case[1].as_str().expect("a lowercase text in the contract");
        assert_eq!(py::lower(given(case)), lowered, "{:?}.lower()", given(case));
    }
}

/// The inclusive ranges of the contract's `key`, as `FIRST-LAST` in hex.
fn ranges(contract: &Value, key: &str) -> Vec<(u32, u32)> {
    contract[key]
        .as_array()
        .expect("a list of ranges")
        .iter()
        .map(|range| {
            let (first, last) = range
                .as_str()
                .and_then(|range| range.split_once('-'))
                .expect("FIRST-LAST");
            let code = |hex: &str| u32::from_str_radix(hex, 16).expect("hex");
            (code(first), code(last))
        })
        .collect()
}

fn every_char() -> impl Iterator<Item = char> {
    (0..=0x10FFFF).filter_map(char::from_u32)
}

/// What the module answers for every character, against the contract's
/// table of the same fact: a table the module reads wrong, or a hand-kept
/// one that drifted from the interpreter, fails here.
fn holds_for_every_char(key: &str, ours: impl Fn(char) -> bool) {
    let contract = contract();
    let table = ranges(&contract, key);
    assert!(!table.is_empty(), "the contract lost its {key}");
    let theirs = |c: char| {
        let code = u32::from(c);
        table
            .iter()
            .any(|&(first, last)| first <= code && code <= last)
    };
    let differ: Vec<String> = every_char()
        .filter(|&c| ours(c) != theirs(c))
        .take(20)
        .map(|c| format!("U+{:04X}", u32::from(c)))
        .collect();
    assert!(differ.is_empty(), "{key} differs at {}", differ.join(", "));
}

#[test]
fn regex_space_is_isspace() {
    // `re`'s `\s` and `str.isspace()` are one macro in CPython, and the
    // module's `isspace` is kept by hand: the engine's answer holds it.
    holds_for_every_char("space", py::isspace);
}

#[test]
fn regex_word_is_cpythons() {
    holds_for_every_char("word", py::is_word);
}

#[test]
fn isdigit_is_cpythons() {
    holds_for_every_char("digit", |c| py::isdigit(c.encode_utf8(&mut [0; 4])));
    assert!(!py::isdigit(""), "''.isdigit() is False");
    assert!(py::isdigit("²١2") && !py::isdigit("2a"));
}

#[test]
fn every_letter_under_ignorecase_is_cpythons() {
    let contract = contract();
    let table = contract["ignorecase"].as_object().expect("the letters");
    assert_eq!(
        py::letters_ignoring_case().iter().collect::<String>(),
        table.keys().map(String::as_str).collect::<String>(),
    );
    for (letter, matched) in table {
        let letter = letter.chars().next().expect("a letter");
        let matched: Vec<char> = matched
            .as_array()
            .expect("a list")
            .iter()
            .map(|hex| {
                char::from_u32(u32::from_str_radix(hex.as_str().expect("hex"), 16).expect("hex"))
                    .expect("a character")
            })
            .collect();
        let ours: Vec<char> = every_char()
            .filter(|&c| py::matches_ignoring_case(letter, c))
            .collect();
        assert_eq!(ours, matched, "(?i:{letter})");
    }
}
