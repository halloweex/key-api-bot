//! serde_json reads a float's text to the nearest double, as Python does.
//!
//! Every К2 port reads KeyCRM's payloads through serde_json, and Python's
//! `json.loads` reads a number's text to the nearest double, always. By
//! default serde_json parses floats best-effort and lands on a neighbouring
//! double for about 15 % of the texts Python's `repr()` writes (measured
//! 2026-12-03 over 280 000 of them: mostly 16–17 significant digits and
//! large exponents). One ulp is enough to move a half-kopeck rounding, so the
//! worker turns on serde_json's `float_roundtrip` in its `Cargo.toml`, and
//! this fails the day it does not. `str::parse::<f64>` is correctly rounded,
//! so it stands in for CPython here.

use serde_json::Value;

/// How the ports read a number: a payload is a `Value`, a number in it an
/// `f64`.
fn read(text: &str) -> f64 {
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Number(number)) => number
            .as_f64()
            .unwrap_or_else(|| panic!("{text}: no f64 for this number")),
        other => panic!("{text}: not a JSON number but {other:?}"),
    }
}

/// SplitMix64: the same doubles on every run, without a dependency.
fn next_bits(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[test]
fn a_float_text_reads_as_the_nearest_double() {
    // The first was read one ulp off before `float_roundtrip`, the second
    // never was; the rest are the shapes a payload carries.
    for text in [
        "2113587819602.9062",
        "27595006953357.312",
        "1.0049999999999999",
        "0.1",
        "12.34",
        "-0.0",
        "5e-324",
        "1.7976931348623157e308",
    ] {
        let nearest: f64 = text.parse().expect("a decimal text");
        assert_eq!(read(text).to_bits(), nearest.to_bits(), "{text}");
    }
}

#[test]
fn every_shortest_float_text_reads_back_exactly() {
    const DOUBLES: usize = 100_000;
    let mut state = 0x2026_1204;
    let mut misread = Vec::new();
    let mut checked = 0;
    while checked < DOUBLES {
        let double = f64::from_bits(next_bits(&mut state));
        if !double.is_finite() {
            continue;
        }
        checked += 1;
        // `{:?}` writes the shortest text that reads back to the same
        // double, the kind of text Python's `repr()` writes.
        let text = format!("{double:?}");
        if read(&text).to_bits() != double.to_bits() {
            misread.push(text);
        }
    }
    assert!(
        misread.is_empty(),
        "{} of {DOUBLES} texts read as a neighbouring double, e.g. {:?}",
        misread.len(),
        &misread[..misread.len().min(5)],
    );
}
