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
