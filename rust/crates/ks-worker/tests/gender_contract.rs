//! The Rust gender classifier against Python's own answers.
//!
//! `contract/gender.json` is exported from the Python app by
//! `tests/rust_gender_contract.py`, and `tests/unit/test_rust_gender_contract.py`
//! fails the Python suite the day `core/gender.py`, `core/gender_data.py`,
//! `RULES_VERSION` or the interpreter's Unicode moves what a name is decided
//! as. Then this fails until the Rust copy follows: the rules version, the
//! digest of the Python code the copy was ported from, the values a verdict
//! may carry, CPython's NFC and `lower()` on the inputs that test their
//! tables, Python's whitespace, and for every case its verdict — and for a
//! hand-written case its tokens and roles too. The seeded comparison over
//! many more names is the K2 job's (`tests/integration/test_rust_gender.py`).

use std::collections::{HashMap, HashSet};

use ks_worker::gender::{
    CONFIDENCE_LADDER, Classifier, DecidedFrom, GENDERS, Method, PORTED_FROM, RULES_VERSION, tables,
};
use ks_worker::py;
use serde_json::{Value, json};

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/gender.json"))
        .expect("contract/gender.json is JSON")
}

fn classifier() -> Classifier {
    Classifier::embedded().expect("the embedded tables read")
}

fn list(value: &Value) -> &[Value] {
    value.as_array().expect("a list in the contract")
}

fn code_points(value: &Value) -> String {
    list(value)
        .iter()
        .map(|cp| {
            let cp = u32::try_from(cp.as_u64().expect("a code point")).expect("a code point");
            char::from_u32(cp).expect("a scalar")
        })
        .collect()
}

fn texts(value: &Value) -> Vec<&str> {
    list(value)
        .iter()
        .map(|v| v.as_str().expect("a text in the contract"))
        .collect()
}

/// The differences, listed: one failure says how many and shows the first.
fn none_differ(what: &str, differences: Vec<String>) {
    assert!(
        differences.is_empty(),
        "{} {what} differ from Python's, the first: {:#?}",
        differences.len(),
        &differences[..differences.len().min(20)]
    );
}

#[test]
fn the_rules_and_the_code_are_the_ones_python_runs() {
    let contract = contract();
    assert_eq!(contract["rules_version"], json!(RULES_VERSION));
    let tables = tables::embedded().expect("the embedded tables read");
    assert_eq!(tables.rules_version, i64::from(RULES_VERSION));
    assert_eq!(tables.unicode_version, contract["unicode_version"]);
    assert_eq!(
        contract["logic_sha256"].as_str(),
        Some(PORTED_FROM),
        "core/gender.py's code changed since this copy was ported from it: port the \
         change to rust/crates/ks-worker/src/gender.rs, then set PORTED_FROM to the \
         contract's logic_sha256"
    );
}

#[test]
fn the_values_a_verdict_carries_are_pythons() {
    let contract = contract();
    let genders: Vec<&str> = GENDERS.iter().map(|g| g.as_str()).collect();
    assert_eq!(genders, texts(&contract["genders"]));
    let ladder: Vec<&str> = CONFIDENCE_LADDER.iter().map(|c| c.as_str()).collect();
    assert_eq!(ladder, texts(&contract["confidence_ladder"]));
    let mut methods: Vec<&str> = Method::ALL.iter().map(|m| m.as_str()).collect();
    methods.sort_unstable();
    assert_eq!(methods, texts(&contract["methods"]));
    let mut roles: Vec<&str> = DecidedFrom::ALL.iter().map(|d| d.as_str()).collect();
    roles.sort_unstable();
    assert_eq!(roles, texts(&contract["decided_from"]));
}

#[test]
fn every_name_is_decided_as_python_decides_it() {
    let contract = contract();
    let classifier = classifier();
    let cases = list(&contract["cases"]);
    assert!(cases.len() > 2000, "the contract lost its cases");
    let mut differences = Vec::new();
    for case in cases {
        let name = case["name"].as_str();
        let label = &case["label"];
        let verdict = json!(classifier.classify(name).texts());
        if verdict != case["verdict"] {
            differences.push(format!(
                "{label} {name:?}: {verdict} for {}",
                case["verdict"]
            ));
        }
        if let Some(expected) = case.get("tokens") {
            let tokens = classifier.tokenise(name);
            if json!(tokens) != *expected {
                differences.push(format!(
                    "{label} {name:?}: tokens {tokens:?} for {expected}"
                ));
            }
            if let Some(expected) = case.get("roles") {
                let roles = classifier.roles(&tokens);
                let roles = json!([
                    roles.given,
                    roles.surname,
                    roles.patronymic_gender.map(|g| g.as_str()),
                    roles.flags,
                    roles.given_is_certain,
                ]);
                if roles != *expected {
                    differences.push(format!("{label} {name:?}: roles {roles} for {expected}"));
                }
            }
        }
    }
    none_differ("cases", differences);
}

#[test]
fn nfc_is_cpythons() {
    let contract = contract();
    let text = classifier().text();
    let cases = list(&contract["nfc_cases"]);
    assert!(cases.len() > 4000, "the contract lost its NFC cases");
    let mut differences = Vec::new();
    for case in cases {
        let (input, expected) = (code_points(&case[0]), code_points(&case[1]));
        let got = text.nfc(&input);
        if got != expected {
            differences.push(format!("{input:?}: {got:?} for {expected:?}"));
        }
    }
    none_differ("NFC answers", differences);
}

#[test]
fn lower_is_cpythons() {
    let contract = contract();
    let text = classifier().text();
    let mut differences = Vec::new();
    for case in list(&contract["lower_cases"]) {
        let (input, expected) = (code_points(&case[0]), code_points(&case[1]));
        let got = text.lower(&input);
        if got != expected {
            differences.push(format!("{input:?}: {got:?} for {expected:?}"));
        }
    }
    none_differ("lower() answers", differences);
}

/// `[[code point, [code points]], …]` of the tables file, as a map.
fn expansions(tables: &Value, key: &str) -> HashMap<u32, String> {
    list(&tables[key])
        .iter()
        .map(|entry| {
            let cp = u32::try_from(entry[0].as_u64().expect("a code point")).expect("a code point");
            (cp, code_points(&entry[1]))
        })
        .collect()
}

#[test]
fn every_character_alone_is_lowered_and_normalised_as_python_does() {
    // Python's answer for every scalar, from the file it measured them into:
    // `lower()` changes the characters listed and no other, the capital
    // sigma aside; NFC changes a character alone only where it has a
    // canonical decomposition; and a capital sigma after a character is
    // final exactly when that character is cased and not case-ignorable.
    // A copy that read Rust's own Unicode instead — 17.0 in this
    // toolchain, whose `to_lowercase` maps 28 letters Python 3.14 does not,
    // or `unicode-normalization`'s 18.0 — parts from Python here.
    let tables: Value = serde_json::from_str(tables::TABLES_JSON).expect("the tables are JSON");
    let lowered = expansions(&tables, "lower");
    let decomposed = expansions(&tables, "decomposition");
    let expand = |key: &str| -> HashSet<u32> {
        list(&tables[key])
            .iter()
            .flat_map(|range| {
                let bound =
                    |i: usize| u32::try_from(range[i].as_u64().expect("a bound")).expect("a bound");
                bound(0)..=bound(1)
            })
            .collect()
    };
    let ignorable = expand("case_ignorable");
    let cased = expand("cased");
    let text = classifier().text();
    let mut differences = Vec::new();
    for c in (0..=u32::from(char::MAX)).filter_map(char::from_u32) {
        let cp = c as u32;
        let alone = c.to_string();
        if c != '\u{3a3}' {
            let expected = lowered.get(&cp).cloned().unwrap_or_else(|| alone.clone());
            if text.lower(&alone) != expected {
                differences.push(format!("lower {cp:#x}"));
            }
        }
        if !decomposed.contains_key(&cp) && text.nfc(&alone) != alone {
            differences.push(format!("nfc {cp:#x}"));
        }
        if cp != 0 {
            let final_sigma = cased.contains(&cp) && !ignorable.contains(&cp);
            let sigma = text.lower(&format!("{c}\u{3a3}")).chars().last();
            if sigma != Some(if final_sigma { '\u{3c2}' } else { '\u{3c3}' }) {
                differences.push(format!("sigma after {cp:#x}"));
            }
        }
    }
    none_differ("characters", differences);
}

#[test]
fn whitespace_is_pythons() {
    // `re`'s `\s` on a str, which `core.gender` collapses, is
    // `str.isspace()`, which `crate::py::isspace` was written for: every
    // scalar, both ways.
    let contract = contract();
    let mut space = Vec::new();
    for range in list(&contract["space"]) {
        let bound = |i: usize| u32::try_from(range[i].as_u64().expect("a bound")).expect("a bound");
        space.extend(bound(0)..=bound(1));
    }
    let differences: Vec<String> = (0..=u32::from(char::MAX))
        .filter_map(char::from_u32)
        .filter(|&c| py::isspace(c) != space.contains(&(c as u32)))
        .map(|c| format!("{:#x}", c as u32))
        .collect();
    none_differ("whitespace answers", differences);
}
