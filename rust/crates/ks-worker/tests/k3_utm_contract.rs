//! The Rust UTM parse against the Python one's own answers (К3 step 1).
//!
//! `contract/utm.json` is exported from the Python app by
//! `tests/rust_k3_utm_contract.py`, and `tests/unit/test_rust_k3_utm_contract.py`
//! fails the Python suite the day `core/utm_classify.py` parses or classifies
//! a comment differently. Then this fails until `ks_worker::utm` follows:
//! the rules' version, the row's columns, what every comment parses to —
//! the pairs in their order — the row it writes, and every classification.
//! CI's `k2` job asks both copies a larger draw (`tests/integration/
//! test_rust_k3_utm.py`).

use ks_worker::utm::{self, RULE_VERSION, Row, VERDICT_COLUMNS};
use serde_json::{Value, json};

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/utm.json"))
        .expect("contract/utm.json is JSON")
}

fn pairs(value: &Value) -> Vec<(String, String)> {
    value
        .as_array()
        .expect("a parse is a list of pairs")
        .iter()
        .map(|pair| {
            let text = |at: usize| pair[at].as_str().expect("a pair of texts").to_owned();
            (text(0), text(1))
        })
        .collect()
}

fn row(row: &Row) -> Value {
    json!(row)
}

#[test]
fn the_rules_and_the_row_are_pythons() {
    let contract = contract();
    assert_eq!(contract["rule_version"], json!(RULE_VERSION));
    assert_eq!(contract["verdict_columns"], json!(VERDICT_COLUMNS));
}

/// Every comment of `key`: its pairs and its row, each to Python's.
fn holds(key: &str, at_least: usize) {
    let contract = contract();
    let cases = contract[key].as_array().expect("the cases");
    assert!(cases.len() >= at_least, "the contract lost its {key}");
    let mut differ = Vec::new();
    for case in cases {
        let comment = case[0].as_str();
        let parsed = utm::parse(comment.unwrap_or(""));
        let columns = utm::columns(comment);
        if parsed != pairs(&case[1]) || row(&columns) != case[2] {
            differ.push(format!(
                "{comment:?}\n  python {} {}\n  rust   {} {}",
                case[1],
                case[2],
                json!(parsed),
                row(&columns)
            ));
        }
    }
    assert!(
        differ.is_empty(),
        "{} of {} {key} differ:\n{}",
        differ.len(),
        cases.len(),
        differ.join("\n")
    );
}

#[test]
fn the_goldens_comments_parse_as_pythons() {
    holds("golden_cases", 70);
}

#[test]
fn every_edge_parses_as_pythons() {
    holds("edge_cases", 150);
}

#[test]
fn every_drawn_comment_parses_as_pythons() {
    holds("drawn_cases", 1500);
}

#[test]
fn every_parse_classifies_as_pythons() {
    let contract = contract();
    let cases = contract["classify_cases"].as_array().expect("the cases");
    assert!(cases.len() >= 700, "the contract lost its classify_cases");
    let differ: Vec<String> = cases
        .iter()
        .filter_map(|case| {
            let (traffic_type, platform) = utm::classify(&pairs(&case[0]));
            (json!([traffic_type, platform]) != case[1]).then(|| {
                format!(
                    "{}: python {}, rust [{traffic_type}, {platform}]",
                    case[0], case[1]
                )
            })
        })
        .collect();
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}
