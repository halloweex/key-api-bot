//! The worker's expense types landing against its specification.
//!
//! `contract/expense_types.json` is what Python's writer of this landing did, exported
//! from the app until К2 step 5c deleted that writer. It is frozen, and it is
//! what the landing must do: the tables and columns, the statements and their
//! order in the write's transaction, and what every payload parses to and the
//! column that refuses it. A change to the landing changes that file by hand,
//! in the same commit. Python's names here are the deleted writer's. What the
//! write leaves in a real Postgres is the harness's to prove
//! (`tests/integration/test_rust_k2_live.py`).

use ks_worker::landing::expense_types::{
    self, COLUMNS, LIVE_TABLE, LOCALISATION_PREFIX, UNKNOWN_NAME,
};
use serde_json::Value;

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/expense_types.json"))
        .expect("contract/expense_types.json is JSON")
}

fn text(value: &Value) -> &str {
    value.as_str().expect("a string in the contract")
}

#[test]
fn the_table_its_columns_and_its_statement_are_pythons() {
    let contract = contract();
    assert_eq!(LIVE_TABLE, text(&contract["table"]));
    let columns: Vec<&str> = contract["columns"]
        .as_array()
        .expect("the columns")
        .iter()
        .map(text)
        .collect();
    assert_eq!(COLUMNS.to_vec(), columns);
    assert_eq!(LOCALISATION_PREFIX, text(&contract["localisation_prefix"]));
    assert_eq!(UNKNOWN_NAME, text(&contract["unknown_name"]));
    assert_eq!(
        expense_types::upsert_sql(LIVE_TABLE),
        text(&contract["upsert_sql"])
    );
}

#[test]
fn every_payload_parses_as_python_parses_it() {
    let contract = contract();
    let cases = contract["parse_cases"].as_array().expect("the parse cases");
    assert!(cases.len() >= 40, "the contract lost its payloads");
    for case in cases {
        let label = text(&case["label"]);
        let python = &case["python"];
        assert!(
            case.get("gap").is_none(),
            "{label}: no gap is left (К2 step 5a)"
        );
        match (expense_types::parse(0, &case["payload"]), python.get("row")) {
            (Ok(parsed), Some(row)) => {
                assert_eq!(parsed.id, row["id"], "{label}: id");
                assert_eq!(parsed.name, text(&row["name"]), "{label}: name");
                assert_eq!(parsed.alias, row["alias"], "{label}: alias");
                assert_eq!(parsed.is_active, row["is_active"], "{label}: is_active");
            }
            (Err(refusal), Some(_)) => {
                panic!("{label}: Python parses it, and Rust refused: {refusal}")
            }
            (Err(_), None) => {
                assert!(
                    python.get("error").is_some(),
                    "{label}: the contract holds neither a row nor an error"
                );
            }
            (Ok(parsed), None) => panic!(
                "{label}: Python raises {} and Rust parsed {parsed:?}",
                python["error"]
            ),
        }
    }
}

#[test]
fn ascii_title_is_pythons() {
    let contract = contract();
    let cases = contract["titles"]["ascii"].as_array().expect("the titles");
    assert!(cases.len() >= 128 * 5, "the contract lost its titles");
    for case in cases {
        let (given, titled) = (text(&case[0]), text(&case[1]));
        assert_eq!(expense_types::title(given), titled, "{given:?}");
    }
}

#[test]
fn a_title_of_other_text_is_pythons() {
    let contract = contract();
    let cases = contract["titles"]["unicode"]
        .as_array()
        .expect("the texts that are not ASCII");
    assert!(cases.len() >= 9, "the contract lost its texts");
    for case in cases {
        let (given, titled) = (text(&case[0]), text(&case[1]));
        assert_eq!(expense_types::title(given), titled, "{given:?}");
    }
}
