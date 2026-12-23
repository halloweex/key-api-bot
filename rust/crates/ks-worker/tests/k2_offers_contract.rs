//! The worker's offers landing against its specification.
//!
//! `contract/offers.json` is what Python's writer of this landing did, exported
//! from the app until К2 step 5c deleted that writer. It is frozen, and it is
//! what the landing must do: the tables and columns, the statements and their
//! order in the write's transaction, and what every payload parses to and the
//! column that refuses it. A change to the landing changes that file by hand,
//! in the same commit. Python's names here are the deleted writer's. What the
//! write leaves in a real Postgres is the harness's to prove
//! (`tests/integration/test_rust_k2_live.py`).

use ks_worker::landing::offers::{self, COLUMNS, Field, LIVE_TABLE, OWNED};
use serde_json::Value;

/// The claim of the inventory chain's owner rows, named in the contract where
/// Python runs it: the live write checks them there.
const CLAIM: &str = "<chain_latch.claim>";

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/offers.json"))
        .expect("contract/offers.json is JSON")
}

fn text(value: &Value) -> &str {
    value.as_str().expect("a string in the contract")
}

fn texts(value: &Value) -> Vec<&str> {
    value
        .as_array()
        .expect("a list in the contract")
        .iter()
        .map(text)
        .collect()
}

/// The live write takes Python's transaction: the owner rows of every table
/// Python claims, in its order, checked first, then the upsert and the
/// stamp on the live table, nothing between them.
#[test]
fn the_live_write_checks_the_owner_rows_python_claims_then_writes_as_it_does() {
    let contract = contract();
    assert_eq!(texts(&contract["chain_tables"]), OWNED);
    let sent = texts(&contract["transaction"]);
    let ours = [
        offers::upsert_sql(LIVE_TABLE),
        offers::synced_sql(LIVE_TABLE),
    ];
    let ours: Vec<&str> = ours.iter().map(String::as_str).collect();
    assert_eq!(sent.first(), Some(&CLAIM), "{sent:#?}");
    assert_eq!(sent[1..], ours[..], "Python's transaction, in its order");
}

#[test]
fn the_table_its_columns_and_both_statements_are_pythons() {
    let contract = contract();
    assert_eq!(LIVE_TABLE, text(&contract["table"]));
    let columns: Vec<&str> = contract["columns"]
        .as_array()
        .expect("the columns")
        .iter()
        .map(text)
        .collect();
    assert_eq!(columns, COLUMNS);
    assert_eq!(
        offers::upsert_sql(LIVE_TABLE),
        text(&contract["upsert_sql"])
    );
    assert_eq!(
        offers::synced_sql(LIVE_TABLE),
        text(&contract["synced_sql"])
    );
}

#[test]
fn every_payload_parses_and_is_judged_as_python_does() {
    let contract = contract();
    let cases = contract["parse_cases"].as_array().expect("the parse cases");
    assert!(cases.len() >= 25, "the contract lost its payloads");
    for case in cases {
        let label = text(&case["label"]);
        let python = &case["python"];
        match (offers::parse(0, &case["payload"]), python.get("row")) {
            (Ok(parsed), Some(row)) => {
                assert_eq!(parsed.id, row["id"], "{label}: id");
                assert_eq!(parsed.product_id, row["product_id"], "{label}: product_id");
                assert_eq!(parsed.sku, row["sku"], "{label}: sku");
                let refused = offers::bind(0, &parsed)
                    .err()
                    .map(|refusal| refusal.field.name());
                assert_eq!(
                    refused,
                    python["refused"].as_str(),
                    "{label}: the column refused ({})",
                    python["why"]
                );
            }
            (Err(refusal), None) => {
                assert!(
                    python.get("error").is_some(),
                    "{label}: the contract holds neither a row nor an error"
                );
                assert_eq!(refusal.field, Field::Payload, "{label}");
            }
            (Ok(parsed), None) => panic!(
                "{label}: Python raises {} and Rust parsed {parsed:?}",
                python["error"]
            ),
            (Err(refusal), Some(_)) => {
                panic!("{label}: Python parses it, and Rust refused: {refusal}")
            }
        }
    }
}
