//! The Rust offer load against the Python one's own answers.
//!
//! `contract/offers.json` is exported from the Python app by
//! `tests/rust_k2_offers_contract.py`, and
//! `tests/unit/test_rust_k2_offers_contract.py` fails the Python suite the day
//! the app parses, judges or writes the offers differently. Then this fails
//! until the Rust side follows: the table, its columns, the upsert, the
//! `synced_at` stamp, the rest of Python's transaction, the tables whose
//! owner rows it claims, what every payload parses to and the column that
//! refuses it. The batch's rules and the write are the harnesses' to prove
//! (`tests/integration/test_rust_k2_offers.py` for the shadow,
//! `tests/integration/test_rust_k2_live.py` for the live write).

use ks_worker::landing::offers::{self, COLUMNS, Field, LIVE_TABLE, OWNED};
use serde_json::Value;

/// What Python's transaction sends besides the upsert and the stamp, and the
/// shadow leaves out: the claim of the inventory chain's owner rows, which
/// the live write checks instead. A statement that matches none of these is
/// one the port neither makes nor names.
const LEFT_TO_THE_SWITCH: [&str; 1] = ["<chain_latch.claim>"];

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
    assert_eq!(sent.first(), Some(&LEFT_TO_THE_SWITCH[0]), "{sent:#?}");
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
    let upsert = offers::upsert_sql(LIVE_TABLE);
    let synced = offers::synced_sql(LIVE_TABLE);
    assert_eq!(upsert, text(&contract["upsert_sql"]));
    assert_eq!(synced, text(&contract["synced_sql"]));
    let sent: Vec<&str> = contract["transaction"]
        .as_array()
        .expect("the transaction")
        .iter()
        .map(text)
        .collect();
    let at = |statement: &str| sent.iter().position(|sent| *sent == statement);
    let (Some(landed), Some(stamped)) = (at(&upsert), at(&synced)) else {
        panic!("Python's transaction lost a write: {sent:#?}");
    };
    assert!(landed < stamped, "the stamp covers what the upsert landed");
    for statement in sent {
        if statement == upsert || statement == synced {
            continue;
        }
        assert!(
            LEFT_TO_THE_SWITCH
                .iter()
                .any(|named| statement.contains(named)),
            "Python's transaction sends a statement the port neither makes nor names: {statement}"
        );
    }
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
