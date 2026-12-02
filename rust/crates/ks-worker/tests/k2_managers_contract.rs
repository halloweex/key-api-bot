//! The Rust managers load against the Python one's own answers.
//!
//! `contract/managers.json` is exported from the Python app by
//! `tests/rust_k2_managers_contract.py`, and
//! `tests/unit/test_rust_k2_managers_contract.py` fails the Python suite the
//! day the app parses, judges or writes the managers differently. Then this
//! fails until the Rust side follows: the tables, the row's fields, the
//! seed, both statements and every other statement of Python's transaction,
//! what every payload parses to and the column that refuses it. The batch's
//! rules and the write are the harness's to prove against a real Postgres
//! (`tests/integration/test_rust_k2_managers.py`).

use ks_worker::landing::managers::{
    self, COLUMNS, Field, LIVE_CLASSIFICATIONS, LIVE_TABLE, RETAIL_MANAGER_IDS, UNKNOWN_NAME,
};
use serde_json::Value;

/// What Python's transaction sends besides the upsert and the baseline, and
/// the shadows leave to the switch (the module's docs): the statement
/// timeout, the chain's advisory lock, the claim of the two tables' owner
/// rows, and the derivation signal with the lock timeout it sets and puts
/// back around itself. A statement that matches none of these is one the
/// port neither makes nor names.
const LEFT_TO_THE_SWITCH: [&str; 6] = [
    "SET LOCAL statement_timeout = ",
    "SELECT pg_advisory_xact_lock($1)",
    "<chain_latch.claim>",
    "SELECT current_setting('lock_timeout')",
    "SELECT set_config('lock_timeout', $1, true)",
    "meta.derivation_signal",
];

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/managers.json"))
        .expect("contract/managers.json is JSON")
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

#[test]
fn the_tables_the_row_and_the_seed_are_pythons() {
    let contract = contract();
    assert_eq!(
        texts(&contract["tables"]),
        [LIVE_TABLE, LIVE_CLASSIFICATIONS]
    );
    assert_eq!(texts(&contract["columns"]), COLUMNS);
    let seed: Vec<i64> = contract["retail_manager_ids"]
        .as_array()
        .expect("the seed")
        .iter()
        .map(|id| id.as_i64().expect("an id"))
        .collect();
    assert_eq!(seed, RETAIL_MANAGER_IDS);
    assert_eq!(UNKNOWN_NAME, text(&contract["unknown_name"]));
}

#[test]
fn both_statements_are_pythons_and_the_rest_of_its_transaction_is_named() {
    let contract = contract();
    let upsert = managers::upsert_sql(LIVE_TABLE);
    let baseline = managers::baseline_sql(LIVE_TABLE, LIVE_CLASSIFICATIONS);
    assert_eq!(upsert, text(&contract["upsert_sql"]));
    assert_eq!(baseline, text(&contract["baseline_sql"]));
    let sent = texts(&contract["transaction"]);
    let at = |statement: &str| sent.iter().position(|sent| *sent == statement);
    let (Some(upserted), Some(seeded)) = (at(&upsert), at(&baseline)) else {
        panic!("Python's transaction lost a write: {sent:#?}");
    };
    assert!(
        upserted < seeded,
        "the baseline reads the managers the upsert wrote"
    );
    for statement in sent {
        if statement == upsert || statement == baseline {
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
    assert!(cases.len() >= 60, "the contract lost its payloads");
    for case in cases {
        let label = text(&case["label"]);
        let python = &case["python"];
        match (managers::parse(0, &case["payload"]), python.get("row")) {
            (Ok(parsed), Some(row)) => {
                assert_eq!(parsed.id, row["id"], "{label}: id");
                assert_eq!(parsed.name, row["name"], "{label}: name");
                assert_eq!(parsed.email, row["email"], "{label}: email");
                assert_eq!(parsed.status, row["status"], "{label}: status");
                assert_eq!(
                    Some(parsed.is_retail),
                    row["is_retail"].as_bool(),
                    "{label}: is_retail"
                );
                let refused = managers::bind(0, &parsed)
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
