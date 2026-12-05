//! The Rust category load against the Python one's own answers.
//!
//! `contract/categories.json` is exported from the Python app by
//! `tests/rust_k2_categories_contract.py`, and
//! `tests/unit/test_rust_k2_categories_contract.py` fails the Python suite
//! the day the app parses, judges or writes the categories differently. Then
//! this fails until the Rust side follows: the table, its columns, the
//! upsert, the watermark that stamps the shadow's state row, every other
//! statement of Python's transaction, what every payload parses to and the
//! column that refuses it; and, for the live write (К2 step 4), Python's
//! transaction in its order. The batch's rules and the write are the
//! harness's to prove against a real Postgres (`tests/integration/
//! test_rust_k2_categories.py`, and `test_rust_k2_live.py` for the live
//! write).

use ks_core::watermark;
use ks_worker::k2_catalogue;
use ks_worker::landing::categories::{self, COLUMNS, Field, LIVE_TABLE, UNKNOWN_NAME};
use serde_json::Value;

/// What Python's transaction sends besides the upsert and the watermark, and
/// the shadow leaves to the switch (the module's docs): the statement
/// timeout, the claim of the catalogue's owner rows, and the chain's record
/// of its own write instants, which reads `last_ok_at` before the write. A
/// statement that matches none of these is one the port neither makes nor
/// names.
const LEFT_TO_THE_SWITCH: [&str; 4] = [
    "SET LOCAL statement_timeout = ",
    "<chain_latch.claim>",
    "meta.chain_watermarks",
    "SELECT last_ok_at FROM meta.mirror_state WHERE table_name = $1",
];

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/categories.json"))
        .expect("contract/categories.json is JSON")
}

fn text(value: &Value) -> &str {
    value.as_str().expect("a string in the contract")
}

/// A statement's words, whatever its indentation.
fn words(statement: &str) -> String {
    statement.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn the_table_and_its_columns_are_pythons() {
    let contract = contract();
    assert_eq!(LIVE_TABLE, text(&contract["table"]));
    let columns: Vec<&str> = contract["columns"]
        .as_array()
        .expect("the columns")
        .iter()
        .map(text)
        .collect();
    assert_eq!(columns, COLUMNS);
    assert_eq!(UNKNOWN_NAME, text(&contract["unknown_name"]));
}

#[test]
fn the_upsert_and_the_watermark_are_pythons_and_the_rest_is_named() {
    let contract = contract();
    let upsert = categories::upsert_sql(LIVE_TABLE);
    assert_eq!(upsert, text(&contract["upsert_sql"]));
    // The shadow stamps its state row with the statement Python stamps its
    // watermark with: one text, at another indentation.
    let stamp = text(&contract["watermark_sql"]);
    assert_eq!(words(watermark::MARK_OK_SQL), words(stamp));
    let sent: Vec<&str> = contract["transaction"]
        .as_array()
        .expect("the transaction")
        .iter()
        .map(text)
        .collect();
    let at = |statement: &str| sent.iter().position(|sent| *sent == statement);
    let (Some(landed), Some(stamped)) = (at(&upsert), at(stamp)) else {
        panic!("Python's transaction lost a write: {sent:#?}");
    };
    assert!(
        landed < stamped,
        "the watermark stamps what the upsert landed"
    );
    for statement in sent {
        if statement == upsert || statement == stamp {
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
    assert!(cases.len() >= 40, "the contract lost its payloads");
    for case in cases {
        let label = text(&case["label"]);
        let python = &case["python"];
        match (categories::parse(0, &case["payload"]), python.get("row")) {
            (Ok(parsed), Some(row)) => {
                assert_eq!(parsed.id, row["id"], "{label}: id");
                assert_eq!(parsed.name, row["name"], "{label}: name");
                assert_eq!(parsed.parent_id, row["parent_id"], "{label}: parent_id");
                let refused = categories::bind(0, &parsed)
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

/// What the live write does for one statement of Python's write: its own
/// text, the chain's record through revision 0044's two functions (whose
/// statements `tests/unit/test_k2_catalogue_live_revision.py` holds to
/// Python's), the owner rows checked where Python claims them.
fn live_step(statement: &str, upsert: &str) -> &'static str {
    let record = statement.contains("meta.chain_watermarks");
    if statement == k2_catalogue::STATEMENT_TIMEOUT_SQL {
        "the statement timeout"
    } else if statement == "<chain_latch.claim>" {
        "the owner rows"
    } else if record
        && (statement.starts_with("INSERT INTO ") || statement.ends_with(" FOR UPDATE"))
    {
        "the record opened"
    } else if statement == k2_catalogue::PREVIOUS_OK_SQL {
        "the watermark before"
    } else if statement == upsert {
        "the rows"
    } else if words(statement) == words(watermark::MARK_OK_SQL) {
        "the watermark"
    } else if record && statement.starts_with("UPDATE ") {
        "the record closed"
    } else {
        panic!("Python's write takes a step the live write does not: {statement}")
    }
}

#[test]
fn the_live_write_takes_pythons_transaction_in_its_order() {
    let contract = contract();
    let upsert = categories::upsert_sql(LIVE_TABLE);
    let steps: Vec<&str> = contract["transaction"]
        .as_array()
        .expect("the transaction")
        .iter()
        .map(|statement| live_step(text(statement), &upsert))
        .collect();
    assert_eq!(
        steps,
        [
            "the statement timeout",
            "the owner rows",
            "the record opened",
            "the record opened",
            "the watermark before",
            "the rows",
            "the watermark",
            "the record closed",
        ]
    );
    assert_eq!(k2_catalogue::OWNED[1], LIVE_TABLE);
}
