//! The Rust product load against the Python one's own answers.
//!
//! `contract/products.json` is exported from the Python app by
//! `tests/rust_k2_products_contract.py`, and
//! `tests/unit/test_rust_k2_products_contract.py` fails the Python suite the
//! day the app parses, judges or writes the products differently. Then this
//! fails until the Rust side follows: the table, its columns, the brand's
//! field, the price's NUMERIC, the upsert, the watermark that stamps the
//! shadow's state row, every other statement of Python's transaction and the
//! history after it, what every payload parses to and the column that
//! refuses it. What a price is stored as, and the batch's rules, are the
//! harness's to prove (`tests/integration/test_rust_k2_products.py`).

use ks_core::watermark;
use ks_worker::landing::products::{
    self, BRAND_FIELD_NAME, BRAND_FIELD_UUID, COLUMNS, Field, LIVE_TABLE, PRICE_NUMERIC,
    UNKNOWN_NAME,
};
use serde_json::Value;

/// What Python's write does besides the upsert and the watermark, and the
/// shadow leaves to the switch (the module's docs): the statement timeout,
/// the claim of the catalogue's owner rows, the chain's record of its own
/// write instants, which reads `last_ok_at` before the write, and the
/// catalogue's history, written after the commit. Anything matching none of
/// these is a step the port neither takes nor names.
const LEFT_TO_THE_SWITCH: [&str; 5] = [
    "SET LOCAL statement_timeout = ",
    "<chain_latch.claim>",
    "meta.chain_watermarks",
    "SELECT last_ok_at FROM meta.mirror_state WHERE table_name = $1",
    "<run_own_transaction app.catalogue_versions>",
];

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/products.json"))
        .expect("contract/products.json is JSON")
}

fn text(value: &Value) -> &str {
    value.as_str().expect("a string in the contract")
}

/// A statement's words, whatever its indentation.
fn words(statement: &str) -> String {
    statement.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn the_table_its_columns_the_brand_field_and_the_price_are_pythons() {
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
    assert_eq!(BRAND_FIELD_UUID, text(&contract["brand_field"]["uuid"]));
    assert_eq!(BRAND_FIELD_NAME, text(&contract["brand_field"]["name"]));
    let (precision, scale) = PRICE_NUMERIC;
    assert_eq!(
        contract["price_numeric"],
        serde_json::json!([precision, scale])
    );
}

#[test]
fn the_upsert_and_the_watermark_are_pythons_and_the_rest_is_named() {
    let contract = contract();
    let upsert = products::upsert_sql(LIVE_TABLE);
    assert_eq!(upsert, text(&contract["upsert_sql"]));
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
            "Python's write takes a step the port neither takes nor names: {statement}"
        );
    }
}

#[test]
fn every_payload_parses_and_is_judged_as_python_does() {
    let contract = contract();
    let cases = contract["parse_cases"].as_array().expect("the parse cases");
    assert!(cases.len() >= 50, "the contract lost its payloads");
    for case in cases {
        let label = text(&case["label"]);
        let python = &case["python"];
        match (products::parse(0, &case["payload"]), python.get("row")) {
            (Ok(parsed), Some(row)) => {
                assert_eq!(parsed.id, row["id"], "{label}: id");
                assert_eq!(parsed.name, row["name"], "{label}: name");
                assert_eq!(
                    parsed.category_id, row["category_id"],
                    "{label}: category_id"
                );
                assert_eq!(parsed.brand, row["brand"], "{label}: brand");
                assert_eq!(parsed.sku, row["sku"], "{label}: sku");
                assert_eq!(parsed.price, row["price"], "{label}: price");
                let refused = products::bind(0, &parsed)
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
                assert!(
                    matches!(refusal.field, Field::Payload | Field::CustomFields),
                    "{label}: the parse refused on {}",
                    refusal.field.name()
                );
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
