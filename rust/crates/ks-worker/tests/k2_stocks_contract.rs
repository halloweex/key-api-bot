//! The Rust stock load against the Python one's own answers.
//!
//! `contract/stocks.json` is exported from the Python app by
//! `tests/rust_k2_stocks_contract.py`, and
//! `tests/unit/test_rust_k2_stocks_contract.py` fails the Python suite the day
//! the app judges, deduplicates, plans or writes the stock levels
//! differently. Then this fails until the Rust side follows: the tables and
//! their columns, every statement of Python's transaction in its order, what
//! every payload is sent as or the column that refuses it, which rows a batch
//! keeps, the movements planned over a stored state, and the tables whose
//! owner rows Python's transaction claims and the live write checks. The
//! write is the harnesses' to prove (`tests/integration/test_rust_k2_stocks.py`
//! for the shadows, `tests/integration/test_rust_k2_live.py` for the live
//! tables).

use std::collections::HashMap;
use std::str::FromStr;

use ks_worker::landing::offers;
use ks_worker::landing::stocks::{
    self, LIVE_MOVEMENTS, LIVE_SEQUENCE, LIVE_TABLE, MONEY, MOVEMENT_COLUMNS, MOVEMENT_IN,
    MOVEMENT_INITIAL, MOVEMENT_OUT, MOVEMENT_RESERVE, MOVEMENT_SOURCE, Money, NOW_SQL, Reason,
    STOCK_COLUMNS,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

/// What Python's transaction sends besides the six statements the port
/// sends to its shadows and, switched, to the live tables: the claim of the
/// inventory chain's owner rows, which the shadow leaves out and the live
/// write checks instead.
const LEFT_TO_THE_SWITCH: [&str; 1] = ["<chain_latch.claim>"];

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/stocks.json"))
        .expect("contract/stocks.json is JSON")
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

fn int4(value: &Value) -> i32 {
    i32::try_from(value.as_i64().expect("an integer in the contract")).expect("an int4")
}

/// What Postgres stores from what asyncpg is handed: the cents, or NaN.
fn money(value: &Value) -> Option<Money> {
    let text = value.as_str()?;
    if text == "NaN" {
        return Some(Money::NaN);
    }
    Some(Money::Cents(
        Decimal::from_str(text).expect("a decimal in the contract"),
    ))
}

/// A column past asyncpg's places, by the cents of its exact number: never
/// sent, which the contract says of the row (`past_asyncpg`).
fn unsent(money: Option<Money>) -> Option<Money> {
    match money {
        Some(Money::PastAsyncpg(cents)) => Some(Money::Cents(cents)),
        other => other,
    }
}

#[test]
fn the_tables_their_columns_and_every_statement_are_pythons() {
    let contract = contract();
    let tables = &contract["tables"];
    assert_eq!(LIVE_TABLE, text(&tables["stocks"]));
    assert_eq!(LIVE_MOVEMENTS, text(&tables["movements"]));
    assert_eq!(LIVE_SEQUENCE, text(&tables["sequence"]));
    assert_eq!(offers::LIVE_TABLE, text(&tables["offers"]));
    assert_eq!(texts(&contract["stock_columns"]), STOCK_COLUMNS);
    assert_eq!(texts(&contract["movement_columns"]), MOVEMENT_COLUMNS);
    assert_eq!(MOVEMENT_SOURCE, text(&contract["movement_source"]));
    let types = &contract["movement_types"];
    assert_eq!(
        [
            MOVEMENT_INITIAL,
            MOVEMENT_IN,
            MOVEMENT_OUT,
            MOVEMENT_RESERVE
        ],
        [
            text(&types["initial"]),
            text(&types["in"]),
            text(&types["out"]),
            text(&types["reserve"]),
        ]
    );
    assert_eq!(contract["money"], json!([MONEY.0, MONEY.1]));
    let ours = [
        ("levels_sql", stocks::levels_sql(LIVE_TABLE)),
        ("products_sql", stocks::products_sql(offers::LIVE_TABLE)),
        ("now_sql", NOW_SQL.to_string()),
        ("upsert_sql", stocks::upsert_sql(LIVE_TABLE)),
        (
            "floor_sql",
            stocks::floor_sql(LIVE_MOVEMENTS, LIVE_SEQUENCE),
        ),
        ("movements_sql", stocks::movements_sql(LIVE_MOVEMENTS)),
    ];
    for (key, statement) in &ours {
        assert_eq!(statement, text(&contract[*key]), "{key}");
    }
    // Python's transaction is the claim, then exactly these, in this order.
    let sent = texts(&contract["transaction"]);
    let (claimed, rest) = sent.split_first().expect("Python's transaction");
    assert!(
        LEFT_TO_THE_SWITCH
            .iter()
            .any(|named| claimed.contains(named)),
        "Python's transaction starts with a statement the port neither makes nor names: {claimed}"
    );
    let ours: Vec<&str> = ours
        .iter()
        .map(|(_, statement)| statement.as_str())
        .collect();
    assert_eq!(rest, ours, "Python's transaction, in its order");
    // The claim's tables, which the live write checks where Python claims
    // them: the offers' and the levels' writes claim the same six.
    assert_eq!(texts(&contract["chain_tables"]), offers::OWNED);
}

#[test]
fn every_payload_is_sent_or_refused_as_python_does() {
    let contract = contract();
    let cases = contract["parse_cases"].as_array().expect("the parse cases");
    assert!(cases.len() >= 55, "the contract lost its payloads");
    for case in cases {
        let label = text(&case["label"]);
        let python = &case["python"];
        let judged = stocks::bind(0, &case["payload"]);
        assert_eq!(
            case["gap"],
            json!(false),
            "{label}: no gap is left (К2 step 5a)"
        );
        match (judged, python["refused"].as_str()) {
            (Ok(row), None) => {
                let sent = &python["sent"];
                assert_eq!(row.id, int4(&sent["id"]), "{label}: id");
                assert_eq!(row.quantity, int4(&sent["quantity"]), "{label}: quantity");
                assert_eq!(row.reserve, int4(&sent["reserve"]), "{label}: reserve");
                assert_eq!(row.sku.as_deref(), sent["sku"].as_str(), "{label}: sku");
                assert_eq!(unsent(row.price), money(&sent["price"]), "{label}: price");
                assert_eq!(
                    unsent(row.purchased_price),
                    money(&sent["purchased_price"]),
                    "{label}: purchased_price"
                );
                let past = [row.price, row.purchased_price]
                    .iter()
                    .any(|money| matches!(money, Some(Money::PastAsyncpg(_))));
                assert_eq!(
                    json!(past),
                    python["past_asyncpg"],
                    "{label}: past asyncpg's places"
                );
            }
            (Err(refusal), Some(column)) => {
                assert_eq!(
                    refusal.field.name(),
                    column,
                    "{label}: the column refused ({})",
                    python["why"]
                );
            }
            (Ok(row), Some(column)) => {
                panic!("{label}: Python refuses it on {column}, and Rust sends {row:?}")
            }
            (Err(refusal), None) => panic!("{label}: Python sends it, and Rust refused: {refusal}"),
        }
    }
}

#[test]
fn a_batch_keeps_the_rows_python_keeps_in_its_order() {
    let contract = contract();
    let cases = contract["dedupe_cases"]
        .as_array()
        .expect("the dedupe cases");
    assert!(cases.len() >= 6, "the contract lost its batches");
    for case in cases {
        let label = text(&case["label"]);
        let batch = case["batch"].as_array().expect("a batch");
        let kept: Vec<usize> = stocks::deduplicated(batch)
            .into_iter()
            .map(|(index, _)| index)
            .collect();
        let python: Vec<usize> = case["kept"]
            .as_array()
            .expect("the places kept")
            .iter()
            .map(|place| usize::try_from(place.as_u64().expect("a place")).expect("a place"))
            .collect();
        assert_eq!(kept, python, "{label}");
    }
}

#[test]
fn every_plan_is_pythons() {
    let contract = contract();
    let cases = contract["plan_cases"].as_array().expect("the plan cases");
    assert!(cases.len() >= 6, "the contract lost its plans");
    for case in cases {
        let label = text(&case["label"]);
        let current: HashMap<i32, (i32, i32)> = case["current"]
            .as_array()
            .expect("the stored levels")
            .iter()
            .map(|row| (int4(&row[0]), (int4(&row[1]), int4(&row[2]))))
            .collect();
        let products: HashMap<i32, Option<i32>> = case["products"]
            .as_array()
            .expect("the stored products")
            .iter()
            .map(|row| (int4(&row[0]), row[1].as_i64().map(|_| int4(&row[1]))))
            .collect();
        let batch = case["batch"].as_array().expect("a batch");
        let (rows, _skipped) = stocks::rows(batch);
        let python = &case["python"];
        match (
            stocks::plan(&rows, &current, &products),
            python.get("movements"),
        ) {
            (Ok(movements), Some(expected)) => {
                let ours: Vec<Value> = movements
                    .iter()
                    .map(|m| {
                        json!([
                            m.offer_id,
                            m.product_id,
                            m.movement_type,
                            m.quantity_before,
                            m.quantity_after,
                            m.delta,
                            m.reserve_before,
                            m.reserve_after,
                        ])
                    })
                    .collect();
                assert_eq!(Value::Array(ours), *expected, "{label}");
            }
            (Err(reason), None) => {
                assert_eq!(reason, Reason::OutOfRange, "{label}: {}", python["error"]);
            }
            (Ok(movements), None) => panic!(
                "{label}: Python cannot send {}, and Rust plans {movements:?}",
                python["error"]
            ),
            (Err(reason), Some(_)) => panic!("{label}: Python plans it, and Rust says {reason:?}"),
        }
    }
}
