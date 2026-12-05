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
//! refuses it; and, for the live write (К2 step 4), Python's transaction in
//! its order and the history's statements, sentences and switch. What a
//! price is stored as, and the batch's rules, are the harness's to prove
//! (`tests/integration/test_rust_k2_products.py`, and
//! `tests/integration/test_rust_k2_live.py` for the live write).

use ks_core::watermark;
use ks_worker::catalogue_versions::{self, Failure, Refused};
use ks_worker::k2_catalogue;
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

/// What the live write does for one statement of Python's write: its own
/// text, the chain's record through revision 0044's two functions (whose
/// statements `tests/unit/test_k2_catalogue_live_revision.py` holds to
/// Python's), the owner rows checked where Python claims them, the history.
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
    } else if statement == "<run_own_transaction app.catalogue_versions>" {
        "the history"
    } else {
        panic!("Python's write takes a step the live write does not: {statement}")
    }
}

#[test]
fn the_live_write_takes_pythons_transaction_in_its_order() {
    let contract = contract();
    let upsert = products::upsert_sql(LIVE_TABLE);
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
            "the history",
        ]
    );
    assert_eq!(k2_catalogue::OWNED[0], LIVE_TABLE);
}

#[test]
fn the_history_is_kept_with_pythons_statements_in_its_order() {
    let contract = contract();
    let capture = &contract["capture"];
    let python: Vec<&str> = capture["statements"]
        .as_array()
        .expect("the statements")
        .iter()
        .map(text)
        .collect();
    let rust = catalogue_versions::statements();
    let (Some((stamp, python)), Some((rust_stamp, rust))) =
        (python.split_last(), rust.split_last())
    else {
        panic!("a capture sends no statement");
    };
    assert_eq!(rust, python, "the capture's statements");
    // The ok stamp is `pg_landing.WATERMARK_OK_SQL`; the worker sends the
    // same words at `ch_common`'s indentation.
    assert_eq!(*stamp, text(&capture["ok_sql"]));
    assert_eq!(words(rust_stamp), words(stamp));
    assert_eq!(
        words(watermark::MARK_FAILED_SQL),
        words(text(&capture["failure_sql"]))
    );
    assert_eq!(catalogue_versions::TABLE, text(&capture["table"]));
    assert_eq!(catalogue_versions::STATE_ROW, text(&capture["state_row"]));
    assert_eq!(catalogue_versions::RECORD_KEY, text(&capture["record_key"]));
    assert_eq!(
        catalogue_versions::SELF_CHECK_MARK,
        text(&capture["self_check_mark"])
    );
    assert_eq!(
        Some(catalogue_versions::ACQUIRE_TIMEOUT.as_secs_f64()),
        capture["acquire_timeout_s"].as_f64()
    );
    assert_eq!(
        Some(catalogue_versions::STAMP_TIMEOUT.as_secs_f64()),
        capture["stamp_timeout_s"].as_f64()
    );
}

#[test]
fn every_refusal_of_the_history_is_stamped_in_pythons_words() {
    let contract = contract();
    let capture = &contract["capture"];
    let guard = &capture["mass_delete"];
    assert_eq!(
        Some(catalogue_versions::MASS_DELETE_MIN),
        guard["min"].as_i64()
    );
    assert_eq!(
        Some(catalogue_versions::MASS_DELETE_PCT),
        guard["pct"].as_i64()
    );
    assert_eq!(
        Some(catalogue_versions::CAPTURE_SAMPLE as u64),
        guard["sample"].as_u64()
    );
    let refusals = capture["refusals"].as_array().expect("the refusals");
    assert!(refusals.len() >= 4, "the contract lost its refusals");
    let count = |facts: &Value, key: &str| facts[key].as_i64().expect("a count");
    for case in refusals {
        let facts = &case["facts"];
        let refused = match facts["kind"].as_str() {
            Some("mis_hashed") => Refused::MisHashed {
                mis_hashed: count(facts, "mis_hashed"),
            },
            Some("mass_delete") => {
                let tombstoned: Vec<i32> = facts["tombstoned"]
                    .as_array()
                    .expect("the ids")
                    .iter()
                    .map(|id| i32::try_from(id.as_i64().expect("an id")).expect("an int4"))
                    .collect();
                let live = count(facts, "live");
                let limit = catalogue_versions::limit(live);
                assert_eq!(limit, count(facts, "limit"), "the guard's limit of {live}");
                assert!(
                    i64::try_from(tombstoned.len()).expect("a count") > limit,
                    "the guard fires"
                );
                Refused::MassDelete {
                    tombstoned,
                    live,
                    limit,
                }
            }
            Some("self_check") => Refused::SelfCheck {
                differ: count(facts, "differ"),
                orphaned: count(facts, "orphaned"),
                mis_hashed: count(facts, "mis_hashed"),
            },
            other => panic!("a refusal the port does not know: {other:?}"),
        };
        assert_eq!(Failure::Refused(refused).reason(), text(&case["stamped"]));
    }
}

#[test]
fn the_history_is_switched_off_by_pythons_words_alone() {
    let contract = contract();
    let switch = &contract["capture"]["switch"];
    assert_eq!(catalogue_versions::SWITCH_ENV, text(&switch["env"]));
    let cases = switch["cases"].as_array().expect("the cases");
    assert!(cases.len() >= 20, "the contract lost its switch values");
    for case in cases {
        let raw = text(&case[0]);
        let on = case[1].as_bool().expect("an answer");
        assert_eq!(catalogue_versions::switch_says_on(raw), on, "{raw:?}");
    }
}
