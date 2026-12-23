//! The worker's managers landing against its specification.
//!
//! `contract/managers.json` is what Python's writer of this landing did, exported
//! from the app until К2 step 5c deleted that writer. It is frozen, and it is
//! what the landing must do: the tables and columns, the statements and their
//! order in the write's transaction, and what every payload parses to and the
//! column that refuses it. A change to the landing changes that file by hand,
//! in the same commit. Python's names here are the deleted writer's. What the
//! write leaves in a real Postgres is the harness's to prove
//! (`tests/integration/test_rust_k2_live.py`).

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

/// The live write's steps in the order its source takes them.
fn live_steps() -> Vec<&'static str> {
    let source = include_str!("../src/landing/managers.rs");
    let from = source.find("async fn write_live(").expect("the live write");
    let body = &source[from..];
    let body = &body[..body.find("\n}\n").expect("its end")];
    let mut steps = [
        ("the statement timeout", "STATEMENT_TIMEOUT_SQL"),
        ("the chain's lock", "SELECT pg_advisory_xact_lock($1)"),
        ("the owner rows", "k2_live::owned("),
        ("the rows", "LIVE_UPSERT"),
        ("the baselines", "LIVE_BASELINE"),
        ("the mark", "k2_live::mark("),
    ]
    .map(|(step, sign)| {
        let at: Vec<usize> = body.match_indices(sign).map(|(at, _)| at).collect();
        assert_eq!(at.len(), 1, "the live write takes {step} once");
        (at[0], step)
    });
    steps.sort_unstable();
    steps.map(|(_, step)| step).to_vec()
}

/// The chain's lock comes before any row: a person's classification and the
/// statistics' refresh, still Python's (`pg_managers_write`), take it first
/// too, and so the three writes of these tables wait for one another instead
/// of locking rows in two orders.
#[test]
fn the_live_write_takes_pythons_transaction_in_its_order() {
    let contract = contract();
    let upsert = managers::upsert_sql(LIVE_TABLE);
    let baseline = managers::baseline_sql(LIVE_TABLE, LIVE_CLASSIFICATIONS);
    let mut steps: Vec<&str> = texts(&contract["transaction"])
        .into_iter()
        .map(|statement| match statement {
            _ if statement.starts_with("SET LOCAL statement_timeout = ") => "the statement timeout",
            "SELECT pg_advisory_xact_lock($1)" => "the chain's lock",
            "<chain_latch.claim>" => "the owner rows",
            _ if statement == upsert => "the rows",
            _ if statement == baseline => "the baselines",
            _ if statement.contains("lock_timeout") || statement.contains("derivation_signal") => {
                "the mark"
            }
            _ => panic!("Python's write takes a step the live write does not: {statement}"),
        })
        .collect();
    steps.dedup();
    assert_eq!(live_steps(), steps);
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
