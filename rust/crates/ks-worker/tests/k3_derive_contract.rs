//! The Rust derivation against the Python job's own statements and
//! decisions (К3 step 1, second half).
//!
//! `contract/derive.json` is recorded from the Python job's steps by
//! `tests/rust_k3_derive_contract.py`, and
//! `tests/unit/test_rust_k3_derive_contract.py` fails the Python suite the
//! day the job sends or decides otherwise. Then this fails until
//! `ks_worker::derive` follows: the file reads as the module reads it, the
//! shadow writes only its own tables, and `due` answers every case of the
//! grid as Python's does. What the statements do against Postgres is the
//! harness's (`tests/integration/test_rust_k3_derive.py`, CI's `k3` job).

use chrono::{DateTime, TimeDelta, Utc};
use ks_worker::derive::{self, CONTRACT, Contract, DERIVE_JSON};
use serde_json::{Value, json};

fn contract() -> Value {
    serde_json::from_str(DERIVE_JSON).expect("contract/derive.json is JSON")
}

fn instant(value: &Value) -> Option<DateTime<Utc>> {
    value.as_str().map(|text| {
        DateTime::parse_from_rfc3339(text)
            .expect("an ISO instant in the contract")
            .with_timezone(&Utc)
    })
}

#[test]
fn the_contract_reads_as_the_module_reads_it() {
    Contract::read(DERIVE_JSON).expect("derive.json reads");
    let json = contract();
    assert_eq!(json!(CONTRACT.known_sales_types), json["known_sales_types"]);
    assert_eq!(json!(CONTRACT.runs_kept), json["runs_kept"]);
}

#[test]
fn the_shadow_writes_only_its_own_tables() {
    let json = contract();
    let tables = json["shadow_tables"]
        .as_object()
        .expect("the shadow tables");
    let s = &CONTRACT.shadow;
    let writes = [
        &s.silver.clear,
        &s.silver.insert,
        &s.gold.clear,
        &s.gold.insert,
        &s.journal_insert,
        &s.journal_bound,
        &s.utm_upsert,
    ];
    for statement in writes {
        let shadowed = tables
            .values()
            .any(|shadow| statement.contains(shadow.as_str().expect("a table")));
        assert!(shadowed, "{statement}");
    }
    for state_row in [
        &s.silver.state_row,
        &s.gold.state_row,
        &s.utm_state_row,
        &s.runs_state_row,
    ] {
        assert!(state_row.starts_with("rust_shadow."), "{state_row}");
    }
    let live_key = json
        .pointer("/targets/live/utm/advisory_key")
        .and_then(Value::as_i64);
    assert_ne!(Some(s.utm_advisory_key), live_key);
}

#[test]
fn due_answers_as_python() {
    let json = contract();
    let cases = json["due_cases"].as_array().expect("the cases");
    assert!(cases.len() >= 300, "the contract lost its due cases");
    let mut differ = Vec::new();
    for case in cases {
        let given = &case[0];
        let floor = TimeDelta::seconds(given["floor_s"].as_i64().expect("seconds"));
        let (run, why) = derive::due(
            given["requested"].as_i64().expect("requested"),
            given["built"].as_i64().expect("built"),
            instant(&given["built_at"]),
            instant(&given["last_attempt"]),
            instant(&given["now"]).expect("now"),
            floor,
            given["first_tick"].as_bool().expect("first_tick"),
            given["force"].as_bool().expect("force"),
        );
        if json!([run, why]) != case[1] {
            differ.push(format!("{given}: python {}, rust [{run}, {why}]", case[1]));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}
