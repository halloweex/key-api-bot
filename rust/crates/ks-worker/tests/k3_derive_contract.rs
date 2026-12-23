//! The Rust derivation against the Python job's own statements and
//! decisions (К3 step 1, second half).
//!
//! `contract/derive.json` is recorded from the Python job's steps by
//! `tests/rust_k3_derive_contract.py`, and
//! `tests/unit/test_rust_k3_derive_contract.py` fails the Python suite the
//! day the job sends or decides otherwise. Then this fails until
//! `ks_worker::derive` follows: the file reads as the module reads it, the
//! shadow writes only its own tables, the live run writes the job's own and
//! settles its signal, and `due` answers every case of the grid as Python's
//! does. What the statements do against Postgres is the harness's
//! (`tests/integration/test_rust_k3_derive.py` and `test_rust_k3_live.py`,
//! CI's `k3` job).

use chrono::{DateTime, TimeDelta, Utc};
use ks_worker::derive::{self, CONTRACT, Contract, DERIVE_JSON, Settling, Target};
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

/// The live run (step 4) sends Python's own statements: the job's tables,
/// journal and state rows with no shadow among them, the parse and its
/// capture under the live parse's key, so Python's re-parse doors and this
/// run exclude each other, and the two writes to the signal the shadow has
/// not. Web's heavy-job lock is the one `core/heavy_lock.py` takes.
#[test]
fn the_live_run_writes_the_jobs_own_tables_and_settles_the_signal() {
    let json = contract();
    let live = Target::Live.statements();
    assert!(std::ptr::eq(live, &CONTRACT.live));
    assert!(std::ptr::eq(Target::Shadow.statements(), &CONTRACT.shadow));
    let c = &live.capture;
    for (statement, table) in [
        (&live.silver.clear, "DELETE FROM silver.orders"),
        (&live.silver.insert, "INSERT INTO silver.orders ("),
        (&live.gold.clear, "DELETE FROM gold.daily_revenue"),
        (&live.gold.insert, "INSERT INTO gold.daily_revenue ("),
        (&live.journal_insert, "INSERT INTO meta.derivation_runs\n"),
        (
            &live.journal_bound,
            "DELETE FROM meta.derivation_runs WHERE",
        ),
        (&live.utm_upsert, "INSERT INTO silver.order_utm ("),
        (&c.insert, "INSERT INTO app.order_channel_verdicts\n"),
    ] {
        assert!(statement.contains(table), "{table}: {statement}");
    }
    let statements = json["targets"]["live"].to_string();
    assert!(!statements.contains("_rust"), "a shadow in the live run");
    for (state_row, table) in [
        (&live.silver.state_row, "silver.orders"),
        (&live.gold.state_row, "gold.daily_revenue"),
        (&live.runs_state_row, "meta.derivation_runs"),
        (&live.utm_state_row, "silver.order_utm"),
        (&c.state_row, "capture.app.order_channel_verdicts"),
    ] {
        assert_eq!(state_row, table);
    }
    assert_eq!(live.utm_advisory_key, bytes_key("ks:utm"));
    assert_eq!(c.advisory_key, live.utm_advisory_key);
    assert_eq!(CONTRACT.heavy_lock_key, bytes_key("ks:heavy"));
    let Settling::Live {
        complete,
        heal,
        heal_state_row,
        ..
    } = &live.settling
    else {
        panic!("the live run does not settle the signal");
    };
    assert!(complete.contains("UPDATE meta.derivation_signal"));
    assert!(complete.contains("built = GREATEST(built, LEAST($1, requested))"));
    assert!(heal.contains("UPDATE meta.mirror_state"));
    assert_eq!(heal_state_row, "meta.derivation_signal");
    assert!(matches!(CONTRACT.shadow.settling, Settling::Shadow { .. }));
}

/// Python's `int.from_bytes(text, "big")`, how its advisory keys are named.
fn bytes_key(text: &str) -> i64 {
    text.bytes()
        .fold(0, |key, byte| (key << 8) | i64::from(byte))
}

/// The capture appends to the shadow's log only, reads the shadow's UTM
/// table, stamps a `rust_shadow.` row and holds the shadow parse's key; the
/// constants it binds are the live capture's.
#[test]
fn the_capture_writes_only_the_shadows_log() {
    let json = contract();
    let c = &CONTRACT.shadow.capture;
    for statement in [&c.unlogged, &c.insert, &c.check] {
        assert!(
            statement.contains("app.order_channel_verdicts_rust"),
            "{statement}"
        );
        assert!(statement.contains("silver.order_utm_rust"), "{statement}");
    }
    assert!(
        c.insert
            .contains("INSERT INTO app.order_channel_verdicts_rust")
    );
    assert_eq!(
        c.state_row,
        "rust_shadow.capture.app.order_channel_verdicts"
    );
    assert_eq!(c.advisory_key, CONTRACT.shadow.utm_advisory_key);
    let live = &json["targets"]["live"]["capture"];
    for (key, value) in [
        ("rule_version", &c.rule_version),
        ("kind", &c.kind),
        ("earlier_rules", &c.earlier_rules),
        ("self_check_mark", &c.self_check_mark),
    ] {
        assert_eq!(live[key].as_str(), Some(value.as_str()), "{key}");
    }
    assert_eq!(json!(c.verdict_columns), live["verdict_columns"]);
}

/// The seed clears and fills the two shadows from their live tables, and
/// writes nothing live: what it names after INSERT INTO or DELETE FROM is a
/// shadow.
#[test]
fn the_seed_copies_the_live_tables_into_the_shadows_only() {
    let seed = &CONTRACT.seed;
    assert_eq!(seed.state_row, "rust_shadow.k3.seed");
    assert_eq!(seed.utm_clear, "DELETE FROM silver.order_utm_rust");
    assert_eq!(
        seed.verdicts_clear,
        "DELETE FROM app.order_channel_verdicts_rust"
    );
    assert!(
        seed.utm_copy
            .starts_with("INSERT INTO silver.order_utm_rust (")
    );
    assert!(seed.utm_copy.ends_with(" FROM silver.order_utm"));
    assert!(
        seed.verdicts_copy
            .starts_with("INSERT INTO app.order_channel_verdicts_rust (")
    );
    assert!(
        seed.verdicts_copy
            .ends_with(" FROM app.order_channel_verdicts ORDER BY id")
    );
    assert_eq!(
        seed.isolation,
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
    );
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
