//! The worker's buyers landing against its specification.
//!
//! `contract/buyers.json` is what Python's writer of this landing did, exported
//! from the app until К2 step 5c deleted that writer. It is frozen, and it is
//! what the landing must do: the tables and columns, the statements and their
//! order in the write's transaction, and what every payload parses to and the
//! column that refuses it. A change to the landing changes that file by hand,
//! in the same commit. Python's names here are the deleted writer's. What the
//! write leaves in a real Postgres is the harness's to prove
//! (`tests/integration/test_rust_k2_live.py`).

use ks_worker::k2_live;
use ks_worker::landing::buyers::live::{
    ACQUIRE_TIMEOUT, OWNED, STALE_VERDICTS_SQL, STATEMENT_TIMEOUT_SQL, VERDICTS_SQL, WRITE_DEADLINE,
};
use ks_worker::landing::buyers::{
    self, Batch, BuyerRow, COLUMNS, CONTACT_COLUMNS, Carried, Contact, LIVE_CONTACTS, LIVE_TABLE,
    LOYALTY_AMOUNT_NUMERIC, LOYALTY_DISCOUNT_NUMERIC, Parsed, UNKNOWN_NAME, WRITE_PORTION,
};
use ks_worker::py::{self, FloatText, PyDateTime};
use serde_json::{Map, Value, json};

/// What Python's transaction sends besides the upsert and the contacts': the
/// statement timeout, the claim of the tables' owner rows, the derivation
/// signal with the lock timeout it sets and puts back around itself, and the
/// gender verdicts. The live write takes each, the claim checked rather than
/// written (`the_live_write_sends_pythons_transaction_in_its_order`). A
/// statement that matches none of these is one the port does not make.
const ITS_OTHER_STEPS: [&str; 6] = [
    "SET LOCAL statement_timeout = ",
    "<chain_latch.claim>",
    "SELECT current_setting('lock_timeout')",
    "SELECT set_config('lock_timeout', $1, true)",
    "meta.derivation_signal",
    "app.buyer_gender",
];

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/buyers.json"))
        .expect("contract/buyers.json is JSON")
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

fn bits(value: f64) -> String {
    format!("{:016x}", value.to_bits())
}

fn stamp(value: Option<PyDateTime>) -> Value {
    value.map_or(Value::Null, |d| {
        json!([
            d.year,
            d.month,
            d.day,
            d.hour,
            d.minute,
            d.second,
            d.microsecond,
            d.offset_us
        ])
    })
}

fn object(value: &Value) -> &Map<String, Value> {
    value.as_object().expect("a payload object in the contract")
}

#[test]
fn the_tables_the_rows_and_the_limits_are_pythons() {
    let contract = contract();
    assert_eq!(texts(&contract["tables"]), [LIVE_TABLE, LIVE_CONTACTS]);
    assert_eq!(texts(&contract["columns"]), COLUMNS);
    assert_eq!(texts(&contract["contact_columns"]), CONTACT_COLUMNS);
    assert_eq!(UNKNOWN_NAME, text(&contract["unknown_name"]));
    assert_eq!(
        contract["write_portion"].as_u64(),
        Some(WRITE_PORTION as u64)
    );
    let numeric = |column: &str| {
        let spec = &contract["numeric_columns"][column];
        (
            spec[0].as_u64().expect("a precision"),
            spec[1].as_u64().expect("a scale"),
        )
    };
    let widen = |(p, s): (u32, u32)| (u64::from(p), u64::from(s));
    assert_eq!(numeric("loyalty_discount"), widen(LOYALTY_DISCOUNT_NUMERIC));
    assert_eq!(numeric("loyalty_amount"), widen(LOYALTY_AMOUNT_NUMERIC));
}

#[test]
fn the_statements_are_pythons_and_the_rest_of_its_transaction_is_named() {
    let contract = contract();
    let upsert = buyers::upsert_sql(LIVE_TABLE);
    let delete = buyers::delete_contacts_sql(LIVE_CONTACTS);
    let insert = buyers::insert_contact_sql(LIVE_CONTACTS);
    assert_eq!(upsert, text(&contract["upsert_sql"]));
    assert_eq!(delete, text(&contract["delete_contacts_sql"]));
    assert_eq!(insert, text(&contract["insert_contact_sql"]));
    let sent = texts(&contract["transaction"]);
    let at = |statement: &str| sent.iter().position(|sent| *sent == statement);
    let (Some(upserted), Some(deleted), Some(inserted)) = (at(&upsert), at(&delete), at(&insert))
    else {
        panic!("Python's transaction lost a write: {sent:#?}");
    };
    assert!(
        upserted < deleted && deleted < inserted,
        "the buyers, then each one's contacts deleted and written again"
    );
    for statement in sent {
        if statement == upsert || statement == delete || statement == insert {
            continue;
        }
        assert!(
            ITS_OTHER_STEPS
                .iter()
                .any(|named| statement.contains(named)),
            "Python's transaction sends a statement the port does not: {statement}"
        );
    }
}

/// The live write's transaction is Python's, statement for statement, in
/// its order (`landing/buyers/live.rs`): the statement timeout, where Python
/// claims the owner rows the worker checks them, the rows, the derivation's
/// mark with the lock timeout around it, and the verdicts; and when Postgres
/// refuses the verdicts, the same transaction with their stale mark after
/// them and nothing else.
#[test]
fn the_live_write_sends_pythons_transaction_in_its_order() {
    let contract = contract();
    let sent = texts(&contract["transaction"]);
    let at = |statement: &str| {
        sent.iter()
            .position(|sent| *sent == statement)
            .unwrap_or_else(|| panic!("Python's transaction no longer sends {statement:?}"))
    };
    let order = [
        at(STATEMENT_TIMEOUT_SQL),
        at("<chain_latch.claim>"),
        at(&buyers::upsert_sql(LIVE_TABLE)),
        at(&buyers::delete_contacts_sql(LIVE_CONTACTS)),
        at(&buyers::insert_contact_sql(LIVE_CONTACTS)),
        at("SELECT current_setting('lock_timeout')"),
        at(k2_live::MARK_SQL),
        at(VERDICTS_SQL),
    ];
    assert!(
        order.windows(2).all(|pair| pair[0] < pair[1]),
        "the timeout, the owner rows, the rows, the mark, then the verdicts: {order:?}"
    );
    assert_eq!(order[0], 0, "the statement timeout first");
    assert_eq!(
        sent.last().copied(),
        Some(VERDICTS_SQL),
        "the verdicts last"
    );
    // The lock timeout is set for the mark and put back after it.
    assert_eq!(
        sent[order[5] + 1..order[7]],
        [
            "SELECT set_config('lock_timeout', $1, true)",
            k2_live::MARK_SQL,
            "SELECT set_config('lock_timeout', $1, true)",
        ]
    );
    let stale = texts(&contract["stale_transaction"]);
    assert_eq!(
        stale[..sent.len()],
        sent[..],
        "the same until the verdicts fail"
    );
    assert_eq!(stale[sent.len()..], [STALE_VERDICTS_SQL]);
    assert_eq!(text(&contract["stale_verdicts_sql"]), STALE_VERDICTS_SQL);
}

#[test]
fn the_live_writes_tables_and_clocks_are_pythons() {
    let contract = contract();
    assert_eq!(texts(&contract["chain_tables"]), OWNED);
    assert_eq!(
        contract["acquire_timeout_s"].as_f64(),
        Some(ACQUIRE_TIMEOUT.as_secs_f64())
    );
    assert_eq!(
        contract["write_deadline_s"].as_f64(),
        Some(WRITE_DEADLINE.as_secs_f64())
    );
}

#[test]
fn fromisoformat_is_cpythons() {
    let contract = contract();
    let cases = contract["fromisoformat_cases"].as_array().expect("cases");
    assert!(cases.len() >= 80, "the contract lost its stamps");
    for case in cases {
        let given = text(&case["text"]);
        assert_eq!(
            stamp(py::fromisoformat(given)),
            case["python"],
            "fromisoformat({given:?})"
        );
    }
}

#[test]
fn float_of_text_and_repr_are_cpythons() {
    let contract = contract();
    for case in contract["float_cases"].as_array().expect("cases") {
        let given = text(&case["text"]);
        let ours = match py::float_of_text(given) {
            FloatText::Value(value) if value.is_nan() => json!("nan"),
            FloatText::Value(value) => json!(bits(value)),
            FloatText::NotAFloat => Value::Null,
        };
        assert_eq!(ours, case["python"], "float({given:?})");
    }
    for case in contract["repr_cases"].as_array().expect("cases") {
        let value = f64::from_bits(
            u64::from_str_radix(text(&case["bits"]), 16).expect("a float's bits in hex"),
        );
        assert_eq!(py::float_repr(value), text(&case["python"]));
    }
}

/// The parse's answer beside Python's row, field by field.
fn assert_parsed_as_python(label: &str, parsed: &Parsed, row: &Value, python: &Value) {
    let contact = |contact: &Contact| match contact {
        Contact::Absent => Value::Null,
        Contact::Text(value) => json!(value),
        Contact::NotPorted(reason) => json!(format!("<{reason:?}>")),
    };
    let same = |column: &str, ours: Value| {
        assert_eq!(ours, row[column], "{label}: {column}");
    };
    same("id", parsed.id.clone());
    same("full_name", parsed.full_name.clone());
    same(
        "birthday",
        parsed
            .birthday
            .map_or(Value::Null, |d| json!(d.format("%Y-%m-%d").to_string())),
    );
    same("note", parsed.note.clone());
    same("phone", contact(&parsed.phone));
    same("email", contact(&parsed.email));
    same("manager_id", parsed.manager_id.clone());
    same("company_id", parsed.company_id.clone());
    same("company_name", parsed.company_name.clone());
    same("city", parsed.city.clone());
    same("region", parsed.region.clone());
    same("loyalty_program_name", parsed.loyalty_program_name.clone());
    same("loyalty_level_name", parsed.loyalty_level_name.clone());
    same("loyalty_discount", json!(bits(parsed.loyalty_discount)));
    same("loyalty_amount", json!(bits(parsed.loyalty_amount)));
    same("created_at", stamp(parsed.created_at));
    same("updated_at", stamp(parsed.updated_at));
    let contacts: Vec<Value> = parsed
        .contacts
        .iter()
        .map(|c| json!([c.contact_type, c.value, c.is_primary]))
        .collect();
    assert_eq!(
        Value::Array(contacts),
        python["contacts"],
        "{label}: contacts"
    );
    assert_eq!(
        Some(parsed.birthday_unreadable),
        python["unreadable_birthday"].as_bool(),
        "{label}: unreadable birthday"
    );
}

#[test]
fn every_payload_reads_parses_and_is_judged_as_python_does() {
    let contract = contract();
    let cases = contract["parse_cases"].as_array().expect("cases");
    assert!(cases.len() >= 120, "the contract lost its payloads");
    for case in cases {
        let label = text(&case["label"]);
        let python = &case["python"];
        let gap = case["gap"].as_str();
        let read = buyers::from_api(0, object(&case["payload"]))
            .and_then(|buyer| buyers::parse(0, &buyer));
        let parsed = match (read, python.get("row")) {
            (Err(refusal), None) => {
                assert!(python.get("error").is_some(), "{label}: no error");
                assert!(
                    !refusal.reason.is_gap(),
                    "{label}: Python raises, and the port names a gap: {refusal}"
                );
                continue;
            }
            (Err(refusal), Some(_)) => {
                assert_eq!(
                    Some(format!("{:?}", refusal.reason).as_str()),
                    gap,
                    "{label}: Python reads it, and Rust refused: {refusal}"
                );
                continue;
            }
            (Ok(parsed), None) => {
                panic!(
                    "{label}: Python raises {} and Rust read {parsed:?}",
                    python["error"]
                )
            }
            (Ok(parsed), Some(row)) => {
                if gap.is_none() {
                    assert_parsed_as_python(label, &parsed, row, python);
                }
                parsed
            }
        };
        let bound = buyers::bind(0, &parsed);
        let stamp_refused = ["created_at", "updated_at"]
            .into_iter()
            .find(|column| python["sent"][*column] == "OverflowError");
        match (python["refused"].as_str(), stamp_refused, gap, &bound) {
            (Some(column), _, _, Err(refusal)) => {
                assert_eq!(refusal.field.name(), column, "{label}: {}", python["why"]);
            }
            (None, Some(column), _, Err(refusal)) => {
                assert_eq!(refusal.field.name(), column, "{label}");
                assert_eq!(
                    format!("{:?}", refusal.reason),
                    "InstantOutOfRange",
                    "{label}"
                );
            }
            (None, None, Some(gap), Err(refusal)) => {
                assert_eq!(format!("{:?}", refusal.reason), gap, "{label}");
            }
            (None, None, None, Ok(row)) => {
                for (column, ours) in [
                    ("created_at", row.created_at),
                    ("updated_at", row.updated_at),
                ] {
                    assert_eq!(
                        ours.map_or(Value::Null, |utc| json!(utc.timestamp_micros())),
                        python["sent"][column],
                        "{label}: {column} as sent"
                    );
                }
            }
            (refused, _, _, bound) => panic!(
                "{label}: Python refuses {refused:?} ({}), and Rust: {bound:?}",
                python["why"]
            ),
        }
    }
}

/// A row as the contract writes an upsert's parameters.
fn encoded(row: &BuyerRow) -> Value {
    json!([
        row.id,
        row.full_name,
        row.birthday.map(|d| d.format("%Y-%m-%d").to_string()),
        row.note,
        row.phone,
        row.email,
        row.manager_id,
        row.company_id,
        row.company_name,
        row.city,
        row.region,
        row.loyalty_program_name,
        row.loyalty_level_name,
        bits(row.loyalty_discount),
        bits(row.loyalty_amount),
        row.created_at.map(|utc| utc.timestamp_micros()),
        row.updated_at.map(|utc| utc.timestamp_micros()),
    ])
}

/// Whether the batch sends a buyer.
fn sends_one(batch: &Batch) -> bool {
    batch.portions.iter().flatten().any(|c| c.row().is_some())
}

/// Whether it skips one, before its portions or in one.
fn skips_one(batch: &Batch) -> bool {
    !batch.skipped.is_empty() || batch.portions.iter().flatten().any(|c| c.row().is_none())
}

#[test]
fn every_batch_sends_what_the_step_sends() {
    let contract = contract();
    let cases = contract["batch_cases"].as_array().expect("cases");
    assert!(cases.len() >= 15, "the contract lost its batches");
    for case in cases {
        let label = text(&case["label"]);
        let payloads = case["payloads"].as_array().expect("payloads");
        let python = &case["python"];
        match (buyers::plan(payloads), python.get("error")) {
            (Err(refusal), Some(error)) => {
                assert_ne!(error, "BuyersRefused", "{label}: {refusal}");
                assert!(!refusal.reason.is_gap(), "{label}: {refusal}");
            }
            // Nobody sent and somebody skipped: the live write answers so, and
            // the step raises `BuyersRefused` on it.
            (Ok(batch), Some(error)) => {
                assert_eq!(error, "BuyersRefused", "{label}");
                assert!(!sends_one(&batch), "{label}: {batch:?}");
                assert!(skips_one(&batch), "{label}: {batch:?}");
            }
            (Ok(batch), None) => {
                assert!(
                    sends_one(&batch) || !skips_one(&batch),
                    "{label}: every buyer skipped, and Python raises nothing"
                );
                // The recorder's pool refuses nothing, so a buyer this port
                // carries unsent has no place in these batches: the harness
                // holds those to a real Postgres.
                let portions: Vec<Vec<&BuyerRow>> = batch
                    .portions
                    .iter()
                    .map(|portion| {
                        portion
                            .iter()
                            .map(|carried| match carried {
                                Carried::Row(row) => row.as_ref(),
                                Carried::Unsent(refusal) => panic!("{label}: {refusal}"),
                            })
                            .collect()
                    })
                    .collect();
                let written: usize = portions.iter().map(Vec::len).sum();
                assert_eq!(
                    python["written"].as_u64(),
                    Some(written as u64),
                    "{label}: written"
                );
                let portions: Vec<Value> = portions
                    .iter()
                    .map(|portion| {
                        let rows: Vec<Value> = portion.iter().copied().map(encoded).collect();
                        let mut contacts = Vec::new();
                        for row in portion {
                            contacts.push(json!(["delete", row.id]));
                            for c in &row.contacts {
                                contacts.push(json!([
                                    "insert",
                                    row.id,
                                    c.contact_type,
                                    c.value,
                                    c.is_primary
                                ]));
                            }
                        }
                        json!({ "rows": rows, "contacts": contacts })
                    })
                    .collect();
                assert_eq!(Value::Array(portions), python["portions"], "{label}");
            }
            (Err(refusal), None) => panic!("{label}: Python sends it, Rust refuses: {refusal}"),
        }
    }
}
