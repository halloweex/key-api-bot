//! The Rust order load against the Python one's own answers.
//!
//! `contract/orders.json` is exported from the Python app by
//! `tests/rust_k2_orders_contract.py`, and
//! `tests/unit/test_rust_k2_orders_contract.py` fails the Python suite the
//! day the app parses, judges or writes the orders differently. Then this
//! fails until the Rust side follows: the tables and their columns, the
//! statements and every other step of Python's write, the live write's
//! steps where the shadow leaves one to the switch, what every payload
//! and every expense parses to and the column that refuses it, and
//! CPython's own answers for the builtins the parse calls. The batch's rules and the write are the
//! harnesses' to prove against a real Postgres
//! (`tests/integration/test_rust_k2_orders.py` for the shadows,
//! `tests/integration/test_rust_k2_live.py` for the live tables).

use std::collections::BTreeSet;

use ks_core::watermark;
use ks_worker::k2_live;
use ks_worker::landing::orders::live;
use ks_worker::landing::orders::{
    self, COLUMNS, EXPENSE_COLUMNS, Header, LINE_COLUMNS, LINE_DISCOUNTS, LINE_ITEM_ID_STRIDE,
    LIVE_EXPENSES, LIVE_LINES, LIVE_TABLE, Line, LineId, MONEY, ORDER_DISCOUNTS, Parse,
    UNKNOWN_NAME, expenses, py,
};
use ks_worker::py::{self as shared, PyDateTime};
use rust_decimal::Decimal;
use serde_json::{Value, json};

/// What Python's write sends besides the decider's read, the upsert, the
/// lines' delete and insert, the expenses' read, delete and upsert and the
/// watermarks, and the shadows leave to the switch (the module's docs): the
/// statement timeout, the claim of the chain's owner rows, the version
/// archive, the capture of the expenses it deletes, and the derivation
/// signal with the lock timeout it sets and puts back. The live write takes
/// each, the claim checked rather than written
/// (`the_live_writes_steps_are_pythons_in_its_order`). The reads before the
/// latch are named apart, by their whole text. Anything else is a step the
/// port neither takes nor names.
const LEFT_TO_THE_SWITCH: [&str; 7] = [
    "SET LOCAL statement_timeout = ",
    "<chain_latch.claim>",
    "app.order_versions",
    "app.expense_deletions",
    "SELECT current_setting('lock_timeout')",
    "SELECT set_config('lock_timeout', $1, true)",
    "meta.derivation_signal",
];

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../contract/orders.json"))
        .expect("contract/orders.json is JSON")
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

/// A statement's words, whatever its indentation.
fn words(statement: &str) -> String {
    statement.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// `repr(f)`, the infinities and NaN included.
fn repr(f: f64) -> String {
    shared::float_repr(f)
}

fn numerics(pairs: &[(&str, (u32, u32))]) -> Value {
    Value::Array(
        pairs
            .iter()
            .map(|(column, (precision, scale))| json!([column, [precision, scale]]))
            .collect(),
    )
}

fn decimals(values: &[Option<py::Dec>]) -> Value {
    Value::Array(
        values
            .iter()
            .map(|value| {
                value
                    .as_ref()
                    .map_or(Value::Null, |d| json!(d.python_text()))
            })
            .collect(),
    )
}

fn stamp(value: &Option<PyDateTime>) -> Value {
    value.map_or(Value::Null, |parsed| json!(parsed.isoformat()))
}

#[test]
fn the_tables_their_columns_and_numerics_are_pythons() {
    let contract = contract();
    assert_eq!(texts(&contract["tables"]), [LIVE_TABLE, LIVE_LINES]);
    assert_eq!(texts(&contract["columns"]), COLUMNS);
    assert_eq!(texts(&contract["line_columns"]), LINE_COLUMNS);
    assert_eq!(
        contract["line_item_id_stride"].as_i64().map(i128::from),
        Some(LINE_ITEM_ID_STRIDE)
    );
    assert_eq!(text(&contract["unknown_name"]), UNKNOWN_NAME);
    assert_eq!(contract["order_discounts"], numerics(&ORDER_DISCOUNTS));
    assert_eq!(contract["line_discounts"], numerics(&LINE_DISCOUNTS));
    assert_eq!(contract["money"], json!([MONEY.0, MONEY.1]));
    assert_eq!(texts(&contract["expense_columns"]), EXPENSE_COLUMNS);
}

/// Where each of the port's statements stands in Python's write, and that
/// every other statement is named.
fn the_ports_statements_in(sent: &[&str], stamp: &str, lines: bool) {
    let upsert = orders::upsert_sql(LIVE_TABLE);
    let insert = orders::lines_insert_sql(LIVE_LINES);
    let delete = orders::lines_delete_sql(LIVE_LINES);
    let locked = orders::stored_sql(LIVE_TABLE);
    let idle = locked
        .strip_suffix(" FOR UPDATE")
        .expect("the locked read ends FOR UPDATE");
    let at = |statement: &str| sent.iter().position(|sent| *sent == statement);
    let stamps: Vec<usize> = (0..sent.len()).filter(|&i| sent[i] == stamp).collect();
    let (Some(read), Some(upserted)) = (at(&locked), at(&upsert)) else {
        panic!("Python's write lost a step: {sent:#?}");
    };
    assert!(read < upserted, "the decision is read before the write");
    if lines {
        let (Some(deleted), Some(inserted)) = (at(&delete), at(&insert)) else {
            panic!("Python's write lost the lines: {sent:#?}");
        };
        assert!(upserted < deleted && deleted < inserted);
        assert_eq!(stamps.len(), 2, "the headers' watermark and the lines'");
        assert!(inserted < stamps[0]);
    } else {
        assert_eq!(at(&delete), None, "a refresh leaves the lines");
        assert_eq!(at(&insert), None, "a refresh leaves the lines");
        assert_eq!(stamps.len(), 1, "the headers' watermark alone");
        assert!(upserted < stamps[0]);
    }
    let ports = [
        upsert.as_str(),
        insert.as_str(),
        delete.as_str(),
        locked.as_str(),
        stamp,
        idle,
    ];
    for statement in sent {
        if ports.contains(statement) {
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
fn the_statements_are_pythons_and_the_rest_of_its_write_is_named() {
    let contract = contract();
    assert_eq!(
        orders::upsert_sql(LIVE_TABLE),
        text(&contract["upsert_sql"])
    );
    assert_eq!(
        orders::lines_insert_sql(LIVE_LINES),
        text(&contract["lines_insert_sql"])
    );
    let stamp = text(&contract["watermark_sql"]);
    assert_eq!(words(watermark::MARK_OK_SQL), words(stamp));
    the_ports_statements_in(&texts(&contract["transaction"]), stamp, true);
    the_ports_statements_in(&texts(&contract["transaction_refresh"]), stamp, false);
}

/// Where the expenses' statements stand in Python's write of a batch whose
/// expenses moved, its order in its state, and that every other statement
/// is named.
fn the_expenses_statements_in(sent: &[&str], stamp: &str) {
    let read = expenses::stored_sql(LIVE_EXPENSES);
    let idle = read
        .strip_suffix(" FOR UPDATE")
        .expect("the locked read ends FOR UPDATE");
    let delete = expenses::delete_sql(LIVE_EXPENSES);
    let upsert = expenses::upsert_sql(LIVE_EXPENSES);
    let orders_read = orders::stored_sql(LIVE_TABLE);
    let orders_idle = orders_read
        .strip_suffix(" FOR UPDATE")
        .expect("the locked read ends FOR UPDATE");
    let at = |statement: &str| sent.iter().position(|sent| *sent == statement);
    let (Some(read_at), Some(deleted), Some(upserted), Some(stamped)) =
        (at(&read), at(&delete), at(&upsert), at(stamp))
    else {
        panic!("Python's write lost a step of the expenses: {sent:#?}");
    };
    assert!(
        read_at < deleted && deleted < upserted && upserted < stamped,
        "the read, the delete, the upsert, the stamp: {sent:#?}"
    );
    let ports = [
        read.as_str(),
        idle,
        delete.as_str(),
        upsert.as_str(),
        stamp,
        orders_read.as_str(),
        orders_idle,
    ];
    for statement in sent {
        if ports.contains(statement) {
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
fn the_expenses_statements_are_pythons_and_the_rest_is_named() {
    let contract = contract();
    assert_eq!(
        expenses::upsert_sql(LIVE_EXPENSES),
        text(&contract["expenses_upsert_sql"])
    );
    assert_eq!(
        expenses::stored_sql(LIVE_EXPENSES),
        format!("{} FOR UPDATE", text(&contract["expenses_stored_sql"]))
    );
    assert_eq!(
        expenses::delete_sql(LIVE_EXPENSES),
        text(&contract["expenses_delete_sql"])
    );
    let stamp = text(&contract["watermark_sql"]);
    the_expenses_statements_in(&texts(&contract["transaction_expenses"]), stamp);
}

/// The claim of the owner rows, named in the contract where Python runs it.
const CLAIM: &str = "<chain_latch.claim>";
/// The capture of the deleted expenses, named likewise.
const CAPTURE: &str = "<analytics_captures.capture_in_transaction app.expense_deletions>";

/// Where Python's write takes `statement`, in the statements it sent.
fn place(sent: &[&str], statement: &str) -> usize {
    sent.iter()
        .position(|sent| *sent == statement)
        .unwrap_or_else(|| panic!("Python's write lost a step: {statement}\n{sent:#?}"))
}

#[test]
fn the_live_writes_steps_are_pythons_in_its_order() {
    let contract = contract();
    // Each step the shadow leaves to the switch, in Python's words.
    assert_eq!(texts(&contract["chain_tables"]), live::OWNED);
    assert_eq!(
        text(&contract["statement_timeout_sql"]),
        live::STATEMENT_TIMEOUT_SQL
    );
    assert_eq!(
        text(&contract["versions_capture_sql"]),
        live::VERSIONS_CAPTURE_SQL
    );
    assert_eq!(text(&contract["version_kind"]), live::VERSION_KIND);
    assert_eq!(
        text(&contract["deletions_capture_sql"]),
        live::DELETIONS_CAPTURE_SQL
    );
    assert_eq!(
        text(&contract["deletions_state_row"]),
        live::DELETIONS_STATE
    );
    assert_eq!(
        contract["capture_timeout_s"].as_f64(),
        Some(live::CAPTURE_TIMEOUT.as_secs_f64())
    );
    let stamp = text(&contract["watermark_sql"]);
    let upsert = orders::upsert_sql(LIVE_TABLE);
    let locked = orders::stored_sql(LIVE_TABLE);
    let idle = orders::unlocked(&locked);
    for (key, lines) in [("transaction", true), ("transaction_refresh", false)] {
        let sent = texts(&contract[key]);
        let at = |statement: &str| place(&sent, statement);
        // The read before the latch, then the transaction: its timeout,
        // the owner rows, the decision under lock.
        assert!(at(&idle) < at(live::STATEMENT_TIMEOUT_SQL), "{key}");
        assert!(at(live::STATEMENT_TIMEOUT_SQL) < at(CLAIM), "{key}");
        assert!(at(CLAIM) < at(&locked), "{key}");
        // A version of every header written, read as written: after the
        // upsert, before the lines.
        let captured = at(live::VERSIONS_CAPTURE_SQL);
        assert!(at(&upsert) < captured, "{key}");
        if lines {
            assert!(
                captured < at(&orders::lines_delete_sql(LIVE_LINES)),
                "{key}"
            );
        }
        // The derivation's mark last, after the watermarks, then the lock
        // timeout put back.
        let marked = at(k2_live::MARK_SQL);
        assert_eq!(marked, sent.len() - 2, "{key}: {sent:#?}");
        let stamped = sent.iter().rposition(|sent| *sent == stamp);
        assert!(stamped.is_some_and(|last| last < marked), "{key}");
    }
    // Expenses that moved under an order in its state: the stale deleted,
    // what was deleted kept, then the rest written; no header is, so no
    // version is archived and no mark raised.
    let sent = texts(&contract["transaction_expenses"]);
    let at = |statement: &str| place(&sent, statement);
    let deleted = at(&expenses::delete_sql(LIVE_EXPENSES));
    assert!(at(CLAIM) < deleted);
    assert!(deleted < at(CAPTURE) && at(CAPTURE) < at(&expenses::upsert_sql(LIVE_EXPENSES)));
    assert!(!sent.contains(&live::VERSIONS_CAPTURE_SQL));
    assert!(!sent.contains(&k2_live::MARK_SQL));
}

fn expense_as_python(expense: &expenses::Expense) -> Value {
    json!({
        "id": expense.id,
        "order_id": expense.order_id,
        "expense_type_id": expense.expense_type_id,
        "amount": expense.amount,
        "description": expense.description,
        "status": expense.status,
        "payment_date": stamp(&expense.payment_date),
        "created_at": stamp(&expense.created_at),
    })
}

#[test]
fn every_expense_is_read_and_judged_as_python_does() {
    let contract = contract();
    let cases = contract["expense_row_cases"]
        .as_array()
        .expect("the expense row cases");
    assert!(cases.len() >= 40, "the contract lost its expenses");
    for case in cases {
        let label = text(&case["label"]);
        let entry = case["entry"].as_object().expect("an entry");
        let expense = expenses::row(&case["order_id"], entry);
        let judged = expenses::judge(&expense);
        if case["gap"].as_bool() == Some(true) {
            assert!(
                matches!(judged, Err(orders::Judged::Gap(_))),
                "{label}: a gap this port must refuse the batch over, not {judged:?}"
            );
            continue;
        }
        let python = &case["python"];
        assert_eq!(
            expense_as_python(&expense),
            python["row"],
            "{label}: the row"
        );
        match judged {
            Ok(row) => {
                assert_eq!(python["refused"], Value::Null, "{label}: Python refuses it");
                let cents: Decimal = text(&python["cents"]).parse().expect("cents");
                assert_eq!(row.amount, cents, "{label}: the cents");
            }
            Err(orders::Judged::Refused(field, _)) => assert_eq!(
                python["refused"].as_str(),
                Some(field.name()),
                "{label}: the column refused"
            ),
            Err(gap) => panic!("{label}: an unexpected gap {gap:?}"),
        }
    }
}

#[test]
fn a_timestamp_is_the_str_of_a_true_value_as_python_reads_it() {
    let contract = contract();
    for case in contract["keycrm_datetime_cases"]
        .as_array()
        .expect("the timestamp cases")
    {
        let mine = expenses::keycrm_datetime(Some(&case["value"])).map(|p| p.isoformat());
        assert_eq!(
            mine.as_deref(),
            case["python"].as_str(),
            "_keycrm_datetime({})",
            case["value"]
        );
    }
}

#[test]
fn a_listing_names_the_ids_python_reads_in_it() {
    let contract = contract();
    for case in contract["listed_cases"]
        .as_array()
        .expect("the listing cases")
    {
        let mine: BTreeSet<String> = expenses::listed_ids(Some(&case["expenses"]))
            .unwrap_or_else(|gap| panic!("{}: an unexpected gap {gap}", case["expenses"]))
            .iter()
            .map(|id| id.text().to_owned())
            .collect();
        let python: BTreeSet<String> = texts(&case["python"])
            .into_iter()
            .map(str::to_owned)
            .collect();
        assert_eq!(mine, python, "listed_expense_ids({})", case["expenses"]);
    }
    for value in contract["listed_gaps"].as_array().expect("the gaps") {
        assert!(
            expenses::listed_ids(Some(value)).is_err(),
            "listed_expense_ids({value})"
        );
    }
}

fn header_as_python(header: &Header) -> Value {
    json!({
        "id": header.id,
        "source_id": header.source_id,
        "status_id": header.status_id,
        "status_group_id": header.status_group_id.as_ref().map(|g| g.text().to_owned()),
        "grand_total": repr(header.grand_total),
        "ordered_at": stamp(&header.ordered_at),
        "created_at": stamp(&header.created_at),
        "updated_at": stamp(&header.updated_at),
        "buyer_id": header.buyer_id,
        "manager_id": header.manager_id,
        "manager_comment": header.manager_comment,
        "promocode": header.promocode,
        "discounts": decimals(&header.discounts),
        "discount_data": header.discount_data,
    })
}

fn line_as_python(line: &Line) -> Value {
    json!({
        "id": match line.id {
            LineId::Int(id) => id.to_string(),
            LineId::Float(id) => repr(id),
        },
        "order_id": line.order_id,
        "product_id": line.product_id,
        "name": line.name,
        "quantity": line.quantity.text(),
        "price_sold": repr(line.price_sold),
        "discounts": decimals(&line.discounts),
    })
}

/// Whether the port refuses the batch over this payload: in the parse, or
/// in the judgement.
fn is_gap(payload: &Value, with_products: bool) -> bool {
    match orders::parse(payload, with_products) {
        Err(_) => true,
        Ok(Parse::Landed(header, _)) => {
            matches!(orders::judge(&header), Err(orders::Judged::Gap(_)))
        }
        Ok(_) => false,
    }
}

#[test]
fn every_payload_parses_and_is_judged_as_python_does() {
    let contract = contract();
    let cases = contract["parse_cases"].as_array().expect("the parse cases");
    assert!(cases.len() >= 100, "the contract lost its payloads");
    for case in cases {
        let label = text(&case["label"]);
        let payload = &case["payload"];
        let with_products = case["with_products"].as_bool().expect("a flag");
        let python = &case["python"];
        if case["gap"].as_bool() == Some(true) {
            assert!(
                is_gap(payload, with_products),
                "{label}: a gap this port must refuse the batch over"
            );
            continue;
        }
        match orders::parse(payload, with_products) {
            Err(why) => panic!("{label}: Python reads it, and this port calls it a gap: {why}"),
            Ok(Parse::Unparseable(field)) => assert!(
                python.get("error").is_some(),
                "{label}: this port refuses it on {field}, and Python {python}"
            ),
            Ok(Parse::Dropped) => assert_eq!(python["dropped"], json!(true), "{label}"),
            Ok(Parse::Landed(header, lines)) => {
                let row = python
                    .get("row")
                    .unwrap_or_else(|| panic!("{label}: Python {python}"));
                assert_eq!(&header_as_python(&header), row, "{label}: the header");
                let mine: Vec<Value> = lines.iter().map(line_as_python).collect();
                assert_eq!(Value::Array(mine), python["lines"], "{label}: the lines");
                let refused = match orders::judge(&header) {
                    Ok(_) => None,
                    Err(orders::Judged::Refused(field, _)) => Some(field.name()),
                    Err(gap) => panic!("{label}: an unexpected gap {gap:?}"),
                };
                assert_eq!(
                    refused,
                    python["refused"].as_str(),
                    "{label}: the header refused"
                );
                let line_refused =
                    lines
                        .iter()
                        .enumerate()
                        .find_map(|(i, line)| match orders::judge_line(line) {
                            Ok(_) => None,
                            Err(orders::Judged::Refused(field, _)) => {
                                Some(json!([i, field.name()]))
                            }
                            Err(gap) => panic!("{label}: an unexpected gap {gap:?}"),
                        });
                assert_eq!(
                    line_refused.unwrap_or(Value::Null),
                    python["line_refused"],
                    "{label}: the line refused"
                );
            }
        }
    }
}

#[test]
fn an_expense_list_refuses_its_order_where_python_cannot_walk_it() {
    let contract = contract();
    for case in contract["expense_cases"]
        .as_array()
        .expect("the expense cases")
    {
        let payload = json!({ "expenses": case["expenses"] });
        assert_eq!(
            Some(orders::expenses_raise(&payload)),
            case["python"].as_bool(),
            "expenses {}",
            case["expenses"]
        );
    }
}

#[test]
fn fromisoformat_is_cpythons() {
    let contract = contract();
    let cases = contract["iso_cases"].as_array().expect("the iso cases");
    assert!(cases.len() >= 400, "the contract lost its timestamps");
    for case in cases {
        let text = text(&case["text"]);
        let mine = shared::fromisoformat(text).map(|parsed| parsed.isoformat());
        assert_eq!(mine.as_deref(), case["python"].as_str(), "{text:?}");
    }
}

#[test]
fn int_and_float_are_cpythons() {
    let contract = contract();
    for case in contract["int_cases"].as_array().expect("the int cases") {
        match (py::int(&case["value"]), case["python"].as_str()) {
            (Ok(n), Some(python)) => assert_eq!(n.text(), python, "int({})", case["value"]),
            (Err(py::Raise::Caught), None) => {}
            (mine, python) => panic!("int({}): {mine:?} against {python:?}", case["value"]),
        }
    }
    for value in contract["int_gaps"].as_array().expect("the int gaps") {
        assert!(
            matches!(py::int(value), Err(py::Raise::Gap(_))),
            "int({value})"
        );
    }
    for case in contract["float_cases"].as_array().expect("the float cases") {
        match (py::float(&case["value"]), case["python"].as_str()) {
            (Ok(f), Some(python)) => assert_eq!(repr(f), python, "float({})", case["value"]),
            (Err(py::Raise::Caught), None) => {}
            (mine, python) => panic!("float({}): {mine:?} against {python:?}", case["value"]),
        }
    }
    for value in contract["float_gaps"].as_array().expect("the float gaps") {
        assert!(
            matches!(py::float(value), Err(py::Raise::Gap(_))),
            "float({value})"
        );
    }
}

#[test]
fn the_discounts_are_pythons() {
    let contract = contract();
    for case in contract["discount_cases"]
        .as_array()
        .expect("the discount cases")
    {
        for (key, precision, scale) in [("12,2", 12, 2), ("12,4", 12, 4)] {
            let mine = py::discount(&case["value"], precision, scale)
                .unwrap_or_else(|gap| panic!("{}: an unexpected gap {gap:?}", case["value"]))
                .map(|d| d.python_text());
            assert_eq!(
                mine.as_deref(),
                case["python"][key].as_str(),
                "_discount({}, ({key}))",
                case["value"]
            );
        }
    }
    for value in contract["discount_gaps"].as_array().expect("the gaps") {
        assert!(
            matches!(py::discount(value, 12, 2), Err(py::Raise::Gap(_))),
            "_discount({value})"
        );
    }
}

#[test]
fn discount_data_is_pythons_text() {
    let contract = contract();
    for case in contract["json_cases"].as_array().expect("the json cases") {
        let mine = py::discount_data_json(&case["value"])
            .unwrap_or_else(|gap| panic!("{}: an unexpected gap {gap:?}", case["value"]));
        assert_eq!(
            mine.as_deref(),
            case["python"].as_str(),
            "discount_data_json({})",
            case["value"]
        );
    }
    for value in contract["json_gaps"].as_array().expect("the gaps") {
        assert!(
            matches!(py::discount_data_json(value), Err(py::Raise::Gap(_))),
            "discount_data_json({value})"
        );
    }
}
