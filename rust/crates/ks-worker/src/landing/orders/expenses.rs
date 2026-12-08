//! Chain 3's order expenses in Rust (the plan, revision 4, К2): the costs
//! KeyCRM serves inside an order (`include=…,expenses`), `bronze.expenses`.
//! Python writes them in the call and the transactions that write the
//! headers and their lines (`core.pg_orders_write.upsert_orders_with_expenses`),
//! and so does this port: the rules are here, and the orders' write lays the
//! rows into the shadow [`super::SHADOW_EXPENSES`].
//!
//! WHAT PYTHON DOES, AND THIS DOES
//!
//! - **The parse.** Each entry of a payload's `expenses` list is
//!   `core.landing_rows.expense_row`: its values as given, under the
//!   payload's own `id` (none without one), an absent `amount` 0, and the
//!   two timestamps read by `_keycrm_datetime` ([`keycrm_datetime`]). A list
//!   Python cannot walk refuses its order ([`super::expenses_raise`]). The
//!   expenses of an order refused in the parse are dropped; those of an
//!   order its header or its lines refuse, or dropped for want of
//!   `ordered_at`, are written all the same.
//! - **The batch.** One expense per id, the last one given, where its id
//!   first stood, as Python's dict keeps it: 5 and 5.0 are one key, and so
//!   are `true` and 1. An expense with no id is dropped without a word. Then
//!   `expense_refusal` ([`judge`]): the id, the order and the amount not
//!   null, the three integers inside int4, the description and the status
//!   text, the amount a number that fits `NUMERIC(12,2)` ([`amount`]).
//! - **The listing (owner decision O2 (a)).** An order whose payload carries
//!   a list under `expenses`, and is refused nowhere, loses every stored
//!   expense its list no longer names, unless some payload of the batch
//!   lists that id: an expense KeyCRM moved to another order is rewritten
//!   under it instead.
//! - **The write.** Read under lock in the transaction that decides the
//!   orders ([`changes`]): an expense is written when no row holds its id
//!   or the row differs in a column, the amount compared in cents and the
//!   timestamps as `_as_utc`'s instants, a stamp without an offset read as
//!   though it were UTC; the stale rows are deleted; and the state row is
//!   stamped with the expenses written whenever one was written or deleted.
//!   What is sent is asyncpg's ([`Sent`]): a stamp without an offset in
//!   Python's local zone, and an amount with more than 16 383 places not at
//!   all — the encoder raises `DataError`. After a value Postgres refuses,
//!   each order is written again with its own expenses and listing, and
//!   what belongs to no order of the batch together, so such an amount
//!   costs its own order and never the rest.
//!
//! WHAT IS NOT PORTED
//!
//! Each refuses the batch, as the orders' gaps do:
//!
//! - A timestamp with no offset when the worker's own zone is one this
//!   build cannot name ([`crate::py::local_zone`]).
//! - A listing under an order id outside int4, which only a payload without
//!   `ordered_at` can carry: whether Python's write raises on it or writes
//!   around it depends on the rest of the batch.
//!
//! `-0` as an expense's id, order or type is read as Python's `json` reads
//! the text, the integer 0 (`Landing::ship_text`); a `-0.0` is Python's
//! float, refused as one.
//!
//! An expense id that is a list or an object is no dict key: Python's write
//! raises `TypeError` before it writes anything, and this port refuses the
//! batch too ([`UNHASHABLE`]).
//!
//! LEFT TO THE SWITCH
//!
//! Python's transaction keeps what it deletes in `app.expense_deletions`, an
//! analysts' capture under a savepoint of its own. The contract test names
//! it.

use std::collections::{BTreeSet, HashMap};

use chrono::NaiveDateTime;
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};

#[cfg(test)]
use super::PyType;
use super::py::{self, Int, Raise};
use super::{EXPENSE_COLUMNS, Field, Judged, Reason, int4, text};
use crate::landing::stocks::{self, Key, Money};
use crate::landing::{got, truthy};
use crate::py::{self as shared, DecimalText, PyDateTime, fromisoformat};

/// Why the batch is refused when an expense's id is a list or an object.
pub const UNHASHABLE: &str =
    "an expense id that is a list or an object, which no dict can key (TypeError)";

/// `expense_row`'s answer before it is judged: the values as Python holds
/// them.
#[derive(Clone, Debug, PartialEq)]
pub struct Expense {
    pub id: Value,
    pub order_id: Value,
    pub expense_type_id: Value,
    pub amount: Value,
    pub description: Value,
    pub status: Value,
    pub payment_date: Option<PyDateTime>,
    pub created_at: Option<PyDateTime>,
}

/// An expense as `expense_changes` compares it ([`ExpenseRow::compared`])
/// and as asyncpg sends it ([`Sent`]): one the judgement lets through, or a
/// stored row read back, the same on both counts. The amount is in cents,
/// `_cents`'s, the timestamps are UTC instants, `_as_utc`'s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpenseRow {
    pub id: i32,
    pub order_id: i32,
    pub expense_type_id: Option<i32>,
    pub amount: Decimal,
    pub description: Option<String>,
    pub status: Option<String>,
    pub payment_date: Option<NaiveDateTime>,
    pub created_at: Option<NaiveDateTime>,
    pub sent: Sent,
}

/// What asyncpg sends for an expense where Python's comparison reads the
/// value another way: the amount, never sent past asyncpg's places
/// ([`Money::PastAsyncpg`]), and the instants `astimezone(utc)` computes,
/// a stamp without an offset in Python's local zone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sent {
    pub amount: Money,
    pub payment_date: Option<NaiveDateTime>,
    pub created_at: Option<NaiveDateTime>,
}

/// `_expense_values`: the columns `expense_changes` compares.
type Compared<'a> = (
    i32,
    i32,
    Option<i32>,
    Decimal,
    &'a Option<String>,
    &'a Option<String>,
    Option<NaiveDateTime>,
    Option<NaiveDateTime>,
);

impl ExpenseRow {
    /// A row read back from the table: what it holds is what was sent.
    pub fn stored(
        (id, order_id, expense_type_id, amount, description, status): (
            i32,
            i32,
            Option<i32>,
            Decimal,
            Option<String>,
            Option<String>,
        ),
        payment_date: Option<NaiveDateTime>,
        created_at: Option<NaiveDateTime>,
    ) -> ExpenseRow {
        ExpenseRow {
            id,
            order_id,
            expense_type_id,
            amount,
            description,
            status,
            payment_date,
            created_at,
            sent: Sent {
                amount: Money::Cents(amount),
                payment_date,
                created_at,
            },
        }
    }

    /// `_expense_values`: what `expense_changes` compares, the amount in
    /// cents and the timestamps as `_as_utc` reads them.
    pub fn compared(&self) -> Compared<'_> {
        (
            self.id,
            self.order_id,
            self.expense_type_id,
            self.amount,
            &self.description,
            &self.status,
            self.payment_date,
            self.created_at,
        )
    }

    /// Whether asyncpg's encoder sends the row: an amount within its places
    /// and instants within years 1..9999.
    pub fn sendable(&self) -> bool {
        !matches!(self.sent.amount, Money::PastAsyncpg(_))
            && [self.sent.payment_date, self.sent.created_at]
                .into_iter()
                .flatten()
                .all(|instant| (1..=9999).contains(&chrono::Datelike::year(&instant)))
    }
}

/// `_keycrm_datetime`: for a true value, `fromisoformat` of its `str()`
/// with every `Z` made `+00:00`, and none for whatever that cannot read;
/// nothing raises. An integer past u64 is a float to serde_json: its text
/// and Python's are both more than `fromisoformat` reads.
pub fn keycrm_datetime(value: Option<&Value>) -> Option<PyDateTime> {
    let value = value.filter(|value| truthy(value))?;
    let text = match value {
        Value::String(text) => text.clone(),
        Value::Bool(_) => "True".to_owned(),
        Value::Number(number) => match (number.as_i64(), number.as_u64()) {
            (Some(n), _) => n.to_string(),
            (None, Some(n)) => n.to_string(),
            (None, None) => shared::float_repr(number.as_f64().unwrap_or(f64::NAN)),
        },
        // `str()` of a list or a dict opens with a bracket.
        Value::Null | Value::Array(_) | Value::Object(_) => return None,
    };
    fromisoformat(&text.replace('Z', "+00:00"))
}

/// `expense_row(order_id, entry)`.
pub fn row(order_id: &Value, entry: &Map<String, Value>) -> Expense {
    Expense {
        id: got(entry, "id", Value::Null),
        order_id: order_id.clone(),
        expense_type_id: got(entry, "expense_type_id", Value::Null),
        amount: got(entry, "amount", json!(0)),
        description: got(entry, "description", Value::Null),
        status: got(entry, "status", Value::Null),
        payment_date: keycrm_datetime(entry.get("payment_date")),
        created_at: keycrm_datetime(entry.get("created_at")),
    }
}

/// `expense_rows([payload])` for a payload whose list does not raise
/// ([`super::expenses_raise`]): every entry, under the payload's `id`.
pub fn rows(fields: &Map<String, Value>) -> Vec<Expense> {
    let order_id = got(fields, "id", Value::Null);
    match fields.get("expenses") {
        Some(Value::Array(entries)) => entries
            .iter()
            .filter_map(Value::as_object)
            .map(|entry| row(&order_id, entry))
            .collect(),
        _ => Vec::new(),
    }
}

/// `listed_expense_ids`: the ids one order's `expenses` list names, as
/// `_int_or_none` reads them; an entry that is not an object names none.
/// `Err` is a gap.
pub fn listed_ids(carried: Option<&Value>) -> Result<Vec<Int>, &'static str> {
    let Some(Value::Array(entries)) = carried else {
        return Ok(Vec::new());
    };
    let mut ids = Vec::new();
    for entry in entries.iter().filter_map(Value::as_object) {
        match py::int_or_none(&got(entry, "id", Value::Null)) {
            Ok(Some(id)) => ids.push(id),
            Ok(None) => {}
            Err(Raise::Gap(why)) => return Err(why),
            Err(Raise::Caught) => return Err("an expense id"),
        }
    }
    Ok(ids)
}

/// `stored_expenses`' dict: one expense per id, the last one given, where
/// its id first stood, each with the payload it came in; an expense without
/// an id dropped. `Err` is where Python raises, and the payload: an id no
/// dict can hold.
pub fn deduplicated(
    expenses: Vec<(usize, Expense)>,
) -> Result<Vec<(usize, Expense)>, (usize, &'static str)> {
    let mut at: HashMap<Key, usize> = HashMap::new();
    let mut kept: Vec<(usize, Expense)> = Vec::new();
    for (index, expense) in expenses {
        let key = match stocks::dict_key(Some(&expense.id)) {
            Some(Key::None) => continue,
            Some(key) => key,
            None => return Err((index, UNHASHABLE)),
        };
        match at.get(&key) {
            Some(&slot) => kept[slot] = (index, expense),
            None => {
                at.insert(key, kept.len());
                kept.push((index, expense));
            }
        }
    }
    Ok(kept)
}

/// `_money_refusal("amount", value, nullable=False)` past the NOT NULL
/// check, and the value Postgres stores. Python judges the number
/// `Decimal(str(value))` spells, a float by its shortest text; asyncpg
/// sends `Decimal(value)`, a float by its binary value, which the column
/// rounds half away from zero to the cent. So an amount of 2.675 fits and
/// is stored as 2.67, where an order's total of 2.675 is stored as 2.68.
/// Both through [`stocks::money`], the column's rule for what asyncpg
/// sends: an amount with more than 16 383 places is judged and compared by
/// its cents and never sent ([`Money::PastAsyncpg`]). A float's binary
/// value never rounds past the column where its shortest text does not: a
/// cent's edge lies between the two only when it would itself be the
/// shorter text.
pub fn amount(value: &Value) -> Result<Money, Judged> {
    let refused = |reason| Judged::Refused(Field::Amount, reason);
    let stored = |value: &Value| match stocks::money(Some(value)) {
        Ok(Some(Money::NaN)) => Err(refused(Reason::NotFinite(None))),
        Ok(Some(money)) => Ok(money),
        Ok(None) => Err(refused(Reason::Null)),
        Err(stocks::Reason::TooLarge) => Err(refused(Reason::TooLarge(None))),
        Err(_) => Err(refused(Reason::NotANumber)),
    };
    match value {
        Value::Null => Err(refused(Reason::Null)),
        // `pg_numeric.refusal`: a boolean is no number, nor is a list or a
        // dict.
        Value::Bool(_) | Value::Array(_) | Value::Object(_) => Err(refused(Reason::NotANumber)),
        Value::String(text) => match shared::decimal_text(text) {
            DecimalText::Number(_) => stored(value),
            DecimalText::Infinity { .. } | DecimalText::NaN { .. } => {
                Err(refused(Reason::NotFinite(None)))
            }
            DecimalText::Invalid => Err(refused(Reason::NotANumber)),
        },
        Value::Number(number) if number.as_i64().is_none() && number.as_u64().is_none() => {
            let shortest = shared::float_repr(number.as_f64().unwrap_or(f64::NAN));
            stored(&Value::String(shortest))?;
            stored(value)
        }
        Value::Number(_) => stored(value),
    }
}

/// `expense_refusal`: the NOT NULL columns, then the integers, the text and
/// the amount, in `_row_refusal`'s order; then whether this port reads the
/// timestamps: a stamp without an offset only where the worker's zone is
/// one this build cannot name.
pub fn judge(expense: &Expense) -> Result<ExpenseRow, Judged> {
    for (field, value) in [
        (Field::Id, &expense.id),
        (Field::OrderId, &expense.order_id),
        (Field::Amount, &expense.amount),
    ] {
        if value.is_null() {
            return Err(Judged::Refused(field, Reason::Null));
        }
    }
    let id = int4(&expense.id, Field::Id)?.ok_or(Judged::Refused(Field::Id, Reason::Null))?;
    let order_id = int4(&expense.order_id, Field::OrderId)?
        .ok_or(Judged::Refused(Field::OrderId, Reason::Null))?;
    let expense_type_id = int4(&expense.expense_type_id, Field::ExpenseTypeId)?;
    let description = text(&expense.description, Field::Description)?;
    let status = text(&expense.status, Field::Status)?;
    let sent = amount(&expense.amount)?;
    // (compared, sent): `_as_utc`'s instant and asyncpg's.
    type Instants = (Option<NaiveDateTime>, Option<NaiveDateTime>);
    let instants = |stamp: &Option<PyDateTime>| -> Result<Instants, Judged> {
        match stamp {
            None => Ok((None, None)),
            Some(parsed) => match (parsed.as_utc(), parsed.instant()) {
                (Some(compared), Some(sent)) => Ok((Some(compared), Some(sent))),
                _ => Err(Judged::Gap(super::NAIVE_UNKNOWN_ZONE)),
            },
        }
    };
    let (payment_date, sent_payment_date) = instants(&expense.payment_date)?;
    let (created_at, sent_created_at) = instants(&expense.created_at)?;
    let cents = match sent {
        Money::Cents(cents) | Money::PastAsyncpg(cents) => cents,
        Money::NaN => return Err(Judged::Refused(Field::Amount, Reason::NotFinite(None))),
    };
    Ok(ExpenseRow {
        id,
        order_id,
        expense_type_id,
        amount: cents,
        description,
        status,
        payment_date,
        created_at,
        sent: Sent {
            amount: sent,
            payment_date: sent_payment_date,
            created_at: sent_created_at,
        },
    })
}

/// `expense_changes` for one transaction: the expenses to write, those no
/// row holds or whose row differs in a column, and the stored ids to
/// delete, under a listed order and listed by no payload of the batch.
pub fn changes<'a>(
    costs: &[&'a ExpenseRow],
    listed: &BTreeSet<i32>,
    all_listed: &BTreeSet<i32>,
    stored: &[ExpenseRow],
) -> (Vec<&'a ExpenseRow>, Vec<i32>) {
    let held: HashMap<i32, &ExpenseRow> = stored.iter().map(|row| (row.id, row)).collect();
    let write = costs
        .iter()
        .copied()
        .filter(|cost| held.get(&cost.id).map(|row| row.compared()) != Some(cost.compared()))
        .collect();
    let delete = stored
        .iter()
        .filter(|row| listed.contains(&row.order_id) && !all_listed.contains(&row.id))
        .map(|row| row.id)
        .collect();
    (write, delete)
}

/// `pg_landing._statement(table, EXPENSE_COLUMNS)`: the upsert an expense is
/// written with, for `table`.
pub fn upsert_sql(table: &str) -> String {
    let columns = EXPENSE_COLUMNS.join(", ");
    let values = (1..=EXPENSE_COLUMNS.len())
        .map(|i| format!("${i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sets = EXPENSE_COLUMNS
        .iter()
        .filter(|column| **column != "id")
        .map(|column| format!("{column} = EXCLUDED.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "\nINSERT INTO {table} ({columns}) VALUES ({values})\n\
         ON CONFLICT (id) DO UPDATE SET {sets}, mirrored_at = now()\n"
    )
}

/// `_EXPENSES_STORED_SQL`, locked, for `table`: the rows a transaction's
/// expenses are compared with.
pub fn stored_sql(table: &str) -> String {
    format!(
        "SELECT {} FROM {table} WHERE order_id = ANY($1::int[]) OR id = ANY($2::int[]) \
         ORDER BY id FOR UPDATE",
        EXPENSE_COLUMNS.join(", ")
    )
}

/// `_EXPENSES_DELETE_SQL`, for `table`.
pub fn delete_sql(table: &str) -> String {
    format!(
        "DELETE FROM {table} WHERE id = ANY($1::int[]) \
         RETURNING id, order_id, expense_type_id, amount"
    )
}

#[cfg(test)]
mod tests {
    //! What the contract cannot say: the batch's rules, which only the
    //! harness holds to Python's writer; restated here so `cargo test`
    //! fails first.

    use super::*;

    fn expense(id: Value, amount: Value) -> Expense {
        row(
            &json!(1),
            json!({ "id": id, "amount": amount }).as_object().unwrap(),
        )
    }

    fn at(text: &str) -> Option<NaiveDateTime> {
        fromisoformat(text).and_then(|parsed| parsed.instant())
    }

    #[test]
    fn a_timestamp_is_the_str_of_a_true_value() {
        let read = |value: Value| keycrm_datetime(Some(&value)).map(|p| p.isoformat());
        assert_eq!(
            read(json!("2026-02-01T10:00:00Z")).as_deref(),
            Some("2026-02-01T10:00:00+00:00")
        );
        assert_eq!(
            read(json!(20260201)).as_deref(),
            Some("2026-02-01T00:00:00")
        );
        // An int is its digits and a float its shortest text; Python 3.14
        // reads no fraction right after the hour.
        assert_eq!(
            read(json!(20_260_101_112_i64)).as_deref(),
            Some("2026-01-01T12:00:00")
        );
        for nothing in [
            json!(""),
            json!(0),
            json!(false),
            json!(true),
            json!("soon"),
            json!([1]),
            json!(20260101112.5),
        ] {
            assert_eq!(read(nothing.clone()), None, "{nothing}");
        }
        assert_eq!(keycrm_datetime(None), None);
    }

    #[test]
    fn the_amount_is_judged_by_its_text_and_stored_by_its_value() {
        let cents = |value: Value| {
            amount(&value).map(|money| match money {
                Money::Cents(cents) => cents.to_string(),
                other => format!("{other:?}"),
            })
        };
        assert_eq!(cents(json!(2.675)).as_deref(), Ok("2.67"));
        assert_eq!(cents(json!("2.675")).as_deref(), Ok("2.68"));
        assert_eq!(cents(json!(0.125)).as_deref(), Ok("0.13"));
        assert_eq!(cents(json!(" 1_0 ")).as_deref(), Ok("10"));
        assert_eq!(cents(json!(70)).as_deref(), Ok("70"));
        assert_eq!(cents(json!(9999999999.99)).as_deref(), Ok("9999999999.99"));
        let refused = |value: Value| match amount(&value) {
            Err(Judged::Refused(Field::Amount, reason)) => reason,
            other => panic!("{value}: {other:?}"),
        };
        assert_eq!(refused(json!(true)), Reason::NotANumber);
        assert_eq!(refused(json!([1, 2, 3])), Reason::NotANumber);
        assert_eq!(refused(json!("nan")), Reason::NotFinite(None));
        assert_eq!(refused(json!("abc")), Reason::NotANumber);
        assert_eq!(refused(json!(1e10)), Reason::TooLarge(None));
        assert_eq!(refused(json!("9999999999.995")), Reason::TooLarge(None));
        // `Decimal()` reads digits outside ASCII as CPython does.
        assert_eq!(cents(json!("١٢")).as_deref(), Ok("12"));
        // Past asyncpg's places: judged and compared by its cents, never
        // sent.
        let long = format!("1.{}1", "0".repeat(16_383));
        assert_eq!(
            amount(&json!(long)),
            Ok(Money::PastAsyncpg("1.00".parse().unwrap()))
        );
        let edge = format!("1.{}1", "0".repeat(16_381));
        assert_eq!(cents(json!(edge)).as_deref(), Ok("1.00"));
    }

    #[test]
    fn the_judgement_takes_pythons_order() {
        let refused = |value: Expense| match judge(&value) {
            Err(Judged::Refused(field, reason)) => (field, reason),
            other => panic!("{other:?}"),
        };
        // A null amount refuses before a float id.
        assert_eq!(
            refused(expense(json!(-0.0), Value::Null)),
            (Field::Amount, Reason::Null)
        );
        // `-0.0` is Python's float.
        assert_eq!(
            refused(expense(json!(-0.0), json!(1))),
            (Field::Id, Reason::NotInteger(PyType::Float))
        );
        assert_eq!(
            refused(expense(json!(1.5), json!(1))),
            (Field::Id, Reason::NotInteger(PyType::Float))
        );
        // A stamp without an offset: compared as UTC, sent in the local
        // zone, which is UTC here.
        let mut naive = expense(json!(1), json!(1));
        naive.payment_date = fromisoformat("2026-02-01T10:00:00");
        let row = judge(&naive).unwrap();
        assert_eq!(row.payment_date, at("2026-02-01T10:00:00+00:00"));
        assert_eq!(row.sent.payment_date, row.payment_date);
        naive.status = json!(5);
        assert_eq!(
            refused(naive),
            (Field::Status, Reason::NotText(PyType::Int))
        );
    }

    #[test]
    fn one_expense_per_id_as_pythons_dict_keeps_it() {
        let kept = deduplicated(vec![
            (0, expense(json!(5), json!(1))),
            (1, expense(json!(1), json!(2))),
            (2, expense(Value::Null, json!(3))),
            (3, expense(json!(5.0), json!(4))),
            (4, expense(json!(true), json!(5))),
            (5, expense(json!("5"), json!(6))),
        ])
        .unwrap();
        let ids: Vec<(usize, Value)> = kept.into_iter().map(|(i, e)| (i, e.id)).collect();
        assert_eq!(ids, [(3, json!(5.0)), (4, json!(true)), (5, json!("5"))]);
        assert_eq!(
            deduplicated(vec![(4, expense(json!([1]), json!(1)))]),
            Err((4, UNHASHABLE))
        );
    }

    #[test]
    fn what_is_written_and_what_is_deleted() {
        let expense_row = |id, order_id, amount: &str| {
            ExpenseRow::stored(
                (id, order_id, Some(1), amount.parse().unwrap(), None, None),
                at("2026-02-01T10:00:00+04:00"),
                None,
            )
        };
        let stored = [
            expense_row(1, 10, "5.00"),
            expense_row(2, 10, "6.00"),
            expense_row(3, 10, "7.00"),
            expense_row(4, 20, "8.00"),
        ];
        let same = expense_row(1, 10, "5");
        let moved = expense_row(4, 11, "8.00");
        let new = expense_row(5, 11, "9.00");
        // What is sent past asyncpg's places is compared by its cents.
        let mut long = expense_row(3, 10, "7.00");
        long.sent.amount = Money::PastAsyncpg("7.00".parse().unwrap());
        let costs = [&same, &moved, &new, &long];
        let listed: BTreeSet<i32> = [10, 11].into_iter().collect();
        let all_listed: BTreeSet<i32> = [1, 3, 4, 5].into_iter().collect();
        let (write, delete) = changes(&costs, &listed, &all_listed, &stored);
        let written: Vec<i32> = write.iter().map(|row| row.id).collect();
        assert_eq!(written, [4, 5]);
        assert!(!long.sendable() && same.sendable());
        assert_eq!(
            delete,
            [2],
            "3 is listed elsewhere in the batch, 4 is order 20's"
        );
    }

    #[test]
    fn the_statements_name_the_table_they_are_given() {
        let upsert = upsert_sql("bronze.expenses_rust");
        assert!(upsert.starts_with("\nINSERT INTO bronze.expenses_rust (id, order_id, "));
        assert!(upsert.ends_with("created_at = EXCLUDED.created_at, mirrored_at = now()\n"));
        assert!(stored_sql("bronze.expenses_rust").ends_with("ORDER BY id FOR UPDATE"));
        assert!(delete_sql("bronze.expenses_rust").contains("bronze.expenses_rust WHERE"));
    }
}
