//! Chain 6's category tree in Rust (the plan, revision 4, К2): KeyCRM's
//! product categories, `bronze.categories`. A batch is parsed as
//! `core.landing_rows.category_row` parses it, judged as
//! `core.pg_catalogue_write._refusal` judges it, and written as
//! `upsert_categories` writes it: into the shadow beside the live table,
//! [`SHADOW_TABLE`], and, once a person has switched the landing to the
//! worker (К2 step 4), into the live table itself ([`ship_live`]).
//!
//! A WHOLE CATALOGUE, AND THE CLOCK THAT SAYS WHAT LEFT IT
//!
//! Every write is the whole tree, on the weekly full sync, and the writer
//! never deletes. The rows and the watermark land in one transaction with
//! one `now()`. So after a write, a row it carried has `mirrored_at` equal to
//! the watermark's `last_ok_at`, and a row it did not carry is older: KeyCRM
//! no longer serves it, and it stays, retired. The shadow keeps the same
//! clock on its own state row, [`SHADOW_STATE`], stamped by Python's own
//! statement. An empty batch therefore writes nothing, the state row
//! included: Python's store returns before the writer, and a stamp with no
//! rows behind it would retire every category.
//!
//! WHAT PYTHON REFUSES
//!
//! The whole batch, never a row, because a category skipped would read as
//! retired. A payload that is not a JSON object; an id that is not an integer
//! (a float or a boolean included) or lies outside int4; a name that is null,
//! not text, or carries NUL; a parent that is neither null nor such an
//! integer. A name absent from the payload is `Unknown`, and a null one is
//! refused. An id served twice keeps its later payload, and the rows are
//! written in id order.
//!
//! WHERE SERDE_JSON READS OTHERWISE
//!
//! JSON that Python's `json` reads and serde_json does not: `NaN`,
//! `Infinity`, a lone surrogate, nesting deeper than 128. Where a column
//! would hold it, Python refuses the batch too. Anywhere else Python writes
//! the batch, and here the file is refused. Loud, never a row Python does
//! not write, and the harness pins it. KeyCRM answers in JSON, and its ids
//! are positive. `-0` is read as Python's `json` reads the text, the integer
//! 0 (`Landing::ship_text`, К2 step 5a): both store 0 as an id or a
//! parent.
//!
//! THE LIVE WRITE
//!
//! Python's transaction also claims the two catalogue tables' owner rows and
//! keeps the chain's record of its own write instants, `writes:<table>` in
//! `meta.chain_watermarks`. The shadow leaves both out; the live write takes
//! the transaction whole, through [`crate::k2_catalogue`]: the owner rows
//! checked, the record through revision 0044's two functions, and the
//! watermark on `bronze.categories` itself. The products, chain 6's other
//! table, are a port of their own.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::LazyLock;
use std::time::Duration;

use ks_core::pg::{PgError, within};
use ks_core::watermark;
use serde_json::{Value, json};
use sqlx::PgPool;

use super::got;
use crate::k2_catalogue;
use crate::k2_live;

/// The live table (chain 6): Python's, and the worker's once a person has
/// switched the landing to it (`executor:k2:categories`).
pub const LIVE_TABLE: &str = "bronze.categories";
/// The shadow: the live name with `_rust`, as the other К2 shadows are.
pub const SHADOW_TABLE: &str = "bronze.categories_rust";
/// The shadow's row in `meta.mirror_state`, and its retired clock.
pub const SHADOW_STATE: &str = "rust_shadow.bronze.categories";
/// `core.landing_rows.CATEGORY_COLUMNS`: the write order.
pub const COLUMNS: [&str; 3] = ["id", "name", "parent_id"];
/// The name of a payload that carries none.
pub const UNKNOWN_NAME: &str = "Unknown";
/// The answer's keys: `SyncService.full_sync`'s `stats`.
pub const ANSWER_KEY: &str = "categories";
pub const ERROR_KEY: &str = "categories_error";

/// Which part of a payload a refusal is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Payload,
    Id,
    Name,
    ParentId,
}

impl Field {
    /// The column `_refusal` names, or `payload`.
    pub fn name(self) -> &'static str {
        match self {
            Field::Payload => "payload",
            Field::Id => "id",
            Field::Name => "name",
            Field::ParentId => "parent_id",
        }
    }
}

/// Why it is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// Not a JSON object: Python's `.get` raises.
    NotAnObject,
    /// Null where the column is NOT NULL.
    Null,
    /// Not an integer: a float or a boolean included, as
    /// `isinstance(value, int)` and the bool check say.
    NotInteger,
    /// An integer outside int4.
    OutOfRange,
    /// Neither text nor, where the column takes it, null.
    NotText,
    /// Text carrying NUL, which Postgres refuses.
    Nul,
}

/// The payload that stopped a batch, and why.
#[derive(Clone, Debug, PartialEq)]
pub struct Refusal {
    pub index: usize,
    /// The payload's `id` as it came, which Python's refusal names.
    pub id: Value,
    pub field: Field,
    pub reason: Reason,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self.reason {
            Reason::NotAnObject => "is not a JSON object",
            Reason::Null => "is null",
            Reason::NotInteger => "is not an integer",
            Reason::OutOfRange => "is outside int4",
            Reason::NotText => "is not text",
            Reason::Nul => "carries a NUL character",
        };
        if self.field == Field::Payload {
            write!(f, "category payload {}: the payload {reason}", self.index)
        } else {
            write!(
                f,
                "category payload {} (id {}): {} {reason}",
                self.index,
                self.id,
                self.field.name()
            )
        }
    }
}

/// `category_row`'s answer before `_refusal` judges it: the values as the
/// payload carried them, `Unknown` for a name it did not.
#[derive(Clone, Debug, PartialEq)]
pub struct Parsed {
    pub id: Value,
    pub name: Value,
    pub parent_id: Value,
}

/// A row `_refusal` lets through, typed as asyncpg sends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CategoryRow {
    pub id: i32,
    pub name: String,
    pub parent_id: Option<i32>,
}

/// `core.landing_rows.category_row`, for the payload at `index`.
pub fn parse(index: usize, payload: &Value) -> Result<Parsed, Refusal> {
    let Value::Object(fields) = payload else {
        return Err(Refusal {
            index,
            id: Value::Null,
            field: Field::Payload,
            reason: Reason::NotAnObject,
        });
    };
    Ok(Parsed {
        id: got(fields, "id", Value::Null),
        name: got(fields, "name", Value::String(UNKNOWN_NAME.to_owned())),
        parent_id: got(fields, "parent_id", Value::Null),
    })
}

/// `core.pg_catalogue_write._refusal` for one category: the id first, then
/// the name, then the parent.
pub fn bind(index: usize, parsed: &Parsed) -> Result<CategoryRow, Refusal> {
    let refuse = |field, reason| Refusal {
        index,
        id: parsed.id.clone(),
        field,
        reason,
    };
    let id = int4(&parsed.id)
        .and_then(|id| id.ok_or(Reason::Null))
        .map_err(|reason| refuse(Field::Id, reason))?;
    let name = text(&parsed.name)
        .and_then(|name| name.ok_or(Reason::Null))
        .map_err(|reason| refuse(Field::Name, reason))?;
    let parent_id = int4(&parsed.parent_id).map_err(|reason| refuse(Field::ParentId, reason))?;
    Ok(CategoryRow {
        id,
        name,
        parent_id,
    })
}

/// The batch as Python handles it: every payload parsed, then every row
/// judged in order, so the first refusal is the one Python raises; then one
/// row per id, the later payload's, in id order (`_dedupe`).
pub fn rows(payloads: &[Value]) -> Result<Vec<CategoryRow>, Refusal> {
    let parsed = payloads
        .iter()
        .enumerate()
        .map(|(index, payload)| parse(index, payload))
        .collect::<Result<Vec<_>, _>>()?;
    let mut latest = BTreeMap::new();
    for (index, parsed) in parsed.iter().enumerate() {
        let row = bind(index, parsed)?;
        latest.insert(row.id, row);
    }
    Ok(latest.into_values().collect())
}

/// `upsert_categories`' statement, for `table`: Python's text with the table
/// named.
pub fn upsert_sql(table: &str) -> String {
    let placeholders: Vec<String> = (1..=COLUMNS.len()).map(|i| format!("${i}")).collect();
    let updates: Vec<String> = COLUMNS
        .iter()
        .filter(|column| **column != "id")
        .map(|column| format!("{column} = EXCLUDED.{column}"))
        .collect();
    format!(
        "INSERT INTO {table} ({}, mirrored_at) VALUES ({}, now()) \
         ON CONFLICT (id) DO UPDATE SET {}, mirrored_at = EXCLUDED.mirrored_at",
        COLUMNS.join(", "),
        placeholders.join(", "),
        updates.join(", "),
    )
}

/// The shadow's statement, made once. sqlx takes only `&'static str` for a
/// query, so that a text built from data cannot reach one: this one is built
/// from the constants above and nothing else.
static SHADOW_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(SHADOW_TABLE));

/// The live table's statement, made once, as the shadow's is.
static LIVE_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(LIVE_TABLE));

/// The batch into the shadow, then its state row. The answer is in
/// `full_sync`'s keys: `{"categories": n}`, or `{"categories_error": why}`
/// with nothing written and the failure counted.
pub async fn ship_shadow(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    match write(pool, timeout, payloads).await {
        Ok(written) => json!({ ANSWER_KEY: written }),
        Err(error) => refused(pool, timeout, &error).await,
    }
}

/// К2 step 4: the tree into the live table, as
/// `pg_catalogue_write.upsert_categories` writes it — one transaction: the
/// statement timeout, the owner rows, the record opened, the rows in id
/// order, the watermark, the record closed ([`k2_catalogue`]) — and
/// `full_sync`'s answer, `{"categories": n}`, `n` the distinct categories. A
/// batch of none writes nothing, as Python's writer returns before its
/// transaction. A batch Python refuses, or a write that fails, is refused
/// whole, nothing written, for Python to write (or refuse) itself.
pub async fn ship_live(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    let rows = match rows(payloads) {
        Ok(rows) => rows,
        Err(refusal) => return k2_live::refusal(k2_live::Reason::Write, refusal.to_string()),
    };
    if rows.is_empty() {
        return json!({ ANSWER_KEY: 0 });
    }
    match write_live(pool, timeout, &rows).await {
        Ok(()) => json!({ ANSWER_KEY: rows.len() }),
        Err(refused) => refused,
    }
}

async fn write_live(pool: &PgPool, timeout: Duration, rows: &[CategoryRow]) -> Result<(), Value> {
    let failed = |error: PgError| k2_live::write_failed(&error);
    let mut tx = within(timeout, pool.begin()).await.map_err(failed)?;
    let opened = k2_catalogue::open(&mut tx, timeout, LIVE_TABLE).await?;
    for row in rows {
        within(
            timeout,
            sqlx::query(LIVE_UPSERT.as_str())
                .bind(row.id)
                .bind(&row.name)
                .bind(row.parent_id)
                .execute(&mut *tx),
        )
        .await
        .map_err(failed)?;
    }
    k2_catalogue::close(&mut tx, timeout, LIVE_TABLE, rows.len(), &opened).await?;
    within(timeout, tx.commit()).await.map_err(failed)?;
    Ok(())
}

/// A batch that never reached the parse, a file that is not JSON this port
/// reads or not a list, counted on the shadow's state row like any other
/// refusal. A failure moves no `last_ok_at`, so it retires nothing.
pub async fn refused(pool: &PgPool, timeout: Duration, error: &str) -> Value {
    watermark::mark_failed(pool, timeout, SHADOW_STATE, error).await;
    json!({ ERROR_KEY: error })
}

/// One transaction: the rows in id order, then the state row, with one
/// `now()` between them, so a carried row's `mirrored_at` is the state row's
/// `last_ok_at` exactly. A batch of none writes nothing at all (the
/// module's docs).
async fn write(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Result<usize, String> {
    let rows = rows(payloads).map_err(|refusal| refusal.to_string())?;
    if rows.is_empty() {
        return Ok(0);
    }
    let mut tx = within(timeout, pool.begin())
        .await
        .map_err(|error| error.to_string())?;
    for row in &rows {
        within(
            timeout,
            sqlx::query(SHADOW_UPSERT.as_str())
                .bind(row.id)
                .bind(&row.name)
                .bind(row.parent_id)
                .execute(&mut *tx),
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    let written = i64::try_from(rows.len()).unwrap_or(i64::MAX);
    within(
        timeout,
        sqlx::query(watermark::MARK_OK_SQL)
            .bind(SHADOW_STATE)
            .bind(written)
            .execute(&mut *tx),
    )
    .await
    .map_err(|error| error.to_string())?;
    within(timeout, tx.commit())
        .await
        .map_err(|error| error.to_string())?;
    Ok(rows.len())
}

/// `_int_refusal`: null as `None`, an int inside int4 as itself, anything
/// else refused. serde_json reads an integer past u64 as a float, which
/// Python refuses as well, as out of range; a `-0.0` is a float to both.
/// The text `-0` never reaches here: it is read as Python's 0 (the module's
/// docs).
fn int4(value: &Value) -> Result<Option<i32>, Reason> {
    match value {
        Value::Null => Ok(None),
        Value::Number(number) => match number.as_i64() {
            Some(integer) => i32::try_from(integer)
                .map(Some)
                .map_err(|_| Reason::OutOfRange),
            None if number.is_u64() => Err(Reason::OutOfRange),
            None => Err(Reason::NotInteger),
        },
        Value::Bool(_) | Value::String(_) | Value::Array(_) | Value::Object(_) => {
            Err(Reason::NotInteger)
        }
    }
}

/// `_text_refusal`: null as `None`, text without NUL as itself, anything
/// else refused. Python also refuses a lone surrogate, which serde_json
/// never lets into a string.
fn text(value: &Value) -> Result<Option<String>, Reason> {
    match value {
        Value::Null => Ok(None),
        Value::String(text) if text.contains('\0') => Err(Reason::Nul),
        Value::String(text) => Ok(Some(text.clone())),
        _ => Err(Reason::NotText),
    }
}

#[cfg(test)]
mod tests {
    //! What the contract cannot say: how serde_json reads numbers, and the
    //! batch's rules, which only the harness holds to Python's writer;
    //! restated here so `cargo test` fails first.

    use super::*;

    fn bound(payload: Value) -> Result<CategoryRow, Refusal> {
        rows(&[payload]).map(|mut rows| rows.remove(0))
    }

    fn reason(payload: Value) -> (Field, Reason) {
        let refusal = bound(payload).unwrap_err();
        (refusal.field, refusal.reason)
    }

    #[test]
    fn an_id_and_a_parent_are_integers_inside_int4() {
        let row = bound(json!({ "id": 7, "name": "x", "parent_id": 3 })).unwrap();
        assert_eq!((row.id, row.parent_id), (7, Some(3)));
        let row = bound(json!({ "id": i32::MAX, "name": "x", "parent_id": i32::MIN })).unwrap();
        assert_eq!((row.id, row.parent_id), (i32::MAX, Some(i32::MIN)));
        assert_eq!(
            bound(json!({ "id": 1, "name": "x" })).unwrap().parent_id,
            None
        );
        assert_eq!(
            bound(json!({ "id": 1, "name": "x", "parent_id": null }))
                .unwrap()
                .parent_id,
            None
        );
        let refused = |field: &str, value: Value| {
            let mut payload = json!({ "id": 1, "name": "x" });
            payload[field] = value;
            reason(payload)
        };
        assert_eq!(refused("id", json!(7.0)), (Field::Id, Reason::NotInteger));
        assert_eq!(refused("id", json!(true)), (Field::Id, Reason::NotInteger));
        assert_eq!(refused("id", json!("7")), (Field::Id, Reason::NotInteger));
        assert_eq!(refused("id", Value::Null), (Field::Id, Reason::Null));
        assert_eq!(
            refused("id", json!(2_147_483_648_i64)),
            (Field::Id, Reason::OutOfRange)
        );
        assert_eq!(
            refused("parent_id", json!(3.0)),
            (Field::ParentId, Reason::NotInteger)
        );
        assert_eq!(
            refused("parent_id", json!(false)),
            (Field::ParentId, Reason::NotInteger)
        );
        assert_eq!(
            refused("parent_id", json!(u64::MAX)),
            (Field::ParentId, Reason::OutOfRange)
        );
        assert_eq!(reason(json!({ "name": "x" })), (Field::Id, Reason::Null));
    }

    #[test]
    fn serde_json_reads_minus_zero_as_a_float() {
        // The text `-0` is read as Python's 0 before it gets here; serde's
        // own reading of it is a float, refused as one.
        let minus_zero: Value = serde_json::from_str("-0").unwrap();
        assert!(minus_zero.is_f64());
        assert_eq!(
            reason(json!({ "id": 1, "name": "x", "parent_id": minus_zero })),
            (Field::ParentId, Reason::NotInteger)
        );
    }

    #[test]
    fn a_name_absent_is_unknown_and_a_null_one_is_refused() {
        assert_eq!(bound(json!({ "id": 1 })).unwrap().name, UNKNOWN_NAME);
        assert_eq!(bound(json!({ "id": 1, "name": "" })).unwrap().name, "");
        assert_eq!(
            reason(json!({ "id": 1, "name": null })),
            (Field::Name, Reason::Null)
        );
        assert_eq!(
            reason(json!({ "id": 1, "name": 5 })),
            (Field::Name, Reason::NotText)
        );
        assert_eq!(
            reason(json!({ "id": 1, "name": "a\u{0}b" })),
            (Field::Name, Reason::Nul)
        );
    }

    #[test]
    fn one_row_per_id_the_later_payload_in_id_order() {
        let kept = rows(&[
            json!({ "id": 9, "name": "nine" }),
            json!({ "id": 3, "name": "first", "parent_id": 9 }),
            json!({ "id": 3, "name": "second" }),
        ])
        .unwrap();
        assert_eq!(
            kept,
            [
                CategoryRow {
                    id: 3,
                    name: "second".to_owned(),
                    parent_id: None
                },
                CategoryRow {
                    id: 9,
                    name: "nine".to_owned(),
                    parent_id: None
                },
            ]
        );
        assert_eq!(rows(&[]).unwrap(), []);
    }

    #[test]
    fn the_first_refusal_is_pythons_first() {
        // Python parses the whole batch before it judges a row: a payload
        // that is not an object later in the batch is raised before a bad id
        // earlier.
        let refusal = rows(&[json!({ "id": "bad", "name": "x" }), json!("text")]).unwrap_err();
        assert_eq!((refusal.index, refusal.field), (1, Field::Payload));
        let refusal = rows(&[
            json!({ "id": 1, "name": "x" }),
            json!({ "id": 2, "name": null }),
            json!({ "id": "3" }),
        ])
        .unwrap_err();
        assert_eq!((refusal.index, refusal.field), (1, Field::Name));
    }

    #[test]
    fn the_statement_names_the_table_it_is_given() {
        let upsert = upsert_sql(SHADOW_TABLE);
        assert!(upsert.starts_with("INSERT INTO bronze.categories_rust ("));
        assert!(!upsert.contains("bronze.categories "), "the live table");
    }
}
