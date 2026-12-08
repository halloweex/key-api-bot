//! Chain 1's offers in Rust (the plan, revision 4, К2): which product each
//! KeyCRM offer belongs to, `bronze.offers`. The stock step reads this map
//! to name the product on every movement it records, so it is the first
//! half of the inventory chain to port. A batch is parsed as
//! `core.landing_rows.offer_row` parses it, judged as
//! `core.pg_inventory_write.offer_refusal` judges it, and written as
//! `upsert_offers` writes it: into the shadow beside the live table,
//! [`SHADOW_TABLE`], and, once a person has switched the landing to the
//! worker (К2 step 4), into the live table itself ([`ship_live`]).
//!
//! WHAT PYTHON REFUSES, AND HOW MUCH
//!
//! A payload that is not a JSON object stops the batch: the parse calls
//! `.get` on it. A row Postgres would refuse is skipped, logged, and the rest
//! written; a batch with nothing left writes nothing and is no failure. The
//! integers are judged as asyncpg's int4 encoder sends them, not as JSON
//! types them: a float is truncated toward zero, `true` is 1, and only what
//! then lies outside int4, text or a container is refused. The SKU is text
//! or null.
//!
//! WHAT PYTHON KEEPS
//!
//! The rows in the order KeyCRM served them, an id served twice written
//! twice, so the later payload stands. Every row is upserted with a null
//! `synced_at`, and one statement then stamps the batch's ids with the
//! transaction's `now()`.
//!
//! WHERE SERDE_JSON READS OTHERWISE
//!
//! JSON that Python's `json` reads and serde_json does not (`NaN`,
//! `Infinity`, a lone surrogate, nesting deeper than 128): Python skips the
//! row that holds it and writes the rest, and here the file is refused.
//! Loud, never a different row, and the harness pins it. `-0` is no
//! difference here: asyncpg sends a float id truncated, so both store 0.
//!
//! THE LIVE WRITE
//!
//! Python's transaction also claims the inventory chain's six owner rows
//! ([`OWNED`]), which the shadow leaves out and the live write checks
//! instead (`k2_live::owned`): the worker may write no row of
//! `meta.chain_watermarks`. Nothing else: no statement timeout, no lock, no
//! state row, no derivation signal. And Python retries a batch row by row
//! when Postgres refuses a value with a data error, and so does this (К2
//! step 5a): each row in a transaction of its own, the owner rows checked
//! in each, and a row that fails alone is said and not counted. Every value
//! `offer_refusal` lets through fits the columns, so that retry is
//! unreachable from what this port writes; it is here so that no data error
//! refuses a batch Python would write. Any other failed statement rolls the
//! batch back and refuses it whole, for Python to write; one that passes (a
//! lost connection, a lock) is written again by the live loop first.

use std::collections::VecDeque;
use std::fmt;
use std::sync::LazyLock;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ks_core::pg::{PgError, within};
use ks_core::watermark;
use serde_json::{Value, json};
use sqlx::PgPool;

use super::{got, stocks};
use crate::k2_live;

/// The live table (chain 1): Python's, and the worker's once a person has
/// switched the landing to it (`executor:k2:offers`).
pub const LIVE_TABLE: &str = "bronze.offers";
/// The shadow: the live name with `_rust`, as the other К2 shadows are.
pub const SHADOW_TABLE: &str = "bronze.offers_rust";
/// The shadow's row in `meta.mirror_state`.
pub const SHADOW_STATE: &str = "rust_shadow.bronze.offers";
/// `core.landing_rows.OFFER_COLUMNS`, then `synced_at`: the write order.
pub const COLUMNS: [&str; 4] = ["id", "product_id", "sku", "synced_at"];
/// The answer's keys: the offers step's count, and its failure.
pub const ANSWER_KEY: &str = "offers";
pub const ERROR_KEY: &str = "offers_error";
/// `core.pg_inventory_write.CHAIN_TABLES`, in its order: the inventory
/// chain's tables, whose owner rows Python's offers and stocks writes claim
/// (`chain_latch.claim`, first in each transaction) and the live writes
/// check (`k2_live::owned`), the stock levels' included.
pub const OWNED: [&str; 6] = [
    LIVE_TABLE,
    stocks::LIVE_TABLE,
    stocks::LIVE_MOVEMENTS,
    "app.sku_inventory_status",
    "app.inventory_sku_history",
    "app.inventory_history",
];

/// Which part of a payload a refusal is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Payload,
    Id,
    ProductId,
    Sku,
}

impl Field {
    /// The column `offer_refusal` names, or `payload`.
    pub fn name(self) -> &'static str {
        match self {
            Field::Payload => "payload",
            Field::Id => "id",
            Field::ProductId => "product_id",
            Field::Sku => "sku",
        }
    }
}

/// Why it is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// Not a JSON object: Python's `.get` raises, and the batch stops.
    NotAnObject,
    /// Null where the column is NOT NULL.
    Null,
    /// Text or a container: asyncpg's int4 encoder cannot send it.
    NotInteger,
    /// Outside int4, after the encoder's truncation.
    OutOfRange,
    /// Neither text nor null.
    NotText,
    /// Text carrying NUL, which Postgres refuses.
    Nul,
}

/// A payload this port does not write: the batch's refusal when it is about
/// the payload, the row's alone otherwise.
#[derive(Clone, Debug, PartialEq)]
pub struct Refusal {
    pub index: usize,
    /// The payload's `id` as it came, which Python logs.
    pub id: Value,
    pub field: Field,
    pub reason: Reason,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self.reason {
            Reason::NotAnObject => "is not a JSON object",
            Reason::Null => "is null",
            Reason::NotInteger => "is not something asyncpg sends as an integer",
            Reason::OutOfRange => "is outside int4",
            Reason::NotText => "is not text",
            Reason::Nul => "carries a NUL byte",
        };
        write!(
            f,
            "offer payload {} (id {}): {} {reason}",
            self.index,
            self.id,
            self.field.name()
        )
    }
}

/// `offer_row`'s answer before `offer_refusal` judges it.
#[derive(Clone, Debug, PartialEq)]
pub struct Parsed {
    pub id: Value,
    pub product_id: Value,
    pub sku: Value,
}

/// A row `offer_refusal` lets through, typed as asyncpg sends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfferRow {
    pub id: i32,
    pub product_id: i32,
    pub sku: Option<String>,
}

/// What a batch writes: the rows kept, in the order served, and the ones
/// skipped, for the log.
#[derive(Clone, Debug, PartialEq)]
pub struct Batch {
    pub rows: Vec<OfferRow>,
    pub skipped: Vec<Refusal>,
}

/// `core.landing_rows.offer_row`, for the payload at `index`.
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
        product_id: got(fields, "product_id", Value::Null),
        sku: got(fields, "sku", Value::Null),
    })
}

/// `core.pg_inventory_write.offer_refusal`: the id, the product, the SKU.
pub fn bind(index: usize, parsed: &Parsed) -> Result<OfferRow, Refusal> {
    let refuse = |field, reason| Refusal {
        index,
        id: parsed.id.clone(),
        field,
        reason,
    };
    let id = int4(&parsed.id).map_err(|reason| refuse(Field::Id, reason))?;
    let product_id = int4(&parsed.product_id).map_err(|reason| refuse(Field::ProductId, reason))?;
    let sku = match &parsed.sku {
        Value::Null => None,
        Value::String(sku) if sku.contains('\0') => return Err(refuse(Field::Sku, Reason::Nul)),
        Value::String(sku) => Some(sku.clone()),
        _ => return Err(refuse(Field::Sku, Reason::NotText)),
    };
    Ok(OfferRow {
        id,
        product_id,
        sku,
    })
}

/// The batch as Python handles it: every payload parsed first, then every
/// row judged; the kept rows in the order served (`_kept`).
pub fn batch(payloads: &[Value]) -> Result<Batch, Refusal> {
    let parsed = payloads
        .iter()
        .enumerate()
        .map(|(index, payload)| parse(index, payload))
        .collect::<Result<Vec<_>, _>>()?;
    let mut rows = Vec::new();
    let mut skipped = Vec::new();
    for (index, parsed) in parsed.iter().enumerate() {
        match bind(index, parsed) {
            Ok(row) => rows.push(row),
            Err(refusal) => skipped.push(refusal),
        }
    }
    Ok(Batch { rows, skipped })
}

/// asyncpg's `int4_encode` (`core.pg_inventory_write._as_int4`): an int as
/// it is; a float or a boolean through `int()`, which truncates toward zero;
/// then int4's range. Null, text and containers it cannot send.
pub fn int4(value: &Value) -> Result<i32, Reason> {
    match value {
        Value::Null => Err(Reason::Null),
        Value::Bool(value) => Ok(i32::from(*value)),
        Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                i32::try_from(integer).map_err(|_| Reason::OutOfRange)
            } else if number.is_u64() {
                Err(Reason::OutOfRange)
            } else {
                let truncated = number.as_f64().unwrap_or(f64::NAN).trunc();
                if (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&truncated) {
                    // In range and whole, so the cast is exact.
                    Ok(truncated as i32)
                } else {
                    Err(Reason::OutOfRange)
                }
            }
        }
        Value::String(_) | Value::Array(_) | Value::Object(_) => Err(Reason::NotInteger),
    }
}

/// `upsert_offers`' upsert, for `table`: Python's `_upsert` with the table
/// named.
pub fn upsert_sql(table: &str) -> String {
    let placeholders: Vec<String> = (1..=COLUMNS.len()).map(|i| format!("${i}")).collect();
    let updates: Vec<String> = COLUMNS
        .iter()
        .filter(|column| **column != "id")
        .map(|column| format!("{column} = EXCLUDED.{column}"))
        .collect();
    format!(
        "INSERT INTO {table} ({}) VALUES ({}) ON CONFLICT (id) DO UPDATE SET {}",
        COLUMNS.join(", "),
        placeholders.join(", "),
        updates.join(", "),
    )
}

/// `_write_offer_rows`' stamp, for `table`: the batch's ids, the
/// transaction's `now()`.
pub fn synced_sql(table: &str) -> String {
    format!("UPDATE {table} SET synced_at = now() WHERE id = ANY($1::int[])")
}

/// The shadow's statements, made once. sqlx takes only `&'static str` for a
/// query, so that a text built from data cannot reach one: these are built
/// from the constants above and nothing else.
static SHADOW_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(SHADOW_TABLE));
static SHADOW_SYNCED: LazyLock<String> = LazyLock::new(|| synced_sql(SHADOW_TABLE));

/// The live table's statements, made once, as the shadow's are.
static LIVE_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(LIVE_TABLE));
static LIVE_SYNCED: LazyLock<String> = LazyLock::new(|| synced_sql(LIVE_TABLE));

/// The batch into the shadow, then its state row. The answer is the offers
/// step's: `{"offers": n}`, or `{"offers_error": why}` with nothing written
/// and the failure counted.
pub async fn ship_shadow(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    match write(pool, timeout, payloads).await {
        Ok(written) => json!({ ANSWER_KEY: written }),
        Err(error) => refused(pool, timeout, &error).await,
    }
}

/// К2 step 4: the batch into the live table, as
/// `pg_inventory_write.upsert_offers` writes it — one transaction: the owner
/// rows, every kept row upserted in the order served with a null
/// `synced_at`, then the stamp over their ids; no state row — and the
/// step's answer, `{"offers": n}`, `n` the rows written, an id served
/// twice counted twice, as Python counts them. A row Python skips is
/// skipped and said here. A batch with none kept writes nothing, the owner
/// rows unchecked, as Python's writer returns before its transaction. A
/// value Postgres refuses is written row by row, as Python writes it. A
/// batch Python refuses, or a write that fails otherwise, is refused whole,
/// nothing written, for Python to write (or refuse) itself.
pub async fn ship_live(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    let batch = match batch(payloads) {
        Ok(batch) => batch,
        Err(refusal) => return k2_live::refusal(k2_live::Reason::Write, refusal.to_string()),
    };
    for refusal in &batch.skipped {
        tracing::error!("inventory: {refusal}; not written");
    }
    if batch.rows.is_empty() {
        return json!({ ANSWER_KEY: 0 });
    }
    match write_live(pool, timeout, &batch.rows).await {
        Ok(written) => json!({ ANSWER_KEY: written }),
        Err(refused) => refused,
    }
}

/// Why a transaction stopped: a value Postgres refuses, which Python meets
/// row by row, or a refusal for Python to write the batch itself.
enum Stop {
    Data(String),
    Refused(Value),
}

impl From<Value> for Stop {
    fn from(refusal: Value) -> Stop {
        Stop::Refused(refusal)
    }
}

fn stopped(error: PgError) -> Stop {
    if k2_live::is_data_error(&error) {
        Stop::Data(error.to_string())
    } else {
        Stop::Refused(k2_live::write_failed(&error))
    }
}

/// `upsert_offers`' loop: the batch in one transaction, or after a value
/// Postgres refuses, each row in one of its own; the rows written.
async fn write_live(pool: &PgPool, timeout: Duration, rows: &[OfferRow]) -> Result<usize, Value> {
    let mut groups: VecDeque<Vec<&OfferRow>> = VecDeque::from([rows.iter().collect()]);
    let mut one_by_one = false;
    let mut written = 0;
    while let Some(group) = groups.pop_front() {
        match write_group(pool, timeout, &group).await {
            Ok(()) => written += group.len(),
            Err(Stop::Refused(refusal)) => return Err(refusal),
            Err(Stop::Data(why)) if !one_by_one => {
                one_by_one = true;
                groups = rows.iter().map(|row| vec![row]).collect();
                tracing::warn!(
                    "inventory: a batch of {} offer(s) was refused (DataError: {why}); writing \
                     it row by row",
                    rows.len()
                );
            }
            Err(Stop::Data(why)) => tracing::error!(
                "inventory: offer {} refused by Postgres: DataError ({why})",
                group[0].id
            ),
        }
    }
    Ok(written)
}

/// One transaction of `upsert_offers`: the owner rows checked, every row
/// upserted in the order served, then the stamp over their ids.
async fn write_group(pool: &PgPool, timeout: Duration, rows: &[&OfferRow]) -> Result<(), Stop> {
    let mut tx = within(timeout, pool.begin()).await.map_err(stopped)?;
    k2_live::owned(&mut tx, timeout, &OWNED).await?;
    for row in rows {
        within(
            timeout,
            sqlx::query(LIVE_UPSERT.as_str())
                .bind(row.id)
                .bind(row.product_id)
                .bind(&row.sku)
                .bind(None::<DateTime<Utc>>)
                .execute(&mut *tx),
        )
        .await
        .map_err(stopped)?;
    }
    let ids: Vec<i32> = rows.iter().map(|row| row.id).collect();
    within(
        timeout,
        sqlx::query(LIVE_SYNCED.as_str())
            .bind(ids)
            .execute(&mut *tx),
    )
    .await
    .map_err(stopped)?;
    within(timeout, tx.commit()).await.map_err(stopped)?;
    Ok(())
}

/// A batch that never reached the parse, a file that is not JSON this port
/// reads or not a list, counted on the shadow's state row like any other
/// refusal.
pub async fn refused(pool: &PgPool, timeout: Duration, error: &str) -> Value {
    watermark::mark_failed(pool, timeout, SHADOW_STATE, error).await;
    json!({ ERROR_KEY: error })
}

/// One transaction: every kept row upserted in the order served, then the
/// stamp over their ids, then the state row. Rows skipped are logged; a
/// batch with none kept writes the state row alone, as Python writes nothing
/// and its step then stamps its watermark.
async fn write(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Result<usize, String> {
    let batch = batch(payloads).map_err(|refusal| refusal.to_string())?;
    for refusal in &batch.skipped {
        tracing::error!("inventory: {refusal}; not written to the shadow");
    }
    let mut tx = within(timeout, pool.begin())
        .await
        .map_err(|error| error.to_string())?;
    if !batch.rows.is_empty() {
        for row in &batch.rows {
            within(
                timeout,
                sqlx::query(SHADOW_UPSERT.as_str())
                    .bind(row.id)
                    .bind(row.product_id)
                    .bind(&row.sku)
                    .bind(None::<DateTime<Utc>>)
                    .execute(&mut *tx),
            )
            .await
            .map_err(|error| error.to_string())?;
        }
        let ids: Vec<i32> = batch.rows.iter().map(|row| row.id).collect();
        within(
            timeout,
            sqlx::query(SHADOW_SYNCED.as_str())
                .bind(ids)
                .execute(&mut *tx),
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    let written = i64::try_from(batch.rows.len()).unwrap_or(i64::MAX);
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
    Ok(batch.rows.len())
}

#[cfg(test)]
mod tests {
    //! What the contract cannot say: how serde_json reads numbers, and the
    //! batch's rules, which only the harness holds to Python's writer;
    //! restated here so `cargo test` fails first.

    use super::*;

    fn judged(payload: Value) -> Result<OfferRow, Refusal> {
        bind(0, &parse(0, &payload)?)
    }

    fn reason(payload: Value) -> (Field, Reason) {
        let refusal = judged(payload).unwrap_err();
        (refusal.field, refusal.reason)
    }

    #[test]
    fn integers_are_what_asyncpgs_encoder_sends() {
        let id = |value: Value| judged(json!({ "id": value, "product_id": 1 })).map(|row| row.id);
        assert_eq!(id(json!(7)), Ok(7));
        assert_eq!(id(json!(7.9)), Ok(7));
        assert_eq!(id(json!(-7.9)), Ok(-7));
        assert_eq!(id(json!(true)), Ok(1));
        assert_eq!(id(json!(i32::MIN)), Ok(i32::MIN));
        let minus_zero: Value = serde_json::from_str("-0").unwrap();
        assert_eq!(id(minus_zero), Ok(0));
        assert_eq!(
            reason(json!({ "id": 2_147_483_648_i64, "product_id": 1 })),
            (Field::Id, Reason::OutOfRange)
        );
        assert_eq!(
            reason(json!({ "id": 1e10, "product_id": 1 })),
            (Field::Id, Reason::OutOfRange)
        );
        assert_eq!(
            reason(json!({ "id": "7", "product_id": 1 })),
            (Field::Id, Reason::NotInteger)
        );
        assert_eq!(
            reason(json!({ "id": 7, "product_id": null })),
            (Field::ProductId, Reason::Null)
        );
        assert_eq!(
            reason(json!({ "product_id": 1 })),
            (Field::Id, Reason::Null)
        );
    }

    #[test]
    fn the_sku_is_text_or_null() {
        assert_eq!(
            judged(json!({ "id": 1, "product_id": 2 })).unwrap().sku,
            None
        );
        assert_eq!(
            reason(json!({ "id": 1, "product_id": 2, "sku": 5 })),
            (Field::Sku, Reason::NotText)
        );
        assert_eq!(
            reason(json!({ "id": 1, "product_id": 2, "sku": "a\u{0}" })),
            (Field::Sku, Reason::Nul)
        );
    }

    #[test]
    fn rows_are_kept_in_the_order_served_and_skipped_alone() {
        let batch = batch(&[
            json!({ "id": 3, "product_id": 1, "sku": "first" }),
            json!({ "id": "bad", "product_id": 1 }),
            json!({ "id": 3, "product_id": 2, "sku": "second" }),
        ])
        .unwrap();
        let rows: Vec<(i32, i32)> = batch
            .rows
            .iter()
            .map(|row| (row.id, row.product_id))
            .collect();
        assert_eq!(rows, [(3, 1), (3, 2)]);
        assert_eq!(batch.skipped.len(), 1);
        let refusal = super::batch(&[json!({ "id": 1, "product_id": 1 }), json!(5)]).unwrap_err();
        assert_eq!((refusal.index, refusal.field), (1, Field::Payload));
    }

    #[test]
    fn the_statements_name_the_table_they_are_given() {
        assert!(upsert_sql(SHADOW_TABLE).starts_with("INSERT INTO bronze.offers_rust ("));
        assert!(synced_sql(SHADOW_TABLE).contains("bronze.offers_rust SET synced_at"));
        assert!(LIVE_UPSERT.starts_with("INSERT INTO bronze.offers ("));
        assert!(LIVE_SYNCED.starts_with("UPDATE bronze.offers SET synced_at"));
    }

    #[test]
    fn the_owner_rows_are_the_whole_chains_the_two_landings_first() {
        // `CHAIN_TABLES`' order, held to Python's by the contract test.
        assert_eq!(
            OWNED[..3],
            [LIVE_TABLE, stocks::LIVE_TABLE, stocks::LIVE_MOVEMENTS]
        );
        assert!(OWNED.iter().all(|table| !table.ends_with("_rust")));
    }
}
