//! Chain 6's products in Rust (the plan, revision 4, К2): KeyCRM's product
//! catalogue, `bronze.products`. A batch is parsed as
//! `core.landing_rows.product_row` parses it, judged as
//! `core.pg_catalogue_write._refusal` judges it, and written as
//! `upsert_products` writes it: into the shadow beside the live table,
//! [`SHADOW_TABLE`], and, once a person has switched the landing to the
//! worker (К2 step 4), into the live table itself ([`ship_live`]).
//!
//! THE SAME CLOCK AS THE CATEGORIES
//!
//! Every write is the whole catalogue, every hour, and the writer never
//! deletes. The rows and the shadow's state row, [`SHADOW_STATE`], land in
//! one transaction with one `now()`, stamped by Python's own watermark
//! statement, so a carried product sits exactly on `last_ok_at` and one
//! KeyCRM no longer serves is older: retired, and kept. An empty batch writes
//! nothing, the clock included, and a refusal moves no clock. The batch is
//! refused whole, never a row, because a product skipped would read as
//! retired.
//!
//! THE BRAND AND THE PRICE
//!
//! KeyCRM has no brand column. A person types it into a custom field, which
//! `brand_of` finds by its uuid ([`BRAND_FIELD_UUID`]) or its name
//! ([`BRAND_FIELD_NAME`]): the first field that matches decides, and its
//! first value is the brand, or none when its value is not a non-empty list.
//! `custom_fields` that Python cannot iterate as a list of objects stops the
//! batch, as the parse raises there.
//!
//! The price is `min_price or price`: a `min_price` Python finds false (0
//! included) falls through to `price`. `core.pg_numeric.refusal` then decides
//! whether it fits `NUMERIC(12,2)`, on `Decimal(str(value))`: an integer as it
//! is, a float by the shortest text that reads back as it, rounded half away
//! from zero to the cent and held under 10^10. What is sent is what asyncpg
//! sends, the float's binary value, which Postgres rounds, so 2.675 is stored
//! as 2.67. A boolean, text or anything else is not a number.
//!
//! WHERE SERDE_JSON READS OTHERWISE
//!
//! As for the categories: JSON that Python's `json` reads and serde_json does
//! not (`NaN`, `Infinity`, a lone surrogate, nesting deeper than 128) is
//! refused here; where a column would hold it, Python refuses the batch too,
//! and anywhere else Python writes it. Loud, never a different row, and the
//! harness pins each. `-0` is read as Python's `json` reads the text, the
//! integer 0 (`Landing::ship_text`, К2 step 5a): both store 0 as an id, a
//! category or a price.
//!
//! THE LIVE WRITE
//!
//! Python's transaction also claims the catalogue's owner rows and keeps the
//! chain's record of its own write instants, `writes:<table>` in
//! `meta.chain_watermarks`; and after it commits, Python writes the
//! catalogue's history, `app.catalogue_versions`, as a unit of work of its
//! own. The shadow leaves all three out. The live write takes them as Python
//! does: the transaction through [`crate::k2_catalogue`], then the history
//! through [`crate::catalogue_versions`], whose failure is stamped and never
//! changes the write's answer.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use std::sync::LazyLock;
use std::time::Duration;

use ks_core::pg::{PgError, within};
use ks_core::watermark;
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Map, Value, json};
use sqlx::PgPool;

use super::{got, truthy};
use crate::k2_live;
use crate::{catalogue_versions, k2_catalogue};

/// The live table (chain 6): Python's, and the worker's once a person has
/// switched the landing to it (`executor:k2:products`).
pub const LIVE_TABLE: &str = "bronze.products";
/// The shadow: the live name with `_rust`, as the other К2 shadows are.
pub const SHADOW_TABLE: &str = "bronze.products_rust";
/// The shadow's row in `meta.mirror_state`, and its retired clock.
pub const SHADOW_STATE: &str = "rust_shadow.bronze.products";
/// `core.landing_rows.PRODUCT_COLUMNS`: the write order.
pub const COLUMNS: [&str; 6] = ["id", "name", "category_id", "brand", "sku", "price"];
/// The name of a payload that carries none.
pub const UNKNOWN_NAME: &str = "Unknown";
/// `core.landing_rows.BRAND_FIELD_UUID` and `BRAND_FIELD_NAME`.
pub const BRAND_FIELD_UUID: &str = "CT_1001";
pub const BRAND_FIELD_NAME: &str = "Brand";
/// `core.pg_catalogue_write.PRICE_NUMERIC`: the price column's precision and
/// scale.
pub const PRICE_NUMERIC: (u32, u32) = (12, 2);
/// The answer's keys: `SyncService.full_sync`'s `stats`.
pub const ANSWER_KEY: &str = "products";
pub const ERROR_KEY: &str = "products_error";

/// Which part of a payload a refusal is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Payload,
    CustomFields,
    Id,
    Name,
    CategoryId,
    Brand,
    Sku,
    Price,
}

impl Field {
    /// The column `_refusal` names, or what the parse raised on.
    pub fn name(self) -> &'static str {
        match self {
            Field::Payload => "payload",
            Field::CustomFields => "custom_fields",
            Field::Id => "id",
            Field::Name => "name",
            Field::CategoryId => "category_id",
            Field::Brand => "brand",
            Field::Sku => "sku",
            Field::Price => "price",
        }
    }
}

/// Why it is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// Not a JSON object: Python's `.get` raises.
    NotAnObject,
    /// True and not a list: Python's `for` over it raises, or yields what
    /// `.get` raises on.
    NotAList,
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
    /// A price that is neither null nor a number.
    NotANumber,
    /// A price that does not round to under 10^10.
    TooLarge,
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
            Reason::NotAList => "is not a list",
            Reason::Null => "is null",
            Reason::NotInteger => "is not an integer",
            Reason::OutOfRange => "is outside int4",
            Reason::NotText => "is not text",
            Reason::Nul => "carries a NUL character",
            Reason::NotANumber => "is not a number",
            Reason::TooLarge => "does not fit NUMERIC(12,2)",
        };
        write!(
            f,
            "product payload {} (id {}): {} {reason}",
            self.index,
            self.id,
            self.field.name()
        )
    }
}

/// `product_row`'s answer before `_refusal` judges it: the values as the
/// payload carried them, the brand found, the price chosen.
#[derive(Clone, Debug, PartialEq)]
pub struct Parsed {
    pub id: Value,
    pub name: Value,
    pub category_id: Value,
    pub brand: Value,
    pub sku: Value,
    pub price: Value,
}

/// A row `_refusal` lets through, typed as asyncpg sends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProductRow {
    pub id: i32,
    pub name: String,
    pub category_id: Option<i32>,
    pub brand: Option<String>,
    pub sku: Option<String>,
    pub price: Option<Decimal>,
}

/// `core.landing_rows.product_row`, for the payload at `index`.
pub fn parse(index: usize, payload: &Value) -> Result<Parsed, Refusal> {
    let refuse = |field, reason| Refusal {
        index,
        id: Value::Null,
        field,
        reason,
    };
    let Value::Object(fields) = payload else {
        return Err(refuse(Field::Payload, Reason::NotAnObject));
    };
    let id = got(fields, "id", Value::Null);
    let brand = brand_of(fields).map_err(|reason| Refusal {
        id: id.clone(),
        ..refuse(Field::CustomFields, reason)
    })?;
    // `payload.get("min_price") or payload.get("price")`.
    let price = match fields.get("min_price") {
        Some(min_price) if truthy(min_price) => min_price.clone(),
        _ => got(fields, "price", Value::Null),
    };
    Ok(Parsed {
        name: got(fields, "name", Value::String(UNKNOWN_NAME.to_owned())),
        category_id: got(fields, "category_id", Value::Null),
        brand,
        sku: got(fields, "sku", Value::Null),
        price,
        id,
    })
}

/// `core.landing_rows.brand_of`: the first custom field that is the brand
/// decides, by uuid or by name; its first value, or null when its value is
/// not a non-empty list.
pub fn brand_of(fields: &Map<String, Value>) -> Result<Value, Reason> {
    // `product.get("custom_fields") or []`.
    let custom = match fields.get("custom_fields") {
        Some(custom) if truthy(custom) => custom,
        _ => return Ok(Value::Null),
    };
    // Iterating anything but a list yields what `.get` raises on (a dict's
    // keys, a text's characters), or raises itself (a number).
    let Value::Array(items) = custom else {
        return Err(Reason::NotAList);
    };
    let uuid = Value::String(BRAND_FIELD_UUID.to_owned());
    let name = Value::String(BRAND_FIELD_NAME.to_owned());
    for item in items {
        let Value::Object(field) = item else {
            return Err(Reason::NotAnObject);
        };
        if field.get("uuid") == Some(&uuid) || field.get("name") == Some(&name) {
            return Ok(match field.get("value") {
                Some(Value::Array(values)) if !values.is_empty() => values[0].clone(),
                _ => Value::Null,
            });
        }
    }
    Ok(Value::Null)
}

/// `core.pg_catalogue_write._refusal` for one product: the id first, then
/// the name, the category, the brand, the SKU and the price.
pub fn bind(index: usize, parsed: &Parsed) -> Result<ProductRow, Refusal> {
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
    let category_id =
        int4(&parsed.category_id).map_err(|reason| refuse(Field::CategoryId, reason))?;
    let brand = text(&parsed.brand).map_err(|reason| refuse(Field::Brand, reason))?;
    let sku = text(&parsed.sku).map_err(|reason| refuse(Field::Sku, reason))?;
    let price = price(&parsed.price).map_err(|reason| refuse(Field::Price, reason))?;
    Ok(ProductRow {
        id,
        name,
        category_id,
        brand,
        sku,
        price,
    })
}

/// The batch as Python handles it: every payload parsed, then every row
/// judged in order, so the first refusal is the one Python raises; then one
/// row per id, the later payload's, in id order (`_dedupe`).
pub fn rows(payloads: &[Value]) -> Result<Vec<ProductRow>, Refusal> {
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

/// `upsert_products`' statement, for `table`: Python's text with the table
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
/// `full_sync`'s keys: `{"products": n}`, or `{"products_error": why}` with
/// nothing written and the failure counted.
pub async fn ship_shadow(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    match write(pool, timeout, payloads).await {
        Ok(written) => json!({ ANSWER_KEY: written }),
        Err(error) => refused(pool, timeout, &error).await,
    }
}

/// К2 step 4: the catalogue into the live table, as
/// `pg_catalogue_write.upsert_products` writes it — one transaction: the
/// statement timeout, the owner rows, the record opened, the rows in id
/// order, the watermark, the record closed ([`k2_catalogue`]) — then, the
/// transaction committed and its connection back in the pool, the
/// catalogue's history ([`catalogue_versions::capture`]); and the sync's
/// answer, `{"products": n}`, `n` the distinct products. A batch of none
/// writes nothing, as Python's writer returns before its transaction. A
/// batch Python refuses, or a write that fails, is refused whole, nothing
/// written and nothing captured, for Python to write (or refuse) itself.
pub async fn ship_live(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    let rows = match rows(payloads) {
        Ok(rows) => rows,
        Err(refusal) => return k2_live::refusal(k2_live::Reason::Write, refusal.to_string()),
    };
    if rows.is_empty() {
        return json!({ ANSWER_KEY: 0 });
    }
    if let Err(refused) = write_live(pool, timeout, &rows).await {
        return refused;
    }
    catalogue_versions::capture(pool, timeout).await;
    json!({ ANSWER_KEY: rows.len() })
}

async fn write_live(pool: &PgPool, timeout: Duration, rows: &[ProductRow]) -> Result<(), Value> {
    let failed = |error: PgError| k2_live::write_failed(&error);
    let mut tx = within(timeout, pool.begin()).await.map_err(failed)?;
    let opened = k2_catalogue::open(&mut tx, timeout, LIVE_TABLE).await?;
    for row in rows {
        within(
            timeout,
            sqlx::query(LIVE_UPSERT.as_str())
                .bind(row.id)
                .bind(&row.name)
                .bind(row.category_id)
                .bind(&row.brand)
                .bind(&row.sku)
                .bind(row.price)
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
/// `last_ok_at` exactly. A batch of none writes nothing at all.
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
                .bind(row.category_id)
                .bind(&row.brand)
                .bind(&row.sku)
                .bind(row.price)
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

/// `core.pg_numeric.refusal` for `NUMERIC(12,2)`, and the value asyncpg then
/// sends (the module's docs). serde_json's numbers are finite: `NaN` and
/// the infinities never reach here.
pub fn price(value: &Value) -> Result<Option<Decimal>, Reason> {
    let Value::Number(number) = value else {
        return match value {
            Value::Null => Ok(None),
            _ => Err(Reason::NotANumber),
        };
    };
    let (precision, scale) = PRICE_NUMERIC;
    let limit = Decimal::from(10_i64.pow(precision - scale));
    if let Some(integer) = number.as_i64() {
        let exact = Decimal::from(integer);
        return if exact.abs() < limit {
            Ok(Some(exact))
        } else {
            Err(Reason::TooLarge)
        };
    }
    if number.is_u64() {
        // Past i64, so past 10^10.
        return Err(Reason::TooLarge);
    }
    let float = number.as_f64().ok_or(Reason::NotANumber)?;
    if float.abs() >= 1e10 {
        return Err(Reason::TooLarge);
    }
    // Under 10^9 every float rounds to under 10^10. Above it, Python decides
    // on `Decimal(str(value))`: the shortest text that reads back as the
    // float, which is what Rust's `Display` writes.
    if float.abs() >= 1e9 {
        let shortest = Decimal::from_str(&format!("{float}")).map_err(|_| Reason::TooLarge)?;
        let rounded =
            shortest.round_dp_with_strategy(scale, RoundingStrategy::MidpointAwayFromZero);
        if rounded.abs() >= limit {
            return Err(Reason::TooLarge);
        }
    }
    // What asyncpg sends for a float: its binary value, which Postgres
    // rounds to the cent. Below a hundredth of a cent the two agree on zero.
    Ok(Some(
        Decimal::from_f64_retain(float).unwrap_or(Decimal::ZERO),
    ))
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
    //! What the contract cannot say: how serde_json reads numbers, the value
    //! a price is sent as, and the batch's rules, which only the harness
    //! holds to Python's writer; restated here so `cargo test` fails first.

    use super::*;

    fn bound(payload: Value) -> Result<ProductRow, Refusal> {
        rows(&[payload]).map(|mut rows| rows.remove(0))
    }

    fn refused(payload: Value) -> (Field, Reason) {
        let refusal = bound(payload).unwrap_err();
        (refusal.field, refusal.reason)
    }

    fn cents(price: Option<Decimal>) -> Option<Decimal> {
        price.map(|price| price.round_dp_with_strategy(2, RoundingStrategy::MidpointAwayFromZero))
    }

    #[test]
    fn the_brand_is_the_first_matching_fields_first_value() {
        let brand = |custom: Value| {
            bound(json!({ "id": 1, "name": "x", "custom_fields": custom })).map(|row| row.brand)
        };
        let by_uuid = json!([{ "uuid": "CT_1001", "value": ["Brand A", "Brand B"] }]);
        assert_eq!(brand(by_uuid), Ok(Some("Brand A".to_owned())));
        let by_name = json!([{ "uuid": "CT_9", "name": "Brand", "value": ["B"] }]);
        assert_eq!(brand(by_name), Ok(Some("B".to_owned())));
        let first_decides = json!([
            { "name": "Brand", "value": [] },
            { "uuid": "CT_1001", "value": ["Later"] }
        ]);
        assert_eq!(brand(first_decides), Ok(None));
        let unmatched = json!([{ "uuid": "CT_2", "name": "Colour", "value": ["red"] }]);
        assert_eq!(brand(unmatched), Ok(None));
        assert_eq!(brand(json!([])), Ok(None));
        assert_eq!(brand(json!({})), Ok(None));
        assert_eq!(brand(Value::Null), Ok(None));
        assert_eq!(brand(json!(0)), Ok(None));
        let after_the_brand = json!([{ "uuid": "CT_1001", "value": ["A"] }, "not an object"]);
        assert_eq!(brand(after_the_brand), Ok(Some("A".to_owned())));
    }

    #[test]
    fn custom_fields_python_cannot_walk_stop_the_batch() {
        let reason = |custom: Value| {
            let refusal =
                rows(&[json!({ "id": 1, "name": "x", "custom_fields": custom })]).unwrap_err();
            (refusal.field, refusal.reason)
        };
        assert_eq!(
            reason(json!({ "uuid": "CT_1001" })),
            (Field::CustomFields, Reason::NotAList)
        );
        assert_eq!(
            reason(json!("Brand")),
            (Field::CustomFields, Reason::NotAList)
        );
        assert_eq!(reason(json!(5)), (Field::CustomFields, Reason::NotAList));
        assert_eq!(reason(json!(true)), (Field::CustomFields, Reason::NotAList));
        assert_eq!(
            reason(json!(["text", { "uuid": "CT_1001", "value": ["A"] }])),
            (Field::CustomFields, Reason::NotAnObject)
        );
        assert_eq!(
            refused(json!({ "id": 1, "name": "x",
                "custom_fields": [{ "uuid": "CT_1001", "value": [7] }] })),
            (Field::Brand, Reason::NotText)
        );
    }

    #[test]
    fn the_price_is_min_price_or_price() {
        let price = |payload: Value| bound(payload).map(|row| cents(row.price));
        let d = |text: &str| Some(Decimal::from_str(text).unwrap());
        assert_eq!(
            price(json!({ "id": 1, "name": "x", "min_price": 100, "price": 200 })),
            Ok(d("100"))
        );
        assert_eq!(
            price(json!({ "id": 1, "name": "x", "min_price": 0, "price": 200 })),
            Ok(d("200"))
        );
        assert_eq!(
            price(json!({ "id": 1, "name": "x", "min_price": null, "price": 2.5 })),
            Ok(d("2.50"))
        );
        assert_eq!(price(json!({ "id": 1, "name": "x" })), Ok(None));
        assert_eq!(
            price(json!({ "id": 1, "name": "x", "min_price": "", "price": null })),
            Ok(None)
        );
    }

    #[test]
    fn a_float_is_sent_by_its_binary_value_and_judged_by_its_shortest_text() {
        let sent = |float: f64| cents(price(&json!(float)).unwrap());
        let d = |text: &str| Some(Decimal::from_str(text).unwrap());
        // 2.675 is 2.67499999… in binary: Postgres stores 2.67.
        assert_eq!(sent(2.675), d("2.67"));
        assert_eq!(sent(0.125), d("0.13"));
        assert_eq!(sent(-0.125), d("-0.13"));
        assert_eq!(sent(1e-30), d("0.00"));
        assert_eq!(sent(9_999_999_999.99), d("9999999999.99"));
        assert_eq!(price(&json!(9_999_999_999.995)), Err(Reason::TooLarge));
        assert_eq!(price(&json!(-9_999_999_999.995)), Err(Reason::TooLarge));
        assert_eq!(price(&json!(1e10)), Err(Reason::TooLarge));
        assert_eq!(price(&json!(9_999_999_999_i64)), Ok(d("9999999999")));
        assert_eq!(price(&json!(10_000_000_000_i64)), Err(Reason::TooLarge));
        assert_eq!(price(&json!(u64::MAX)), Err(Reason::TooLarge));
        assert_eq!(price(&json!(true)), Err(Reason::NotANumber));
        assert_eq!(price(&json!("12.50")), Err(Reason::NotANumber));
        assert_eq!(price(&json!([1])), Err(Reason::NotANumber));
        let minus_zero: Value = serde_json::from_str("-0").unwrap();
        assert_eq!(cents(price(&minus_zero).unwrap()), d("0.00"));
    }

    #[test]
    fn ids_names_and_the_category_are_judged_as_python_judges_them() {
        assert_eq!(refused(json!({ "name": "x" })), (Field::Id, Reason::Null));
        assert_eq!(
            refused(json!({ "id": 1.0, "name": "x" })),
            (Field::Id, Reason::NotInteger)
        );
        assert_eq!(
            refused(json!({ "id": 1, "name": null })),
            (Field::Name, Reason::Null)
        );
        assert_eq!(
            refused(json!({ "id": 1, "name": "x", "category_id": "3" })),
            (Field::CategoryId, Reason::NotInteger)
        );
        assert_eq!(
            refused(json!({ "id": 1, "name": "x", "sku": 7 })),
            (Field::Sku, Reason::NotText)
        );
        assert_eq!(
            refused(json!({ "id": 1, "name": "x", "sku": "a\u{0}" })),
            (Field::Sku, Reason::Nul)
        );
        assert_eq!(bound(json!({ "id": 1 })).unwrap().name, UNKNOWN_NAME);
    }

    #[test]
    fn one_row_per_id_the_later_payload_in_id_order() {
        let kept = rows(&[
            json!({ "id": 9, "name": "nine" }),
            json!({ "id": 3, "name": "first", "sku": "A" }),
            json!({ "id": 3, "name": "second" }),
        ])
        .unwrap();
        let ids: Vec<(i32, &str)> = kept.iter().map(|row| (row.id, row.name.as_str())).collect();
        assert_eq!(ids, [(3, "second"), (9, "nine")]);
        assert_eq!(kept[0].sku, None);
        assert_eq!(rows(&[]).unwrap(), []);
    }

    #[test]
    fn the_statement_names_the_table_it_is_given() {
        let upsert = upsert_sql(SHADOW_TABLE);
        assert!(upsert.starts_with("INSERT INTO bronze.products_rust ("));
        assert!(!upsert.contains("bronze.products "), "the live table");
    }
}
