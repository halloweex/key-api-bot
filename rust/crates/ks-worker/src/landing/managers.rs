//! Chain 5's managers in Rust (the plan, revision 4, К2): the people KeyCRM
//! lists as its users, `bronze.managers`, and the baseline classification
//! each one gets in `app.manager_classifications` the first time this store
//! sees them. A batch of KeyCRM payloads is parsed as
//! `core.landing_rows.manager_row` parses it, every row is judged as
//! `core.pg_managers_write._refusal` judges it, and the batch is written as
//! `upsert_managers` writes it: into the two shadows beside the live tables,
//! [`SHADOW_TABLE`] and [`SHADOW_CLASSIFICATIONS`]. The live tables stay
//! Python's. Nothing here writes them, and only the contract test names
//! them.
//!
//! THE SEED IS WRITTEN ONCE
//!
//! Whether a manager sells retail is a person's decision, and KeyCRM does not
//! hold it: `POST /api/managers/{id}/retail-status` records it, and four of
//! the six branches of `sales_type` read it. So a manager this store has
//! never seen is seeded from [`RETAIL_MANAGER_IDS`], and the seed is in the
//! insert alone. The conflict update leaves `is_retail` as it stands, or
//! every sync would put the constant back over a person's decision. The same
//! transaction gives every manager without a classification a baseline: open,
//! from 1970-01-01, with the manager's current answer. That is every manager
//! in the table, not only the batch's.
//!
//! WHAT PYTHON REFUSES, AND HOW MUCH
//!
//! - A payload that is not a JSON object stops the batch before anything is
//!   written: the parse calls `.get` on it, which raises.
//! - A row Postgres would refuse is skipped and logged, and the rest are
//!   written. Such a row has an id that is not an integer (a float or a
//!   boolean included) or lies outside int4, a name that is null or not
//!   text, an email or a status that is neither text nor null, or text
//!   carrying NUL. A batch whose every row is skipped is refused whole, as
//!   `ManagersRefused`.
//!
//! What Python keeps, this keeps:
//!
//! - the name is `name` when Python finds it true, else `full_name` when the
//!   key is present (a null one included, which is then refused), else
//!   `Unknown`;
//! - an id served twice keeps its later payload, and the rows are written in
//!   id order, the order every writer of these rows takes its locks in;
//! - an empty batch writes nothing, the baseline included, because Python's
//!   store returns before it calls the writer.
//!
//! WHERE SERDE_JSON READS OTHERWISE
//!
//! JSON that Python's `json` reads and serde_json does not: `NaN`,
//! `Infinity`, a number past f64's range, a lone surrogate escape, nesting
//! deeper than 128. Python reads such a batch, skips the row it cannot store
//! and writes the rest. Here the file is refused, so the shadows keep what
//! they had and a failure is counted. Loud, never a row Python does not
//! write, and the harness pins it. KeyCRM answers in JSON, and its ids are
//! positive. `-0` is read as Python's `json` reads the text, the integer 0
//! (`Landing::ship_text`, К2 step 5a), so a manager with id 0 is stored on
//! both sides; a `-0.0` is Python's float, refused as one.
//!
//! LEFT TO THE SWITCH
//!
//! Python's transaction also takes the chain's advisory lock, claims the two
//! tables' owner rows and raises the derivation signal, which Silver needs
//! because it reads `is_retail` and the intervals. All three belong to the
//! live write and stay out of the shadows'. The contract test names each, so
//! a statement Python adds to that transaction fails it. The managers' order
//! statistics, the sync step's second write, come with the step.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::LazyLock;
use std::time::Duration;

use chrono::Utc;
use ks_core::pg::within;
use ks_core::watermark;
use serde_json::{Value, json};
use sqlx::PgPool;

use super::{got, truthy};

/// The live tables, Python's (chain 5). Named for the contract test alone.
pub const LIVE_TABLE: &str = "bronze.managers";
pub const LIVE_CLASSIFICATIONS: &str = "app.manager_classifications";
/// The shadows: the live names with `_rust`, as the expense types' is.
/// `ks_app`, which runs the migrations, owns both schemas.
pub const SHADOW_TABLE: &str = "bronze.managers_rust";
pub const SHADOW_CLASSIFICATIONS: &str = "app.manager_classifications_rust";
/// The shadows' row in `meta.mirror_state`, one for the two: they are
/// written in one transaction.
pub const SHADOW_STATE: &str = "rust_shadow.bronze.managers";
/// `core.landing_rows.ManagerRow`'s fields: the write order.
pub const COLUMNS: [&str; 5] = ["id", "name", "email", "status", "is_retail"];
/// `core.duckdb_constants.RETAIL_MANAGER_IDS`, the seed of a manager this
/// store has never seen.
pub const RETAIL_MANAGER_IDS: [i64; 7] = [4, 8, 11, 16, 17, 19, 22];
/// The name of a payload that carries none.
pub const UNKNOWN_NAME: &str = "Unknown";
/// The answer's keys: the sync's `stats["managers"]`, and the failure its
/// managers step records.
pub const ANSWER_KEY: &str = "managers";
pub const ERROR_KEY: &str = "managers_error";

/// Which part of a payload a refusal is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Payload,
    Id,
    Name,
    Email,
    Status,
}

impl Field {
    /// The column `_refusal` names first in its reason, or `payload`.
    pub fn name(self) -> &'static str {
        match self {
            Field::Payload => "payload",
            Field::Id => "id",
            Field::Name => "name",
            Field::Email => "email",
            Field::Status => "status",
        }
    }
}

/// Why it is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// Not a JSON object: Python's `.get` raises, and the batch stops.
    NotAnObject,
    /// Absent or null where the column is NOT NULL.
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
            Reason::Null => "is absent or null",
            Reason::NotInteger => "is not an integer",
            Reason::OutOfRange => "is outside int4",
            Reason::NotText => "is not text",
            Reason::Nul => "carries NUL, which Postgres refuses in text",
        };
        if self.field == Field::Payload {
            write!(f, "manager payload {}: the payload {reason}", self.index)
        } else {
            write!(
                f,
                "manager payload {} (id {}): {} {reason}",
                self.index,
                self.id,
                self.field.name()
            )
        }
    }
}

/// `manager_row`'s answer before `_refusal` judges it: the values as the
/// payload carried them, the name after its fallbacks, and the seed.
#[derive(Clone, Debug, PartialEq)]
pub struct Parsed {
    pub id: Value,
    pub name: Value,
    pub email: Value,
    pub status: Value,
    pub is_retail: bool,
}

/// A row `_refusal` lets through, typed as asyncpg sends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManagerRow {
    pub id: i32,
    pub name: String,
    pub email: Option<String>,
    pub status: Option<String>,
    pub is_retail: bool,
}

/// What a batch writes: the rows Python keeps, in id order, and the ones it
/// skips, for the log.
#[derive(Clone, Debug, PartialEq)]
pub struct Batch {
    pub rows: Vec<ManagerRow>,
    pub skipped: Vec<Refusal>,
}

/// A batch this port writes nothing of.
#[derive(Clone, Debug, PartialEq)]
pub enum Refused {
    /// A payload that is not an object: the parse raises.
    Payload(Refusal),
    /// Every row skipped: `ManagersRefused`.
    EveryRow(Vec<Refusal>),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refused::Payload(refusal) => write!(f, "{refusal}"),
            Refused::EveryRow(skipped) => {
                let ids: Vec<String> = skipped
                    .iter()
                    .map(|refusal| refusal.id.to_string())
                    .collect();
                write!(
                    f,
                    "all {} manager(s) would be refused by Postgres: [{}]",
                    skipped.len(),
                    ids.join(", ")
                )
            }
        }
    }
}

/// `core.landing_rows.manager_row`, for the payload at `index`.
pub fn parse(index: usize, payload: &Value) -> Result<Parsed, Refusal> {
    let Value::Object(fields) = payload else {
        return Err(Refusal {
            index,
            id: Value::Null,
            field: Field::Payload,
            reason: Reason::NotAnObject,
        });
    };
    let id = got(fields, "id", Value::Null);
    // `payload.get("name") or payload.get("full_name", "Unknown")`.
    let name = match fields.get("name") {
        Some(name) if truthy(name) => name.clone(),
        _ => got(fields, "full_name", Value::String(UNKNOWN_NAME.to_owned())),
    };
    Ok(Parsed {
        is_retail: retail_seed(&id),
        id,
        name,
        email: got(fields, "email", Value::Null),
        status: got(fields, "status", Value::Null),
    })
}

/// `core.pg_managers_write._refusal`: the first column Postgres would
/// refuse, in its order, or the row as asyncpg sends it.
pub fn bind(index: usize, parsed: &Parsed) -> Result<ManagerRow, Refusal> {
    let refuse = |field, reason| Refusal {
        index,
        id: parsed.id.clone(),
        field,
        reason,
    };
    let id = int4(&parsed.id).map_err(|reason| refuse(Field::Id, reason))?;
    let name = text(&parsed.name)
        .and_then(|name| name.ok_or(Reason::Null))
        .map_err(|reason| refuse(Field::Name, reason))?;
    let email = text(&parsed.email).map_err(|reason| refuse(Field::Email, reason))?;
    let status = text(&parsed.status).map_err(|reason| refuse(Field::Status, reason))?;
    Ok(ManagerRow {
        id,
        name,
        email,
        status,
        is_retail: parsed.is_retail,
    })
}

/// The batch as Python handles it: every payload parsed first, then every
/// row judged; of an id served twice the later payload, in id order.
pub fn batch(payloads: &[Value]) -> Result<Batch, Refused> {
    let parsed = payloads
        .iter()
        .enumerate()
        .map(|(index, payload)| parse(index, payload))
        .collect::<Result<Vec<_>, _>>()
        .map_err(Refused::Payload)?;
    let mut kept = BTreeMap::new();
    let mut skipped = Vec::new();
    for (index, parsed) in parsed.iter().enumerate() {
        match bind(index, parsed) {
            Ok(row) => {
                kept.insert(row.id, row);
            }
            Err(refusal) => skipped.push(refusal),
        }
    }
    if kept.is_empty() && !skipped.is_empty() {
        return Err(Refused::EveryRow(skipped));
    }
    Ok(Batch {
        rows: kept.into_values().collect(),
        skipped,
    })
}

/// `upsert_managers`' upsert, for `table`: Python's text with the table
/// named. `is_retail` is inserted and never updated.
pub fn upsert_sql(table: &str) -> String {
    let placeholders: Vec<String> = (1..=COLUMNS.len()).map(|i| format!("${i}")).collect();
    let updates: Vec<String> = COLUMNS
        .iter()
        .filter(|column| !matches!(**column, "id" | "is_retail"))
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

/// The baseline `upsert_managers` gives every manager with no
/// classification, for `managers` and `classifications`: Python's text, its
/// runs of spaces included, with the two tables named. `$1` is `set_at`.
pub fn baseline_sql(managers: &str, classifications: &str) -> String {
    let insert = format!("INSERT INTO {classifications} ");
    let source = format!("FROM {managers} m ");
    let missing = format!("WHERE NOT EXISTS (SELECT 1 FROM {classifications} mc ");
    [
        insert.as_str(),
        "(manager_id, is_retail, valid_from, valid_to, set_by, set_at, ",
        " note, mirrored_at) ",
        "SELECT m.id, COALESCE(m.is_retail, FALSE), DATE '1970-01-01', ",
        "       NULL, NULL, $1, 'baseline frozen from managers.is_retail', ",
        "       now() ",
        source.as_str(),
        missing.as_str(),
        "                  WHERE mc.manager_id = m.id) ",
        "ORDER BY m.id ",
        "ON CONFLICT (manager_id, valid_from) DO NOTHING",
    ]
    .concat()
}

/// The chain's owner rows Python's write claims (`chain_latch.claim`, chain
/// 5): the live write checks they stand instead (`k2_live::owned`).
pub const OWNED: [&str; 2] = [LIVE_TABLE, LIVE_CLASSIFICATIONS];
/// Chain 5's advisory key, `pg_managers_write.CHAIN_LOCK_KEY`, which the
/// managers' writer, a person's classification and the stats each take
/// first in their transaction.
pub const CHAIN_LOCK_KEY: i64 = 0x6B73_0000_0000_0005;
/// `pg_managers_write.STATEMENT_TIMEOUT`, set as it sets it.
const STATEMENT_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout = '15s'";

/// The live tables' statements, made once, as the shadows' are.
static LIVE_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(LIVE_TABLE));
static LIVE_BASELINE: LazyLock<String> =
    LazyLock::new(|| baseline_sql(LIVE_TABLE, LIVE_CLASSIFICATIONS));

/// The shadows' statements, made once. sqlx takes only `&'static str` for a
/// query, so that a text built from data cannot reach one: these are built
/// from the constants above and nothing else.
static SHADOW_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(SHADOW_TABLE));
static SHADOW_BASELINE: LazyLock<String> =
    LazyLock::new(|| baseline_sql(SHADOW_TABLE, SHADOW_CLASSIFICATIONS));

/// The batch into the shadows, then their state row. The answer is in the
/// sync's keys: `{"managers": n}`, or `{"managers_error": why}` with nothing
/// written and the failure counted.
pub async fn ship_shadow(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    match write(pool, timeout, payloads).await {
        Ok(written) => json!({ ANSWER_KEY: written }),
        Err(error) => refused(pool, timeout, &error).await,
    }
}

/// К2 step 4: the batch into the live tables, as
/// `pg_managers_write.upsert_managers` writes it — one transaction: the
/// statement timeout, the chain's advisory lock, the owner rows, the rows in
/// id order, the baselines, the derivation's mark; no state row — and the
/// step's answer, `{"managers": n}`. A row Python skips is skipped and said
/// here; a batch Python refuses, or a write that fails, is refused whole,
/// nothing written, for Python to write (or refuse) itself.
pub async fn ship_live(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    let batch = match batch(payloads) {
        Ok(batch) => batch,
        Err(refused) => {
            return crate::k2_live::refusal(crate::k2_live::Reason::Write, refused.to_string());
        }
    };
    for refusal in &batch.skipped {
        tracing::error!("managers: {refusal}; not written");
    }
    match write_live(pool, timeout, &batch.rows).await {
        Ok(()) => json!({ ANSWER_KEY: batch.rows.len() }),
        Err(refused) => refused,
    }
}

async fn write_live(pool: &PgPool, timeout: Duration, rows: &[ManagerRow]) -> Result<(), Value> {
    let failed = |error: ks_core::pg::PgError| crate::k2_live::write_failed(&error);
    // The writer's clock, as the store passes `datetime.now(timezone.utc)`.
    let set_at = Utc::now();
    let mut tx = within(timeout, pool.begin()).await.map_err(failed)?;
    within(
        timeout,
        sqlx::query(STATEMENT_TIMEOUT_SQL).execute(&mut *tx),
    )
    .await
    .map_err(failed)?;
    within(
        timeout,
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(CHAIN_LOCK_KEY)
            .execute(&mut *tx),
    )
    .await
    .map_err(failed)?;
    crate::k2_live::owned(&mut tx, timeout, &OWNED).await?;
    for row in rows {
        within(
            timeout,
            sqlx::query(LIVE_UPSERT.as_str())
                .bind(row.id)
                .bind(&row.name)
                .bind(&row.email)
                .bind(&row.status)
                .bind(row.is_retail)
                .execute(&mut *tx),
        )
        .await
        .map_err(failed)?;
    }
    if !rows.is_empty() {
        within(
            timeout,
            sqlx::query(LIVE_BASELINE.as_str())
                .bind(set_at)
                .execute(&mut *tx),
        )
        .await
        .map_err(failed)?;
    }
    let marked = crate::k2_live::mark(&mut tx).await;
    within(timeout, tx.commit()).await.map_err(failed)?;
    if let Err(why) = marked {
        crate::k2_live::mark_dropped(pool, timeout, &why).await;
    }
    Ok(())
}

/// A batch that never reached the parse, a file that is not JSON this port
/// reads or not a list, counted on the shadows' state row like any other
/// refusal.
pub async fn refused(pool: &PgPool, timeout: Duration, error: &str) -> Value {
    watermark::mark_failed(pool, timeout, SHADOW_STATE, error).await;
    json!({ ERROR_KEY: error })
}

/// One transaction: the rows in id order, the baseline, then the state row,
/// so they land together or not at all. A batch of none writes the state
/// row alone: Python's store writes nothing, and its sync then stamps its
/// watermark.
async fn write(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Result<usize, String> {
    let batch = batch(payloads).map_err(|refused| refused.to_string())?;
    for refusal in &batch.skipped {
        tracing::error!("managers: {refusal}; not written to the shadow");
    }
    // The writer's clock, never Postgres' `now()`: Python's store passes
    // `datetime.now(timezone.utc)`.
    let set_at = Utc::now();
    let mut tx = within(timeout, pool.begin())
        .await
        .map_err(|error| error.to_string())?;
    for row in &batch.rows {
        within(
            timeout,
            sqlx::query(SHADOW_UPSERT.as_str())
                .bind(row.id)
                .bind(&row.name)
                .bind(&row.email)
                .bind(&row.status)
                .bind(row.is_retail)
                .execute(&mut *tx),
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    if !batch.rows.is_empty() {
        within(
            timeout,
            sqlx::query(SHADOW_BASELINE.as_str())
                .bind(set_at)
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

/// `payload.get("id") in RETAIL_MANAGER_IDS`, by Python's `==`: `4.0` is
/// seeded, and `true`, which equals 1, is not.
fn retail_seed(id: &Value) -> bool {
    match id {
        Value::Number(number) => match number.as_i64() {
            Some(integer) => RETAIL_MANAGER_IDS.contains(&integer),
            None => number
                .as_f64()
                .is_some_and(|float| RETAIL_MANAGER_IDS.iter().any(|&seed| float == seed as f64)),
        },
        Value::Bool(value) => RETAIL_MANAGER_IDS.contains(&i64::from(*value)),
        _ => false,
    }
}

/// `_int_refusal` for a NOT NULL integer: an int, never a bool, inside
/// int4. serde_json reads an integer past u64 as a float, which Python
/// refuses as well, as out of range; a `-0.0` is a float to both. The text
/// `-0` never reaches here: it is read as Python's 0 (the module's docs).
fn int4(value: &Value) -> Result<i32, Reason> {
    match value {
        Value::Null => Err(Reason::Null),
        Value::Number(number) => match number.as_i64() {
            Some(integer) => i32::try_from(integer).map_err(|_| Reason::OutOfRange),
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

    fn judged(payload: Value) -> Result<ManagerRow, Refusal> {
        let parsed = parse(0, &payload)?;
        bind(0, &parsed)
    }

    fn reason(payload: Value) -> Reason {
        judged(payload).unwrap_err().reason
    }

    #[test]
    fn an_id_is_an_integer_inside_int4_and_nothing_else() {
        let id = |value: Value| judged(json!({ "id": value, "name": "x" })).map(|row| row.id);
        assert_eq!(id(json!(7)), Ok(7));
        assert_eq!(id(json!(2_147_483_647)), Ok(i32::MAX));
        assert_eq!(id(json!(-2_147_483_648_i64)), Ok(i32::MIN));
        let refused = |value: Value| reason(json!({ "id": value, "name": "x" }));
        assert_eq!(refused(json!(7.0)), Reason::NotInteger);
        assert_eq!(refused(json!(true)), Reason::NotInteger);
        assert_eq!(refused(json!("7")), Reason::NotInteger);
        assert_eq!(refused(json!([7])), Reason::NotInteger);
        assert_eq!(refused(json!(2_147_483_648_i64)), Reason::OutOfRange);
        assert_eq!(refused(json!(u64::MAX)), Reason::OutOfRange);
        assert_eq!(refused(Value::Null), Reason::Null);
        assert_eq!(reason(json!({ "name": "x" })), Reason::Null);
    }

    #[test]
    fn serde_json_reads_minus_zero_and_a_huge_integer_as_floats() {
        // `-0.0` is Python's float too; the text `-0` is read as Python's 0
        // before it gets here (`Landing::ship_text`). The huge one Python
        // refuses as out of range.
        let minus_zero: Value = serde_json::from_str("-0.0").unwrap();
        assert!(minus_zero.is_f64());
        assert_eq!(
            reason(json!({ "id": minus_zero, "name": "x" })),
            Reason::NotInteger
        );
        let huge: Value = serde_json::from_str("100000000000000000000").unwrap();
        assert!(huge.is_f64());
        assert_eq!(
            reason(json!({ "id": huge, "name": "x" })),
            Reason::NotInteger
        );
    }

    #[test]
    fn the_name_falls_back_as_pythons_or_does() {
        let name = |payload: Value| parse(0, &payload).unwrap().name;
        assert_eq!(name(json!({ "name": "A", "full_name": "B" })), json!("A"));
        assert_eq!(name(json!({ "name": "", "full_name": "B" })), json!("B"));
        assert_eq!(name(json!({ "name": 0, "full_name": "B" })), json!("B"));
        assert_eq!(name(json!({ "name": [], "full_name": "B" })), json!("B"));
        assert_eq!(
            name(json!({ "name": null, "full_name": null })),
            Value::Null
        );
        assert_eq!(name(json!({ "name": false })), json!(UNKNOWN_NAME));
        assert_eq!(name(json!({})), json!(UNKNOWN_NAME));
        assert_eq!(name(json!({ "name": 5 })), json!(5));
        assert_eq!(reason(json!({ "id": 1, "name": 5 })), Reason::NotText);
        assert_eq!(reason(json!({ "id": 1, "full_name": null })), Reason::Null);
    }

    #[test]
    fn email_and_status_take_text_or_null() {
        let row = judged(json!({ "id": 1, "name": "x", "email": null })).unwrap();
        assert_eq!((row.email, row.status), (None, None));
        assert_eq!(
            reason(json!({ "id": 1, "name": "x", "email": 7 })),
            Reason::NotText
        );
        assert_eq!(
            reason(json!({ "id": 1, "name": "x", "status": ["a"] })),
            Reason::NotText
        );
        assert_eq!(reason(json!({ "id": 1, "name": "a\u{0}b" })), Reason::Nul);
        assert_eq!(
            reason(json!({ "id": 1, "name": "x", "email": "a\u{0}" })),
            Reason::Nul
        );
    }

    #[test]
    fn the_seed_is_pythons_in() {
        let seed = |id: Value| parse(0, &json!({ "id": id })).unwrap().is_retail;
        assert!(seed(json!(4)));
        assert!(seed(json!(22)));
        assert!(seed(json!(4.0)));
        assert!(!seed(json!(5)));
        assert!(!seed(json!(true)));
        assert!(!seed(json!("4")));
        assert!(!seed(Value::Null));
    }

    #[test]
    fn a_batch_keeps_the_later_payload_in_id_order_and_skips_what_postgres_refuses() {
        let batch = batch(&[
            json!({ "id": 9, "name": "nine" }),
            json!({ "id": 3, "name": "first" }),
            json!({ "id": 3, "name": null, "full_name": null }),
            json!({ "id": 3, "name": "second" }),
        ])
        .unwrap();
        let rows: Vec<(i32, &str)> = batch
            .rows
            .iter()
            .map(|row| (row.id, row.name.as_str()))
            .collect();
        assert_eq!(rows, [(3, "second"), (9, "nine")]);
        assert_eq!(batch.skipped.len(), 1);
        assert_eq!(batch.skipped[0].index, 2);
    }

    #[test]
    fn a_payload_that_is_not_an_object_stops_the_batch_and_so_does_every_row_skipped() {
        let refused = batch(&[json!({ "id": 1, "name": "x" }), json!("text")]).unwrap_err();
        assert!(matches!(
            refused,
            Refused::Payload(Refusal {
                index: 1,
                field: Field::Payload,
                ..
            })
        ));
        // A null name alone is `Unknown`, and kept: only a null `full_name`
        // beside it is refused.
        let kept = batch(&[json!({ "id": 2, "name": null })]).unwrap();
        assert_eq!(kept.rows[0].name, UNKNOWN_NAME);
        let refused =
            batch(&[json!({ "id": "1" }), json!({ "id": 2, "full_name": null })]).unwrap_err();
        assert!(matches!(refused, Refused::EveryRow(ref skipped) if skipped.len() == 2));
        assert_eq!(
            batch(&[]).unwrap(),
            Batch {
                rows: vec![],
                skipped: vec![]
            }
        );
    }

    #[test]
    fn the_statements_name_the_tables_they_are_given() {
        let upsert = upsert_sql(SHADOW_TABLE);
        assert!(upsert.starts_with("INSERT INTO bronze.managers_rust ("));
        assert!(
            !upsert.contains("is_retail = EXCLUDED"),
            "the seed is never updated"
        );
        let baseline = baseline_sql(SHADOW_TABLE, SHADOW_CLASSIFICATIONS);
        assert_eq!(baseline.matches(SHADOW_CLASSIFICATIONS).count(), 2);
        assert_eq!(baseline.matches(SHADOW_TABLE).count(), 1);
        assert!(!baseline.contains("bronze.managers m"), "the live table");
    }
}
