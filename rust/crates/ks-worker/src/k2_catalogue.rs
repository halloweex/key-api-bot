//! К2 step 4 for chain 6: the transaction the two catalogue landings share
//! when the worker writes them live ([`crate::landing::categories`],
//! [`crate::landing::products`]), as `core.pg_catalogue_write` writes them.
//!
//! PYTHON'S TRANSACTION, STATEMENT FOR STATEMENT
//!
//! The statement timeout; the claim of the chain's owner rows, which the
//! worker checks instead ([`crate::k2_live::owned`]); the chain's record of
//! its own write instants, created if absent and locked before any row; the
//! watermark's `last_ok_at` as the write finds it; the rows; the watermark on
//! the live table; the record rewritten. One transaction, so every row the
//! write carries, the watermark and the record's newest stamp are one
//! `now()`, which is what tells a product KeyCRM retired from one that was
//! lost (the module docs of `core/pg_catalogue_write.py`).
//!
//! THE RECORD, THROUGH TWO FUNCTIONS
//!
//! The record is a row of `meta.chain_watermarks`, `writes:<table>`, and the
//! worker may write no row of that table: an `executor:` switch is a
//! person's. Revision 0044 carries Python's three record statements in two
//! SECURITY DEFINER functions that accept a catalogue table and nothing else
//! — [`RECORD_OPEN_SQL`] creates and locks the record and returns it,
//! [`RECORD_CLOSE_SQL`] rewrites it — and grants the worker EXECUTE on them
//! alone. They run in this transaction, so the lock and the rewrite are the
//! write's. `tests/unit/test_k2_catalogue_live_revision.py` holds their
//! statements to Python's.
//!
//! A record nobody can read stops the write, as Python's `parse_record`
//! stops it, before a row is written: the batch is refused for Python, which
//! raises `WriteRecordUnreadable` on it.

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ks_core::pg::{PgError, within};
use ks_core::watermark;
use serde_json::Value;
use sqlx::{Postgres, Transaction};

use crate::k2_live::{self, Reason, refusal};

/// `core.pg_catalogue_write.CHAIN_TABLES`, in its order: the tables whose
/// owner rows Python's write claims (`chain_latch.claim`) and the worker
/// checks.
pub const OWNED: [&str; 2] = ["bronze.products", "bronze.categories"];
/// `upsert_products`' and `upsert_categories`' first statement
/// (`STATEMENT_TIMEOUT`).
pub const STATEMENT_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout = '30s'";
/// `_RECORD_CREATE_SQL` and `_RECORD_LOCK_SQL`, in revision 0044's function:
/// the record of `$1`'s writes, created empty if absent, locked, returned.
pub const RECORD_OPEN_SQL: &str = "SELECT meta.k2_catalogue_record_open($1)";
/// `_PREVIOUS_OK_SQL`: the full write before this one.
pub const PREVIOUS_OK_SQL: &str = "SELECT last_ok_at FROM meta.mirror_state WHERE table_name = $1";
/// `_RECORD_WRITE_SQL`, in revision 0044's function: `$1`'s record
/// rewritten, `$2` the stamps it held, `$3` the full write before this one.
pub const RECORD_CLOSE_SQL: &str = "SELECT meta.k2_catalogue_record_close($1, $2, $3)";
/// `WriteRecordUnreadable`, as a refusal names it.
pub const UNREADABLE: &str = "WriteRecordUnreadable";

/// `core.pg_catalogue_write.WriteRecord`: the instants, in microseconds since
/// the epoch, of every chain write some row still carries, and `last_ok_at`
/// as the last write found it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteRecord {
    pub stamps: BTreeSet<i64>,
    pub previous: Option<i64>,
}

/// `core.pg_catalogue_write.parse_record`, its texts included: `{"stamps":
/// [int, ...], "previous": int | null}`, a boolean no integer, or why not.
/// `None` is a record that is not there, which Python's `json.loads` refuses
/// as a `TypeError`.
///
/// What Python's `json` reads and serde_json does not — `NaN`, `Infinity`,
/// `-0` as an integer, an integer past i64 — is refused here as not JSON or
/// not an integer, where Python reads it and then refuses it, or fails on it
/// as a `bigint`. Every one is a refusal on both sides, never a different
/// record; the chain's own statement writes none of them.
pub fn parse_record(value: Option<&str>) -> Result<WriteRecord, String> {
    let Some(value) = value else {
        return Err("not JSON (TypeError)".to_owned());
    };
    let document: Value =
        serde_json::from_str(value).map_err(|_| "not JSON (JSONDecodeError)".to_owned())?;
    let Value::Object(fields) = document else {
        return Err("not an object".to_owned());
    };
    let stamps = match fields.get("stamps") {
        Some(Value::Array(items)) => items.iter().map(whole).collect::<Option<BTreeSet<_>>>(),
        _ => None,
    }
    .ok_or_else(|| "'stamps' is not a list of integers".to_owned())?;
    let previous = match fields.get("previous") {
        None | Some(Value::Null) => None,
        Some(value) => Some(whole(value).ok_or_else(|| "'previous' is not an integer".to_owned())?),
    };
    Ok(WriteRecord { stamps, previous })
}

/// An integer as Python's `isinstance(x, int) and not isinstance(x, bool)`
/// takes one, inside a `bigint`.
fn whole(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        _ => None,
    }
}

/// What the write found before it wrote: the record, locked, and the
/// watermark's `last_ok_at`.
#[derive(Clone, Debug)]
pub struct Opened {
    pub record: WriteRecord,
    pub previous_ok_at: Option<DateTime<Utc>>,
}

fn failed(error: PgError) -> Value {
    refusal(Reason::Write, error.to_string())
}

/// The write's first statements, on its transaction: the statement timeout,
/// the owner rows checked, the record created, locked and read, the
/// watermark before the write. A refusal leaves the transaction to be rolled
/// back, nothing written.
pub async fn open(
    tx: &mut Transaction<'_, Postgres>,
    timeout: Duration,
    table: &str,
) -> Result<Opened, Value> {
    within(
        timeout,
        sqlx::query(STATEMENT_TIMEOUT_SQL).execute(&mut **tx),
    )
    .await
    .map_err(failed)?;
    k2_live::owned(tx, timeout, &OWNED).await?;
    let stored: Option<String> = within(
        timeout,
        sqlx::query_scalar(RECORD_OPEN_SQL)
            .bind(table)
            .fetch_one(&mut **tx),
    )
    .await
    .map_err(failed)?;
    let record = parse_record(stored.as_deref())
        .map_err(|why| refusal(Reason::Write, format!("{UNREADABLE}: {why}")))?;
    let previous_ok_at: Option<DateTime<Utc>> = within(
        timeout,
        sqlx::query_scalar::<_, Option<DateTime<Utc>>>(PREVIOUS_OK_SQL)
            .bind(table)
            .fetch_optional(&mut **tx),
    )
    .await
    .map_err(failed)?
    .flatten();
    Ok(Opened {
        record,
        previous_ok_at,
    })
}

/// The write's last statements, after its rows: the watermark on `table`,
/// `rows` the distinct rows written, then the record rewritten.
pub async fn close(
    tx: &mut Transaction<'_, Postgres>,
    timeout: Duration,
    table: &str,
    rows: usize,
    opened: &Opened,
) -> Result<(), Value> {
    let written = i64::try_from(rows).unwrap_or(i64::MAX);
    within(
        timeout,
        sqlx::query(watermark::MARK_OK_SQL)
            .bind(table)
            .bind(written)
            .execute(&mut **tx),
    )
    .await
    .map_err(failed)?;
    // Sorted, as Python's `sorted(record.stamps)`: a set's order.
    let stamps: Vec<i64> = opened.record.stamps.iter().copied().collect();
    within(
        timeout,
        sqlx::query(RECORD_CLOSE_SQL)
            .bind(table)
            .bind(&stamps)
            .bind(opened.previous_ok_at)
            .execute(&mut **tx),
    )
    .await
    .map_err(failed)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Result<WriteRecord, String> {
        parse_record(Some(text))
    }

    #[test]
    fn a_record_is_read_as_python_reads_it() {
        assert_eq!(
            read(r#"{"stamps": [], "previous": null}"#),
            Ok(WriteRecord::default())
        );
        assert_eq!(
            read(r#"{"stamps": [3, 1, 3], "previous": 2}"#),
            Ok(WriteRecord {
                stamps: BTreeSet::from([1, 3]),
                previous: Some(2)
            })
        );
        // `doc.get("previous")` of a record without it is None.
        assert_eq!(read(r#"{"stamps": [5]}"#).unwrap().previous, None);
        assert_eq!(
            read(r#"{"stamps": [-1], "previous": -2}"#),
            Ok(WriteRecord {
                stamps: BTreeSet::from([-1]),
                previous: Some(-2)
            })
        );
    }

    #[test]
    fn what_python_refuses_is_refused_with_its_words() {
        assert_eq!(parse_record(None), Err("not JSON (TypeError)".to_owned()));
        assert_eq!(read("nope"), Err("not JSON (JSONDecodeError)".to_owned()));
        assert_eq!(read("[1]"), Err("not an object".to_owned()));
        let stamps = Err("'stamps' is not a list of integers".to_owned());
        assert_eq!(read(r#"{"previous": 1}"#), stamps);
        assert_eq!(read(r#"{"stamps": [true]}"#), stamps);
        assert_eq!(read(r#"{"stamps": [1.5]}"#), stamps);
        assert_eq!(read(r#"{"stamps": ["1"]}"#), stamps);
        assert_eq!(read(r#"{"stamps": {"a": 1}}"#), stamps);
        let previous = Err("'previous' is not an integer".to_owned());
        assert_eq!(read(r#"{"stamps": [], "previous": false}"#), previous);
        assert_eq!(read(r#"{"stamps": [], "previous": 1.0}"#), previous);
        assert_eq!(read(r#"{"stamps": [], "previous": "1"}"#), previous);
    }

    #[test]
    fn the_owner_rows_are_the_chains_two_tables_in_its_order() {
        assert_eq!(
            OWNED,
            [
                crate::landing::products::LIVE_TABLE,
                crate::landing::categories::LIVE_TABLE
            ]
        );
    }

    #[test]
    fn the_record_is_reached_only_through_the_revisions_functions() {
        for statement in [RECORD_OPEN_SQL, RECORD_CLOSE_SQL] {
            assert!(statement.starts_with("SELECT meta.k2_catalogue_record_"));
            assert!(!statement.contains("chain_watermarks"));
        }
    }
}
