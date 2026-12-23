//! `meta.mirror_state`, the per-table watermark.
//!
//! The separate-transaction variant: the ClickHouse write a stamp reports on
//! has already happened in another store, so there is no data transaction to
//! share it with. A success resets `failures_since_ok` and clears
//! `last_error`; a failure counts and keeps the last success, so a row whose
//! two timestamps part says how long its table has been behind.
//!
//! The two writes are the texts Python ran until К1's last step, byte for
//! byte; `contract/ch_sync.json` holds them.

use std::time::Duration;

use sqlx::PgPool;

use crate::pg::{PgError, within};

/// A success's statement.
pub const MARK_OK_SQL: &str = "
            INSERT INTO meta.mirror_state
                   (table_name, last_attempted_at, last_ok_at,
                    failures_since_ok, last_error, last_rows)
            VALUES ($1, now(), now(), 0, NULL, $2)
            ON CONFLICT (table_name) DO UPDATE SET
                last_attempted_at = now(), last_ok_at = now(),
                failures_since_ok = 0, last_error = NULL,
                last_rows = EXCLUDED.last_rows
            ";

/// A failure's: `pg_landing.RECORD_FAILURE_SQL`'s text, at another
/// indentation.
pub const MARK_FAILED_SQL: &str = "
                INSERT INTO meta.mirror_state
                       (table_name, last_attempted_at, failures_since_ok, last_error)
                VALUES ($1, now(), 1, $2)
                ON CONFLICT (table_name) DO UPDATE SET
                    last_attempted_at = now(),
                    failures_since_ok = meta.mirror_state.failures_since_ok + 1,
                    last_error = EXCLUDED.last_error
                ";

/// Seconds since a row's last success, by the clock that stamped it. No row
/// for a table never written, nor for a stamp that is no time (`infinity`).
pub const SINCE_OK_SQL: &str = "SELECT extract(epoch FROM now() - last_ok_at)::float8 \
     FROM meta.mirror_state WHERE table_name = $1 AND isfinite(last_ok_at)";

/// How much of an error is kept: Python's `error[:2000]`, in characters.
pub const ERROR_CHARS: usize = 2000;

/// How long ago `state_row`'s last success was, in seconds, or None when none
/// is recorded.
pub async fn since_ok(
    pool: &PgPool,
    timeout: Duration,
    state_row: &str,
) -> Result<Option<f64>, PgError> {
    within(
        timeout,
        sqlx::query_scalar(SINCE_OK_SQL)
            .bind(state_row)
            .fetch_optional(pool),
    )
    .await
}

/// A success: `rows` shipped to `state_row`'s table.
pub async fn mark_ok(
    pool: &PgPool,
    timeout: Duration,
    state_row: &str,
    rows: i64,
) -> Result<(), PgError> {
    within(
        timeout,
        sqlx::query(MARK_OK_SQL)
            .bind(state_row)
            .bind(rows)
            .execute(pool),
    )
    .await
    .map(|_| ())
}

/// A failure, best effort: `pg_landing._record_failure`'s reasoning. The case
/// that misleads is ClickHouse failing while Postgres is fine, and without
/// this the row would keep its last success and read as healthy. If
/// Postgres is what failed, the stamp fails too, and that is logged.
pub async fn mark_failed(pool: &PgPool, timeout: Duration, state_row: &str, error: &str) {
    let kept: String = error.chars().take(ERROR_CHARS).collect();
    let stamped = within(
        timeout,
        sqlx::query(MARK_FAILED_SQL)
            .bind(state_row)
            .bind(kept)
            .execute(pool),
    )
    .await;
    if let Err(stamp_error) = stamped {
        tracing::warn!(
            state_row,
            "could not record the failure either: {stamp_error}"
        );
    }
}
