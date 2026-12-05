//! К2 step 4, the live write (the plan, revision 4). A Python writer whose
//! landing's switch, `executor:k2:<landing>` in `meta.chain_watermarks`, says
//! `rust` journals its batch `live` and waits for the answer this module
//! stamps on the row (`core.k2_executor`).
//!
//! One connection LISTENs on [`CHANNEL`]; on every notification, and on a
//! sweep every [`SWEEP`] for one that was missed, the worker claims the oldest
//! live row that is unanswered, unclaimed and younger than [`FRESH_S`] — one
//! conditional UPDATE of `claimed_at`, the same row Python's take-back
//! updates, so exactly one of the two wins — writes the batch live and stamps
//! the answer on the row. The batch's own transactions are the landing's, as
//! Python's writer has them, on the loop's second connection: the worker's
//! login has four, and the hourly copy and the shadow's replay keep two.
//!
//! A row past [`FRESH_S`] is Python's again: Python takes it back at its
//! `WAIT_S`, equal to [`FRESH_S`], and writes it itself, so a late worker never
//! writes an old batch over a newer one. A claimed row is the worker's: Python
//! waits for its answer, and raises if none comes. If the worker stops after
//! its write and before its stamp, the tick fails and the next one hands the
//! batch over again, which every К2 write takes as a batch already written.
//!
//! The worker writes only what it can write as Python would, and says
//! [`REFUSED`] — before writing anything, or after rolling back what it began
//! — with a [`Reason`] otherwise: the switch does not say `rust`, the
//! database is not at the revision this build was proven against, a payload
//! is missing, the landing is not written live yet, or the write failed.
//! Python writes those batches itself.

use std::time::Duration;

use ks_core::pg::within;
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgListener, PgPoolOptions};
use sqlx::{Acquire, PgConnection, PgPool, Postgres, Row, Transaction};

use crate::k2_replay::{batch_text, landing_of};

/// Python's `core.k2_executor.CHANNEL`.
pub const CHANNEL: &str = "k2_live";
/// Python's `core.k2_executor.WAIT_S`.
pub const FRESH_S: f64 = 30.0;
/// A notification missed while the listener reconnects is found by this.
pub const SWEEP: Duration = Duration::from_secs(5);
/// Python's `core.k2_executor.switch_key`, before the landing.
pub const SWITCH_PREFIX: &str = "executor:k2:";
/// Python's `core.k2_executor.REFUSED`: the key of an answer Python writes
/// the batch after.
pub const REFUSED: &str = "refused";

const CLAIM_SQL: &str = "UPDATE meta.k2_journal SET claimed_at = now() WHERE id = ( \
     SELECT id FROM meta.k2_journal WHERE live AND replayed_at IS NULL \
       AND claimed_at IS NULL AND journalled_at > now() - make_interval(secs => $1) \
     ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) \
     RETURNING id, landing, force_update, skip_products";

const REVISION_SQL: &str = "SELECT version_num FROM meta.alembic_version LIMIT 1";

/// The access contract this build embeds; its `required_revision` is
/// `core.pg.REQUIRED_REVISION` when it was regenerated
/// (`tests/rust_access_contract.py`).
const ACCESS_CONTRACT: &str = include_str!("../../../contract/access.json");

const BODIES_SQL: &str = "SELECT cardinality(j.payloads)::bigint AS listed, \
     (SELECT count(*) FROM unnest(j.payloads) AS h(sha256) \
        JOIN meta.k2_payloads p ON p.sha256 = h.sha256) AS found, \
     (SELECT string_agg(p.body, ',' ORDER BY h.ord) \
        FROM unnest(j.payloads) WITH ORDINALITY AS h(sha256, ord) \
        JOIN meta.k2_payloads p ON p.sha256 = h.sha256) AS bodies \
     FROM meta.k2_journal j WHERE j.id = $1";

const SWITCH_SQL: &str = "SELECT value FROM meta.chain_watermarks WHERE key = $1";

const STAMP_SQL: &str = "UPDATE meta.k2_journal SET replayed_at = now(), answer = $2::jsonb \
     WHERE id = $1";

/// The switch's row for a landing, as Python names it.
pub fn switch_key(command: &str) -> String {
    format!("{SWITCH_PREFIX}{command}")
}

/// Why a batch is Python's to write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// The landing's switch does not say `rust`.
    Switch,
    /// The database is not at the revision this build was proven against.
    Revision,
    /// A payload the batch names is not in `meta.k2_payloads`.
    Payloads,
    /// The worker does not write this landing live yet.
    Unported,
    /// The chain's owner rows are not in `meta.chain_watermarks`: Python's
    /// write claims them, and writes the chain's marker file, which the
    /// worker cannot reach.
    Owner,
    /// A payload this port does not read, or a write that failed and was
    /// rolled back.
    Write,
}

impl Reason {
    pub fn key(self) -> &'static str {
        match self {
            Reason::Switch => "switch",
            Reason::Revision => "revision",
            Reason::Payloads => "payloads",
            Reason::Unported => "unported",
            Reason::Owner => "owner",
            Reason::Write => "write",
        }
    }
}

/// An answer Python writes the batch after.
pub fn refusal(reason: Reason, why: impl Into<String>) -> Value {
    json!({ REFUSED: why.into(), "reason": reason.key() })
}

const OWNED_SQL: &str = "SELECT count(*) FROM meta.chain_watermarks WHERE key = ANY($1)";

/// Where Python's write claims its chain's owner rows (`chain_latch.claim`,
/// first in its transaction), the worker checks they stand: a claim of rows
/// that stand writes nothing, and the worker may write no
/// `meta.chain_watermarks` row (an `executor:` switch is a person's). A batch
/// without them is [`Reason::Owner`], for Python to write and claim.
pub async fn owned(
    conn: &mut PgConnection,
    timeout: Duration,
    tables: &[&str],
) -> Result<(), Value> {
    let keys: Vec<String> = tables
        .iter()
        .map(|table| format!("owner:{table}"))
        .collect();
    let found: i64 = within(
        timeout,
        sqlx::query_scalar(OWNED_SQL)
            .bind(&keys)
            .fetch_one(&mut *conn),
    )
    .await
    .map_err(|error| refusal(Reason::Write, error.to_string()))?;
    if usize::try_from(found).ok() == Some(keys.len()) {
        Ok(())
    } else {
        Err(refusal(
            Reason::Owner,
            format!(
                "{} of the owner rows {} are in meta.chain_watermarks",
                found,
                keys.join(", ")
            ),
        ))
    }
}

/// `pg_derivation.SIGNAL_TABLE`, and the layer every К2 writer marks.
pub const SIGNAL_TABLE: &str = "meta.derivation_signal";
pub const SIGNAL_LAYER: &str = "warehouse";
/// `pg_derivation.MARK_LOCK_TIMEOUT`.
const MARK_LOCK_TIMEOUT: &str = "1s";
/// `pg_derivation._MARK`, its text as Python sends it.
const MARK_SQL: &str = "
    UPDATE meta.derivation_signal
       SET requested = requested + 1, requested_at = now()
     WHERE layer = $1
";

/// `pg_derivation.mark`, last in a live write's transaction, in its order:
/// a savepoint, a lock timeout of 1 s for it, the warehouse's counter, the
/// previous timeout back. A failure rolls the savepoint back and the write
/// goes on, as Python's never raises; why it was dropped comes back, for the
/// caller to record on the signal's state row once its transaction is done
/// (Python records it at once, on a second connection, which the live loop
/// does not have to spare).
pub async fn mark(tx: &mut Transaction<'_, Postgres>) -> Result<(), String> {
    let raised = async {
        let mut savepoint = (&mut **tx).begin().await?;
        let previous: String = sqlx::query_scalar("SELECT current_setting('lock_timeout')")
            .fetch_one(&mut *savepoint)
            .await?;
        sqlx::query("SELECT set_config('lock_timeout', $1, true)")
            .bind(MARK_LOCK_TIMEOUT)
            .execute(&mut *savepoint)
            .await?;
        let raised = sqlx::query(MARK_SQL)
            .bind(SIGNAL_LAYER)
            .execute(&mut *savepoint)
            .await?
            .rows_affected();
        sqlx::query("SELECT set_config('lock_timeout', $1, true)")
            .bind(&previous)
            .execute(&mut *savepoint)
            .await?;
        savepoint.commit().await?;
        Ok::<u64, sqlx::Error>(raised)
    }
    .await;
    match raised {
        Ok(0) => Err(format!(
            "LookupError: {SIGNAL_TABLE} has no row for layer '{SIGNAL_LAYER}'"
        )),
        Ok(_) => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}

/// A mark `mark` dropped, recorded as Python's `_record_failure` records it.
pub async fn mark_dropped(pool: &PgPool, timeout: Duration, why: &str) {
    tracing::error!("derivation mark dropped for {SIGNAL_LAYER}: {why}");
    ks_core::watermark::mark_failed(pool, timeout, SIGNAL_TABLE, why).await;
}

/// The revision this build was proven against.
pub fn required_revision() -> Option<String> {
    let contract: Value = serde_json::from_str(ACCESS_CONTRACT).ok()?;
    contract
        .get("required_revision")?
        .as_str()
        .map(str::to_owned)
}

/// Claim the oldest fresh live batch, write it and stamp its answer: its id
/// and answer, or None when no live batch waits.
pub async fn take_one(
    pool: &PgPool,
    timeout: Duration,
) -> Result<Option<(i64, Value)>, sqlx::Error> {
    let Some(row) = sqlx::query(CLAIM_SQL)
        .bind(FRESH_S)
        .fetch_optional(pool)
        .await?
    else {
        return Ok(None);
    };
    let id: i64 = row.try_get("id")?;
    let command: String = row.try_get("landing")?;
    let force_update: bool = row.try_get("force_update")?;
    let skip_products: bool = row.try_get("skip_products")?;
    let answer = answer(pool, timeout, id, &command, force_update, skip_products).await?;
    sqlx::query(STAMP_SQL)
        .bind(id)
        .bind(answer.to_string())
        .execute(pool)
        .await?;
    Ok(Some((id, answer)))
}

async fn answer(
    pool: &PgPool,
    timeout: Duration,
    id: i64,
    command: &str,
    force_update: bool,
    skip_products: bool,
) -> Result<Value, sqlx::Error> {
    let Some(landing) = landing_of(command, force_update, skip_products) else {
        return Ok(refusal(
            Reason::Unported,
            format!("not a К2 landing: {command}"),
        ));
    };
    let switch: Option<String> = sqlx::query_scalar(SWITCH_SQL)
        .bind(switch_key(command))
        .fetch_optional(pool)
        .await?;
    if switch.as_deref() != Some("rust") {
        return Ok(refusal(
            Reason::Switch,
            format!("{} does not say rust", switch_key(command)),
        ));
    }
    let revision: Option<String> = sqlx::query_scalar(REVISION_SQL)
        .fetch_optional(pool)
        .await?;
    let built_for = required_revision();
    if revision.is_none() || revision != built_for {
        return Ok(refusal(
            Reason::Revision,
            format!(
                "the database is at {}, this worker was built for {}",
                revision.as_deref().unwrap_or("no revision"),
                built_for.as_deref().unwrap_or("no revision")
            ),
        ));
    }
    let bodies = sqlx::query(BODIES_SQL).bind(id).fetch_one(pool).await?;
    let listed: i64 = bodies.try_get("listed")?;
    let found: i64 = bodies.try_get("found")?;
    if found != listed {
        return Ok(refusal(
            Reason::Payloads,
            format!(
                "{} of the batch's {listed} payloads are not in meta.k2_payloads",
                listed - found
            ),
        ));
    }
    let text: Option<String> = bodies.try_get("bodies")?;
    Ok(landing
        .ship_live_text(pool, timeout, batch_text(text.as_deref()).as_bytes())
        .await)
}

/// Every live batch that waits, oldest first.
async fn drain(pool: &PgPool, timeout: Duration) {
    loop {
        match take_one(pool, timeout).await {
            Ok(Some((id, answer))) if answer.get(REFUSED).is_some() => {
                tracing::warn!("К2 live: batch {id} refused, Python writes it: {answer}")
            }
            Ok(Some((id, answer))) => tracing::info!("К2 live: batch {id}: {answer}"),
            Ok(None) => return,
            Err(e) => {
                tracing::error!("К2 live: a batch could not be taken: {e}");
                return;
            }
        }
    }
}

/// The live loop's own connections — the listener's and the work's — beside
/// the two of the hourly copy and the shadow's replay (`KS_PG_POOL_MAX` in
/// docker-compose.yml): the worker's login has four
/// (`deploy/rust/ks_rust_worker.sql`).
pub const CONNECTIONS: u32 = 2;

/// The live loop: listen, and take what waits on every notification and
/// every [`SWEEP`]. Never returns; a lost listener is reconnected.
pub async fn serve(options: PgConnectOptions, timeout: Duration) {
    let pool = PgPoolOptions::new()
        .max_connections(CONNECTIONS)
        .acquire_timeout(timeout)
        .connect_lazy_with(options);
    let mut sweep = tokio::time::interval(SWEEP);
    sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(listener) => listener,
            Err(e) => {
                tracing::warn!("К2 live: cannot listen ({e}); retrying");
                tokio::time::sleep(SWEEP).await;
                continue;
            }
        };
        if let Err(e) = listener.listen(CHANNEL).await {
            tracing::warn!("К2 live: cannot listen on {CHANNEL} ({e}); retrying");
            tokio::time::sleep(SWEEP).await;
            continue;
        }
        loop {
            tokio::select! {
                note = listener.recv() => {
                    if let Err(e) = note {
                        tracing::warn!("К2 live: the listener dropped ({e}); reconnecting");
                        break;
                    }
                    drain(&pool, timeout).await;
                }
                _ = sweep.tick() => drain(&pool, timeout).await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_switch_is_pythons_key() {
        assert_eq!(switch_key("expense-types"), "executor:k2:expense-types");
        assert_eq!(switch_key("orders"), "executor:k2:orders");
    }

    #[test]
    fn a_refusal_is_the_key_python_reads_with_its_reason() {
        assert_eq!(
            refusal(Reason::Write, "no"),
            json!({ "refused": "no", "reason": "write" })
        );
    }

    #[test]
    fn only_a_fresh_unanswered_unclaimed_live_row_is_claimed_and_in_order() {
        assert!(CLAIM_SQL.starts_with("UPDATE meta.k2_journal SET claimed_at = now()"));
        assert!(CLAIM_SQL.contains("WHERE live AND replayed_at IS NULL"));
        assert!(CLAIM_SQL.contains("AND claimed_at IS NULL"));
        assert!(CLAIM_SQL.contains("journalled_at > now() - make_interval(secs => $1)"));
        assert!(CLAIM_SQL.contains("ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"));
    }

    #[test]
    fn the_build_knows_its_revision() {
        assert!(required_revision().is_some_and(|r| r.starts_with("00")));
    }

    // The loop fits the login's four connections beside the main pool's two.
    const _: () = assert!(CONNECTIONS + 2 <= 4);
}
