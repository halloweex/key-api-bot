//! К2 step 4, the live write (the plan, revision 4). A Python writer whose
//! landing's switch, `executor:k2:<landing>` in `meta.chain_watermarks`, says
//! `rust` journals its batch `live` and waits for the answer this module
//! stamps on the row (`core.k2_executor`).
//!
//! Every [`POLL`] the worker claims the oldest live row that is unanswered
//! and unclaimed — one conditional UPDATE of `claimed_at`, the same row
//! Python's take-back updates, so exactly one of the two wins — writes the
//! batch live and stamps the answer on the row, merged into what the row
//! already carries. The batch's own transactions are the landing's, as
//! Python's writer has them. The loop opens no connection of its own: it
//! takes the worker's pool, the one the hourly copy and the derivation's
//! shadow take (see [`serve`]).
//!
//! WHICH ROWS (К2 step 5b)
//!
//! A row Python left with the worker carries [`WAITS`] in its `answer`, and is
//! claimed at any age: no Python reserve writes it, and Python journals no
//! other batch of its landing while it waits, so writing it late writes
//! nothing over a newer one. Python marks it `left` when it stops waiting;
//! the stamp keeps both marks, which is how Python finds the answer later. A
//! row without [`WAITS`] is one from before step 5b, whose Python wrote it
//! itself at its `WAIT_S`, equal to [`FRESH_S`]: it is claimed only while it
//! is younger than that, so a late worker never writes it. A claimed row is
//! the worker's: Python waits for its answer.
//!
//! A CLAIM ITS PREDECESSOR LEFT (К2 step 5b)
//!
//! One worker runs. A row carrying [`WAITS`] that is still unanswered and was
//! claimed before this process's loop first reached the database — `started`,
//! the server's `now()`, read before its first claim — was claimed by a
//! worker that is gone: a deploy or a crash between its claim and its stamp.
//! It is claimed again, oldest first in the same one statement
//! ([`CLAIM_SQL`]), and written: every К2 write takes a batch already written
//! as written. Python journals no second batch of a landing while one waits,
//! so the order of each landing's batches holds. A claim of this process's
//! own is never taken again. Nor is a row without [`WAITS`]: Python takes
//! such a batch back or fails its step, and writes the next.
//!
//! It cannot race Python standing a batch aside when the switch is set back
//! to python (`core.k2_executor._STAND_ASIDE`, a claim over `CLAIM_WAIT_S`
//! old, or none): both are one UPDATE of the row, under its row lock. The
//! claim's `FOR UPDATE SKIP LOCKED` passes over a row Python is stamping,
//! which is then answered; Python's statement, waiting on a row being
//! claimed, reads it again and finds a claim seconds old, which it leaves.
//! A batch claimed again then meets the switch as every claim does: set
//! back, it is refused `switch` and Python writes.
//!
//! A STOP (К2 step 5b)
//!
//! On SIGTERM or ctrl-c the loop claims no more batches and finishes the one
//! in flight; the process waits [`STOP_GRACE`] for it, under the ten seconds
//! Docker gives a container's stop before SIGKILL (docker-compose.yml sets no
//! other). A batch that outlives it keeps its claim, and the next worker
//! claims it again.
//!
//! The worker writes only what it can write as Python would, and says
//! [`REFUSED`] — before writing anything, or after rolling back what it began
//! — with a [`Reason`] otherwise: the switch does not say `rust`, a payload
//! is missing, the batch names no landing this build writes live, the chain's
//! owner rows do not stand, or the write failed for good. A refusal is
//! written by nobody, and its data fetched again by the landing's next sync.
//! A write of several
//! transactions — chain 4's portions — may have committed some before it
//! refuses, as Python's own would have.
//!
//! WHAT IS NEVER A REFUSAL (К2 step 5a)
//!
//! Step 5b takes Python's write of a refused batch away, so nothing passing
//! may cost one:
//!
//! - **A database at another revision is waited out.** While
//!   `meta.alembic_version` is not the revision this build was proven
//!   against, no live batch is claimed ([`revision_matches`]), and the wait
//!   is said at WARN once a minute at most. Python takes an unclaimed batch
//!   back after its `WAIT_S`, as it always has.
//! - **A failure that passes is written again.** A write that fails on the
//!   connection, the pool, a serialization failure or a deadlock, a lock or
//!   a statement given up, or a server shutting down ([`transient`]) is
//!   rolled back and the batch written again from the start, after
//!   [`BACKOFF`], for as long as [`RETRY_BUDGET`] allows: each retry said at
//!   WARN. So is a read of the batch after its claim, and the stamp of its
//!   answer. Every К2 write takes a batch already written as written: a
//!   retry after a portion committed writes the same rows. Only a failure
//!   that does not pass, or one that outlasts the budget, is a refusal.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use ks_core::pg::{PgError, within};
use serde_json::{Value, json};
use sqlx::{Acquire, PgConnection, PgPool, Postgres, Row, Transaction};

use crate::landing::Landing;

/// Python's `core.k2_executor.WAIT_S`.
pub const FRESH_S: f64 = 30.0;
/// How often the live loop looks for a batch handed over: Python waits
/// [`FRESH_S`] for the claim, so a look a second costs a batch at most a
/// second of it.
pub const POLL: Duration = Duration::from_secs(1);
/// Python's `core.k2_executor.switch_key`, before the landing.
pub const SWITCH_PREFIX: &str = "executor:k2:";
/// Python's `core.k2_executor.REFUSED`: the key of an answer Python writes
/// the batch after.
pub const REFUSED: &str = "refused";
/// Python's `core.k2_executor.CLAIM_WAIT_S`: how long Python waits for the
/// answer to a batch the worker claimed, after its own `WAIT_S`.
pub const CLAIM_WAIT_S: f64 = 120.0;
/// How long after its claim a batch is still written again after a failure
/// that passes: well inside [`CLAIM_WAIT_S`], so the last attempt has the
/// rest of Python's wait to finish in.
pub const RETRY_BUDGET: Duration = Duration::from_secs(45);
/// How long a stop waits for the batch in flight: under the ten seconds
/// Docker gives a container's stop before SIGKILL.
pub const STOP_GRACE: Duration = Duration::from_secs(8);
/// The wait before each retry, the last one repeated.
pub const BACKOFF: [Duration; 6] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(8),
];
/// How often a revision the worker waits out is said.
pub const REVISION_WARN_EVERY: Duration = Duration::from_secs(60);
/// The key a write refusal carries while its cause may pass: the live loop
/// writes the batch again, and takes the key out of any answer it stamps.
const TRANSIENT: &str = "transient";
/// SQLSTATEs of a failure another session or the server's state caused, not
/// the batch: a serialization failure, a deadlock, a lock not available, a
/// statement cancelled (the login's own timeouts), the server shutting down
/// or not yet accepting, too many connections. Class 08, the connection, is
/// matched by its prefix.
pub const TRANSIENT_SQLSTATES: [&str; 8] = [
    "40001", "40P01", "55P03", "57014", "57P01", "57P02", "57P03", "53300",
];

/// Python's `core.k2_executor.WAITS`: the key of a row's `answer` that says
/// Python left the batch with the worker, which claims it at any age.
pub const WAITS: &str = "waits";

/// The oldest live row the worker may claim, claimed: unanswered, and either
/// unclaimed — left with the worker, or younger than [`FRESH_S`] — or left
/// with it and claimed before `$2`, this loop's start, by a worker that is
/// gone. `was` is the claim it took over, if any.
const CLAIM_SQL: &str = "WITH c AS MATERIALIZED (SELECT id, claimed_at FROM meta.k2_journal \
     WHERE live AND replayed_at IS NULL \
       AND ((claimed_at IS NULL \
             AND (answer ? 'waits' OR journalled_at > now() - make_interval(secs => $1))) \
            OR (answer ? 'waits' AND claimed_at < $2)) \
     ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) \
     UPDATE meta.k2_journal j SET claimed_at = now() FROM c WHERE j.id = c.id \
     RETURNING j.id, j.landing, j.force_update, j.skip_products, c.claimed_at AS was";

/// The server's clock, which `claimed_at` is stamped by.
const NOW_SQL: &str = "SELECT now()";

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

/// The answer merged into the row's marks ([`WAITS`] and Python's `left`),
/// which the answer's own keys never name.
const STAMP_SQL: &str = "UPDATE meta.k2_journal SET replayed_at = now(), \
     answer = COALESCE(answer, '{}'::jsonb) || $2::jsonb WHERE id = $1";

/// The switch's row for a landing, as Python names it.
pub fn switch_key(command: &str) -> String {
    format!("{SWITCH_PREFIX}{command}")
}

/// Why a batch is Python's to write. A database at another revision is not
/// one any more: the worker does not claim while it lasts (step 5a).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// The landing's switch does not say `rust`.
    Switch,
    /// A payload the batch names is not in `meta.k2_payloads`.
    Payloads,
    /// The batch names no landing this build writes live: since chain 4's
    /// buyers every К2 landing is, so only a command that is not one.
    Unported,
    /// The chain's owner rows are not in `meta.chain_watermarks`: Python's
    /// write claims them, and writes the chain's marker file, which the
    /// worker cannot reach.
    Owner,
    /// A batch Python's write raises on too, or a write that failed for good
    /// or past [`RETRY_BUDGET`], its transaction rolled back. Chain 4's also
    /// names a write that could not be done as Python's: a gender classifier
    /// whose tables this build cannot use.
    Write,
}

impl Reason {
    pub fn key(self) -> &'static str {
        match self {
            Reason::Switch => "switch",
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

/// A SQLSTATE of class 22, a value one row carries: Python's writers retry
/// row by row, or order by order, on it (`asyncpg.DataError`), and so do
/// theirs here.
pub fn is_data_error(error: &PgError) -> bool {
    match error {
        PgError::Sql(sqlx::Error::Database(database)) => {
            database.code().is_some_and(|code| code.starts_with("22"))
        }
        _ => false,
    }
}

/// Whether a failure may pass: no answer in time, the connection or the
/// pool, or a SQLSTATE in [`TRANSIENT_SQLSTATES`] or class 08. Never a value
/// of the batch, a statement this port sends wrong, or a missing grant.
pub fn transient(error: &PgError) -> bool {
    match error {
        PgError::Timeout(_) => true,
        PgError::Config(_) => false,
        PgError::Sql(error) => transient_sql(error),
    }
}

/// [`transient`] for an error sqlx raised.
pub fn transient_sql(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut | sqlx::Error::WorkerCrashed => true,
        sqlx::Error::Database(database) => database.code().is_some_and(|code| {
            code.starts_with("08") || TRANSIENT_SQLSTATES.contains(&code.as_ref())
        }),
        _ => false,
    }
}

/// A write that failed, as an answer: a refusal, which the live loop writes
/// again while its cause may pass ([`transient`]).
pub fn write_failed(error: &PgError) -> Value {
    let mut answer = refusal(Reason::Write, error.to_string());
    if transient(error) {
        answer[TRANSIENT] = Value::Bool(true);
    }
    answer
}

/// Whether an answer is a refusal the live loop writes again.
pub fn is_transient(answer: &Value) -> bool {
    answer.get(TRANSIENT).and_then(Value::as_bool) == Some(true)
}

const OWNED_SQL: &str = "SELECT count(*) FROM meta.chain_watermarks WHERE key = ANY($1)";

/// Where Python's write claims its chain's owner rows (`chain_latch.claim`,
/// first in its transaction), the worker checks they stand: a claim of rows
/// that stand writes nothing, and the worker may write no
/// `meta.chain_watermarks` row (an `executor:` switch is a person's). A batch
/// without them is [`Reason::Owner`]: `job_executor.py set k2:<landing> rust`
/// claims them.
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
    .map_err(|error| write_failed(&error))?;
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
pub const MARK_SQL: &str = "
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

/// Why no live batch may be claimed now, or None: the database is at the
/// revision this build was proven against.
pub async fn revision_differs(pool: &PgPool) -> Result<Option<String>, sqlx::Error> {
    let revision: Option<String> = sqlx::query_scalar(REVISION_SQL)
        .fetch_optional(pool)
        .await?;
    let built_for = required_revision();
    if revision.is_some() && revision == built_for {
        return Ok(None);
    }
    Ok(Some(format!(
        "the database is at {}, this worker was built for {}",
        revision.as_deref().unwrap_or("no revision"),
        built_for.as_deref().unwrap_or("no revision")
    )))
}

/// The wait before retry `attempt` (from 0), or None when it would end past
/// `deadline`.
pub fn next_wait(deadline: Instant, attempt: usize) -> Option<Duration> {
    let wait = BACKOFF[attempt.min(BACKOFF.len() - 1)];
    (Instant::now() + wait < deadline).then_some(wait)
}

/// `call` until it succeeds, fails for good, or the next wait would end past
/// `deadline`; each retry said at WARN.
async fn retried<T, F, Fut>(
    deadline: Instant,
    id: i64,
    what: &str,
    mut call: F,
) -> Result<T, sqlx::Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, sqlx::Error>>,
{
    let mut attempt = 0;
    loop {
        match call().await {
            Err(error) if transient_sql(&error) => {
                let Some(wait) = next_wait(deadline, attempt) else {
                    return Err(error);
                };
                tracing::warn!(
                    "К2 live: batch {id}: {what} failed ({error}); again in {:.2} s (retry {})",
                    wait.as_secs_f64(),
                    attempt + 1
                );
                tokio::time::sleep(wait).await;
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// Claim the oldest fresh live batch, write it and stamp its answer: its id
/// and answer, or None when no live batch waits.
pub async fn take_one(
    pool: &PgPool,
    timeout: Duration,
    started: DateTime<Utc>,
) -> Result<Option<(i64, Value)>, sqlx::Error> {
    let Some(row) = sqlx::query(CLAIM_SQL)
        .bind(FRESH_S)
        .bind(started)
        .fetch_optional(pool)
        .await?
    else {
        return Ok(None);
    };
    let claimed = Instant::now();
    let id: i64 = row.try_get("id")?;
    let was: Option<DateTime<Utc>> = row.try_get("was")?;
    if let Some(was) = was {
        tracing::warn!(
            "К2 live: batch {id}, claimed at {was} by a worker that stopped before \
             answering, is claimed again"
        );
    }
    let command: String = row.try_get("landing")?;
    let force_update: bool = row.try_get("force_update")?;
    let skip_products: bool = row.try_get("skip_products")?;
    let answer = answer(
        pool,
        timeout,
        id,
        &command,
        force_update,
        skip_products,
        claimed,
    )
    .await;
    // Python waits its whole `CLAIM_WAIT_S` for this stamp.
    let patience = claimed + Duration::from_secs_f64(CLAIM_WAIT_S);
    retried(patience, id, "the stamp of its answer", || {
        sqlx::query(STAMP_SQL)
            .bind(id)
            .bind(answer.to_string())
            .execute(pool)
    })
    .await?;
    Ok(Some((id, answer)))
}

/// The batch as text: its payloads' texts as a JSON list.
fn batch_text(bodies: Option<&str>) -> String {
    format!("[{}]", bodies.unwrap_or(""))
}

/// What the batch's row says before the write: its payloads' texts, or the
/// answer that stands for the write.
enum Read {
    Text(String),
    Answer(Value),
}

async fn read(pool: &PgPool, id: i64, command: &str) -> Result<Read, sqlx::Error> {
    let switch: Option<String> = sqlx::query_scalar(SWITCH_SQL)
        .bind(switch_key(command))
        .fetch_optional(pool)
        .await?;
    if switch.as_deref() != Some("rust") {
        return Ok(Read::Answer(refusal(
            Reason::Switch,
            format!("{} does not say rust", switch_key(command)),
        )));
    }
    let bodies = sqlx::query(BODIES_SQL).bind(id).fetch_one(pool).await?;
    let listed: i64 = bodies.try_get("listed")?;
    let found: i64 = bodies.try_get("found")?;
    if found != listed {
        return Ok(Read::Answer(refusal(
            Reason::Payloads,
            format!(
                "{} of the batch's {listed} payloads are not in meta.k2_payloads",
                listed - found
            ),
        )));
    }
    let text: Option<String> = bodies.try_get("bodies")?;
    Ok(Read::Text(batch_text(text.as_deref())))
}

/// The answer to a claimed batch, never an error: a read or a write that
/// fails for good, or past [`RETRY_BUDGET`], is a refusal.
async fn answer(
    pool: &PgPool,
    timeout: Duration,
    id: i64,
    command: &str,
    force_update: bool,
    skip_products: bool,
    claimed: Instant,
) -> Value {
    let Some(landing) = Landing::of_row(command, force_update, skip_products) else {
        return refusal(Reason::Unported, format!("not a К2 landing: {command}"));
    };
    let deadline = claimed + RETRY_BUDGET;
    let text = match retried(deadline, id, "its read", || read(pool, id, command)).await {
        Ok(Read::Text(text)) => text,
        Ok(Read::Answer(answer)) => return answer,
        Err(error) => {
            return refusal(
                Reason::Write,
                format!("the batch could not be read: {error}"),
            );
        }
    };
    let mut attempt = 0;
    loop {
        let mut answer = landing.ship_live_text(pool, timeout, text.as_bytes()).await;
        if !is_transient(&answer) {
            return answer;
        }
        let why = answer.get(REFUSED).cloned().unwrap_or(Value::Null);
        let Some(wait) = next_wait(deadline, attempt) else {
            if let Some(fields) = answer.as_object_mut() {
                fields.remove(TRANSIENT);
                fields.insert(
                    REFUSED.to_owned(),
                    json!(format!(
                        "{} (failing still after {} attempts in {:.0} s)",
                        why.as_str().unwrap_or_default(),
                        attempt + 1,
                        claimed.elapsed().as_secs_f64()
                    )),
                );
            }
            return answer;
        };
        tracing::warn!(
            "К2 live: batch {id}: the write failed ({why}); written again in {:.2} s (retry {})",
            wait.as_secs_f64(),
            attempt + 1
        );
        tokio::time::sleep(wait).await;
        attempt += 1;
    }
}

/// Every live batch that waits, oldest first; none while the database is at
/// another revision, which is said once every [`REVISION_WARN_EVERY`].
async fn drain(
    pool: &PgPool,
    timeout: Duration,
    warned: &mut Option<Instant>,
    started: &mut Option<DateTime<Utc>>,
    stop: &AtomicBool,
) {
    match revision_differs(pool).await {
        Ok(None) => *warned = None,
        Ok(Some(why)) => {
            if warned.is_none_or(|at| at.elapsed() >= REVISION_WARN_EVERY) {
                tracing::warn!(
                    "К2 live: no batch is claimed while {why}; what is handed over waits, \
                     and is written once they agree"
                );
                *warned = Some(Instant::now());
            }
            return;
        }
        Err(e) => {
            tracing::error!("К2 live: the revision could not be read: {e}");
            return;
        }
    }
    // Read once, before this process's first claim: every claim before it is
    // a predecessor's.
    let started = match started {
        Some(at) => *at,
        None => match sqlx::query_scalar::<_, DateTime<Utc>>(NOW_SQL)
            .fetch_one(pool)
            .await
        {
            Ok(at) => *started.insert(at),
            Err(e) => {
                tracing::error!("К2 live: the server's clock could not be read: {e}");
                return;
            }
        },
    };
    loop {
        // Between batches, never inside one.
        if stop.load(Ordering::SeqCst) {
            return;
        }
        match take_one(pool, timeout, started).await {
            Ok(Some((id, answer))) if answer.get(REFUSED).is_some() => {
                tracing::warn!("К2 live: batch {id} refused: {answer}")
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

/// The live loop: every [`POLL`], take what waits. Never returns.
///
/// It runs on the worker's pool — `KS_PG_POOL_MAX` in docker-compose.yml,
/// the pool the hourly copy and the derivation's shadow take — and opens no
/// connection of its own: the worker's login has four
/// (`deploy/rust/ks_rust_worker.sql`), the pool's two and the lease's one,
/// which the run loop takes for one run at a time. A batch is taken one
/// statement or one transaction at a time, never on two connections at once,
/// so the loop never holds one pooled connection while it waits for the
/// other, and a run that needs both waits only for the batch's statement.
/// With a pool of its own beside them the login is one short (#444).
///
/// It returns once `stop` is set, after the batch in flight ([`stop_on`]).
pub async fn serve(pool: PgPool, timeout: Duration, stop: Arc<AtomicBool>) {
    let mut poll = tokio::time::interval(POLL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut warned = None;
    let mut started = None;
    loop {
        poll.tick().await;
        if stop.load(Ordering::SeqCst) {
            tracing::info!("К2 live: stopped, no batch in flight");
            return;
        }
        drain(&pool, timeout, &mut warned, &mut started, &stop).await;
    }
}

/// A stop set when `signal` fires: [`serve`] claims nothing after it and
/// finishes the batch in flight.
pub fn stop_on<S>(signal: S) -> Arc<AtomicBool>
where
    S: Future<Output = ()> + Send + 'static,
{
    let stop = Arc::new(AtomicBool::new(false));
    let set = stop.clone();
    tokio::spawn(async move {
        signal.await;
        set.store(true, Ordering::SeqCst);
    });
    stop
}

/// The loop, stopped, given [`STOP_GRACE`] to finish the batch in flight.
pub async fn stopped(live: tokio::task::JoinHandle<()>) {
    if tokio::time::timeout(STOP_GRACE, live).await.is_err() {
        tracing::warn!(
            "К2 live: the batch in flight outlived the stop's {} s; it keeps its claim, and \
             the next worker claims it again",
            STOP_GRACE.as_secs()
        );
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
    fn a_batch_is_its_bodies_as_a_list_and_none_is_empty() {
        assert_eq!(batch_text(None), "[]");
        assert_eq!(batch_text(Some(r#"{"id": 1}"#)), r#"[{"id": 1}]"#);
        assert_eq!(
            batch_text(Some(r#"{"id": 1},{"id": 2}"#)),
            r#"[{"id": 1},{"id": 2}]"#
        );
    }

    #[test]
    fn an_unanswered_live_row_is_claimed_in_order_fresh_left_or_left_by_a_predecessor() {
        assert!(CLAIM_SQL.contains("UPDATE meta.k2_journal j SET claimed_at = now() FROM c"));
        assert!(CLAIM_SQL.contains("WHERE live AND replayed_at IS NULL"));
        assert!(CLAIM_SQL.contains(&format!(
            "((claimed_at IS NULL AND (answer ? '{WAITS}' OR journalled_at > now() - \
             make_interval(secs => $1))) OR (answer ? '{WAITS}' AND claimed_at < $2))"
        )));
        assert!(CLAIM_SQL.contains("ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"));
        assert!(CLAIM_SQL.ends_with("c.claimed_at AS was"));
    }

    #[test]
    fn a_stop_waits_under_dockers_ten_seconds() {
        assert!(STOP_GRACE < Duration::from_secs(10));
        assert!(STOP_GRACE > POLL);
    }

    #[test]
    fn the_answer_keeps_the_rows_marks() {
        assert!(STAMP_SQL.contains("answer = COALESCE(answer, '{}'::jsonb) || $2::jsonb"));
        assert!(STAMP_SQL.ends_with("WHERE id = $1"));
    }

    #[test]
    fn the_build_knows_its_revision() {
        assert!(required_revision().is_some_and(|r| r.starts_with("00")));
    }

    #[test]
    fn a_failure_that_passes_is_retried_and_no_other() {
        assert!(transient(&PgError::Timeout(Duration::from_secs(1))));
        assert!(!transient(&PgError::Config("no".into())));
        let io = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset");
        assert!(transient(&PgError::Sql(sqlx::Error::Io(io))));
        assert!(transient(&PgError::Sql(sqlx::Error::PoolTimedOut)));
        assert!(!transient(&PgError::Sql(sqlx::Error::PoolClosed)));
        assert!(!transient(&PgError::Sql(sqlx::Error::RowNotFound)));
        assert!(!transient(&PgError::Sql(sqlx::Error::Protocol("x".into()))));
        assert!(!is_data_error(&PgError::Sql(sqlx::Error::PoolTimedOut)));
    }

    #[test]
    fn only_a_transient_failure_is_marked_and_the_mark_is_never_the_protocols() {
        let passing = write_failed(&PgError::Sql(sqlx::Error::PoolTimedOut));
        assert!(is_transient(&passing));
        assert_eq!(passing["reason"], "write");
        let lasting = write_failed(&PgError::Config("no".into()));
        assert!(!is_transient(&lasting));
        assert_eq!(
            lasting,
            json!({ "refused": "no", "reason": "write" }),
            "a lasting failure answers what it always did"
        );
        assert_ne!(TRANSIENT, REFUSED);
    }

    #[test]
    fn the_waits_grow_and_stop_at_the_deadline() {
        let far = Instant::now() + Duration::from_secs(3600);
        let waits: Vec<Duration> = (0..8).filter_map(|n| next_wait(far, n)).collect();
        assert_eq!(waits.len(), 8);
        assert!(waits.windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!(waits[7], BACKOFF[BACKOFF.len() - 1]);
        assert_eq!(next_wait(Instant::now(), 0), None);
    }

    #[test]
    fn every_sqlstate_named_transient_is_one_postgres_knows() {
        for code in TRANSIENT_SQLSTATES {
            assert_eq!(code.len(), 5, "{code}");
            assert!(
                !code.starts_with("22"),
                "a data error is never transient: {code}"
            );
        }
    }

    // A batch is looked for well inside Python's wait for its claim.
    const _: () = assert!(POLL.as_secs_f64() * 10.0 <= FRESH_S);
    // Every retry ends well inside Python's wait for a claimed batch's answer,
    // leaving the last attempt at least as long again to finish in.
    const _: () = assert!(RETRY_BUDGET.as_secs() as f64 * 2.0 <= CLAIM_WAIT_S);
}
