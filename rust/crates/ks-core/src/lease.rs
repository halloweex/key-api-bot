//! Whose job it is, and the lease that keeps two processes from running it at
//! once — the Rust half of К0's contract (plan, revision 4; `core/job_lease.py`
//! on the Python side, whose docstring is the contract's home).
//!
//! - **The switch**: `meta.chain_watermarks`, key `executor:<job_id>`. Its value
//!   exactly `rust` — byte for byte, no trim, no case — means Rust runs the
//!   job; any other value, or no row, means Python. Read before every run, by
//!   both sides. Neither side writes it: a person does
//!   (`scripts/job_executor.py set <job_id> rust|python`, or SQL). The role
//!   needs `SELECT` on that table and nothing else for it.
//! - **The lease**: a session-level `pg_try_advisory_lock($1::bigint)` on a
//!   connection of its own, held for the whole run, released with
//!   `pg_advisory_unlock($1::bigint)` at the end — or by the server when the
//!   session dies. Never the blocking form, nothing held between runs. A lease
//!   another process holds skips the run, and a skip is not an error. Taken
//!   only when the switch names Rust; Python takes it on every run while the
//!   switch names Python.
//! - **The key**: the bigint whose hex is `6b734a4c` followed by the first
//!   eight hex digits of sha256(name in UTF-8). Postgres computes the same:
//!   `('x' || '6b734a4c' || left(encode(sha256(convert_to($1,'UTF8')),'hex'),8))::bit(64)::bigint`.
//!   The prefix is the scheduler's jobs; a name with a `:` is Rust's own —
//!   `derive:shadow`, the shadow's lease — and no scheduler job id carries one.
//! - **The holder names itself**: the lease session's `application_name` is
//!   `ks-rust-worker`, so Python's skip record (`lease_held`, with the holder's
//!   pid and application) says who has it.
//! - **A second key on the same session** ([`Lease::try_also`]): what the run
//!   must also exclude, tried and never waited for. The derivation takes web's
//!   heavy-job lock this way (`core/heavy_lock.py`): the run's own session
//!   carries both, so a run costs the login one connection, not two.
//! - **A bound on the server's side** ([`IDLE_S`]): the session says nothing
//!   while the run works, so Postgres ends one that has been silent for longer
//!   than any run takes, and both keys are free again. A process that dies
//!   closes its socket; one that is frozen (stopped, or its host stalled) does
//!   not, and web waits for its heavy-job lock without a limit.
//!
//! A lease is the cross-process answer to what `PG_LAYER_LOCK`, an asyncio
//! lock, answers inside the Python process: two writers of one staging table
//! interleaving `TRUNCATE` and `EXCHANGE` can swap an empty table into place
//! under a fresh watermark.

use std::future::Future;
use std::time::Duration;

use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnectOptions, PgConnection};
use sqlx::{Connection, Executor as _, PgPool};

use crate::pg::{APPLICATION_NAME, PgError, PgSettings, within};

/// Who runs a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Executor {
    Python,
    Rust,
}

/// A switch or a lease that cannot be read.
#[derive(Debug)]
pub enum LeaseError {
    Pg(PgError),
}

impl std::fmt::Display for LeaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LeaseError::Pg(error) => write!(f, "lease: {error}"),
        }
    }
}

impl std::error::Error for LeaseError {}

impl LeaseError {
    /// Whether the login holds all the connections it may (SQLSTATE 53300,
    /// `too_many_connections`): for a run by hand, that the long-running
    /// worker is in the middle of one of its own.
    pub fn login_full(&self) -> bool {
        let LeaseError::Pg(error) = self;
        matches!(error, PgError::Sql(sqlx::Error::Database(e)) if e.code().as_deref() == Some("53300"))
    }
}

impl From<PgError> for LeaseError {
    fn from(error: PgError) -> Self {
        LeaseError::Pg(error)
    }
}

/// Whose job a job is.
pub trait ExecutorSwitch: Send + Sync {
    fn executor(&self, job_id: &str) -> impl Future<Output = Result<Executor, LeaseError>> + Send;
}

/// The switch's statement and the value that names Rust.
pub const SWITCH_SQL: &str = "SELECT value FROM meta.chain_watermarks WHERE key = $1";
pub const RUST_VALUE: &str = "rust";

/// The switch's key for a job: `executor:<job_id>`.
pub fn switch_key(job_id: &str) -> String {
    format!("executor:{job_id}")
}

/// The switch as К0 keeps it, in `meta.chain_watermarks`.
#[derive(Clone, Debug)]
pub struct ChainSwitch {
    pool: PgPool,
    timeout: Duration,
}

impl ChainSwitch {
    pub fn new(pool: PgPool, timeout: Duration) -> Self {
        ChainSwitch { pool, timeout }
    }
}

impl ExecutorSwitch for ChainSwitch {
    async fn executor(&self, job_id: &str) -> Result<Executor, LeaseError> {
        let value: Option<String> = within(
            self.timeout,
            sqlx::query_scalar(SWITCH_SQL)
                .bind(switch_key(job_id))
                .fetch_optional(&self.pool),
        )
        .await?;
        Ok(match value.as_deref() {
            Some(RUST_VALUE) => Executor::Rust,
            _ => Executor::Python,
        })
    }
}

/// The lease's name: the job's id, and `<job_id>:shadow` for the shadow's
/// run, which writes only its own tables and so must exclude only another
/// shadow run.
pub fn lease_name(job_id: &str, shadow: bool) -> String {
    if shadow {
        format!("{job_id}:shadow")
    } else {
        job_id.to_owned()
    }
}

/// The scheduler's jobs' half of every key.
pub const KEY_PREFIX: u32 = 0x6b73_4a4c;

/// К0's key for a lease's name: `0x6b734a4c` above the first four bytes of
/// sha256(name). The prefix's top bit is clear, so the bigint is positive.
pub fn lease_key(name: &str) -> i64 {
    let digest = Sha256::digest(name.as_bytes());
    let low = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
    (i64::from(KEY_PREFIX) << 32) | i64::from(low)
}

/// Something that grants leases.
pub trait JobLease: Send + Sync {
    /// The lease, or `None` when another process holds it.
    fn try_acquire(
        &self,
        name: &str,
    ) -> impl Future<Output = Result<Option<Lease>, LeaseError>> + Send;
}

pub const TRY_LOCK_SQL: &str = "SELECT pg_try_advisory_lock($1::bigint)";
pub const UNLOCK_SQL: &str = "SELECT pg_advisory_unlock($1::bigint)";

/// How long a lease's session may stand idle before Postgres ends it, in
/// seconds: longer than any run it is held for. The derivation takes seconds
/// and so does the ClickHouse copy, whose statements are the more, some
/// thirty: one that meets its own bound of 30 s ends its run, so only a copy
/// whose every statement came just short of it could reach this. A run that
/// did would go on without its lease, and [`Lease::release`] would say so.
pub const IDLE_S: f64 = 600.0;
pub const IDLE_ENV: &str = "KS_LEASE_IDLE_S";

/// Leases as Postgres advisory locks, each on a connection of its own —
/// never a pooled one, which would carry the lock to whoever borrowed it
/// next — named `ks-rust-worker` and ended by Postgres once it has stood
/// idle for `lease_idle`.
#[derive(Clone, Debug)]
pub struct PgAdvisoryLease {
    options: PgConnectOptions,
    timeout: Duration,
}

impl PgAdvisoryLease {
    pub fn new(settings: &PgSettings) -> Self {
        PgAdvisoryLease {
            options: settings
                .options
                .clone()
                .application_name(APPLICATION_NAME)
                .options([("idle_session_timeout", settings.lease_idle.as_millis())]),
            timeout: settings.timeout,
        }
    }
}

impl JobLease for PgAdvisoryLease {
    async fn try_acquire(&self, name: &str) -> Result<Option<Lease>, LeaseError> {
        let key = lease_key(name);
        let mut conn = within(self.timeout, PgConnection::connect_with(&self.options)).await?;
        let granted: bool = within(
            self.timeout,
            sqlx::query_scalar(TRY_LOCK_SQL)
                .bind(key)
                .fetch_one(&mut conn),
        )
        .await?;
        if granted {
            Ok(Some(Lease {
                conn,
                name: name.to_owned(),
                key,
                also: Vec::new(),
                timeout: self.timeout,
            }))
        } else {
            let _ = conn.close().await;
            Ok(None)
        }
    }
}

/// A held lease. Dropped without [`Lease::release`], its connection closes
/// and the server releases the lock with it.
#[derive(Debug)]
pub struct Lease {
    conn: PgConnection,
    name: String,
    key: i64,
    /// The keys [`Lease::try_also`] was granted, in order.
    also: Vec<i64>,
    timeout: Duration,
}

impl Lease {
    /// The lease's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The advisory lock's key.
    pub fn key(&self) -> i64 {
        self.key
    }

    /// Whether the lease's connection still answers: a run that lost it is
    /// no longer the only one.
    pub async fn alive(&mut self) -> bool {
        within(self.timeout, self.conn.execute("SELECT 1"))
            .await
            .is_ok()
    }

    /// Another advisory lock on the lease's session, tried and never waited
    /// for: false when another session holds it, and then nothing more is
    /// held than before. Released with the lease, before it.
    pub async fn try_also(&mut self, key: i64) -> Result<bool, LeaseError> {
        let granted: bool = within(
            self.timeout,
            sqlx::query_scalar(TRY_LOCK_SQL)
                .bind(key)
                .fetch_one(&mut self.conn),
        )
        .await?;
        if granted {
            self.also.push(key);
        }
        Ok(granted)
    }

    /// Unlock, the lease last, then close the connection.
    pub async fn release(mut self) -> Result<(), LeaseError> {
        let mut unlocked = Ok(());
        for key in self.also.iter().rev().chain([&self.key]) {
            let done = within(
                self.timeout,
                sqlx::query_scalar::<_, bool>(UNLOCK_SQL)
                    .bind(*key)
                    .fetch_one(&mut self.conn),
            )
            .await;
            unlocked = unlocked.and(done.map(|_| ()));
        }
        let _ = self.conn.close().await;
        unlocked.map_err(LeaseError::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_keys_are_k0s_test_vectors() {
        assert_eq!(lease_key("ch_sync"), 7_742_613_876_423_907_721);
        assert_eq!(lease_key("ch_sync"), 0x6b73_4a4c_6941_d989);
        assert_eq!(lease_key("incremental_sync"), 7_742_613_875_706_779_467);
        assert_eq!(lease_key("memory_monitor"), 7_742_613_878_325_278_635);
        assert_eq!(lease_key("ch_sync:shadow"), 7_742_613_876_521_340_087);
        assert_eq!(lease_key("ch_sync:shadow"), 0x6b73_4a4c_6f10_8cb7);
    }

    #[test]
    fn the_names() {
        assert_eq!(lease_name("ch_sync", false), "ch_sync");
        assert_eq!(lease_name("ch_sync", true), "ch_sync:shadow");
        assert_eq!(switch_key("ch_sync"), "executor:ch_sync");
        assert_eq!(APPLICATION_NAME, "ks-rust-worker");
    }

    #[test]
    fn postgres_ends_a_session_that_has_stood_idle() {
        let settings = PgSettings {
            options: PgConnectOptions::new_without_pgpass(),
            pool_min: 0,
            pool_max: 1,
            timeout: Duration::from_secs(30),
            lease_idle: Duration::from_secs_f64(IDLE_S),
        };
        let lease = PgAdvisoryLease::new(&settings);
        assert_eq!(
            lease.options.get_options(),
            Some("-c idle_session_timeout=600000")
        );
        // The lease's session alone: a pooled one may stand idle all night.
        assert_eq!(settings.options.get_options(), None);
    }
}

#[cfg(test)]
mod k0_table {
    use super::lease_key;

    /// Every scheduler job's key as К0's own `core.job_lease.lease_key`
    /// computes it (PR #405 at 7f36d976), and the shadow's.
    const KEYS: &[(&str, i64)] = &[
        ("alert_actions", 7742613875324599285),
        ("ch_sync", 7742613876423907721),
        ("disk_watchdog", 7742613875057875917),
        ("dq_digest", 7742613878825572941),
        ("dq_integrity_check", 7742613877101404996),
        ("dq_mirror_landing", 7742613876109671456),
        ("dq_reconciliation", 7742613876719724862),
        ("full_sync_weekly", 7742613876347978940),
        ("ga4_capture", 7742613874993923949),
        ("halfwritten_repair", 7742613877477184747),
        ("incremental_sync", 7742613875706779467),
        ("inventory_snapshot", 7742613877362378803),
        ("manager_stats", 7742613877195084763),
        ("meilisearch_sync", 7742613876109406894),
        ("memory_monitor", 7742613878325278635),
        ("month_goal_freeze", 7742613877473294374),
        ("order_gap_backfill", 7742613877649258658),
        ("order_status_refresh", 7742613877560310231),
        ("pg_warehouse_derive", 7742613875993716834),
        ("promo_weekly_ask", 7742613875420199029),
        ("replicate_operational", 7742613876369124644),
        ("revenue_prediction_train", 7742613877779862472),
        ("seasonality_calc", 7742613875041819525),
        ("traffic_report", 7742613876789932374),
        ("weekly_report", 7742613874721754958),
        ("ch_sync:shadow", 7742613876521340087),
    ];

    #[test]
    fn every_scheduler_job_has_k0s_key() {
        for (name, key) in KEYS {
            assert_eq!(lease_key(name), *key, "{name}");
        }
        assert_eq!(KEYS.len(), 26);
    }
}
