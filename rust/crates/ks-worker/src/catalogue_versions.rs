//! The catalogue's history after a live products write (К2 step 4, chain 6):
//! `app.catalogue_versions`, kept as `core.pg_catalogue_write._capture_versions`
//! keeps it and run as `core.analytics_captures.run_own_transaction` runs it
//! (revision 0036; the module docs of `core/pg_catalogue_write.py`, last
//! section).
//!
//! WHEN AND HOW
//!
//! After the write has committed and its connection is back in the pool, in
//! a transaction of its own from the same pool, holding no other connection
//! (the worker's login has few): repeatable read, the
//! statement timeout, the table locked before the first read, the capture's
//! clock, `previous` from the chain's record of the products' writes, the
//! hashes checked, the diff, the mass-delete guard, the versions inserted in
//! the diff's order, the self-check, and the ok stamp on `capture.<table>` in
//! the same transaction. Every statement is Python's text
//! (`contract/products.json`, `capture`). Nothing runs while
//! `KS_ANALYTICS_CAPTURES` says off, read as Python reads it on every call
//! ([`switch_says_on`]).
//!
//! A capture never fails the write it follows and never changes its answer:
//! what fails is rolled back, stamped on the capture's row with Python's
//! statement, and said at ERROR. The guard's and the self-check's refusals
//! carry Python's words behind `self_check: CaptureRefused: `, which is how
//! the integrity job tells a refusal from a failure. A database failure is
//! stamped in sqlx's words, not asyncpg's: the same class of finding, another
//! sentence. A connection not had in 20 s is said and not stamped, as Python's
//! is. Python also asks the revision before it captures; the worker asked it
//! before it wrote.
//!
//! The record is read as the write reads it ([`crate::k2_catalogue`]); one
//! that the chain's own statement never writes — `-0`, `NaN`, an integer past
//! i64 — is a failed capture here, where Python might read it.

use std::fmt;
use std::sync::LazyLock;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ks_core::pg::{PgError, within};
use ks_core::watermark;
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::k2_catalogue::parse_record;

/// The history's table, and its row in `meta.mirror_state`
/// (`analytics_captures.state_row`).
pub const TABLE: &str = "app.catalogue_versions";
pub const STATE_ROW: &str = "capture.app.catalogue_versions";
/// The products' record, `record_key(PRODUCTS)`, which `previous` is read from.
pub const RECORD_KEY: &str = "writes:bronze.products";

/// `analytics_captures.SWITCH_ENV`, and the values that turn it off.
pub const SWITCH_ENV: &str = "KS_ANALYTICS_CAPTURES";
pub const SWITCH_OFF: [&str; 3] = ["off", "0", "false"];

/// `analytics_captures.SELF_CHECK_MARK`, before a refusal's
/// `CaptureRefused: …` (`_reason`).
pub const SELF_CHECK_MARK: &str = "self_check: ";
pub const REFUSED: &str = "CaptureRefused";
/// `pg_catalogue_write.MASS_DELETE_MIN`, `MASS_DELETE_PCT`, `CAPTURE_SAMPLE`.
pub const MASS_DELETE_MIN: i64 = 50;
pub const MASS_DELETE_PCT: i64 = 1;
pub const CAPTURE_SAMPLE: usize = 10;
/// `run_own_transaction`'s `acquire_timeout`, and `CAPTURE_TIMEOUT_S`, which
/// bounds the failure's stamp.
pub const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(20);
pub const STAMP_TIMEOUT: Duration = Duration::from_secs(5);

/// `_VERSIONS_ISOLATION_SQL`.
pub const ISOLATION_SQL: &str = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ";
/// `f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"`.
pub const STATEMENT_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout = '30s'";
/// `_VERSIONS_LOCK_SQL`.
pub const LOCK_SQL: &str = "LOCK TABLE app.catalogue_versions IN SHARE ROW EXCLUSIVE MODE";
/// `_VERSIONS_CLOCK_SQL`: `known_from`, read after the lock.
pub const CLOCK_SQL: &str = "SELECT clock_timestamp()";
/// `_RECORD_READ_SQL`.
pub const RECORD_READ_SQL: &str = "SELECT value FROM meta.chain_watermarks WHERE key = $1";
/// `_VERSION_INSERT_SQL`.
pub const INSERT_SQL: &str = "
INSERT INTO app.catalogue_versions
    (product_id, known_from, name, brand, category_id, row_hash, is_deleted)
VALUES ($1, $2, $3, $4, $5, $6, $7)
";

/// `pg_catalogue_write.STAMP_SQL`: a row's `mirrored_at` in whole
/// microseconds since the epoch.
const STAMP_SQL: &str = "(extract(epoch FROM mirrored_at) * 1000000)::bigint";

/// `_LATEST_SQL`: each product's latest version.
const LATEST_SQL: &str = "latest AS (
    SELECT DISTINCT ON (product_id)
           product_id, name, brand, category_id, row_hash, is_deleted
    FROM app.catalogue_versions
    ORDER BY product_id, known_from DESC, id DESC
)";

/// `_row_hash`: the canonical row's 64-bit md5 prefix, as a signed bigint.
fn row_hash(alias: &str) -> String {
    format!(
        "('x' || substr(md5(COALESCE({alias}.name, '\\N') || chr(31) || \
         COALESCE({alias}.brand, '\\N') || chr(31) || \
         COALESCE({alias}.category_id::text, '\\N')), 1, 16))::bit(64)::bigint"
    )
}

/// `_RETIRED_SQL`: left out of both of the last two full writes.
fn retired() -> String {
    format!("COALESCE({STAMP_SQL} < $1::bigint, false)")
}

/// `_VERSIONS_LIVE_SQL`.
pub static LIVE_SQL: LazyLock<String> =
    LazyLock::new(|| format!("WITH {LATEST_SQL} SELECT count(*) FROM latest WHERE NOT is_deleted"));

/// `_VERSIONS_MISHASHED_SQL`.
pub static MISHASHED_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "WITH {LATEST_SQL} SELECT count(*) FROM latest l WHERE l.row_hash <> {}",
        row_hash("l")
    )
});

/// `_VERSIONS_DIFF_SQL`: every version the run owes, in product order.
pub static DIFF_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "WITH {LATEST_SQL},
held AS (
    SELECT p.id AS product_id, p.name, p.brand, p.category_id,
           {} AS row_hash,
           {} AS is_deleted
    FROM bronze.products p
)
SELECT c.product_id, c.name, c.brand, c.category_id, c.row_hash, c.is_deleted,
       (c.is_deleted AND l.product_id IS NOT NULL AND NOT l.is_deleted) AS tombstoned
FROM held c
LEFT JOIN latest l ON l.product_id = c.product_id
WHERE l.product_id IS NULL OR l.is_deleted <> c.is_deleted
   OR (l.name, l.brand, l.category_id) IS DISTINCT FROM (c.name, c.brand, c.category_id)
UNION ALL
SELECT l.product_id, l.name, l.brand, l.category_id, l.row_hash, true, true
FROM latest l
WHERE NOT l.is_deleted
  AND NOT EXISTS (SELECT 1 FROM bronze.products p WHERE p.id = l.product_id)
ORDER BY 1",
        row_hash("p"),
        retired()
    )
});

/// `_VERSIONS_SELF_CHECK_SQL`: column by column, and every latest hash
/// against its own row.
pub static SELF_CHECK_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "WITH {LATEST_SQL}
SELECT
    (SELECT count(*) FROM bronze.products p
     LEFT JOIN latest l ON l.product_id = p.id
     WHERE l.product_id IS NULL
        OR l.name IS DISTINCT FROM p.name
        OR l.brand IS DISTINCT FROM p.brand
        OR l.category_id IS DISTINCT FROM p.category_id
        OR l.is_deleted <> {}) AS differ,
    (SELECT count(*) FROM latest l
     WHERE NOT l.is_deleted
       AND NOT EXISTS (SELECT 1 FROM bronze.products p WHERE p.id = l.product_id)) AS orphaned,
    (SELECT count(*) FROM latest l
     WHERE l.row_hash <> {}) AS mis_hashed",
        retired(),
        row_hash("l")
    )
});

/// Every statement a kept capture sends, in order, with the ok stamp that
/// closes its transaction: what the contract holds to Python's.
pub fn statements() -> Vec<&'static str> {
    vec![
        ISOLATION_SQL,
        STATEMENT_TIMEOUT_SQL,
        LOCK_SQL,
        CLOCK_SQL,
        RECORD_READ_SQL,
        MISHASHED_SQL.as_str(),
        LIVE_SQL.as_str(),
        DIFF_SQL.as_str(),
        INSERT_SQL,
        SELF_CHECK_SQL.as_str(),
        watermark::MARK_OK_SQL,
    ]
}

/// `analytics_captures.captures_on` of the variable's raw value: off for
/// `off`, `0` or `false`, in any case and inside Python's whitespace, on for
/// anything else, unset included.
pub fn switch_says_on(raw: &str) -> bool {
    let value = raw
        .trim_matches(|c: char| c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c))
        .to_lowercase();
    !SWITCH_OFF.contains(&value.as_str())
}

/// The switch, read on every capture as Python reads it on every call. A
/// value that is not Unicode is on: Python reads it with its surrogates kept,
/// and nothing with a surrogate says off.
pub fn captures_on() -> bool {
    match std::env::var(SWITCH_ENV) {
        Ok(raw) => switch_says_on(&raw),
        Err(_) => true,
    }
}

/// `limit = max(MASS_DELETE_MIN, live * MASS_DELETE_PCT // 100)`.
pub fn limit(live: i64) -> i64 {
    MASS_DELETE_MIN.max(live.saturating_mul(MASS_DELETE_PCT) / 100)
}

/// A `CaptureRefused` the run raises, with the facts its sentence is made of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    /// A latest version whose hash is not its own row's, before the run.
    MisHashed { mis_hashed: i64 },
    /// More products held live tombstoned in one run than the guard allows.
    MassDelete {
        tombstoned: Vec<i32>,
        live: i64,
        limit: i64,
    },
    /// The history after the run is not what `bronze.products` holds.
    SelfCheck {
        differ: i64,
        orphaned: i64,
        mis_hashed: i64,
    },
}

impl fmt::Display for Refused {
    /// Python's sentences, word for word.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refused::MisHashed { mis_hashed } => write!(
                f,
                "self-check: {mis_hashed} latest version(s) whose row_hash is not of \
                 their own row before the run — edited by hand, or a hash renderer \
                 changed; nothing written"
            ),
            Refused::MassDelete {
                tombstoned,
                live,
                limit,
            } => {
                let shown: Vec<String> = tombstoned
                    .iter()
                    .take(CAPTURE_SAMPLE)
                    .map(i32::to_string)
                    .collect();
                write!(
                    f,
                    "mass-delete guard: {} of the {live} products held live would be \
                     tombstoned in one run, over the {limit} allowed (e.g. id {}); nothing \
                     written. A truncated or emptied bronze.products clears this once its \
                     rows are back; a retirement confirmed in KeyCRM is accepted, once, by \
                     `ks-worker catalogue-versions --accept-mass-retirement`",
                    tombstoned.len(),
                    shown.join(", ")
                )
            }
            Refused::SelfCheck {
                differ,
                orphaned,
                mis_hashed,
            } => write!(
                f,
                "self-check: {differ} product(s) whose latest version is not what \
                 bronze.products holds, {orphaned} live version(s) of a product \
                 bronze.products lacks, {mis_hashed} latest row_hash(es) not of their own \
                 row; nothing written"
            ),
        }
    }
}

/// Why a capture was not kept.
#[derive(Debug)]
pub enum Failure {
    /// The guard or the self-check.
    Refused(Refused),
    /// The products' record cannot be read (`WriteRecordUnreadable`).
    Unreadable(String),
    /// A statement failed.
    Pg(PgError),
}

impl Failure {
    /// What the stamp's `last_error` says: `analytics_captures._reason`.
    pub fn reason(&self) -> String {
        match self {
            Failure::Refused(refused) => format!("{SELF_CHECK_MARK}{REFUSED}: {refused}"),
            Failure::Unreadable(why) => {
                format!("{}: {why}", crate::k2_catalogue::UNREADABLE)
            }
            Failure::Pg(error) => error.to_string(),
        }
    }
}

impl From<PgError> for Failure {
    fn from(error: PgError) -> Self {
        Failure::Pg(error)
    }
}

/// One version the run owes, as the diff answers it.
struct Owed {
    product_id: i32,
    name: Option<String>,
    brand: Option<String>,
    category_id: Option<i32>,
    row_hash: i64,
    is_deleted: Option<bool>,
    /// Python's truth of it: NULL is not a tombstone.
    tombstoned: Option<bool>,
}

/// The capture after a products write, as `run_own_transaction(VERSIONS,
/// _capture_versions)` runs it: whether it was kept. Never fails the write,
/// never changes its answer.
pub async fn capture(pool: &PgPool, timeout: Duration) -> bool {
    captures_on() && keep(pool, timeout, true).await.is_ok()
}

/// One capture without the mass-delete guard: what a person runs once a
/// retirement on that scale is confirmed in KeyCRM (`ks-worker
/// catalogue-versions --accept-mass-retirement`). Until then every run is
/// refused and no catalogue change is versioned; none is lost either, since
/// the next accepted run diffs against the last version kept. The self-check
/// holds here as it does everywhere. How many versions it wrote, or why none.
pub async fn accept_mass_retirement(pool: &PgPool, timeout: Duration) -> Result<usize, String> {
    if !captures_on() {
        return Err(format!("{SWITCH_ENV} says off"));
    }
    keep(pool, timeout, false).await
}

/// One run in a transaction of its own, a failure stamped and said.
async fn keep(pool: &PgPool, timeout: Duration, guard: bool) -> Result<usize, String> {
    // One transaction from the worker's pool, as the write's was: its
    // connection is back in the pool, and nothing else is held meanwhile.
    let tx = match tokio::time::timeout(ACQUIRE_TIMEOUT, pool.begin()).await {
        Ok(Ok(tx)) => tx,
        Ok(Err(error)) => {
            tracing::error!("capture failed: {TABLE} could not reach Postgres: {error}");
            return Err(error.to_string());
        }
        Err(_) => {
            tracing::error!(
                "capture failed: {TABLE} could not reach Postgres: no connection in {} s",
                ACQUIRE_TIMEOUT.as_secs()
            );
            return Err(format!("no connection in {} s", ACQUIRE_TIMEOUT.as_secs()));
        }
    };
    match run(tx, timeout, guard).await {
        Ok(kept) => Ok(kept),
        Err(failure) => {
            let reason = failure.reason();
            tracing::error!("capture failed: {TABLE}: {reason}");
            stamp_failed(pool, &reason).await;
            Err(reason)
        }
    }
}

/// `_stamp_failed`: the failure counted on the capture's row, once its
/// transaction has rolled back and its connection is back in the pool: one
/// statement on the pool.
async fn stamp_failed(pool: &PgPool, reason: &str) {
    let kept: String = reason.chars().take(watermark::ERROR_CHARS).collect();
    let stamped = within(
        STAMP_TIMEOUT,
        sqlx::query(watermark::MARK_FAILED_SQL)
            .bind(STATE_ROW)
            .bind(kept)
            .execute(pool),
    )
    .await;
    if let Err(error) = stamped {
        tracing::warn!("capture {TABLE}: the failure could not be stamped either: {error}");
    }
}

/// `_capture_versions` and the ok stamp after it, on `tx`, which a failure
/// rolls back as it drops it: how many versions it wrote.
async fn run(
    mut tx: Transaction<'static, Postgres>,
    timeout: Duration,
    guard: bool,
) -> Result<usize, Failure> {
    for statement in [ISOLATION_SQL, STATEMENT_TIMEOUT_SQL, LOCK_SQL] {
        within(timeout, sqlx::query(statement).execute(&mut *tx)).await?;
    }
    let known_from: DateTime<Utc> =
        within(timeout, sqlx::query_scalar(CLOCK_SQL).fetch_one(&mut *tx)).await?;
    let stored: Option<String> = within(
        timeout,
        sqlx::query_scalar::<_, Option<String>>(RECORD_READ_SQL)
            .bind(RECORD_KEY)
            .fetch_optional(&mut *tx),
    )
    .await?
    .flatten();
    let previous = match stored {
        None => None,
        Some(text) => {
            parse_record(Some(&text))
                .map_err(Failure::Unreadable)?
                .previous
        }
    };

    let mis_hashed: i64 = within(
        timeout,
        sqlx::query_scalar(MISHASHED_SQL.as_str()).fetch_one(&mut *tx),
    )
    .await?;
    if mis_hashed != 0 {
        return Err(Failure::Refused(Refused::MisHashed { mis_hashed }));
    }
    let live: i64 = within(
        timeout,
        sqlx::query_scalar(LIVE_SQL.as_str()).fetch_one(&mut *tx),
    )
    .await?;
    let owed = within(
        timeout,
        sqlx::query(DIFF_SQL.as_str())
            .bind(previous)
            .fetch_all(&mut *tx),
    )
    .await?
    .iter()
    .map(|row| {
        Ok(Owed {
            product_id: row.try_get("product_id")?,
            name: row.try_get("name")?,
            brand: row.try_get("brand")?,
            category_id: row.try_get("category_id")?,
            row_hash: row.try_get("row_hash")?,
            is_deleted: row.try_get("is_deleted")?,
            tombstoned: row.try_get("tombstoned")?,
        })
    })
    .collect::<Result<Vec<Owed>, sqlx::Error>>()
    .map_err(PgError::Sql)?;
    let tombstoned: Vec<i32> = owed
        .iter()
        .filter(|version| version.tombstoned == Some(true))
        .map(|version| version.product_id)
        .collect();
    let limit = limit(live);
    if guard && i64::try_from(tombstoned.len()).unwrap_or(i64::MAX) > limit {
        return Err(Failure::Refused(Refused::MassDelete {
            tombstoned,
            live,
            limit,
        }));
    }
    for version in &owed {
        within(
            timeout,
            sqlx::query(INSERT_SQL)
                .bind(version.product_id)
                .bind(known_from)
                .bind(&version.name)
                .bind(&version.brand)
                .bind(version.category_id)
                .bind(version.row_hash)
                .bind(version.is_deleted)
                .execute(&mut *tx),
        )
        .await?;
    }

    let check = within(
        timeout,
        sqlx::query(SELF_CHECK_SQL.as_str())
            .bind(previous)
            .fetch_one(&mut *tx),
    )
    .await?;
    let count = |column: &str| check.try_get::<i64, _>(column).map_err(PgError::Sql);
    let (differ, orphaned, mis_hashed) =
        (count("differ")?, count("orphaned")?, count("mis_hashed")?);
    if differ != 0 || orphaned != 0 || mis_hashed != 0 {
        return Err(Failure::Refused(Refused::SelfCheck {
            differ,
            orphaned,
            mis_hashed,
        }));
    }
    if !owed.is_empty() {
        tracing::info!(
            "Catalogue history: {} version(s) written, {} of them tombstones ({} newly)",
            owed.len(),
            owed.iter()
                .filter(|version| version.is_deleted == Some(true))
                .count(),
            tombstoned.len()
        );
    }
    let written = i64::try_from(owed.len()).unwrap_or(i64::MAX);
    within(
        timeout,
        sqlx::query(watermark::MARK_OK_SQL)
            .bind(STATE_ROW)
            .bind(written)
            .execute(&mut *tx),
    )
    .await?;
    within(timeout, tx.commit()).await?;
    Ok(owed.len())
}

#[cfg(test)]
mod tests {
    //! What the contract cannot say; the contract holds the statements and
    //! the sentences to Python's (`tests/k2_products_contract.rs`).

    use super::*;

    #[test]
    fn the_switch_is_off_only_for_pythons_three_words() {
        for raw in [
            "off",
            "OFF",
            " Off\n",
            "0",
            "false",
            "FALSE",
            "\u{1c}off\u{1f}",
        ] {
            assert!(!switch_says_on(raw), "{raw:?}");
        }
        for raw in ["", "on", "1", "true", "no", "offf", "o ff", "\u{200b}off"] {
            assert!(switch_says_on(raw), "{raw:?}");
        }
    }

    #[test]
    fn the_guard_allows_fifty_or_one_percent() {
        assert_eq!(limit(0), 50);
        assert_eq!(limit(5_099), 50);
        assert_eq!(limit(5_100), 51);
        assert_eq!(limit(9_999), 99);
    }

    #[test]
    fn a_refusal_is_stamped_behind_the_self_check_mark() {
        let failure = Failure::Refused(Refused::MisHashed { mis_hashed: 2 });
        assert!(
            failure
                .reason()
                .starts_with("self_check: CaptureRefused: self-check: 2 latest")
        );
        let unreadable = Failure::Unreadable("not an object".to_owned());
        assert_eq!(unreadable.reason(), "WriteRecordUnreadable: not an object");
    }

    #[test]
    fn the_guard_names_ten_ids_at_most() {
        let refused = Refused::MassDelete {
            tombstoned: (1..=12).collect(),
            live: 100,
            limit: 50,
        };
        assert!(
            refused
                .to_string()
                .contains("(e.g. id 1, 2, 3, 4, 5, 6, 7, 8, 9, 10);")
        );
    }

    #[test]
    fn the_history_is_only_ever_appended_to() {
        // Revision 0044 grants the worker no UPDATE, DELETE or TRUNCATE on
        // it; the one UPDATE here is the stamp's, on `meta.mirror_state`.
        let sent = statements();
        for statement in &sent {
            assert!(!statement.contains("DELETE"), "{statement}");
            assert!(!statement.contains("TRUNCATE"), "{statement}");
            assert!(!statement.contains("UPDATE app."), "{statement}");
        }
        let appended = sent
            .iter()
            .filter(|statement| statement.contains("INTO app.catalogue_versions"))
            .count();
        assert_eq!(appended, 1);
        assert_eq!(*sent.last().unwrap(), watermark::MARK_OK_SQL);
    }
}
