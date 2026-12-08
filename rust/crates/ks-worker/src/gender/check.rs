//! `ks-worker gender-check`: every stored verdict of the current rules,
//! decided again by this copy and compared, read-only.
//!
//! Before the buyers' live write decides verdicts in Rust, the stored ones
//! say whether this copy would have decided them alike: each buyer whose
//! verdict in `app.buyer_gender` is not a human's (`override_by_human`) and
//! carries this copy's [`RULES_VERSION`] has its `full_name` classified here
//! and its four columns compared. A verdict of other rules is Python's to
//! re-derive and says nothing about this copy; a human's is no classifier's.
//!
//! One `REPEATABLE READ READ ONLY` transaction, a page of [`PAGE`] buyers at
//! a time in id order, on the worker's own login (SELECT on the two tables,
//! revision 0042). It writes nothing anywhere. What it prints is counts and
//! buyer ids, never a name: the differences by kind (`gender f->m`,
//! `method dictionary->given_morphology`, …, stored first) and the ids of
//! each kind.

use std::collections::BTreeMap;
use std::time::Duration;

use ks_core::pg::{PgError, within};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use super::{Classifier, RULES_VERSION, Unported};

/// The snapshot every read is taken in: one moment of both tables, and no
/// write possible.
pub const SNAPSHOT: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
/// Buyers read per statement.
pub const PAGE: i64 = 5000;
/// The columns compared, in `Verdict`'s order.
pub const FIELDS: [&str; 4] = ["gender", "method", "confidence", "decided_from"];

/// How many buyers there are, and why the ones not compared are not.
pub const COUNTS_SQL: &str = "SELECT count(*) AS buyers, \
     count(*) FILTER (WHERE g.buyer_id IS NULL) AS without_verdict, \
     count(*) FILTER (WHERE g.override_by_human) AS overrides, \
     count(*) FILTER (WHERE NOT g.override_by_human AND g.rules_version <> $1) AS other_rules \
     FROM bronze.buyers b LEFT JOIN app.buyer_gender g ON g.buyer_id = b.id";

/// One page of the buyers compared.
pub const PAGE_SQL: &str = "SELECT b.id, b.full_name, g.gender, g.method, g.confidence, \
     g.decided_from \
     FROM bronze.buyers b JOIN app.buyer_gender g ON g.buyer_id = b.id \
     WHERE NOT g.override_by_human AND g.rules_version = $1 AND b.id > $2::bigint \
     ORDER BY b.id LIMIT $3";

/// What the check found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub buyers: i64,
    pub without_verdict: i64,
    pub overrides: i64,
    pub other_rules: i64,
    pub checked: u64,
    pub different: u64,
    /// `"<column> <stored>-><this copy's>"` → how many buyers.
    pub by_kind: BTreeMap<String, u64>,
    /// The same kinds → the buyers' ids, ascending.
    pub ids: BTreeMap<String, Vec<i32>>,
}

impl Report {
    /// One buyer's stored columns beside this copy's.
    pub fn record(&mut self, id: i32, stored: &[Option<String>; 4], decided: [Option<&str>; 4]) {
        self.checked += 1;
        let mut differs = false;
        for ((field, stored), decided) in FIELDS.iter().zip(stored).zip(decided) {
            if stored.as_deref() != decided {
                differs = true;
                let kind = format!(
                    "{field} {}->{}",
                    stored.as_deref().unwrap_or("null"),
                    decided.unwrap_or("null")
                );
                *self.by_kind.entry(kind.clone()).or_default() += 1;
                self.ids.entry(kind).or_default().push(id);
            }
        }
        if differs {
            self.different += 1;
        }
    }

    pub fn to_json(&self) -> Value {
        json!({
            "rules_version": RULES_VERSION,
            "buyers": self.buyers,
            "without_verdict": self.without_verdict,
            "overrides": self.overrides,
            "other_rules": self.other_rules,
            "checked": self.checked,
            "same": self.checked - self.different,
            "different": self.different,
            "by_kind": self.by_kind,
            "ids": self.ids,
        })
    }
}

/// Why the check could not run.
#[derive(Debug)]
pub enum CheckError {
    Unported(Unported),
    Pg(PgError),
}

impl std::fmt::Display for CheckError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CheckError::Unported(error) => error.fmt(f),
            CheckError::Pg(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for CheckError {}

impl From<PgError> for CheckError {
    fn from(error: PgError) -> Self {
        CheckError::Pg(error)
    }
}

impl From<sqlx::Error> for CheckError {
    fn from(error: sqlx::Error) -> Self {
        CheckError::Pg(PgError::Sql(error))
    }
}

/// Every stored verdict of these rules against this copy's, each statement
/// within `timeout`.
pub async fn check(pool: &PgPool, timeout: Duration) -> Result<Report, CheckError> {
    let classifier = Classifier::embedded().map_err(CheckError::Unported)?;
    let mut snapshot = within(timeout, pool.begin_with(SNAPSHOT)).await?;
    let counts = within(
        timeout,
        sqlx::query(COUNTS_SQL)
            .bind(RULES_VERSION)
            .fetch_one(&mut *snapshot),
    )
    .await?;
    let mut report = Report {
        buyers: counts.try_get("buyers")?,
        without_verdict: counts.try_get("without_verdict")?,
        overrides: counts.try_get("overrides")?,
        other_rules: counts.try_get("other_rules")?,
        ..Report::default()
    };
    let mut after = i64::MIN;
    loop {
        let rows = within(
            timeout,
            sqlx::query(PAGE_SQL)
                .bind(RULES_VERSION)
                .bind(after)
                .bind(PAGE)
                .fetch_all(&mut *snapshot),
        )
        .await?;
        for row in &rows {
            let id: i32 = row.try_get("id")?;
            let name: Option<String> = row.try_get("full_name")?;
            let stored = [
                row.try_get::<Option<String>, _>("gender")?,
                Some(row.try_get::<String, _>("method")?),
                row.try_get::<Option<String>, _>("confidence")?,
                row.try_get::<Option<String>, _>("decided_from")?,
            ];
            report.record(id, &stored, classifier.classify(name.as_deref()).texts());
            after = i64::from(id);
        }
        if rows.len() < PAGE as usize {
            break;
        }
    }
    within(timeout, snapshot.commit()).await?;
    Ok(report)
}
