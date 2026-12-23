//! Chain 4's buyers written live by the worker (the plan, revision 4, К2
//! step 4), the last of К2's landings. Once a person has switched
//! `executor:k2:buyers` to `rust`, the buyers step hands KeyCRM's answers
//! over (`core.sync_service.land_buyers`, `core/k2_executor.py`), and this
//! writes them into `bronze.buyers`, `bronze.buyer_contacts` and
//! `app.buyer_gender` as `core.pg_buyers_write.upsert_buyers` writes them,
//! with every side effect of that writer, and answers what it returns.
//!
//! WHAT PYTHON'S WRITER DOES, IN ITS ORDER, AND THIS DOES
//!
//! 1. The step's reading of the answers, the parse, `_refusal` and one row
//!    per id ([`super::plan`]). A buyer `_refusal` refuses is skipped and said
//!    before any connection, as Python skips it.
//! 2. Nothing left to send is answered without a connection: Python's writer
//!    returns before its latch when `_refusal` left no buyer, and lands
//!    nothing when every buyer left holds a stamp asyncpg refuses.
//! 3. Each buyer's verdict decided from the name it is written with, by the
//!    classifier's Rust copy ([`crate::gender`], the owner's decision of
//!    2026-12-05), and the instant the verdicts are stamped with, the
//!    writer's UTC clock, once for the batch: Python's `_verdicts` and
//!    `_now_utc`, before its connection.
//! 4. One connection, waited for [`ACQUIRE_TIMEOUT`] (`ACQUIRE_TIMEOUT_S`),
//!    and from it the write phase's deadline, [`WRITE_DEADLINE`]
//!    (`WRITE_DEADLINE_S`), checked before every portion but the first and
//!    before each buyer written again.
//! 5. Python's portions of [`super::WRITE_PORTION`], each one transaction:
//!    the statement timeout; the chain's three owner rows, checked where
//!    Python claims them ([`k2_live::owned`]); the buyers upserted in id
//!    order, then each one's contacts deleted and written again; the
//!    derivation's mark in a savepoint inside a savepoint, as
//!    `_write_buyer_rows` wraps `pg_derivation.mark`; then the verdicts in a
//!    savepoint of their own, by Python's statement ([`VERDICTS_SQL`]):
//!    beside the name each was decided from, never over a human's decision,
//!    never a rewrite of an equal verdict, at this copy's `RULES_VERSION`.
//!    A Postgres error there rolls the savepoint back and marks the
//!    portion's verdicts stale for the hourly derivation in a second one
//!    ([`STALE_VERDICTS_SQL`]), as `_write_verdicts` does.
//! 6. A portion Postgres refuses with a data error (SQLSTATE class 22) is
//!    written again buyer by buyer, each in a transaction of its own, and a
//!    buyer it still refuses is skipped. A portion holding a stamp asyncpg's
//!    encoder refuses is written buyer by buyer from the start, that buyer
//!    skipped: Python's whole portion fails on it, and none of it lands.
//! 7. With the connection back in the pool, every mark that was dropped is
//!    recorded on the signal's state row, whether or not its transaction
//!    committed: Python records each at once, on a second connection, which
//!    the worker's login has none to spare for.
//!
//! The answer is `upsert_buyers`' return, `{"buyers": n}`, and what it adds
//! to `skipped_out`, under [`SKIPPED_KEY`]: each skipped buyer's id as the
//! payload gave it, in Python's order. Python reads both back as its
//! writer's (`pg_buyers_write.result_of_live_answer`), so `BuyersRefused`,
//! the step's record and its watermark are what Python's write makes them.
//!
//! WHAT IS REFUSED
//!
//! And written by nobody: `Owner` when the chain's owner rows do not all stand
//! (the worker may not claim them), `Write` for everything else:
//!
//! - a batch Python's write raises on, or JSON serde_json does not read;
//! - a classifier whose tables this build cannot use
//!   ([`crate::gender::Unported`]): Python decides the verdicts;
//! - no connection within [`ACQUIRE_TIMEOUT`], the deadline passed, and any
//!   statement that fails other than with a data error. A portion committed
//!   before the failure stays committed, as Python's would. A failure that
//!   passes — a lock the worker's login gives up after its 5 s included,
//!   where Python waits its statement's 30 — is written again by the live
//!   loop (`k2_live::RETRY_BUDGET`); one that does not, or outlasts the
//!   budget, is Python's: it writes the whole batch again, those buyers
//!   too, the same rows and verdicts, a later `mirrored_at`, and one more
//!   mark each.
//!
//! A buyer this port cannot say ([`super::Reason::is_gap`]: an integer past
//! u64 as a contact, a stamp without a zone where the worker knows no zone)
//! is left out of its portion and named in [`SKIPPED_KEY`], the rest of the
//! portion written as Python writes it: never the batch refused (step 5a).
//! A `-0.0` is read as the float Python holds (`k2_journal.encode` writes
//! Python's `-0` as `0`).

use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use chrono::{DateTime, SubsecRound, Utc};
use ks_core::pg::{PgError, within};
use serde_json::{Value, json};
use sqlx::{Acquire, PgConnection, PgPool};

use super::{
    ANSWER_KEY, Batch, BuyerRow, Carried, LIVE_CONTACTS, LIVE_TABLE, delete_contacts_sql,
    insert_contact_sql, plan, upsert_sql,
};
use crate::gender::{self, Classifier, Unported, Verdict};
use crate::k2_live::{self, Reason};

/// The verdicts beside the names, chain 4's third table.
pub const LIVE_VERDICTS: &str = "app.buyer_gender";
/// `pg_buyers_write.CHAIN_TABLES`: the tables whose owner rows Python's
/// transaction claims, and this one checks.
pub const OWNED: [&str; 3] = [LIVE_TABLE, LIVE_CONTACTS, LIVE_VERDICTS];
/// `f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"`.
pub const STATEMENT_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout = '30s'";
/// `pg_buyers_write.ACQUIRE_TIMEOUT_S`: how long the write waits for its
/// connection.
pub const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);
/// `pg_buyers_write.WRITE_DEADLINE_S`: the write phase, from the
/// connection on. The step holds the heavy-job lock while it writes.
pub const WRITE_DEADLINE: Duration = Duration::from_secs(120);
/// The answer's key beside [`ANSWER_KEY`]: the ids `upsert_buyers` appends
/// to `skipped_out`.
pub const SKIPPED_KEY: &str = "skipped";
/// `pg_buyers_write._write_gender_rows`' statement, Python's text
/// (`contract/buyers.json`).
pub const VERDICTS_SQL: &str = "
        INSERT INTO app.buyer_gender AS g
            (buyer_id, gender, method, confidence, decided_from,
             rules_version, decided_at)
        SELECT v.buyer_id, v.gender, v.method, v.confidence, v.decided_from,
               $7, $8
        FROM unnest($1::int[], $2::text[], $3::text[], $4::text[],
                    $5::text[], $6::text[])
             AS v(buyer_id, name, gender, method, confidence, decided_from)
        JOIN bronze.buyers b
          ON b.id = v.buyer_id AND b.full_name IS NOT DISTINCT FROM v.name
        ORDER BY v.buyer_id
        ON CONFLICT (buyer_id) DO UPDATE SET
            gender        = EXCLUDED.gender,
            method        = EXCLUDED.method,
            confidence    = EXCLUDED.confidence,
            decided_from  = EXCLUDED.decided_from,
            rules_version = EXCLUDED.rules_version,
            decided_at    = EXCLUDED.decided_at
        WHERE NOT g.override_by_human
          AND (g.gender, g.method, g.confidence, g.decided_from, g.rules_version)
              IS DISTINCT FROM
              (EXCLUDED.gender, EXCLUDED.method, EXCLUDED.confidence,
               EXCLUDED.decided_from, EXCLUDED.rules_version)
        ";
/// `pg_buyers_write._STALE_VERDICTS`, Python's text: verdicts no rules
/// decided, which the hourly derivation selects again. An UPDATE, never a
/// DELETE, and never over a human's decision.
pub const STALE_VERDICTS_SQL: &str = "
UPDATE app.buyer_gender SET rules_version = 0
WHERE buyer_id = ANY($1::int[]) AND NOT override_by_human
";

/// The live tables' statements, made once. sqlx takes only `&'static str` for
/// a query, so that a text built from data cannot reach one: these are built
/// from the constants above and nothing else.
static LIVE_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(LIVE_TABLE));
static LIVE_DELETE_CONTACTS: LazyLock<String> =
    LazyLock::new(|| delete_contacts_sql(LIVE_CONTACTS));
static LIVE_INSERT_CONTACT: LazyLock<String> = LazyLock::new(|| insert_contact_sql(LIVE_CONTACTS));

/// What the write did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Written {
    /// Buyers written, `upsert_buyers`' return.
    buyers: usize,
    /// Transactions committed.
    transactions: usize,
    /// Of those, how many marked their verdicts stale.
    stale: usize,
}

/// Why one of the write's transactions rolled back.
enum Failed {
    /// A data error (SQLSTATE class 22): the portion is written again buyer
    /// by buyer, the buyer skipped.
    Data(PgError),
    /// Anything else, the owner rows' absence included: the batch is
    /// Python's.
    Refused(Value),
}

fn failed(error: PgError) -> Failed {
    if k2_live::is_data_error(&error) {
        Failed::Data(error)
    } else {
        Failed::Refused(k2_live::write_failed(&error))
    }
}

/// The error's SQLSTATE, never its text: that may quote the value.
fn sqlstate(error: &PgError) -> String {
    match error {
        PgError::Sql(sqlx::Error::Database(database)) => database.code().map_or_else(
            || "a data error".to_owned(),
            |code| format!("SQLSTATE {code}"),
        ),
        _ => "a data error".to_owned(),
    }
}

/// What the write sends with one buyer: its verdict and the clock it is
/// stamped with.
struct Verdicts {
    by_id: HashMap<i32, Verdict>,
    decided_at: DateTime<Utc>,
}

/// К2 step 4: the batch into the live tables as Python's writer writes it,
/// and its answer; or a refusal (`k2_live::refusal`).
pub async fn ship_live(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    let batch = match plan(payloads) {
        Ok(batch) => batch,
        Err(refusal) => return k2_live::refusal(Reason::Write, refusal.to_string()),
    };
    if !batch.unreadable_birthdays.is_empty() {
        let ids: Vec<String> = batch
            .unreadable_birthdays
            .iter()
            .map(Value::to_string)
            .collect();
        tracing::warn!(
            "buyers: {} unreadable birthday(s) stored as NULL, ids [{}]",
            ids.len(),
            ids.join(", ")
        );
    }
    let mut skipped: Vec<Value> = Vec::new();
    for refusal in &batch.skipped {
        tracing::error!("buyers: {refusal}; not written to Postgres");
        skipped.push(refusal.id.clone());
    }
    if !batch.portions.iter().flatten().any(|c| c.row().is_some()) {
        // Every buyer left holds a stamp asyncpg refuses — Python's portions
        // roll back, and so does each buyer written again — or is one this
        // port cannot say.
        for carried in batch.portions.iter().flatten() {
            match carried {
                Carried::Unsent(refusal) if refusal.reason.is_gap() => {
                    tracing::error!("buyers: {refusal}; not written to Postgres");
                }
                Carried::Unsent(refusal) => tracing::error!(
                    "buyers: buyer {} refused by Postgres: DataError",
                    refusal.id
                ),
                Carried::Row(_) => continue,
            }
            if let Carried::Unsent(refusal) = carried {
                skipped.push(refusal.id.clone());
            }
        }
        return answer(0, skipped);
    }
    let classifier = match classifier(Classifier::embedded()) {
        Ok(classifier) => classifier,
        Err(refused) => return refused,
    };
    let verdicts = Verdicts {
        by_id: batch
            .portions
            .iter()
            .flatten()
            .filter_map(Carried::row)
            .map(|row| (row.id, classifier.classify(Some(&row.full_name))))
            .collect(),
        // The writer's clock, `datetime.now(timezone.utc)`: microseconds.
        decided_at: Utc::now().trunc_subsecs(6),
    };
    match write_live(pool, timeout, &batch, &verdicts, &mut skipped).await {
        Ok(written) => {
            tracing::info!(
                "Upserted {} buyers to Postgres live ({} transaction(s), skipped={}, verdicts \
                 marked stale in {})",
                written.buyers,
                written.transactions,
                skipped.len(),
                written.stale
            );
            answer(written.buyers, skipped)
        }
        Err(refused) => refused,
    }
}

/// `upsert_buyers`' return and what it adds to `skipped_out`.
fn answer(written: usize, skipped: Vec<Value>) -> Value {
    json!({ ANSWER_KEY: written, SKIPPED_KEY: skipped })
}

/// The classifier, or the batch refused for Python to decide its verdicts.
fn classifier(embedded: Result<Classifier, Unported>) -> Result<Classifier, Value> {
    embedded.map_err(|unported| {
        k2_live::refusal(
            Reason::Write,
            format!("{unported}: Python writes the batch and decides its verdicts"),
        )
    })
}

/// The connection, the portions on it, and then, with it given back, the
/// marks that were dropped recorded.
async fn write_live(
    pool: &PgPool,
    timeout: Duration,
    batch: &Batch,
    verdicts: &Verdicts,
    skipped: &mut Vec<Value>,
) -> Result<Written, Value> {
    let mut dropped: Vec<String> = Vec::new();
    let written = match within(ACQUIRE_TIMEOUT, pool.acquire()).await {
        Ok(mut conn) => {
            let deadline = Instant::now() + WRITE_DEADLINE;
            let written = portions(
                &mut conn,
                timeout,
                batch,
                verdicts,
                deadline,
                skipped,
                &mut dropped,
            )
            .await;
            drop(conn);
            written
        }
        Err(error) => Err(k2_live::refusal(
            Reason::Write,
            format!(
                "no connection of the worker's pool within {} s: {error}",
                ACQUIRE_TIMEOUT.as_secs()
            ),
        )),
    };
    for why in &dropped {
        k2_live::mark_dropped(pool, timeout, why).await;
    }
    written
}

/// Python's portions, each its own transaction, a refused one written
/// again buyer by buyer, under the write phase's deadline.
async fn portions(
    conn: &mut PgConnection,
    timeout: Duration,
    batch: &Batch,
    verdicts: &Verdicts,
    deadline: Instant,
    skipped: &mut Vec<Value>,
    dropped: &mut Vec<String>,
) -> Result<Written, Value> {
    let total: usize = batch.portions.iter().map(Vec::len).sum();
    let mut done = Written::default();
    let mut begun = 0;
    for (index, portion) in batch.portions.iter().enumerate() {
        if index > 0 && Instant::now() > deadline {
            return Err(after(
                passed(&format!("with {} buyer(s) unwritten", total - begun)),
                done,
            ));
        }
        begun += portion.len();
        // A buyer this port cannot say is left out, and named: Python's
        // portion writes it.
        for carried in portion {
            if let Carried::Unsent(refusal) = carried
                && refusal.reason.is_gap()
            {
                tracing::error!("buyers: {refusal}; not written to Postgres");
                skipped.push(refusal.id.clone());
            }
        }
        let rows: Vec<&BuyerRow> = portion.iter().filter_map(Carried::row).collect();
        let fails = portion.iter().any(Carried::fails_the_portion);
        if rows.is_empty() && !fails {
            continue;
        }
        if fails {
            // Python sends it, asyncpg raises, and the portion rolls back.
            tracing::warn!(
                "buyers: a portion of {} holds a stamp asyncpg refuses; writing it buyer by buyer",
                portion.len()
            );
        } else {
            match transaction(conn, timeout, &rows, verdicts, dropped).await {
                Ok(stale) => {
                    done.add(rows.len(), stale);
                    continue;
                }
                Err(Failed::Data(error)) => tracing::warn!(
                    "buyers: a portion of {} was refused ({}); writing it buyer by buyer",
                    portion.len(),
                    sqlstate(&error)
                ),
                Err(Failed::Refused(refused)) => return Err(after(refused, done)),
            }
        }
        for carried in portion {
            if Instant::now() > deadline {
                return Err(after(
                    passed("while retrying a refused portion buyer by buyer"),
                    done,
                ));
            }
            match carried {
                // Named above.
                Carried::Unsent(refusal) if refusal.reason.is_gap() => {}
                Carried::Unsent(refusal) => {
                    // The id only: the value may be somebody's phone.
                    tracing::error!(
                        "buyers: buyer {} refused by Postgres: DataError",
                        refusal.id
                    );
                    skipped.push(refusal.id.clone());
                }
                Carried::Row(row) => {
                    match transaction(conn, timeout, &[row.as_ref()], verdicts, dropped).await {
                        Ok(stale) => done.add(1, stale),
                        Err(Failed::Data(error)) => {
                            tracing::error!(
                                "buyers: buyer {} refused by Postgres: {}",
                                row.id,
                                sqlstate(&error)
                            );
                            skipped.push(json!(row.id));
                        }
                        Err(Failed::Refused(refused)) => return Err(after(refused, done)),
                    }
                }
            }
        }
    }
    Ok(done)
}

impl Written {
    fn add(&mut self, buyers: usize, stale: bool) {
        self.buyers += buyers;
        self.transactions += 1;
        self.stale += usize::from(stale);
    }
}

/// `upsert_buyers`' `TimeoutError`, as the refusal's words.
fn passed(how: &str) -> Value {
    k2_live::refusal(
        Reason::Write,
        format!(
            "TimeoutError: buyers: the write phase passed {}s {how}",
            WRITE_DEADLINE.as_secs()
        ),
    )
}

/// A refusal after earlier transactions committed says so: Python writes
/// the whole batch again, those buyers too.
fn after(mut refused: Value, done: Written) -> Value {
    if done.buyers > 0
        && let Some(Value::String(why)) = refused.get_mut(k2_live::REFUSED)
    {
        why.push_str(&format!(
            "; {} buyer(s) of {} earlier transaction(s) stay committed, and Python writes them \
             again with the rest",
            done.buyers, done.transactions
        ));
    }
    refused
}

/// One of Python's transactions — a portion, or one buyer of a portion
/// written again — statement for statement. Whether it marked its verdicts
/// stale, or why it rolled back: explicitly, before the next transaction
/// begins on the same connection. A mark it dropped is pushed on `dropped`
/// whatever becomes of it.
async fn transaction(
    conn: &mut PgConnection,
    timeout: Duration,
    rows: &[&BuyerRow],
    verdicts: &Verdicts,
    dropped: &mut Vec<String>,
) -> Result<bool, Failed> {
    let mut tx = within(timeout, (&mut *conn).begin())
        .await
        .map_err(failed)?;
    match statements(&mut tx, timeout, rows, verdicts, dropped).await {
        Ok(stale) => {
            within(timeout, tx.commit()).await.map_err(failed)?;
            Ok(stale)
        }
        Err(failure) => {
            // A rollback that fails leaves the connection to the pool's
            // own reset; the batch is refused either way.
            if let Err(error) = within(timeout, tx.rollback()).await {
                tracing::warn!("buyers: a refused transaction did not roll back cleanly: {error}");
            }
            Err(failure)
        }
    }
}

/// The transaction's statements, in Python's order.
async fn statements(
    tx: &mut PgConnection,
    timeout: Duration,
    rows: &[&BuyerRow],
    verdicts: &Verdicts,
    dropped: &mut Vec<String>,
) -> Result<bool, Failed> {
    within(
        timeout,
        sqlx::query(STATEMENT_TIMEOUT_SQL).execute(&mut *tx),
    )
    .await
    .map_err(failed)?;
    // Where Python claims the owner rows: a claim of rows that stand writes
    // nothing, and the worker may write none.
    k2_live::owned(tx, timeout, &OWNED)
        .await
        .map_err(Failed::Refused)?;
    write_rows(tx, timeout, rows).await.map_err(failed)?;
    // Last of the rows, in a savepoint of its own around `mark`'s: no mark
    // without the rows, and a mark that fails costs nothing else.
    let mut outer = within(timeout, (&mut *tx).begin()).await.map_err(failed)?;
    if let Err(why) = k2_live::mark(&mut outer).await {
        dropped.push(why);
    }
    within(timeout, outer.commit()).await.map_err(failed)?;
    write_verdicts(tx, timeout, rows, verdicts)
        .await
        .map_err(failed)
}

/// `_write_buyer_rows`' rows, on the caller's transaction: the buyers
/// upserted in the portion's id order, then each one's contacts deleted and
/// written again.
async fn write_rows(
    conn: &mut PgConnection,
    timeout: Duration,
    rows: &[&BuyerRow],
) -> Result<(), PgError> {
    for row in rows {
        within(
            timeout,
            sqlx::query(LIVE_UPSERT.as_str())
                .bind(row.id)
                .bind(&row.full_name)
                .bind(row.birthday)
                .bind(&row.note)
                .bind(&row.phone)
                .bind(&row.email)
                .bind(row.manager_id)
                .bind(row.company_id)
                .bind(&row.company_name)
                .bind(&row.city)
                .bind(&row.region)
                .bind(&row.loyalty_program_name)
                .bind(&row.loyalty_level_name)
                .bind(row.loyalty_discount_sent())
                .bind(row.loyalty_amount_sent())
                .bind(row.created_at)
                .bind(row.updated_at)
                .execute(&mut *conn),
        )
        .await?;
    }
    for row in rows {
        within(
            timeout,
            sqlx::query(LIVE_DELETE_CONTACTS.as_str())
                .bind(row.id)
                .execute(&mut *conn),
        )
        .await?;
        for contact in &row.contacts {
            within(
                timeout,
                sqlx::query(LIVE_INSERT_CONTACT.as_str())
                    .bind(row.id)
                    .bind(contact.contact_type)
                    .bind(&contact.value)
                    .bind(contact.is_primary)
                    .execute(&mut *conn),
            )
            .await?;
        }
    }
    Ok(())
}

/// `_write_verdicts`: the rows' verdicts in a savepoint, by Python's
/// statement; on a Postgres error, the savepoint rolled back and the rows'
/// verdicts marked stale in a second one, the error said. Whether they were
/// marked stale. An error that is not Postgres's, or a stale mark that
/// fails, is the transaction's.
async fn write_verdicts(
    conn: &mut PgConnection,
    timeout: Duration,
    rows: &[&BuyerRow],
    verdicts: &Verdicts,
) -> Result<bool, PgError> {
    // In `buyer_id` order, as every buyer write takes its locks: a portion's
    // rows are.
    let ids: Vec<i32> = rows.iter().map(|row| row.id).collect();
    let names: Vec<&str> = rows.iter().map(|row| row.full_name.as_str()).collect();
    let decided: Vec<[Option<&'static str>; 4]> = rows
        .iter()
        .map(|row| {
            verdicts
                .by_id
                .get(&row.id)
                .map_or([None; 4], Verdict::texts)
        })
        .collect();
    let column = |i: usize| -> Vec<Option<&'static str>> { decided.iter().map(|v| v[i]).collect() };
    let mut savepoint = within(timeout, (&mut *conn).begin()).await?;
    let written = within(
        timeout,
        sqlx::query(VERDICTS_SQL)
            .bind(&ids)
            .bind(&names)
            .bind(column(0))
            .bind(column(1))
            .bind(column(2))
            .bind(column(3))
            .bind(gender::RULES_VERSION)
            .bind(verdicts.decided_at)
            .execute(&mut *savepoint),
    )
    .await;
    match written {
        Ok(_) => {
            within(timeout, savepoint.commit()).await?;
            Ok(false)
        }
        Err(PgError::Sql(sqlx::Error::Database(error))) => {
            within(timeout, savepoint.rollback()).await?;
            tracing::error!(
                "gender derivation failed inline for {} buyer(s): SQLSTATE {}; their verdicts \
                 are marked stale for the hourly derivation",
                rows.len(),
                error.code().as_deref().unwrap_or("?")
            );
            let mut stale = within(timeout, (&mut *conn).begin()).await?;
            within(
                timeout,
                sqlx::query(STALE_VERDICTS_SQL)
                    .bind(&ids)
                    .execute(&mut *stale),
            )
            .await?;
            within(timeout, stale.commit()).await?;
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    //! What the harness cannot say first: the answer's shape and the
    //! batches left to Python. The write itself is the two-database
    //! harness's (`tests/integration/test_rust_k2_live.py`), the statements'
    //! texts the contract's (`tests/k2_buyers_contract.rs`).

    use super::*;

    #[test]
    fn the_answer_is_upsert_buyers_return_and_never_the_protocols_refusal() {
        let answered = answer(2, vec![json!(5.0), json!(true), json!("7"), Value::Null]);
        assert_eq!(
            answered,
            json!({ "buyers": 2, "skipped": [5.0, true, "7", null] })
        );
        assert!(
            answered.get(k2_live::REFUSED).is_none(),
            "Python would write the batch again"
        );
    }

    #[test]
    fn a_buyer_this_port_cannot_say_is_one_buyer_never_the_batch() {
        let past: Value = serde_json::from_str("100000000000000000000").unwrap();
        let payloads = [json!({ "id": 1 }), json!({ "id": 2, "phone": ["p", past] })];
        let batch = plan(&payloads).unwrap();
        let carried: Vec<&Carried> = batch.portions.iter().flatten().collect();
        assert!(carried[0].row().is_some());
        assert!(matches!(carried[1], Carried::Unsent(r) if r.reason.is_gap()));
        assert!(
            !carried[1].fails_the_portion(),
            "Python's portion writes it"
        );
        // A stamp without a zone is read in Python's zone, UTC here.
        let naive = [json!({ "id": 2, "created_at": "2024-01-05T10:00:00" })];
        let batch = plan(&naive).unwrap();
        let row = batch.portions[0][0].row().expect("a naive stamp is read");
        assert_eq!(
            row.created_at.map(|at| at.to_rfc3339()).as_deref(),
            Some("2024-01-05T10:00:00+00:00")
        );
    }

    #[test]
    fn a_minus_zero_the_journal_hands_over_is_pythons_float() {
        let minus_zero: Value = serde_json::from_str("-0.0").unwrap();
        // As an id, a float, which `_refusal` refuses: the buyer skipped.
        let payloads = [json!({ "id": 9 }), json!({ "id": minus_zero.clone() })];
        assert_eq!(plan(&payloads).unwrap().skipped.len(), 1);
        // As a phone, its `str()`.
        let payloads = [json!({ "id": 1, "phone": ["p", minus_zero] })];
        let batch = plan(&payloads).unwrap();
        let row = batch.portions[0][0].row().expect("written");
        assert_eq!(row.phone.as_deref(), Some("p"));
        assert!(
            batch.portions[0][0]
                .row()
                .is_some_and(|row| row.contacts.iter().any(|c| c.value == "-0.0")),
            "{row:?}"
        );
    }

    #[test]
    fn a_classifier_this_build_cannot_use_leaves_the_batch_to_python() {
        let refused = classifier(Err(Unported::Tables("no tables".to_owned()))).unwrap_err();
        assert_eq!(refused["reason"], "write", "a named reason");
        assert_eq!(
            refused[k2_live::REFUSED],
            "the gender classifier is not ported: no tables: Python writes the batch and \
             decides its verdicts"
        );
        assert!(classifier(Classifier::embedded()).is_ok(), "this build's");
    }

    #[test]
    fn a_refusal_after_a_commit_says_python_writes_those_again() {
        let refused = k2_live::refusal(Reason::Write, "no");
        assert_eq!(after(refused.clone(), Written::default()), refused);
        let later = after(
            refused,
            Written {
                buyers: 500,
                transactions: 1,
                stale: 0,
            },
        );
        assert_eq!(
            later[k2_live::REFUSED],
            "no; 500 buyer(s) of 1 earlier transaction(s) stay committed, and Python writes \
             them again with the rest"
        );
        assert_eq!(later["reason"], "write");
        assert_eq!(
            passed("with 3 buyer(s) unwritten")[k2_live::REFUSED],
            "TimeoutError: buyers: the write phase passed 120s with 3 buyer(s) unwritten"
        );
    }

    #[test]
    fn the_owner_rows_are_the_chains_three_tables() {
        assert_eq!(
            OWNED,
            ["bronze.buyers", "bronze.buyer_contacts", "app.buyer_gender"]
        );
        assert!(VERDICTS_SQL.contains(&format!("INSERT INTO {LIVE_VERDICTS} AS g")));
        assert!(STALE_VERDICTS_SQL.contains(&format!("UPDATE {LIVE_VERDICTS} SET")));
    }

    #[test]
    fn the_live_statements_name_the_live_tables() {
        assert!(LIVE_UPSERT.starts_with("\nINSERT INTO bronze.buyers ("));
        assert_eq!(
            *LIVE_DELETE_CONTACTS,
            "DELETE FROM bronze.buyer_contacts WHERE buyer_id = $1"
        );
        assert!(LIVE_INSERT_CONTACT.starts_with("\nINSERT INTO bronze.buyer_contacts ("));
    }

    #[test]
    fn nothing_to_send_is_answered_as_python_returns_it() {
        // `_refusal` skips both, before any portion: no connection taken.
        let skipped = [json!({ "id": "1" }), json!({ "id": "2" })];
        let batch = plan(&skipped).unwrap();
        assert!(!batch.portions.iter().flatten().any(|c| c.row().is_some()));
        assert_eq!(
            batch
                .skipped
                .iter()
                .map(|r| r.id.clone())
                .collect::<Vec<_>>(),
            [json!("1"), json!("2")]
        );
    }
}
