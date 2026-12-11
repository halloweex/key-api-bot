//! Chain 3's orders written live by the worker (the plan, revision 4, К2
//! step 4). Once a person has switched `executor:k2:orders` to `rust`,
//! Python's order step hands its batch over (`core.sync_service.land_orders`,
//! `core/k2_executor.py`), and this writes it into `bronze.orders`,
//! `bronze.order_products` and `bronze.expenses` as
//! `core.pg_orders_write.upsert_orders_with_expenses` writes them, with every
//! side effect of that writer, and answers what it returns.
//!
//! WHAT PYTHON'S WRITER DOES, IN ITS ORDER, AND THIS DOES
//!
//! 1. The parse, the judgement and the batch's rules: the shadow's
//!    ([`plan_into`]), what is skipped said as not written to Postgres.
//! 2. A batch with no order, expense or listing left answers before a
//!    connection is taken.
//! 3. The read before the latch (`_already_in_state`), on the connection
//!    the write then takes, unlocked: the orders' stored `updated_at`, then,
//!    when no order would be written, the stored expenses the batch's are
//!    compared with. A batch with nothing to write or delete answers from
//!    that read: no transaction, and no owner row looked at, as Python's
//!    takes no latch.
//! 4. One transaction (one per order after a value Postgres refuses, as
//!    below): the statement timeout; the chain's four owner rows,
//!    checked where Python claims them ([`k2_live::owned`]); the decider's
//!    read under lock; the expenses' read under lock, the stale ones
//!    deleted, what was deleted kept in `app.expense_deletions` under a
//!    savepoint of its own with its stamp `capture.app.expense_deletions`
//!    (none while `KS_ANALYTICS_CAPTURES` says off; a capture that fails is
//!    rolled back alone, said at ERROR and stamped on that row, and the
//!    write carries on, as Python's does), the expenses that are
//!    new or moved written and `bronze.expenses` stamped; then the headers,
//!    a version of every one that moved archived in `app.order_versions` by
//!    Python's own statement (`change`, or `create` for a first sighting),
//!    the lines deleted and laid down again, the two watermarks, and the
//!    derivation's mark in a savepoint inside a savepoint, as
//!    `_write_order_rows` wraps `pg_derivation.mark`.
//! 5. After the commit, with the connection back in the pool, a mark that
//!    was dropped is recorded on the signal's state row (Python records it
//!    at once, on a second connection, which the worker's login has none
//!    to spare for); the deleted expenses are said at INFO.
//!
//! A value Postgres refuses (`DataError`) rolls the transaction back, and
//! the batch is written again as Python writes it (`_one_by_one`): each
//! order with its own expenses and listing in a transaction of its own,
//! then the expenses and listings of no order in the batch, together. An
//! order that fails alone is refused, `Postgres refused: DataError`, in
//! [`REFUSED_ORDERS_KEY`] and counted in [`FAILED_KEY`]; the others are
//! written. Every row this port writes has passed Python's judgement, so
//! the two values asyncpg's encoder refuses (a timestamp outside years
//! 1..9999, an expense amount past 16 383 places) are found before they
//! are sent, where Python's encoder raises.
//!
//! The answer is `UpsertResult` with the expenses in their state, under keys
//! Python reads back as its writer's own return
//! (`pg_orders_write.result_of_live_answer`). Its refused orders are under
//! [`REFUSED_ORDERS_KEY`], never `refused`: that key is the protocol's word
//! for a batch the worker leaves to Python ([`k2_live::REFUSED`]).
//!
//! AN ORDER REFUSED COSTS THAT ORDER ALONE (К2 step 5)
//!
//! An order Python's parse or judgement refuses is answered in
//! [`REFUSED_ORDERS_KEY`] as `[id, why]` and counted in [`FAILED_KEY`], in
//! the order Python's `refusals` dict holds them, and the rest of the batch
//! is written. Nothing parses the words: the repairs ledger them in
//! `app.order_backfill_misses` behind a `Postgres refused: ` of their own,
//! and the log says them. So they are Python's where Python writes them,
//! word for word (`_row_refusal`, `pg_numeric.refusal`; `contract/orders.json`
//! holds them), and the worker's own behind Python's prefix where Python's
//! are CPython's exception text: `unparseable: <field>`,
//! [`UNPARSEABLE_EXPENSES`]. A whole number past 64 bits, which serde_json
//! reads as a float, is worded as the int `json.dumps` writes it as.
//!
//! An order holding a value this port does not read — in `discount_data`
//! two keys that are one without NUL or a whole number of 2^63 or more, or
//! `Decimal()` of an exponent of 10^9 or more — is one Python writes and the
//! worker cannot: refused alone, [`UNREAD`], its expenses and listing with
//! it, and counted unparseable, so that a window of nothing else fails its
//! step (`OrdersRefused`) rather than moving the watermark past it. A refused
//! expense is skipped and said, as Python skips it: it changes no answer.
//!
//! WHAT IS LEFT TO PYTHON
//!
//! Refused whole, before anything is written or with what was begun rolled
//! back, for Python to write the batch itself:
//!
//! - a batch the shadow refuses for a reason that is not one order's: JSON
//!   serde_json does not read, a timestamp without an offset where the
//!   worker's zone is one this build cannot name, an expense listing under
//!   an order id past int4, or a batch Python's write raises on;
//! - any statement that fails other than with a data error. A failure that
//!   passes (a lost connection, a lock or a deadlock) is written again by
//!   the live loop first (`k2_live::RETRY_BUDGET`);
//! - a chain whose owner rows do not all stand: Python claims them, and
//!   writes the chain's marker, which the worker cannot reach.
//!
//! One connection of the worker's pool at a time: the read before the latch
//! and the transaction take the same one, and it is back in the pool before
//! a dropped mark is recorded.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, Utc};
use ks_core::pg::{PgError, within};
use ks_core::watermark;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::{Acquire, PgConnection, PgPool, Postgres, Transaction};

use super::expenses::{self, ExpenseRow};
use super::{
    ANSWER_KEY, Deleted, Gaps, Group, LIVE_EXPENSES_DELETE, LIVE_EXPENSES_STORED,
    LIVE_EXPENSES_STORED_IDLE, LIVE_EXPENSES_UPSERT, LIVE_LINES_DELETE, LIVE_LINES_INSERT,
    LIVE_STORED, LIVE_STORED_IDLE, LIVE_UPSERT, LineRow, Mode, OrderRow, POSTGRES_REFUSED, Plan,
    StoredExpense, decide, in_range, int_json, plan_into, stored_expense, unsendable, utc,
};
#[cfg(doc)]
use super::{UNPARSEABLE_EXPENSES, UNREAD};
use crate::catalogue_versions::captures_on;
use crate::k2_live::{self, Reason};

/// `pg_orders_write.CHAIN_TABLES`: the tables whose owner rows Python's
/// transaction claims, and this one checks.
pub const OWNED: [&str; 4] = [
    "bronze.orders",
    "bronze.order_products",
    "bronze.expenses",
    "app.order_backfill_misses",
];
/// Where a skipped order or expense is said not to be written, as Python's
/// writer says it.
pub const INTO: &str = "Postgres";
/// `f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"`.
pub const STATEMENT_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout = '60s'";
/// The archive of order versions, and what a header that moved is called
/// there: `pg_order_versions.CHANGE`, the label the writer passes.
pub const LIVE_VERSIONS: &str = "app.order_versions";
pub const VERSION_KIND: &str = "change";
/// `pg_order_versions.CAPTURE_SQL`, Python's text (`contract/orders.json`).
pub const VERSIONS_CAPTURE_SQL: &str = "
WITH latest AS (
    SELECT DISTINCT ON (order_id) order_id, source_id, status_id, status_group_id, grand_total, ordered_at, buyer_id, manager_id, manager_comment, promocode
    FROM app.order_versions
    WHERE order_id = ANY($1::int[])
    ORDER BY order_id, captured_at DESC, id DESC
)
INSERT INTO app.order_versions (order_id, kind, source_id, status_id, status_group_id, grand_total, ordered_at, buyer_id, manager_id, manager_comment, promocode, updated_at)
SELECT o.id,
       CASE WHEN l.order_id IS NULL THEN 'create' ELSE $2::text END,
       o.source_id, o.status_id, o.status_group_id, o.grand_total, o.ordered_at, o.buyer_id, o.manager_id, o.manager_comment, o.promocode, o.updated_at
FROM bronze.orders o
LEFT JOIN latest l ON l.order_id = o.id
WHERE o.id = ANY($1::int[])
  AND (l.order_id IS NULL
       OR ROW(o.source_id, o.status_id, o.status_group_id, o.grand_total, o.ordered_at, o.buyer_id, o.manager_id, o.manager_comment, o.promocode) IS DISTINCT FROM ROW(l.source_id, l.status_id, l.status_group_id, l.grand_total, l.ordered_at, l.buyer_id, l.manager_id, l.manager_comment, l.promocode))
RETURNING order_id
";
/// The expenses' deletions kept (revision 0036, `CAPTURES`), their row in
/// `meta.mirror_state` (`analytics_captures.state_row`) and
/// `pg_orders_write._EXPENSE_DELETIONS_CAPTURE_SQL`, Python's text.
pub const LIVE_DELETIONS: &str = "app.expense_deletions";
pub const DELETIONS_STATE: &str = "capture.app.expense_deletions";
pub const DELETIONS_CAPTURE_SQL: &str = "INSERT INTO app.expense_deletions (expense_id, order_id, expense_type_id, amount) SELECT * FROM unnest($1::int[], $2::int[], $3::int[], $4::numeric[])";
/// `analytics_captures.CAPTURE_TIMEOUT_S`: each of the capture's
/// statements, its stamp included.
pub const CAPTURE_TIMEOUT: Duration = Duration::from_secs(5);
/// [`CAPTURE_TIMEOUT`] as Postgres bounds each statement of the capture's
/// savepoint: asyncpg's `timeout=` cancels a statement on the server, which
/// dropping sqlx's future does not. A test holds the two equal.
pub const CAPTURE_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout = '5s'";
/// The answer's keys beside [`ANSWER_KEY`], `UpsertResult.count`: its other
/// fields, then the expenses in their state, the writer's second return.
pub const CHANGED_KEY: &str = "changed_ids";
pub const SKIPPED_KEY: &str = "skipped_unchanged";
pub const FAILED_KEY: &str = "failed";
pub const DEFERRED_KEY: &str = "deferred_to_full_sync";
pub const REFUSED_ORDERS_KEY: &str = "refused_orders";
pub const UNPARSEABLE_KEY: &str = "unparseable";
pub const DELETED_KEY: &str = "expenses_deleted";
pub const EXPENSES_KEY: &str = "expenses";
/// What the write did, in `UpsertResult`'s terms.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Written {
    /// The orders written, in the batch's order: `changed_ids`.
    written: Vec<i32>,
    skipped: usize,
    deferred: usize,
    /// The expenses the batch carries, in their state once it committed.
    expenses: usize,
    deleted: Vec<Deleted>,
    /// Versions archived, for the log.
    versions: usize,
    /// The orders Postgres refused alone, in the batch's order:
    /// `Postgres refused: DataError` each.
    refused: Vec<i32>,
}

impl Written {
    /// One committed transaction's, added to the batch's.
    fn absorb(&mut self, one: Written) {
        self.written.extend(one.written);
        self.skipped += one.skipped;
        self.deferred += one.deferred;
        self.expenses += one.expenses;
        self.deleted.extend(one.deleted);
        self.versions += one.versions;
    }
}

/// Why a transaction stopped: a value Postgres refuses, which Python meets
/// by writing the batch order by order, or a refusal for Python to write
/// the batch itself (`k2_live::refusal`).
enum Stop {
    Data(String),
    Refused(Value),
}

impl From<Value> for Stop {
    fn from(refusal: Value) -> Stop {
        Stop::Refused(refusal)
    }
}

/// A statement's failure: a data error stops the transaction for the
/// batch to be written order by order, any other is the batch refused.
fn stopped(error: PgError) -> Stop {
    if k2_live::is_data_error(&error) {
        Stop::Data(error.to_string())
    } else {
        Stop::Refused(k2_live::write_failed(&error))
    }
}

/// К2 step 4: the batch into the live tables as Python's writer writes it,
/// and its answer; or a refusal (`k2_live::refusal`) for Python to write it.
pub async fn ship_live(pool: &PgPool, timeout: Duration, payloads: &[Value], mode: Mode) -> Value {
    let plan = match plan_into(payloads, mode, INTO, Gaps::Order) {
        Ok(plan) => plan,
        Err(refused) => return k2_live::refusal(Reason::Write, refused.to_string()),
    };
    if plan.orders.is_empty() && plan.expenses.is_empty() && plan.listed.is_empty() {
        return answer(&plan, &Written::default());
    }
    match write_live(pool, timeout, &plan, mode).await {
        Ok(written) => {
            // Said once the transaction that deleted them has committed, as
            // Python says them: what the stale rows were worth.
            for (id, order_id, _, amount) in &written.deleted {
                tracing::info!(
                    "orders: expense {id} of order {order_id} deleted, amount {amount}: KeyCRM \
                     no longer lists it"
                );
            }
            tracing::info!(
                "Upserted {}/{} orders to Postgres live (written={}, skipped_unchanged={}, \
                 deferred_to_full_sync={}, refused={}, versions={}, expenses={}, \
                 expenses_deleted={})",
                written.written.len() + written.skipped,
                plan.orders.len(),
                written.written.len(),
                written.skipped,
                written.deferred,
                written.refused.len(),
                written.versions,
                written.expenses,
                written.deleted.len()
            );
            answer(&plan, &written)
        }
        Err(refused) => refused,
    }
}

/// `UpsertResult` and the expenses in their state, as the worker answers
/// them: the orders the parse and the judgement refused, each with why, in
/// the order Python's `refusals` holds them, then those Postgres refused
/// alone, `Postgres refused: DataError`.
fn answer(plan: &Plan, written: &Written) -> Value {
    let refused: Vec<Value> = plan
        .refusals
        .iter()
        .map(|(id, why)| json!([int_json(id), why]))
        .chain(
            written
                .refused
                .iter()
                .map(|id| json!([id, POSTGRES_REFUSED])),
        )
        .collect();
    json!({
        ANSWER_KEY: written.written.len() + written.skipped,
        CHANGED_KEY: written.written,
        SKIPPED_KEY: written.skipped,
        FAILED_KEY: plan.refusals.len() + plan.unidentified + written.refused.len(),
        DEFERRED_KEY: written.deferred,
        REFUSED_ORDERS_KEY: refused,
        UNPARSEABLE_KEY: plan.unparsed.len() + plan.unidentified,
        DELETED_KEY: written.deleted.len(),
        EXPENSES_KEY: written.expenses,
    })
}

fn failed(error: PgError) -> Value {
    k2_live::write_failed(&error)
}

/// The read before the latch and, unless it answers, the transactions, on
/// one connection: the whole batch, or after a value Postgres refuses one
/// per order and one for the rest (`_one_by_one`); then each dropped mark
/// recorded, the connection given back.
async fn write_live(
    pool: &PgPool,
    timeout: Duration,
    plan: &Plan,
    mode: Mode,
) -> Result<Written, Value> {
    let mut conn = within(timeout, pool.acquire()).await.map_err(failed)?;
    if let Some(idle) = idle(&mut conn, timeout, plan, mode).await.map_err(failed)? {
        return Ok(idle);
    }
    let mut done = Written::default();
    let mut dropped: Vec<String> = Vec::new();
    let mut groups: VecDeque<Group> = VecDeque::from([Group::all(plan)]);
    let mut one_by_one = false;
    while let Some(group) = groups.pop_front() {
        let mut tx = within(timeout, (&mut *conn).begin())
            .await
            .map_err(failed)?;
        let stop = match write_in(&mut tx, timeout, plan, &group, mode).await {
            Ok((written, marked)) => match within(timeout, tx.commit()).await {
                Ok(()) => {
                    done.absorb(written);
                    if let Err(why) = marked {
                        dropped.push(why);
                    }
                    continue;
                }
                Err(error) => stopped(error),
            },
            Err(stop) => {
                // Rolled back, as Python's `async with conn.transaction()`
                // is; a rollback that fails leaves the connection to the
                // next `begin`, which says so.
                let _ = within(timeout, tx.rollback()).await;
                stop
            }
        };
        let why = match stop {
            Stop::Refused(refusal) => return Err(refusal),
            Stop::Data(why) => why,
        };
        if !one_by_one {
            one_by_one = true;
            groups = Group::one_by_one(plan);
            tracing::warn!(
                "orders: a batch of {} order(s) was refused (DataError: {why}); writing it \
                 order by order",
                plan.orders.len()
            );
            continue;
        }
        if group.orders.is_empty() {
            let ids: Vec<i32> = group
                .expenses
                .iter()
                .map(|&i| plan.expenses[i].id)
                .collect();
            tracing::error!("orders: expense(s) {ids:?} refused by Postgres: DataError ({why})");
        }
        for &i in &group.orders {
            let id = plan.orders[i].0.id;
            tracing::error!("orders: order {id} refused by Postgres: DataError ({why})");
            done.refused.push(id);
        }
    }
    drop(conn);
    for why in dropped {
        k2_live::mark_dropped(pool, timeout, &why).await;
    }
    Ok(done)
}

/// `_stored_stamps`: `{id: updated_at}` of the ids Postgres holds, read by
/// `sql`, locked or not; nothing asked for no ids.
async fn stamps(
    conn: &mut PgConnection,
    timeout: Duration,
    sql: &'static str,
    rows: &[&OrderRow],
) -> Result<HashMap<i32, Option<NaiveDateTime>>, PgError> {
    let mut ids: Vec<i32> = rows.iter().map(|row| row.id).collect();
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let held: Vec<(i32, Option<DateTime<Utc>>)> =
        within(timeout, sqlx::query_as(sql).bind(&ids).fetch_all(conn)).await?;
    Ok(held
        .into_iter()
        .map(|(id, at)| (id, at.map(|at| at.naive_utc())))
        .collect())
}

/// `_stored_expenses`: the stored rows a batch's expenses are compared
/// with, read by `sql`, locked or not; nothing asked for neither a listing
/// nor an expense.
async fn stored_expenses(
    conn: &mut PgConnection,
    timeout: Duration,
    sql: &'static str,
    listed: &BTreeSet<i32>,
    costs: &[&ExpenseRow],
) -> Result<Vec<ExpenseRow>, PgError> {
    let listed: Vec<i32> = listed.iter().copied().collect();
    let mut ids: Vec<i32> = costs.iter().map(|cost| cost.id).collect();
    ids.sort_unstable();
    ids.dedup();
    if listed.is_empty() && ids.is_empty() {
        return Ok(Vec::new());
    }
    let held: Vec<StoredExpense> = within(
        timeout,
        sqlx::query_as(sql).bind(&listed).bind(&ids).fetch_all(conn),
    )
    .await?;
    Ok(held.into_iter().map(stored_expense).collect())
}

/// `_already_in_state`: what the batch answers when it would write and
/// delete nothing, read unlocked before any transaction; None when it
/// would.
async fn idle(
    conn: &mut PgConnection,
    timeout: Duration,
    plan: &Plan,
    mode: Mode,
) -> Result<Option<Written>, PgError> {
    let mut written = Written {
        expenses: plan.expenses.len(),
        ..Written::default()
    };
    if !plan.orders.is_empty() {
        let rows: Vec<&OrderRow> = plan.orders.iter().map(|(row, _)| row).collect();
        let stored = stamps(&mut *conn, timeout, LIVE_STORED_IDLE.as_str(), &rows).await?;
        let (write, skipped, deferred) = decide(&rows, &stored, mode);
        if !write.is_empty() {
            return Ok(None);
        }
        written.skipped = skipped.len();
        written.deferred = deferred;
    }
    if !plan.expenses.is_empty() || !plan.listed.is_empty() {
        let costs: Vec<&ExpenseRow> = plan.expenses.iter().collect();
        let held = stored_expenses(
            &mut *conn,
            timeout,
            LIVE_EXPENSES_STORED_IDLE.as_str(),
            &plan.listed,
            &costs,
        )
        .await?;
        let (write, gone) = expenses::changes(&costs, &plan.listed, &plan.all_listed, &held);
        if !write.is_empty() || !gone.is_empty() {
            return Ok(None);
        }
    }
    Ok(Some(written))
}

/// The writer's transaction for one group of the batch, statement for
/// statement; what it did, and whether the derivation's mark held.
async fn write_in(
    tx: &mut Transaction<'_, Postgres>,
    timeout: Duration,
    plan: &Plan,
    group: &Group,
    mode: Mode,
) -> Result<(Written, Result<(), String>), Stop> {
    within(
        timeout,
        sqlx::query(STATEMENT_TIMEOUT_SQL).execute(&mut **tx),
    )
    .await
    .map_err(stopped)?;
    // Where Python claims the owner rows: a claim of rows that stand writes
    // nothing, and the worker may write none.
    k2_live::owned(tx, timeout, &OWNED).await?;
    // The decider's read is the write decision, under lock.
    let rows: Vec<&OrderRow> = group.orders.iter().map(|&i| &plan.orders[i].0).collect();
    let stored = stamps(tx, timeout, LIVE_STORED.as_str(), &rows)
        .await
        .map_err(stopped)?;
    let (write, skipped, deferred) = decide(&rows, &stored, mode);
    // And the expenses' read, under lock too: what is new or moved is
    // written, what KeyCRM no longer lists deleted.
    let costs: Vec<&ExpenseRow> = group.expenses.iter().map(|&i| &plan.expenses[i]).collect();
    let (changed, stale) = if costs.is_empty() && group.listed.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        let held = stored_expenses(
            tx,
            timeout,
            LIVE_EXPENSES_STORED.as_str(),
            &group.listed,
            &costs,
        )
        .await
        .map_err(stopped)?;
        expenses::changes(&costs, &group.listed, &plan.all_listed, &held)
    };
    // What asyncpg's encoder refuses to send, before anything is written:
    // Python's raises `DataError` on it.
    if let Some(&bad) = write.iter().find(|&&i| !in_range(rows[i])) {
        return Err(Stop::Data(format!(
            "order {}: a timestamp whose instant is outside years 1..9999",
            rows[bad].id
        )));
    }
    if let Some(bad) = changed.iter().find(|cost| !cost.sendable()) {
        return Err(Stop::Data(unsendable(bad)));
    }
    let mut deleted: Vec<Deleted> = Vec::new();
    if !stale.is_empty() {
        deleted = within(
            timeout,
            sqlx::query_as(LIVE_EXPENSES_DELETE.as_str())
                .bind(&stale)
                .fetch_all(&mut **tx),
        )
        .await
        .map_err(stopped)?;
    }
    if !deleted.is_empty() && captures_on() {
        keep_deletions(tx, timeout, &deleted).await;
    }
    if !changed.is_empty() || !stale.is_empty() {
        for cost in &changed {
            within(
                timeout,
                sqlx::query(LIVE_EXPENSES_UPSERT.as_str())
                    .bind(cost.id)
                    .bind(cost.order_id)
                    .bind(cost.expense_type_id)
                    .bind(cost.sent.amount)
                    .bind(&cost.description)
                    .bind(&cost.status)
                    .bind(utc(cost.sent.payment_date))
                    .bind(utc(cost.sent.created_at))
                    .execute(&mut **tx),
            )
            .await
            .map_err(stopped)?;
        }
        stamp(tx, timeout, super::LIVE_EXPENSES, changed.len()).await?;
    }
    let written: Vec<i32> = write.iter().map(|&i| rows[i].id).collect();
    let mut versions = 0;
    let mut marked = Ok(());
    if !write.is_empty() {
        let lines: Vec<&LineRow> = write
            .iter()
            .flat_map(|&i| &plan.orders[group.orders[i]].1)
            .collect();
        (versions, marked) =
            write_orders(tx, timeout, &write, &rows, &written, &lines, mode).await?;
    }
    Ok((
        Written {
            written,
            skipped: skipped.len(),
            deferred,
            expenses: costs.len(),
            deleted,
            versions,
            refused: Vec::new(),
        },
        marked,
    ))
}

/// `_write_order_rows`: the headers, their versions, the lines, the two
/// watermarks and the derivation's mark. The versions archived, and
/// whether the mark held.
async fn write_orders(
    tx: &mut Transaction<'_, Postgres>,
    timeout: Duration,
    write: &[usize],
    rows: &[&OrderRow],
    written: &[i32],
    lines: &[&LineRow],
    mode: Mode,
) -> Result<(usize, Result<(), String>), Stop> {
    for &i in write {
        let row = rows[i];
        within(
            timeout,
            sqlx::query(LIVE_UPSERT.as_str())
                .bind(row.id)
                .bind(row.source_id)
                .bind(row.status_id)
                .bind(row.status_group_id)
                .bind(row.grand_total)
                .bind(utc(row.ordered_at))
                .bind(utc(row.created_at))
                .bind(utc(row.updated_at))
                .bind(row.buyer_id)
                .bind(row.manager_id)
                .bind(&row.manager_comment)
                .bind(&row.promocode)
                .bind(row.discounts[0])
                .bind(row.discounts[1])
                .bind(row.discounts[2])
                .bind(row.discounts[3])
                .bind(&row.discount_data)
                .execute(&mut **tx),
        )
        .await
        .map_err(stopped)?;
    }
    // A version of every header that moved, read as written: in the
    // transaction that wrote it, after the upsert's COALESCE.
    let versions = within(
        timeout,
        sqlx::query(VERSIONS_CAPTURE_SQL)
            .bind(written)
            .bind(VERSION_KIND)
            .fetch_all(&mut **tx),
    )
    .await
    .map_err(stopped)?
    .len();
    if versions > 0 {
        tracing::info!(
            "order_versions: {versions} new {VERSION_KIND} version(s) from {} written order(s)",
            written.len()
        );
    }
    if !mode.skip_products {
        within(
            timeout,
            sqlx::query(LIVE_LINES_DELETE.as_str())
                .bind(written)
                .execute(&mut **tx),
        )
        .await
        .map_err(stopped)?;
        // One row per line id, the later one's, where the first stood.
        let mut kept: Vec<&LineRow> = Vec::new();
        let mut at: HashMap<i64, usize> = HashMap::new();
        for &line in lines {
            match at.get(&line.id) {
                Some(&slot) => kept[slot] = line,
                None => {
                    at.insert(line.id, kept.len());
                    kept.push(line);
                }
            }
        }
        for line in kept {
            within(
                timeout,
                sqlx::query(LIVE_LINES_INSERT.as_str())
                    .bind(line.id)
                    .bind(line.order_id)
                    .bind(line.product_id)
                    .bind(&line.name)
                    .bind(line.quantity)
                    .bind(line.price_sold)
                    .bind(line.discounts[0])
                    .bind(line.discounts[1])
                    .bind(line.discounts[2])
                    .bind(line.discounts[3])
                    .bind(line.discounts[4])
                    .bind(line.discounts[5])
                    .execute(&mut **tx),
            )
            .await
            .map_err(stopped)?;
        }
    }
    stamp(tx, timeout, super::LIVE_TABLE, written.len()).await?;
    if !mode.skip_products {
        // The lines handed over, before one per id was kept, as Python's
        // `len(products)`.
        stamp(tx, timeout, super::LIVE_LINES, lines.len()).await?;
    }
    // Last, in a savepoint of its own around `mark`'s: no mark without the
    // rows, and a mark that fails costs nothing else.
    let mut outer = within(timeout, (&mut **tx).begin())
        .await
        .map_err(stopped)?;
    let marked = k2_live::mark(&mut outer).await;
    within(timeout, outer.commit()).await.map_err(stopped)?;
    Ok((versions, marked))
}

/// `pg_landing._WATERMARK_OK` on a table's row, in the transaction.
async fn stamp(
    tx: &mut Transaction<'_, Postgres>,
    timeout: Duration,
    table: &str,
    rows: usize,
) -> Result<(), Stop> {
    within(
        timeout,
        sqlx::query(watermark::MARK_OK_SQL)
            .bind(table)
            .bind(i64::try_from(rows).unwrap_or(i64::MAX))
            .execute(&mut **tx),
    )
    .await
    .map(|_| ())
    .map_err(stopped)
}

/// `analytics_captures.capture_in_transaction` for the deleted expenses:
/// the rows the delete returned, in its order, and the capture's ok stamp,
/// under a savepoint of their own, each statement given up by Postgres after
/// [`CAPTURE_TIMEOUT`]. A capture that fails is rolled back alone, said at
/// ERROR and stamped on [`DELETIONS_STATE`], as Python's is, and the write
/// carries on: never a refusal. The stamp says sqlx's words, not asyncpg's,
/// as the catalogue's history's does (`catalogue_versions`).
async fn keep_deletions(
    tx: &mut Transaction<'_, Postgres>,
    timeout: Duration,
    deleted: &[Deleted],
) {
    let Err(error) = capture_deletions(tx, timeout, deleted).await else {
        return;
    };
    let reason = error.to_string();
    tracing::error!(
        "capture failed: {LIVE_DELETIONS} rolled back alone, the writer's write carries on: \
         {reason}"
    );
    if let Err(error) = stamp_failed(tx, timeout, &reason).await {
        tracing::warn!(
            "capture {LIVE_DELETIONS}: the failure could not be stamped either: {error}"
        );
    }
}

/// The capture's savepoint: its statements bounded, the transaction's own
/// bound back before it is released, all of it rolled back on a failure.
async fn capture_deletions(
    tx: &mut Transaction<'_, Postgres>,
    timeout: Duration,
    deleted: &[Deleted],
) -> Result<(), PgError> {
    let ids: Vec<i32> = deleted.iter().map(|row| row.0).collect();
    let orders: Vec<i32> = deleted.iter().map(|row| row.1).collect();
    let types: Vec<Option<i32>> = deleted.iter().map(|row| row.2).collect();
    let amounts: Vec<Decimal> = deleted.iter().map(|row| row.3).collect();
    let mut savepoint = within(timeout, (&mut **tx).begin()).await?;
    let kept = async {
        within(
            timeout,
            sqlx::query(CAPTURE_TIMEOUT_SQL).execute(&mut *savepoint),
        )
        .await?;
        let kept = within(
            timeout,
            sqlx::query(DELETIONS_CAPTURE_SQL)
                .bind(&ids)
                .bind(&orders)
                .bind(&types)
                .bind(&amounts)
                .execute(&mut *savepoint),
        )
        .await?
        .rows_affected();
        within(
            timeout,
            sqlx::query(watermark::MARK_OK_SQL)
                .bind(DELETIONS_STATE)
                .bind(i64::try_from(kept).unwrap_or(i64::MAX))
                .execute(&mut *savepoint),
        )
        .await?;
        within(
            timeout,
            sqlx::query(STATEMENT_TIMEOUT_SQL).execute(&mut *savepoint),
        )
        .await?;
        Ok::<(), PgError>(())
    }
    .await;
    released(timeout, savepoint, kept).await
}

/// `_stamp_failed`: `RECORD_FAILURE_SQL` on the capture's row, inside the
/// writer's transaction under a savepoint of its own, bounded as the
/// capture is, so a stamp that fails costs the stamp and nothing else.
async fn stamp_failed(
    tx: &mut Transaction<'_, Postgres>,
    timeout: Duration,
    reason: &str,
) -> Result<(), PgError> {
    let kept: String = reason.chars().take(watermark::ERROR_CHARS).collect();
    let mut savepoint = within(timeout, (&mut **tx).begin()).await?;
    let stamped = async {
        within(
            timeout,
            sqlx::query(CAPTURE_TIMEOUT_SQL).execute(&mut *savepoint),
        )
        .await?;
        within(
            timeout,
            sqlx::query(watermark::MARK_FAILED_SQL)
                .bind(DELETIONS_STATE)
                .bind(&kept)
                .execute(&mut *savepoint),
        )
        .await?;
        within(
            timeout,
            sqlx::query(STATEMENT_TIMEOUT_SQL).execute(&mut *savepoint),
        )
        .await?;
        Ok::<(), PgError>(())
    }
    .await;
    released(timeout, savepoint, stamped).await
}

/// A savepoint released after its statements, or rolled back after one
/// failed: a rollback that fails too leaves the transaction to its next
/// statement, which says so.
async fn released(
    timeout: Duration,
    savepoint: Transaction<'_, Postgres>,
    done: Result<(), PgError>,
) -> Result<(), PgError> {
    match done {
        Ok(()) => within(timeout, savepoint.commit()).await,
        Err(error) => {
            let _ = within(timeout, savepoint.rollback()).await;
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    //! What the harness cannot say first: the answer's shape and the
    //! batches left to Python. The write itself is the two-database
    //! harness's (`tests/integration/test_rust_k2_live.py`), the statements'
    //! texts the contract's (`tests/k2_orders_contract.rs`).

    use super::*;
    use crate::landing::orders::plan;

    fn order(id: Value) -> Value {
        json!({
            "id": id, "source_id": 4, "status_id": 1, "grand_total": 100.5,
            "ordered_at": "2026-01-02T03:04:05+04:00",
            "updated_at": "2026-01-02T03:04:05+04:00",
            "products": [{ "name": "x", "quantity": 1, "price_sold": 100.5 }],
        })
    }

    fn live(payloads: &[Value]) -> Plan {
        plan_into(payloads, Mode::default(), INTO, Gaps::Order).unwrap()
    }

    #[test]
    fn an_order_python_refuses_costs_that_order_and_is_answered_in_its_words() {
        let mut nameless = order(json!(3));
        nameless["source_id"] = Value::Null;
        let mut unread = order(json!(4));
        unread["products"] = Value::Null;
        let mut costs = order(json!(6));
        costs["expenses"] = json!("x");
        let batch = live(&[
            order(json!(1)),
            nameless,
            json!("not an order"),
            unread,
            costs,
        ]);
        let ids: Vec<i32> = batch.orders.iter().map(|(row, _)| row.id).collect();
        assert_eq!(ids, [1], "the rest of the batch is written");
        let answered = answer(&batch, &Written::default());
        assert_eq!(
            answered[REFUSED_ORDERS_KEY],
            json!([
                [4, "unparseable: products"],
                [6, "unparseable expenses: not a list of objects"],
                [3, "source_id is NULL"],
            ]),
            "the parse's, the expense lists', then the judgement's, as Python's dict holds them"
        );
        assert_eq!(answered[FAILED_KEY], 4, "the payload with no id is counted");
        assert_eq!(answered[UNPARSEABLE_KEY], 3);
    }

    #[test]
    fn a_value_this_port_does_not_read_costs_its_order_and_is_counted_unparseable() {
        let mut keys = order(json!(7));
        keys["discount_data"] = json!({ "a": 1, "a\u{0}": 2 });
        let mut large = order(json!(8));
        large["discount_data"] = json!({ "a": 1e19 });
        large["expenses"] = json!([{ "id": 81, "amount": 1 }]);
        let batch = live(&[order(json!(1)), keys, large]);
        let ids: Vec<i32> = batch.orders.iter().map(|(row, _)| row.id).collect();
        assert_eq!(ids, [1]);
        assert!(
            batch.expenses.is_empty() && batch.listed.is_empty(),
            "an order refused takes its expenses and its listing with it"
        );
        assert_eq!(
            batch.all_listed.iter().copied().collect::<Vec<_>>(),
            [81],
            "what it lists is never deleted"
        );
        let answered = answer(&batch, &Written::default());
        assert_eq!(
            answered[REFUSED_ORDERS_KEY],
            json!([
                [
                    7,
                    "unparseable by this port: discount_data: two keys that are one without NUL"
                ],
                [
                    8,
                    "unparseable by this port: discount_data: an integral number of 2^63 or more"
                ],
            ])
        );
        assert_eq!(answered[UNPARSEABLE_KEY], 2);
        let shadow = plan(&[order(json!(1)), order(json!(7))], Mode::default());
        assert!(shadow.is_ok());
        let mut gap = order(json!(9));
        gap["discount_data"] = json!({ "a": 1e19 });
        assert!(
            plan(&[order(json!(1)), gap], Mode::default()).is_err(),
            "the shadow still refuses the batch"
        );
    }

    #[test]
    fn a_whole_number_past_64_bits_is_worded_as_pythons_int() {
        let batch = live(&[serde_json::from_str(
            r#"{"id": 100000000000000000000, "source_id": 4, "status_id": 1,
                "ordered_at": "2026-02-01T10:00:00Z"}"#,
        )
        .unwrap()]);
        assert_eq!(
            answer(&batch, &Written::default())[REFUSED_ORDERS_KEY],
            json!([[1e20, "id is outside its integer range"]])
        );
    }

    #[test]
    fn a_refused_expense_changes_no_answer_and_is_written_round() {
        let mut costs = order(json!(5));
        costs["expenses"] = json!([{ "id": 51, "amount": 1 }, { "id": 52, "amount": "x" }]);
        let batch = plan(&[costs], Mode::default()).unwrap();
        assert!(batch.refusals.is_empty());
        let ids: Vec<i32> = batch.expenses.iter().map(|row| row.id).collect();
        assert_eq!(ids, [51]);
    }

    #[test]
    fn the_capture_is_bounded_as_pythons_and_given_the_transactions_bound_back() {
        assert_eq!(
            CAPTURE_TIMEOUT_SQL,
            format!(
                "SET LOCAL statement_timeout = '{}s'",
                CAPTURE_TIMEOUT.as_secs()
            )
        );
        assert!(STATEMENT_TIMEOUT_SQL.starts_with("SET LOCAL statement_timeout = "));
    }

    #[test]
    fn the_answer_is_upsert_results_and_never_the_protocols_refusal() {
        let batch = plan(&[order(json!(1))], Mode::default()).unwrap();
        let written = Written {
            written: vec![1],
            skipped: 2,
            deferred: 3,
            expenses: 4,
            deleted: vec![(9, 1, None, Decimal::ONE)],
            versions: 1,
            refused: vec![7],
        };
        let answered = answer(&batch, &written);
        assert_eq!(
            answered,
            json!({
                "orders": 3, "changed_ids": [1], "skipped_unchanged": 2, "failed": 1,
                "deferred_to_full_sync": 3,
                "refused_orders": [[7, "Postgres refused: DataError"]], "unparseable": 0,
                "expenses_deleted": 1, "expenses": 4,
            })
        );
        assert!(
            answered.get(k2_live::REFUSED).is_none(),
            "Python would write the batch again"
        );
    }

    #[test]
    fn an_unlocked_read_is_the_locked_one_without_its_lock() {
        assert_eq!(
            LIVE_STORED_IDLE.as_str(),
            "SELECT id, updated_at FROM bronze.orders WHERE id = ANY($1::int[]) ORDER BY id"
        );
        assert_eq!(format!("{} FOR UPDATE", *LIVE_STORED_IDLE), *LIVE_STORED);
        assert_eq!(
            format!("{} FOR UPDATE", *LIVE_EXPENSES_STORED_IDLE),
            *LIVE_EXPENSES_STORED
        );
    }

    #[test]
    fn the_capture_names_its_two_labels_and_reads_the_row_as_written() {
        assert!(VERSIONS_CAPTURE_SQL.contains("THEN 'create' ELSE $2::text END"));
        assert!(VERSIONS_CAPTURE_SQL.contains(&format!("INSERT INTO {LIVE_VERSIONS} ")));
        assert!(VERSIONS_CAPTURE_SQL.contains("FROM bronze.orders o"));
        assert!(DELETIONS_CAPTURE_SQL.starts_with(&format!("INSERT INTO {LIVE_DELETIONS} ")));
        assert_eq!(DELETIONS_STATE, format!("capture.{LIVE_DELETIONS}"));
    }
}
