"""Chain 3: what Python still writes of the orders' tables, and the rules of
what the chain stores.

The orders, their line items and their expenses are written by the Rust
worker (`core.sync_service.land_orders`, `rust/crates/ks-worker/src/landing/
orders/`). It took the write over from this module, statement for statement,
and К2 step 5c deleted Python's. What is left here a landing never writes:

- `record_backfill_misses`, the ledger of ids KeyCRM cannot supply. The gap
  scan and the half-written scan read it (`core.pg_orders_read`), and it is
  the only thing that stops both asking KeyCRM for the same unfetchable ids
  for ever;
- `restore_manager_comments` and `restore_discounts`, the two backfills that
  fill what a stored row lacks, through `pg_landing._write_order_rows`.

They raise (owner decision OD-13 (a)): there is no second store, and a write
that did not land must be loud. Each latches the chain (`core/chain_latch.py`,
OD-19 (a)) inside `pool.acquire()` and claims the four owner rows inside the
writing transaction.

THE RULES OF WHAT THE CHAIN STORES

`payload_refusal` (which order is refused whole), `stored_expenses` (which of
its expenses are kept, and which refused) and `_cents` (what an amount is once
stored) are read by the 05:30 reconciliation, which counts an order's KeyCRM
expenses only as the chain would store them (`core.reconciliation_io`), and by
the discount backfill. They are the worker's rules in a second language, and
the contract the worker is held to holds them too: `rust/contract/orders.json`,
`tests/unit/test_orders_rules_hold_the_contract.py`.

EXPENSES FOLLOW KEYCRM (owner decision O2 (a), 2026-11-11)

For a payload carrying an `expenses` key that holds a list, and for an order
that is not refused, the rows of `bronze.expenses` under that order whose ids
the payload no longer lists are deleted — all of them for an empty list — in
the transaction that writes the order, and kept in `app.expense_deletions`
(revision 0036). An id listed anywhere in the batch is never deleted: an
expense KeyCRM moved to another order is rewritten under it instead. A payload
without the key, or with something that is not a list under it, deletes
nothing. An expense is written only when it is new or differs from the stored
row in a written column, so an idle tick writes none.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from core import chain_latch

logger = logging.getLogger(__name__)


# What an order upsert did — what the worker answers (`result_of_live_answer`)
# and `SyncService._upsert_orders_with_expenses` reads.
@dataclass(frozen=True)
class UpsertResult:
    """What an order upsert actually did.

    `count` used to be the whole return, and it counts a row that was already
    in the desired state as a success — correct for "did this work", useless
    for "what changed". The sync loop consumed it as the latter and marked the
    entire fetched window dirty on every cycle, which is how a warehouse with
    no new data rebuilt 583 dates every two minutes. `changed_ids` is the set
    of rows actually written, and it is what callers should drive work from.
    """

    count: int                  # rows in the desired state (written or already correct)
    changed_ids: List[int]      # rows this call actually wrote
    skipped_unchanged: int      # rows already in the desired state
    failed: int                 # rows rejected by a constraint/transaction error
    deferred_to_full_sync: int = 0  # unknown ids a header-only refresh left for a full writer
    # `(order id, reason)` for every refused order whose id is an integer —
    # unparseable, refused before the latch, or refused by Postgres. `failed`
    # counts these and any payload with no usable id. The repairs read it to
    # ledger a refused id rather than ask KeyCRM for it again (L1-10).
    refused: Tuple[Tuple[int, str], ...] = ()
    # Of `failed`, the payloads the parse could not read at all (a header, a
    # line or an expense), whatever their id. The order step fails on a batch
    # that landed nothing and holds any of these (`OrdersRefused`, AR-02).
    unparseable: int = 0
    # Order expenses deleted because the order's payload no longer lists them
    # (owner decision O2 (a), "EXPENSES FOLLOW KEYCRM" in the module
    # docstring). Each is logged at INFO with its id and amount.
    expenses_deleted: int = 0

    def __len__(self) -> int:
        return self.count


WRITE_ENV = "KS_WRITE_ORDERS"

# What this chain is called in `core.write_chains`, in the local latch marker
# and in the `/api/health` block. One spelling, so a marker written by one
# release is still read by the next.
CHAIN = "pg_orders_write"

# The tables this chain writes (module docstring). `core.write_chains` reads
# this, and through it the hourly shipper (the misses), the backfills and the
# daily comparisons — and, until step 14 took them, the sync's orders and
# expenses mirrors (their last callers went in S14-09) and the copy-back
# (deleted in S14-04). The two order tables are `pg_landing.ORDER_UNIT` and
# pass as one.
CHAIN_TABLES: Tuple[str, ...] = (
    "bronze.orders", "bronze.order_products", "bronze.expenses",
    "app.order_backfill_misses")

# The `sync_metadata` keys that move with it. The store's getter and setter
# route both through `core.write_chains.chain_for_sync_key` to
# `meta.chain_watermarks`, so the monotonicity guard reads the row it writes;
# the copy-back carried both into DuckDB and its release deleted both, until
# step 14's S14-04 deleted it.
#
# `last_sync_orders` — what the incremental sync stamps after a batch lands
# and the full sync stamps from `MAX(updated_at)`.
#
# `last_sync_meilisearch_pg` — the cursor of the search index built from
# Postgres (`core.pg_search_index_read.WATERMARK_KEY`), owner decision OD-15:
# its value is `MAX(mirrored_at)` over orders, buyers and products, a Postgres
# clock, and it moves with whichever of chains 3 and 6 lands last, which by
# the sequencing is this one. Absent from Postgres at the flip, DuckDB's
# frozen cursor stands in (`CHAIN_WATERMARK_INHERITS_DUCKDB` below), so the
# first index tick after the flip goes on from where the last one stopped
# instead of re-indexing everything. Neither `_freshness_check` nor the
# standing watch judges it: it is in no `FRESHNESS_THRESHOLDS` entry, and
# `CHAIN_WATERMARK_MAX_AGE_MIN` is None. `last_sync_meilisearch`, the cursor
# of the index built from DuckDB, was a DuckDB clock and stayed DuckDB's,
# never a chain's; it went with that index's frames in step 14's S14-07, and
# nothing reads it now (history).
CHAIN_SYNC_KEYS: Tuple[str, ...] = ("last_sync_orders", "last_sync_meilisearch_pg")

# Not judged by `core.pg_chain_invariants`: `last_sync_orders` holds KeyCRM's
# newest `updated_at`, not a sync time, and stands still overnight by design,
# and the search cursor stands still whenever nothing is mirrored.
# Freshness stays with `freshness_orders` — which judges when the step last
# wrote the row, never this value (`data_quality.JUDGED_BY_LAST_WRITE`) —
# and the order step's own health.
CHAIN_WATERMARK_MAX_AGE_MIN: Optional[int] = None
# Absent from Postgres until the first tick after the flip writes it, and
# `last_sync_orders` is where the order step's window STARTS. Read as absent
# it was "an hour ago", so the first tick fetched from 25 h back and every
# order KeyCRM updated between DuckDB's last stamp and then was never fetched
# by the incremental sync (the chain-3 review: a three-day-old DuckDB stamp
# skipped two days). Declared, the store's getter answers DuckDB's frozen
# stamp for the absent key (`DuckDBStore.get_last_sync_time`) — read, since
# `KS_DUCKDB=off`, from its copy in Postgres, `app.sync_metadata`
# (`core.pg_frozen_metadata`) — and `_freshness_check` judges the same value:
# one stand-in for both. For the search cursor the same stand-in is what keeps
# the first index tick after the flip incremental.
#
# KEPT IN STEP 14's S14-09, which removed it from chains 6 and 6a. Production
# holds both keys in `meta.chain_watermarks` (H6, 2026-10-29), so nothing
# reads the stand-in today; but a key that went missing — a row deleted by
# hand, a restore — would otherwise open the 25-hour window again for orders,
# and a full re-index for the cursor. Chains 6 and 6a lose nothing by an
# absent key: the hourly products step syncs at once, and the categories and
# expense types are never read back by the sync. S14-11 moves the stand-in
# into the getter for every chain key (`tests/unit/test_absent_chain_keys.py`).
CHAIN_WATERMARK_INHERITS_DUCKDB = True

# Per statement, inside every transaction here (DN-05a: the server is asked to
# give up, the client never cancels a statement in flight).
STATEMENT_TIMEOUT = "60s"

# How long an acquire may wait. The pool sets none (`core.pg.get_pool`), and
# the order step holds the heavy-job lock while it writes.
ACQUIRE_TIMEOUT_S = 10


# `env_writes_postgres` stood here until step 14's S14-11: S14-09 left it for
# the registry alone — `error` and `mismatch` in `/api/health` — and S14-11
# deleted it with the flag and that reader. `WRITE_ENV` stays a name
# (revision 0035's comments and an image from before step 14 read it).


def _latch() -> str:
    """Take the local half of the latch before this process writes Postgres.

    Called with a connection already acquired, after `require_revision()` has
    passed — `pg_expenses_write._latch` has the reason: the latch is permanent,
    and a write that never reaches Postgres must not spend the rollback."""
    return chain_latch.latch(CHAIN, WRITE_ENV)


async def _pool():
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    return pool


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


# ─── What Postgres would refuse ──────────────────────────────────────────────

_INT32 = (-2 ** 31, 2 ** 31 - 1)
_INT64 = (-2 ** 63, 2 ** 63 - 1)

# Revision 0003's and 0020's column types, by the rows' own field names.
_ORDER_INTS = ("id", "source_id", "status_id", "status_group_id", "buyer_id",
               "manager_id")
_ORDER_NOT_NULL = ("id", "source_id", "status_id", "grand_total")
_ORDER_TEXT = ("manager_comment", "promocode")
_PRODUCT_INTS = ("order_id", "product_id", "quantity")
_PRODUCT_NOT_NULL = ("id", "order_id", "name", "quantity", "price_sold")
_EXPENSE_INTS = ("id", "order_id", "expense_type_id")
_EXPENSE_NOT_NULL = ("id", "order_id", "amount")
_EXPENSE_TEXT = ("description", "status")
_MONEY = (12, 2)


def _text_refusal(column: str, value) -> Optional[str]:
    if value is None:
        return None
    if not isinstance(value, str):
        return f"{column} is a {type(value).__name__}, not text"
    if "\x00" in value:
        return f"{column} carries a NUL byte"
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return f"{column} is not valid UTF-8"
    return None


def _int_refusal(column: str, value, bounds=_INT32) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        return f"{column} is a {type(value).__name__}, not an integer"
    if not bounds[0] <= value <= bounds[1]:
        return f"{column} is outside its integer range"
    return None


def _money_refusal(column: str, value, *, nullable: bool) -> Optional[str]:
    """`pg_numeric.refusal` for a money column, reading a numeric string as
    the number it is: KeyCRM may serve an expense's `amount` as text, the
    shared parse passes it through, and both DuckDB's DECIMAL and asyncpg's
    NUMERIC take it (checked on asyncpg against PostgreSQL 17.2)."""
    from decimal import InvalidOperation

    from core.pg_numeric import refusal

    if isinstance(value, str):
        try:
            value = Decimal(value)
        except InvalidOperation:
            return f"{column} is text that is not a number"
    return refusal(column, value, *_MONEY, nullable=nullable)


def _row_refusal(row, ints, not_null, text, money, *, bounds=None) -> Optional[str]:
    bounds = bounds or {}
    for column in not_null:
        if getattr(row, column) is None:
            return f"{column} is NULL"
    for column in ints:
        why = _int_refusal(column, getattr(row, column), bounds.get(column, _INT32))
        if why:
            return why
    for column in text:
        why = _text_refusal(column, getattr(row, column))
        if why:
            return why
    for column in money:
        why = _money_refusal(column, getattr(row, column),
                             nullable=column not in not_null)
        if why:
            return why
    return None


def _discount_refusal(row, numerics: Mapping[str, Tuple[int, int]]) -> Optional[str]:
    """Why Postgres would refuse one of the row's discount columns (revision
    0038), or None. The parse already lands what its column cannot hold as
    NULL (`landing_rows._discount`), so from a KeyCRM payload this never
    fires; it is here so that this module's answer to "would Postgres refuse
    the row" stays complete for a row built any other way."""
    from core.pg_numeric import refusal

    for column, (precision, scale) in numerics.items():
        why = refusal(column, getattr(row, column), precision, scale, nullable=True)
        if why:
            return f"{column} does not fit NUMERIC({precision},{scale})"
    return None


def order_refusal(row) -> Optional[str]:
    """Why Postgres would refuse this header, or None. Names the column and the
    kind of value, never the value: a comment can carry a customer's words."""
    from core.landing_rows import ORDER_DISCOUNT_NUMERICS

    return (_row_refusal(row, _ORDER_INTS, _ORDER_NOT_NULL, _ORDER_TEXT,
                         ("grand_total",))
            or _discount_refusal(row, ORDER_DISCOUNT_NUMERICS)
            or _text_refusal("discount_data", row.discount_data))


def product_refusal(row) -> Optional[str]:
    from core.landing_rows import LINE_DISCOUNT_NUMERICS

    return (_row_refusal(row, ("id",) + _PRODUCT_INTS, _PRODUCT_NOT_NULL,
                         ("name",), ("price_sold",), bounds={"id": _INT64})
            or _discount_refusal(row, LINE_DISCOUNT_NUMERICS))


def expense_refusal(row) -> Optional[str]:
    return _row_refusal(row, _EXPENSE_INTS, _EXPENSE_NOT_NULL, _EXPENSE_TEXT,
                        ("amount",))


def _as_utc(value: Any) -> Any:
    """A timestamp as an aware UTC instant; a naive one is read as UTC, which
    is what `pd.to_datetime(..., utc=True)` did on the DuckDB path."""
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


# ─── What a value is once stored ─────────────────────────────────────────────

_CENT = Decimal("0.01")


def _cents(value: Any) -> Any:
    """A money value as `NUMERIC(12,2)` stores it: the number asyncpg sends,
    rounded half away from zero to two places (`pg_numeric.refusal`'s rule).
    A value that is not a number is returned as it is, and so compares
    unequal.

    asyncpg's binary NUMERIC encoder sends `Decimal(obj)` for anything that
    is not already a Decimal, so a float is its exact binary value, never its
    text: 2.675 is 2.67499…, stored as 2.67, and 1.005 as 1.00, while the text
    "2.675" is stored as 2.68. Read from its text, a float with a half-cent
    tail differed from its own stored row on every tick — rewritten every
    time, and named VALUE_MISMATCH by the 05:30 run every morning (C2R-1)."""
    from decimal import ROUND_HALF_UP, InvalidOperation

    if value is None or isinstance(value, bool):
        return value
    try:
        exact = value if isinstance(value, Decimal) else Decimal(value)
        return exact.quantize(_CENT, rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError, TypeError):
        return value


def _int_or_none(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


# ─── Which of an order's listed expenses this chain stores ──────────────────
#
# Pure functions, because two must agree on them: the worker, which writes by
# its own copy (`landing/orders/expenses.rs`), and the 05:30 reconciliation
# (`reconciliation_io.keycrm_expense_facts` and `_process_batch`), which counts an order's KeyCRM expenses only as this
# chain would store them, and not at all for an order it refuses whole.
# Counting every entry of the list instead reported an order with one refused
# entry as VALUE_MISMATCH every morning and re-fetched it, and the re-fetch is
# refused the same way (C-1); comparing a refused order's expenses did the
# same to a held order whose list had since changed (C2R-2).

def order_with_lines_refusal(row: Any, lines: Iterable[Any]) -> Optional[str]:
    """Why Postgres would refuse this order: its header's reason, else the
    first of its line items' (`order_refusal`, `product_refusal`), or None."""
    return order_refusal(row) or next(
        filter(None, (product_refusal(p) for p in lines)), None)


def payload_refusal(payload: Dict[str, Any]) -> Optional[str]:
    """Why this chain refuses one KeyCRM order payload whole, or None.

    Read as the minute sync and the by-id repair write it, line items
    included (`landing_rows.landed_orders`): the parse cannot read it, or
    `order_with_lines_refusal` refuses it (an id that is not an integer
    among its reasons). Such an order is not written, and its payload's
    listing deletes none of its stored expenses. Two refusals are not
    foreseen here: an expense list the parse cannot read
    (`reconciliation_io.keycrm_expense_facts` answers None for it), and a
    value only Postgres itself refuses, which nothing foresees before the
    writer's latch either."""
    from core.landing_rows import landed_orders

    landed = landed_orders([payload], with_products=True)
    for _oid, why in landed.refused:
        return why
    for row in landed.orders:
        why = order_with_lines_refusal(row, landed.products)
        if why:
            return why
    return None


def listed_expense_ids(carried: Any) -> set:
    """Every expense id one order's `expenses` list names, read off the
    payload as it came: an entry that is not an object, or an id that is not a
    number, names none. A stored expense whose id is here is never deleted
    (O2 (a)), whether this chain writes the entry or refuses it."""
    if not isinstance(carried, list):
        return set()
    return {i for i in (_int_or_none(e.get("id")) if isinstance(e, dict) else None
                        for e in carried) if i is not None}


def stored_expenses(rows: Sequence[Any]) -> Tuple[List[Any], List[Tuple[Any, str]]]:
    """`(kept, refused)` of parsed expense rows (`landing_rows.expense_row`).

    An expense with no id is dropped without a word: nothing could name it.
    One id given twice is the last one given (`INSERT OR REPLACE`'s outcome on
    the DuckDB path). What `expense_refusal` refuses is in `refused` with the
    reason, and its stored row, if any, stays as it is. The rest is `kept`,
    which is what is written."""
    by_id = {e.id: e for e in rows if e.id is not None}
    kept: List[Any] = []
    refused: List[Tuple[Any, str]] = []
    for row in by_id.values():
        why = expense_refusal(row)
        if why:
            refused.append((row, why))
        else:
            kept.append(row)
    return kept, refused


# ─── What the Rust worker answers ────────────────────────────────────────────
#
# The order step hands its batch to the worker (`core.sync_service.land_orders`),
# which answers what its write did under these keys. `orders` is the sync's
# own name for `count` (`stats["orders"]`) and `expenses` the expenses in their
# state. The refused orders are `refused_orders`, never `refused`: that key is
# the hand-over's word for a batch nobody wrote. An order refused costs that
# order alone, answered `[id, why]`, in this module's words (`_row_refusal`,
# `pg_numeric.refusal`) or, where the parse failed, the worker's own behind
# `unparseable: ` or `unparseable expenses: `. Nothing parses them: the repairs
# ledger them behind `Postgres refused: ` (`SyncService.repair_orders`).
LIVE_ANSWER_KEYS: Tuple[str, ...] = (
    "orders", "changed_ids", "skipped_unchanged", "failed", "deferred_to_full_sync",
    "refused_orders", "unparseable", "expenses_deleted", "expenses")


class LiveAnswerUnreadable(ValueError):
    """The worker wrote a batch and answered in a shape this build does not
    read. The batch is written; the step fails as a failed write fails it,
    and the next tick's batch, handed over again, finds it in its state."""


def result_of_live_answer(answer: Mapping[str, Any]) -> Tuple[UpsertResult, int]:
    """The worker's answer as `(UpsertResult, expense_count)`. Raises
    `LiveAnswerUnreadable`."""
    missing = [key for key in LIVE_ANSWER_KEYS if key not in answer]
    if missing:
        raise LiveAnswerUnreadable(
            f"the worker's answer lacks {', '.join(missing)}: {answer!r}"[:500])
    try:
        result = UpsertResult(
            count=int(answer["orders"]),
            changed_ids=[int(oid) for oid in answer["changed_ids"]],
            skipped_unchanged=int(answer["skipped_unchanged"]),
            failed=int(answer["failed"]),
            deferred_to_full_sync=int(answer["deferred_to_full_sync"]),
            refused=tuple((int(oid), str(why)) for oid, why in answer["refused_orders"]),
            unparseable=int(answer["unparseable"]),
            expenses_deleted=int(answer["expenses_deleted"]))
        return result, int(answer["expenses"])
    except (TypeError, ValueError) as exc:
        raise LiveAnswerUnreadable(
            f"the worker's answer does not read as the writer's: {exc}: {answer!r}"[:500]
        ) from exc


async def record_backfill_misses(misses: Mapping[int, str]) -> int:
    """Remember ids KeyCRM could not supply, so the repairs stop asking.

    `checked_at` is the web process's UTC clock, passed in — the clock
    DuckDB's `CURRENT_TIMESTAMP` was, and the one the copy-back's handover
    ordered the two stores' rows by (an image from before step 14 still does;
    S14-04 deleted this build's) — never Postgres's `now()`. The statement is
    spelled here so the latch walk sees a writer."""
    if not misses:
        return 0
    checked_at = _now_utc()
    rows = [(int(oid), checked_at, str(reason)[:200]) for oid, reason in misses.items()]
    pool = await _pool()
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        stamp = _latch()
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            await chain_latch.claim(conn, CHAIN_TABLES, stamp)
            await conn.executemany(
                "INSERT INTO app.order_backfill_misses (order_id, checked_at, reason) "
                "VALUES ($1, $2, $3) ON CONFLICT (order_id) DO UPDATE SET "
                "checked_at = EXCLUDED.checked_at, reason = EXCLUDED.reason",
                rows)
    return len(rows)


# Said by a caller that restores comments from outside the web container,
# where the scheduler's heavy-job lock does not exist: a CLI runs in its own
# process, so `get_scheduler()._heavy_job_lock` there would be a brand-new
# lock guarding nothing. `tests/unit/test_heavy_lock_coverage.py` accepts
# this constant in place of the lock, which is why it is a constant a script
# prints rather than a sentence in a docstring. It lived in `core.pg_backfill`
# until step 14's S14-13 deleted that module; the sentence was about a DuckDB
# UPDATE shipped to Postgres, and is about this chain's write now.
WEB_MUST_BE_STOPPED = (
    "Stop the web container before running this. It restores order comments "
    "in Postgres without the scheduler's heavy-job lock, which lives in the "
    "web process and cannot be taken from here — and a sync tick landing "
    "between the read and the write leaves Postgres holding the older copy, "
    "with the version archive recording a transition that never happened."
)


async def restore_manager_comments(comments: Mapping[int, str]) -> List[int]:
    """Fill in `manager_comment` where Postgres holds NULL, from KeyCRM.

    The two comment backfills' one write (`POST /api/traffic/backfill-utm`,
    `scripts/backfill_utm.py`) since step 14's S14-09 deleted their DuckDB
    walk. The rows are read `FOR UPDATE` and written back through
    `pg_landing._write_order_rows` with the comment filled in, headers only,
    as `kind='backfill'` (OD-20 (b)) — exactly what `ship_orders_by_id` sent
    on the DuckDB path until then, so the chain module spells no UPDATE of
    its own against the order tables. Returns the ids restored:
    an order whose comment is no longer NULL is left alone."""
    from core import pg_landing
    from core.landing_rows import ORDER_COLUMNS
    from core.pg_order_versions import BACKFILL

    wanted = {int(k): v for k, v in comments.items() if v}
    if not wanted:
        return []
    for oid, text in wanted.items():
        why = _text_refusal("manager_comment", text)
        if why:
            raise ValueError(f"order {oid}: {why}")
    pool = await _pool()
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        stamp = _latch()
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            await chain_latch.claim(conn, CHAIN_TABLES, stamp)
            stored = await conn.fetch(
                f"SELECT {', '.join(ORDER_COLUMNS)} FROM bronze.orders "
                "WHERE id = ANY($1::int[]) AND manager_comment IS NULL "
                "ORDER BY id FOR UPDATE", sorted(wanted))
            rows = []
            for r in stored:
                values = [r[c] for c in ORDER_COLUMNS]
                values[ORDER_COLUMNS.index("manager_comment")] = wanted[int(r["id"])]
                rows.append(tuple(values))
            if rows:
                await pg_landing._write_order_rows(
                    conn, rows, [], replace_products=False, version_kind=BACKFILL)
    return [int(r[0]) for r in rows]


# ─── The discount backfill (revision 0038) ───────────────────────────────────
#
# Revision 0038 lands KeyCRM's discount figures with every order the sync
# writes from then on. The ~50 000 orders written before it hold NULL there,
# and KeyCRM's list is the only place their figures are: one walk of it,
# 50 orders a page, lands them (`scripts/backfill_discounts.py`).
#
# ONLY THE DISCOUNT COLUMNS MOVE
#
# The walk is not a resync. Rewriting each order whole from today's KeyCRM
# would also correct whatever drifted without `updated_at` moving — and move
# revenue, brand and category figures that have already gone to suppliers,
# as a side effect of a backfill nobody asked to do that. So each stored row
# is written back as it is, with the discount columns alone taken from KeyCRM
# (`ORDER_DISCOUNT_COLUMNS`), and the line items' discount only where the
# stored lines are KeyCRM's lines (`LINE_DISCOUNT_COLUMNS`, below). Through
# `pg_landing._write_order_rows`, the one writer of the order tables, as
# `kind='backfill'`; `app.order_versions` compares none of these columns, so
# no version is written (revision 0038's docstring).
#
# SAFE BESIDE THE RUNNING SYNC, WITHOUT THE HEAVY-JOB LOCK
#
# The CLI cannot take that lock: it lives in the web process. It does not
# need it, because it writes an order only when the row Postgres holds is the
# version KeyCRM served it — the stored `updated_at` equal to the payload's —
# read `FOR UPDATE` in the writing transaction, the lock every chain-3 writer
# takes on the same rows in the same id order. A sync tick that landed a newer
# version between the walk's fetch and its write is found here and left alone
# (`moved`): it was written by the parse that already carries the discount.
# An order KeyCRM changed that the sync has not yet written is left too; the
# sync writes it, discount included. What could still race is a discount that
# KeyCRM changed without moving `updated_at` and that the 05:15 status refresh
# landed between the fetch and the write — rewritten here with the figure a
# second older; run the walk outside 05:00-05:30 Kyiv.


@dataclass(frozen=True)
class DiscountRestore:
    """What `restore_discounts` did with one page. Ids, never values."""

    headers_written: int = 0     # orders whose discount columns were written
    lines_written: int = 0       # of those, orders whose lines' discount was written too
    already_current: Tuple[int, ...] = ()   # stored discount already equals KeyCRM's
    moved: Tuple[int, ...] = ()  # stored `updated_at` is not the payload's: the sync's
    absent: Tuple[int, ...] = ()  # orders Postgres does not hold: the sync's or a repair's
    lines_differ: Tuple[int, ...] = ()  # stored lines are not KeyCRM's: header only
    refused: Tuple[Tuple[Any, str], ...] = ()  # payloads the parse or the checks refuse


def _order_cents(value: Any) -> Any:
    """A money value as the order writer stores it: `pg_landing._numeric`'s
    text conversion, rounded half away from zero to two places as
    `NUMERIC(12,2)` rounds it. Not `_cents`: that one reads a float by its
    binary value, which is how asyncpg sends an expense, while the order
    tables are sent `Decimal(str(value))` (`pg_landing._numeric`)."""
    from decimal import ROUND_HALF_UP

    from core.pg_landing import _numeric

    number = _numeric(value)
    return None if number is None else number.quantize(_CENT, rounding=ROUND_HALF_UP)


def _json_value(text: Any) -> Any:
    """`discount_data` as a value: the stored JSONB comes back as text in
    Postgres' own key order, the parse's in sorted order."""
    import json

    return None if text is None else json.loads(text)


def _line_identity(line: Any) -> tuple:
    """What makes a stored line KeyCRM's line: its positional id and the five
    facts the sync writes, money as the writer stores it."""
    return (int(line["id"]), int(line["order_id"]), line["product_id"],
            line["name"], line["quantity"], _order_cents(line["price_sold"]))


def discount_plan(incoming: Mapping[int, Any], lines: Mapping[int, Sequence[Any]],
                  stored: Mapping[int, Any], stored_lines: Mapping[int, Sequence[Any]]):
    """What one page writes. Pure.

    `incoming` is the parsed header by order id and `lines` its parsed line
    items; `stored` the row Postgres holds by id (`ORDER_COLUMNS`), and
    `stored_lines` its line items in id order (`ORDER_PRODUCT_COLUMNS`).

    Returns `(headers, with_lines, current, moved, absent, lines_differ)`:
    `headers` the rows to write — the stored row, the discount columns
    KeyCRM's — and `with_lines` the ids among them whose line items are
    rewritten too, with KeyCRM's discount."""
    from core.landing_rows import (
        LINE_DISCOUNT_COLUMNS, ORDER_COLUMNS, ORDER_DISCOUNT_COLUMNS,
        ORDER_DISCOUNT_NUMERICS)

    headers: List[tuple] = []
    with_lines: List[int] = []
    current: List[int] = []
    moved: List[int] = []
    absent: List[int] = []
    lines_differ: List[int] = []
    for oid, row in incoming.items():
        held = stored.get(oid)
        if held is None:
            absent.append(oid)
            continue
        if _as_utc(held["updated_at"]) != _as_utc(row.updated_at):
            moved.append(oid)
            continue
        header_due = (
            any(held[c] != getattr(row, c) for c in ORDER_DISCOUNT_NUMERICS)
            or _json_value(held["discount_data"]) != _json_value(row.discount_data))
        mine = [r._asdict() for r in lines.get(oid, ())]
        theirs = list(stored_lines.get(oid, ()))
        same_lines = ([_line_identity(r) for r in theirs]
                      == [_line_identity(r) for r in mine])
        if not same_lines:
            lines_differ.append(oid)
        lines_due = same_lines and any(
            s[c] != m[c] for s, m in zip(theirs, mine) for c in LINE_DISCOUNT_COLUMNS)
        if not header_due and not lines_due:
            current.append(oid)
            continue
        headers.append(tuple(getattr(row, c) if c in ORDER_DISCOUNT_COLUMNS else held[c]
                             for c in ORDER_COLUMNS))
        if lines_due:
            with_lines.append(oid)
    return headers, with_lines, current, moved, absent, lines_differ


async def _discount_reads(conn, ids: Sequence[int], *, lock: bool):
    """The stored headers and their line items for `discount_plan`. The
    headers locked `FOR UPDATE` in id order inside the writing transaction —
    the lock every chain-3 writer takes on them before it touches their
    lines, so the lines need none of their own."""
    from core.landing_rows import ORDER_COLUMNS, ORDER_PRODUCT_COLUMNS

    heads = await conn.fetch(
        f"SELECT {', '.join(ORDER_COLUMNS)} FROM bronze.orders "
        "WHERE id = ANY($1::int[]) ORDER BY id" + (" FOR UPDATE" if lock else ""),
        sorted(ids))
    held_lines = await conn.fetch(
        f"SELECT {', '.join(ORDER_PRODUCT_COLUMNS)} FROM bronze.order_products "
        "WHERE order_id = ANY($1::int[]) ORDER BY id", sorted(ids))
    stored = {int(r["id"]): r for r in heads}
    stored_lines: Dict[int, List[Any]] = {}
    for r in held_lines:
        stored_lines.setdefault(int(r["order_id"]), []).append(r)
    return stored, stored_lines


async def restore_discounts(payloads: Sequence[Dict[str, Any]]) -> DiscountRestore:
    """Land KeyCRM's discount on orders Postgres already holds, and nothing
    else. One page of `GET /order?include=products.offer`. Raises, as every
    writer of this chain does (OD-13 (a)).

    See "The discount backfill" above for what is written and why it is safe
    beside the sync. A page that would write nothing — every order current,
    moved or absent — reads that before the latch and returns."""
    from core import pg_landing
    from core.landing_rows import landed_orders
    from core.pg_order_versions import BACKFILL

    landed = landed_orders(list(payloads), with_products=True)
    refused: List[Tuple[Any, str]] = list(landed.refused)
    by_order: Dict[int, List[Any]] = {}
    for p in landed.products:
        oid = _int_or_none(p.order_id)
        if oid is not None:
            by_order.setdefault(oid, []).append(p)
    incoming: Dict[int, Any] = {}
    for row in landed.orders:      # the last copy of a repeated order wins
        oid = _int_or_none(row.id)
        if oid is None:
            refused.append((row.id, "the id is not an integer"))
            continue
        why = order_with_lines_refusal(row, by_order.get(oid, ()))
        if why:
            refused.append((oid, why))
            incoming.pop(oid, None)
        else:
            incoming[oid] = row
    if not incoming:
        return DiscountRestore(refused=tuple(refused))

    pool = await _pool()
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        plan = discount_plan(incoming, by_order,
                             *await _discount_reads(conn, list(incoming), lock=False))
        if not plan[0]:
            _, _, current, moved, absent, differ = plan
            return DiscountRestore(already_current=tuple(current), moved=tuple(moved),
                                   absent=tuple(absent), lines_differ=tuple(differ),
                                   refused=tuple(refused))
        stamp = _latch()
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            await chain_latch.claim(conn, CHAIN_TABLES, stamp)
            headers, with_lines, current, moved, absent, differ = discount_plan(
                incoming, by_order,
                *await _discount_reads(conn, list(incoming), lock=True))
            rewrite = set(with_lines)
            full = [h for h in headers if int(h[0]) in rewrite]
            only = [h for h in headers if int(h[0]) not in rewrite]
            if full:
                await pg_landing._write_order_rows(
                    conn, full, [tuple(p) for oid in with_lines for p in by_order[oid]],
                    replace_products=True, version_kind=BACKFILL)
            if only:
                await pg_landing._write_order_rows(
                    conn, only, [], replace_products=False, version_kind=BACKFILL)
    return DiscountRestore(
        headers_written=len(headers), lines_written=len(with_lines),
        already_current=tuple(current), moved=tuple(moved), absent=tuple(absent),
        lines_differ=tuple(differ), refused=tuple(refused))
