"""Chain 1: what Python still writes of the inventory — the /inventory status
table and the daily photographs.

The offers, the stock levels and the movements they imply are written by the
Rust worker (`rust/crates/ks-worker/src/landing/{offers,stocks}.rs`), which
took them over from this module; К2 step 5c deleted Python's. A stock movement
exists nowhere else — KeyCRM serves current stock with no history — so one
writer names it: the worker, from `app.stock_movements_id_seq`.

Left here: `rebuild_sku_inventory_status`, the denormalised table behind the
tab, by the one statement both engines had (`core.sql_dialect.
sku_status_rebuild_select`); `record_sku_inventory_snapshot`, the per-SKU
photograph of the day with the day's cost beside it (`app.offer_cost_daily`);
`record_inventory_snapshot`, the rolled-up one; and the snapshot calendar the
continuity check reads.

`first_seen_at` IS CARRIED FORWARD

The status rebuild reads the table it is about to delete. Lose that
carry-forward and every SKU's first-seen date resets to its first order date
or today, and it exists nowhere else. So the read, the delete and the insert
are one transaction.

They raise: a failure swallowed here would be a sync that reports a photograph
nobody took, and no backfill can take yesterday's. Each latches the chain
(`core/chain_latch.py`, OD-19 (a)) once a connection is out of the pool, and
claims its six owner rows inside its transaction.
"""
from __future__ import annotations

import logging
from datetime import date
from typing import FrozenSet, Optional, Tuple

from core import chain_latch
from core.analytics_captures import capture_in_transaction
from core.sql_dialect import POSTGRES, sku_status_rebuild_select

logger = logging.getLogger(__name__)

WRITE_ENV = "KS_WRITE_INVENTORY"

# What this chain is called in `core.write_chains`, in the local latch marker
# and in the `/api/health` block — one spelling, so a marker written by one
# release is still read by the next.
CHAIN = "pg_inventory_write"


# The six tables this chain owns. `replicate_operational` reads this list to
# know what to stand down on, so the two cannot come to disagree about which
# tables DuckDB has stopped writing.
CHAIN_TABLES: Tuple[str, ...] = (
    "bronze.offers",
    "bronze.offer_stocks",
    "app.stock_movements",
    "app.sku_inventory_status",
    "app.inventory_sku_history",
    "app.inventory_history",
)

# The two `sync_metadata` keys the chain owns. Named rather than derived,
# because `sync_metadata` holds three families of key with three different
# owners and only these two move with this chain. `core.write_chains` reads
# them, and the store's getter and setter both route through it to
# `meta.chain_watermarks` — revision 0032 says why not `app.sync_metadata`.
CHAIN_SYNC_KEYS: Tuple[str, ...] = ("last_sync_offers", "last_sync_stocks")

# The transaction-scoped advisory lock every rebuild and snapshot of this chain
# takes first (DN-24). 'ks' in the high half and the chain's number in the low,
# so `pg_locks` shows it as classid 0x6B730000 (1802698752), objid 1.
#
# WHY A DATABASE LOCK, WHEN THE SCHEDULER ALREADY HAS ONE
#
# The stock step runs under the scheduler's `_heavy_job_lock`; the 01:00
# `inventory_snapshot` job, its boot catch-up and `POST /api/inventory/snapshot`
# do not. In DuckDB that never mattered, because the store's own lock admits
# one writer. In Postgres two rebuilds can interleave: the second one's DELETE
# cannot see the rows the first is inserting, so its own INSERT then collides
# with them on `offer_id` and the whole rebuild raises. The snapshots have the
# same shape one level down — both callers pass the "already taken today?"
# guard before either has committed. Held for the transaction and released by
# COMMIT or ROLLBACK, so a writer that dies cannot leave it behind.
CHAIN_LOCK_KEY = 0x6B73_0000_0000_0001

# The analysts' cost history (revision 0036, `core.analytics_captures`).
# `bronze.offer_stocks.purchased_price` is overwritten by every stock sync and
# KeyCRM keeps no history of it, so this is the only record of what an offer
# cost on a past day. Written in the per-SKU photograph's transaction, under a
# SAVEPOINT of its own, dated with the photograph's own day: one row per offer
# `offer_stocks` holds, once a Kyiv day. Not in `CHAIN_TABLES`: a capture is
# not a chain's table (`core.write_chains.CAPTURE_TABLES`), and `claim` would
# stamp owner rows for it.
#
# DO NOTHING, never UPDATE: the row is the cost as the day's photograph found
# it, and nothing retakes a photograph once the day has one. A cost changed
# later that day is the next day's row; an UPDATE would replace a cost
# that was true for part of the day with a later one and keep no record that
# the first existed, which is the overwrite this table exists to undo. So no
# statement changes a stored row, and a re-run of a day adds only the offers
# its first run did not see.
#
# Bounded by arithmetic: one row per offer a day, ~920 offers on 2026-10-29,
# so about 336 000 rows a year. Measured on PostgreSQL 17.2 with its key:
# 90 bytes a row, 29 MB a year. It grows with the catalogue, never faster.
_COST_CAPTURE_SQL = """
INSERT INTO app.offer_cost_daily (date, offer_id, sku, purchased_price, price)
SELECT $1, s.id, s.sku, s.purchased_price, s.price
FROM bronze.offer_stocks s
ON CONFLICT (date, offer_id) DO NOTHING
"""


def _latch() -> str:
    """Take the local half of the latch before this process writes Postgres.

    Raises if the marker cannot be written, and the write is then not attempted.

    **Called with a connection out of the pool** — after `require_revision()`
    has passed and inside `pool.acquire()`, `pg_expenses_write._latch`'s reason
    and more sharply here: the sync tick runs every minute, so a deploy that
    brings `web` up ahead of `migrate`, or a Postgres restart — which ends a
    writer's wait for a connection in a refused reconnect — meets a writer
    within seconds. A pool with nothing free is only a wait (no acquire
    timeout), but a latch taken before the acquire is on disk through all of
    it. Latched there, the flip of `KS_WRITE_INVENTORY` would become
    irreversible with not one movement written — the chain's whole pre-flip
    rehearsal spent on an error.
    """
    return chain_latch.latch(CHAIN, WRITE_ENV)


async def _chain_lock(conn) -> None:
    """Wait for any other rebuild or snapshot of this chain to commit.

    The first statement of each transaction that takes it — before the owner
    rows and before anything is read — so the second of two callers reads the
    state the first one committed, rather than one it is about to replace.
    """
    await conn.execute("SELECT pg_advisory_xact_lock($1)", CHAIN_LOCK_KEY)


async def rebuild_sku_inventory_status() -> int:
    """The /inventory status table, rebuilt whole.

    `ON COMMIT DROP` rather than DuckDB's `CREATE OR REPLACE`: the temp table
    belongs to this transaction and cannot outlive it, so the "left behind by
    an interrupted call" case the DuckDB version guards against cannot arise
    here at all.

    Serialised by `_chain_lock` (DN-24): the stock step and the 01:00 snapshot
    job both call this, only one of them holds the scheduler's heavy lock, and
    two rebuilds interleaved in Postgres end with the second one's INSERT
    colliding with the first one's rows.
    """
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    async with pool.acquire() as conn:
        stamp = _latch()
        async with conn.transaction():
            await _chain_lock(conn)
            await chain_latch.claim(conn, CHAIN_TABLES, stamp)
            try:
                await conn.execute(
                    "CREATE TEMP TABLE _tmp_first_seen ON COMMIT DROP AS "
                    "SELECT offer_id, first_seen_at FROM app.sku_inventory_status"
                )
            except Exception as exc:                       # pragma: no cover
                # `REVOKE ALL ON DATABASE` takes TEMPORARY away with everything
                # else, and `postgres/initdb/10-roles-and-schemas.sql` grants it
                # back — but initdb only runs for a NEW cluster. On a database
                # that predates that line the grant is a one-off by hand, and
                # this is where somebody finds that out.
                raise RuntimeError(
                    "the /inventory status rebuild needs one temporary table "
                    "and ks_app cannot create it. Run, as a superuser:\n"
                    "    GRANT TEMPORARY ON DATABASE ks TO ks_app;\n"
                    f"(original error: {exc})"
                ) from exc
            await conn.execute("DELETE FROM app.sku_inventory_status")
            await conn.execute(sku_status_rebuild_select(POSTGRES))
            return await conn.fetchval(
                "SELECT COUNT(*) FROM app.sku_inventory_status")


async def record_sku_inventory_snapshot(today: Optional[date] = None) -> bool:
    """The daily per-SKU photograph. One per day; returns False if already taken.

    The guard and the insert are one transaction, unlike the DuckDB original
    where they are two autocommit statements — two ticks arriving together
    there can both pass the guard. One transaction is not enough on its own
    under READ COMMITTED: both could still pass the guard before either had
    committed, and the second would die on the primary key. `_chain_lock` is
    what makes the second one wait and then find today already taken.

    The cost of every offer goes into `app.offer_cost_daily` in the same
    transaction, with the same `day` (`_COST_CAPTURE_SQL`). It rides the
    photograph and never fails it: a capture that raises rolls back alone,
    is stamped `capture.app.offer_cost_daily` in `meta.mirror_state`, and the
    photograph commits. A day already taken returns before it, so the
    capture runs once a day, with the photograph.
    """
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    async with pool.acquire() as conn:
        stamp = _latch()
        async with conn.transaction():
            await _chain_lock(conn)
            await chain_latch.claim(conn, CHAIN_TABLES, stamp)
            day = today or await conn.fetchval(
                "SELECT (now() AT TIME ZONE 'Europe/Kyiv')::date")
            if await conn.fetchval(
                "SELECT 1 FROM app.inventory_sku_history WHERE date = $1 LIMIT 1",
                day,
            ):
                return False
            await conn.execute(
                "INSERT INTO app.inventory_sku_history "
                "(date, offer_id, quantity, reserve, price) "
                "SELECT $1, offer_id, quantity, reserve, price "
                "FROM app.sku_inventory_status",
                day,
            )
            await capture_in_transaction(
                conn, "app.offer_cost_daily", _COST_CAPTURE_SQL, day)
            return True


async def record_inventory_snapshot(
    force: bool = False, today: Optional[date] = None,
) -> bool:
    """The rolled-up daily total. Aggregates `offer_stocks` directly.

    Not from `sku_inventory_status`: the DuckDB original reads the stock table
    itself, so this one does too. They would usually agree, and "usually" is
    not a reason to change which table a stored number came from.
    """
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    async with pool.acquire() as conn:
        stamp = _latch()
        async with conn.transaction():
            await _chain_lock(conn)
            await chain_latch.claim(conn, CHAIN_TABLES, stamp)
            day = today or await conn.fetchval(
                "SELECT (now() AT TIME ZONE 'Europe/Kyiv')::date")
            exists = await conn.fetchval(
                "SELECT 1 FROM app.inventory_history WHERE date = $1", day)
            if exists:
                if not force:
                    return False
                await conn.execute(
                    "DELETE FROM app.inventory_history WHERE date = $1", day)
            await conn.execute(
                # `recorded_at` is supplied for `stock_movements`' reason: the
                # Postgres table has no default, DuckDB's has CURRENT_TIMESTAMP.
                "INSERT INTO app.inventory_history "
                "(date, total_quantity, total_value, total_reserve, sku_count, "
                " recorded_at) "
                "SELECT $1, "
                "       COALESCE(SUM(quantity - reserve), 0), "
                "       COALESCE(SUM((quantity - reserve) * price), 0), "
                "       COALESCE(SUM(reserve), 0), "
                "       COUNT(*), now() "
                "FROM bronze.offer_stocks",
                day,
            )
            return True


async def read_snapshot_calendar(
    window_floor: date,
) -> Tuple[Optional[date], FrozenSet[date]]:
    """The two facts the continuity check needs, from the store that writes.

    Returns `(first_day, present_days)` — the earliest snapshot ever taken, and
    every distinct day on or after `window_floor` that has one. Both come from
    one round trip because the check needs them together and a second call
    could straddle the 01:00 job.

    This exists because the check that guards `inventory_sku_history` runs in a
    **sync** function (`check_internal_integrity`) while Postgres reads are
    async. Rather than bridge a loop inside the check — which would put an
    event loop underneath twenty other checks that do not need one — the async
    job reads the facts and hands them over, and the check stays pure. That
    was `compare_table`'s arrangement exactly (deleted on 2026-11-19): it took
    two already-read mappings and did not care which engine either came out
    of.
    """
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    async with pool.acquire() as conn:
        first_day = await conn.fetchval(
            "SELECT MIN(date) FROM app.inventory_sku_history")
        if first_day is None:
            return None, frozenset()
        rows = await conn.fetch(
            "SELECT DISTINCT date FROM app.inventory_sku_history "
            "WHERE date >= $1",
            window_floor,
        )
    return first_day, frozenset(r["date"] for r in rows)


# ─── Before the flip (DN-24) — until step 14's S14-11 ───────────────────────
#
# `preflight()` asked, on every `/api/health`, the three questions somebody
# had to answer before `KS_WRITE_INVENTORY` was switched on — the TEMPORARY
# grant the status rebuild needs, the six tables' last hourly copy, the latest
# `mirror_landing` verdict on them — and answered `ok: null` once the chain
# wrote Postgres. Production latched the chain on 2026-09-30, and since
# S14-00 it writes Postgres whatever the flag says, so the answer had been
# `null` on every probe; S14-11 deleted it with the flag. The advisory lock
# above (DN-24's other half) stays: the 01:00 snapshot and the stock step
# still race without it.
