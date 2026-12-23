"""The order tables' statements for Python's repairs, and the stamps of
`meta.mirror_state`.

The orders KeyCRM serves are written by the Rust worker, by its own copy of
`_write_order_rows` (`rust/crates/ks-worker/src/landing/orders/live.rs`). What
is left for this one are the two backfills that fill what a stored row lacks
(`pg_orders_write.restore_manager_comments`, `restore_discounts`). Beside it:
`WATERMARK_OK_SQL` (every derived layer's stamp) and `_record_failure`.

THE FAILURE POLICY

A failure is caught, counted, logged at ERROR, written to the watermark when
the database is reachable enough to take it, and published on `/api/health`.
That is the 2026-08-09 lesson: an `ALTER` failed inside `try/except` with a
DEBUG log, the code read the column anyway, and a one-off became a rebuild
every two minutes for hours.

WHY A WATERMARK AND NOT JUST A COUNTER

`meta.mirror_state` is what tells **"not written yet"** from **"written
wrong"**. `last_ok_at` and `last_attempted_at` are both kept: equal means
healthy, and the gap between them is how long this table has been behind.
"""
from __future__ import annotations

import logging
from decimal import Decimal
from typing import Any, Optional, Sequence

logger = logging.getLogger(__name__)


# `mirror_on()` and `enabled()` stood here until step 14's S14-15: whether
# `KS_MIRROR_LANDING` turned the landing mirror on, a constant True since
# S14-00. Their last consumer was step 13's `evaluate_preconditions`, deleted
# with `core/warehouse_cutover.py`; nothing ships out of DuckDB since S14-13.


_WATERMARK_OK = """
INSERT INTO meta.mirror_state
       (table_name, last_attempted_at, last_ok_at,
        failures_since_ok, last_error, last_rows)
VALUES ($1, now(), now(), 0, NULL, $2)
ON CONFLICT (table_name) DO UPDATE SET
    last_attempted_at = now(),
    last_ok_at        = now(),
    failures_since_ok = 0,
    last_error        = NULL,
    last_rows         = EXCLUDED.last_rows
"""

# One text for every stamp of a success, so `last_ok_at` means the same thing
# whoever wrote it, the Rust worker included. For the catalogue it is the
# instant every row of the last full write carries as its `mirrored_at`, which
# is what tells a product KeyCRM retired from one that was lost (owner decision
# OD-15 (a), `core/catalogue_record.py`).
WATERMARK_OK_SQL = _WATERMARK_OK


# The statement `_record_failure` runs, public for the analysts' captures
# (`core/analytics_captures.py`), which stamp a failure on the connection they
# already hold — inside the writer's transaction, where acquiring a second
# connection could wait on a full pool. One text, so `failures_since_ok`
# counts the same way for every row.
RECORD_FAILURE_SQL = """
                INSERT INTO meta.mirror_state
                       (table_name, last_attempted_at, failures_since_ok, last_error)
                VALUES ($1, now(), 1, $2)
                ON CONFLICT (table_name) DO UPDATE SET
                    last_attempted_at = now(),
                    failures_since_ok = meta.mirror_state.failures_since_ok + 1,
                    last_error        = EXCLUDED.last_error
                """


async def _record_failure(table: str, error: str) -> bool:
    """Best effort: say in Postgres that the mirror failed.

    Usually pointless — if the write failed because Postgres is unreachable,
    so will this. It is here for the other case, the one that actually
    misleads: a write that failed on *its own* data while the connection was
    fine. Without this the watermark would keep the last success and read as
    healthy.

    Returns whether the failure was written, so a caller stamping many tables
    can stop at the first one that could not be, rather than waiting on an
    unreachable server once per table.
    """
    try:
        from core.pg import get_pool

        pool = await get_pool()
        async with pool.acquire() as conn:
            await conn.execute(RECORD_FAILURE_SQL, table, error[:2000])
        return True
    except Exception as exc:
        logger.debug("mirror: could not record the failure either: %s", exc)
        return False


# ─── Orders ───────────────────────────────────────────────────────────────────
#
# Two tables, one transaction, and three things the catalogue never had to
# think about.
#
# 1. `manager_comment` IS NOT OVERWRITTEN WITH NULL.
#
#    `DuckDBStore.upsert_orders` updated it as `COALESCE(?, manager_comment)`
#    until step 14's S14-09 deleted it, so a payload that omits the field
#    keeps whatever is stored, and this does the same, for chain 3's writer
#    too (it runs `_write_order_rows`). That column carries UTM attribution a
#    backfill restored and the Silver UTM layer parses out of it. 14,179 of
#    46,446 orders have it NULL today, so a plain `EXCLUDED.manager_comment`
#    here would not be a subtle divergence: it would erase attribution on one
#    side only, and the reconciliation would report a difference this mirror
#    had itself created.
#
# 2. LINE ITEMS ARE REPLACED, NOT UPSERTED.
#
#    Their ids are `order_id * 1000 + position`, so an order that drops from
#    three items to two leaves `…002` behind under a plain upsert — a line item
#    Postgres holds and DuckDB does not. DuckDB deletes an order's products and
#    reinserts them; so does this, in the same transaction as the header.
#
# 3. THE PRODUCTS WATERMARK ONLY MOVES WHEN PRODUCTS MOVED.
#
#    `skip_products=True` is the status-only refresh path: it rewrites headers
#    and deliberately leaves line items alone. Stamping `bronze.order_products`
#    as freshly shipped there would tell the reconciliation that line items are
#    current when nothing looked at them, which is the one thing the watermark
#    exists to prevent.

ORDERS_TABLE = "bronze.orders"
ORDER_PRODUCTS_TABLE = "bronze.order_products"
# Every column except `manager_comment`, which has the COALESCE above. The
# five after `promocode` and the six after `price_sold` below are the discount
# (revision 0038), in `landing_rows.OrderRow`'s and `OrderProductRow`'s order;
# plain overwrites, as KeyCRM serves them. `discount_data` arrives as JSON text
# and is cast here: asyncpg registers no JSONB codec in this codebase.
_ORDER_UPSERT = """
INSERT INTO bronze.orders
       (id, source_id, status_id, status_group_id, grand_total,
        ordered_at, created_at, updated_at, buyer_id, manager_id,
        manager_comment, promocode,
        products_total, total_discount, discount_amount, discount_percent,
        discount_data)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
        $13, $14, $15, $16, $17::jsonb)
ON CONFLICT (id) DO UPDATE SET
    source_id       = EXCLUDED.source_id,
    status_id       = EXCLUDED.status_id,
    status_group_id = EXCLUDED.status_group_id,
    grand_total     = EXCLUDED.grand_total,
    ordered_at      = EXCLUDED.ordered_at,
    created_at      = EXCLUDED.created_at,
    updated_at      = EXCLUDED.updated_at,
    buyer_id        = EXCLUDED.buyer_id,
    manager_id      = EXCLUDED.manager_id,
    manager_comment = COALESCE(EXCLUDED.manager_comment, bronze.orders.manager_comment),
    promocode       = EXCLUDED.promocode,
    products_total  = EXCLUDED.products_total,
    total_discount  = EXCLUDED.total_discount,
    discount_amount = EXCLUDED.discount_amount,
    discount_percent = EXCLUDED.discount_percent,
    discount_data   = EXCLUDED.discount_data,
    mirrored_at     = now()
"""

_ORDER_PRODUCT_INSERT = """
INSERT INTO bronze.order_products
       (id, order_id, product_id, name, quantity, price_sold,
        price, total_discount, discount_percent, discount_amount,
        loyalty_discount, individual_discount)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
ON CONFLICT (id) DO UPDATE SET
    order_id    = EXCLUDED.order_id,
    product_id  = EXCLUDED.product_id,
    name        = EXCLUDED.name,
    quantity    = EXCLUDED.quantity,
    price_sold  = EXCLUDED.price_sold,
    price               = EXCLUDED.price,
    total_discount      = EXCLUDED.total_discount,
    discount_percent    = EXCLUDED.discount_percent,
    discount_amount     = EXCLUDED.discount_amount,
    loyalty_discount    = EXCLUDED.loyalty_discount,
    individual_discount = EXCLUDED.individual_discount,
    mirrored_at = now()
"""


def _numeric(value: Any) -> Optional[Decimal]:
    """A money column as Postgres wants it.

    `NUMERIC(12,2)` on this side, `DECIMAL(12,2)` on the other, and a Python
    float in between — `OrderRow.grand_total` is `float(order.grand_total)`
    because that is what the DuckDB path has always been handed. Converted via
    `str` rather than `Decimal(float)` so that 100.10 stays 100.10 instead of
    becoming 100.099999999999994315658113919198513031005859375, and left
    unquantized so the column's own rounding applies — the same rounding
    DuckDB's DECIMAL(12,2) applies to the same value.
    """
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _order_params(row: Sequence[Any]) -> tuple:
    """One OrderRow with its money column typed for Postgres."""
    values = list(row)
    values[4] = _numeric(values[4])          # grand_total
    return tuple(values)


def _order_product_params(row: Sequence[Any]) -> tuple:
    values = list(row)
    values[5] = _numeric(values[5])          # price_sold
    return tuple(values)


async def _write_order_rows(
    conn,
    orders: Sequence[Any],
    products: Sequence[Any],
    *,
    replace_products: bool,
    version_kind: str,
) -> None:
    """The order tables' statements, on the caller's transaction.

    **Python's one writer of the order tables** (DN-22b), run by the two
    backfills of `core/pg_orders_write.py`; the Rust worker runs its own copy
    for everything KeyCRM serves. This is where the version is captured in the
    row's own transaction, and where the `bronze.orders` watermark moves that
    the canary's `mirror_stale` and the archive's `order_versions_stalled`
    read. `tests/unit/test_write_chains.py` walks for a second writer.

    On the caller's transaction, never one of its own around the rows: chain
    3 proves its first write by the owner row sharing an `xmin` with the row
    it was taken for, and a savepoint would give the rows a subtransaction's
    XID. Only the derivation mark sits in a savepoint of its own, which
    `mark()` opens anyway and the derivation guard reads. Every caller holds
    the transaction (`tests/unit/test_pg_own_derivation.py` walks for one
    that does not). `version_kind` is the caller's to have checked.
    """
    order_ids = [int(r[0]) for r in orders]

    if orders:
        await conn.executemany(
            _ORDER_UPSERT, [_order_params(r) for r in orders],
        )

        # Step 0. Archive a version of every header that actually moved —
        # here, because this is the transaction
        # that wrote the row being described and because the value to archive
        # is the one COALESCE settled on, not the one that arrived.
        # `core/pg_order_versions.py` has the argument in full; the short
        # version is that the mirror can afford to lose a write and the
        # archive cannot.
        from core.pg_order_versions import capture_versions

        versions = await capture_versions(conn, order_ids, version_kind)
        if versions:
            logger.info(
                f"order_versions: {versions} new {version_kind} "
                f"version(s) from {len(order_ids)} written order(s)"
            )

    if replace_products and order_ids:
        # Delete first, then insert: the ids are positional, so the only way
        # to lose a dropped line item is to remove the whole order's set and
        # lay down what the payload actually carries.
        await conn.execute(
            "DELETE FROM bronze.order_products WHERE order_id = ANY($1::int[])",
            order_ids,
        )
        if products:
            # Deduplicate by id, keeping the last — the API repeats an order
            # across paginated pages and a repeat would otherwise collide with
            # itself inside one statement.
            deduped = {int(p[0]): p for p in products}
            await conn.executemany(
                _ORDER_PRODUCT_INSERT,
                [_order_product_params(p) for p in deduped.values()],
            )

    await conn.execute(_WATERMARK_OK, ORDERS_TABLE, len(orders))
    if replace_products:
        await conn.execute(
            _WATERMARK_OK, ORDER_PRODUCTS_TABLE, len(products),
        )

    # Chain 2: Postgres owes a rebuild of what it derives from these rows.
    # Last, and in a savepoint of its own — no mark without the rows, no rows
    # without the mark — and unable to cost the transaction anything, the
    # order versions above included: see `core/pg_derivation.py`. Postgres
    # derives on its own signal unconditionally since step 14's S14-15, which
    # removed `KS_PG_DERIVE` and the `owns()` this asked first.
    if orders:
        from core.pg_derivation import mark

        async with conn.transaction():
            await mark(conn)
