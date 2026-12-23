"""The Rust worker, stood in for: `core.k2_executor.hand_over` for a test that
drives a sync step to the database with no worker running.

К2's landings are written by the worker alone, so a test of what a step or a
repair does around its write needs something that writes and answers. This is
that much and no more. Orders are written: the refusals and the expense rules
are the app's own (`core.pg_orders_write`), the statements the repairs'
(`pg_landing._write_order_rows`), and which orders to rewrite is `_moved`.
Every other landing is answered with its count and written nowhere: no test
that uses this reads one back.

It is no copy of the worker. What the worker writes is proven by the К2
harness (`tests/integration/test_rust_k2_live.py`) and by the frozen contracts
(`rust/contract/`), never by a test that stands on this.

Used through the fixture `the_worker_stands_in` (`tests/conftest.py`).
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence

_EXPENSE_UPSERT = """
INSERT INTO bronze.expenses (id, order_id, expense_type_id, amount, description,
                             status, payment_date, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (id) DO UPDATE SET order_id = EXCLUDED.order_id,
    expense_type_id = EXCLUDED.expense_type_id, amount = EXCLUDED.amount,
    description = EXCLUDED.description, status = EXCLUDED.status,
    payment_date = EXCLUDED.payment_date, created_at = EXCLUDED.created_at
"""


def _moved(stored: Optional[datetime], incoming: Optional[datetime], force: bool) -> bool:
    """KeyCRM changed the order since what is stored; forced, it is not older."""
    if stored is None or incoming is None:
        return True
    return incoming >= stored if force else incoming > stored


async def _expenses(conn, order_id: int, payload: Dict[str, Any]) -> tuple:
    from core import pg_orders_write
    from core.landing_rows import expense_row

    carried = payload.get("expenses")
    if not isinstance(carried, list):
        return 0, 0
    kept, _refused = pg_orders_write.stored_expenses(
        [expense_row(order_id, e) for e in carried])
    dropped = await conn.fetch(
        "DELETE FROM bronze.expenses WHERE order_id = $1 AND id <> ALL($2::int[]) RETURNING id",
        order_id, sorted(pg_orders_write.listed_expense_ids(carried)))
    await conn.executemany(_EXPENSE_UPSERT, [tuple(e) for e in kept])
    return len(kept), len(dropped)


async def _orders(batch: List[Dict[str, Any]], *, force_update: bool,
                  skip_products: bool) -> Dict[str, Any]:
    from core import pg_landing, pg_orders_write
    from core.landing_rows import landed_orders
    from core.pg import get_pool

    refused, payloads = [], {}
    for payload in batch:
        why = pg_orders_write.payload_refusal(payload)
        if why:
            refused.append([payload.get("id"), why])
        else:
            payloads[payload["id"]] = payload      # the last of a repeated order
    landed = landed_orders(list(payloads.values()), with_products=not skip_products)
    pool = await get_pool()
    async with pool.acquire() as conn, conn.transaction():
        held = {r["id"]: r["updated_at"] for r in await conn.fetch(
            "SELECT id, updated_at FROM bronze.orders WHERE id = ANY($1::int[])",
            [o.id for o in landed.orders])}
        # A header-only refresh brings no order in without its lines.
        known = [o for o in landed.orders if o.id in held or not skip_products]
        moved = [o for o in known if _moved(
            held.get(o.id), pg_orders_write._as_utc(o.updated_at), force_update)]
        ids = {o.id for o in moved}
        if moved:
            await pg_landing._write_order_rows(
                conn, moved, [line for line in landed.products if line.order_id in ids],
                replace_products=not skip_products, version_kind="change")
        costs = [await _expenses(conn, o.id, payloads[o.id]) for o in known]
    return {"orders": len(known), "changed_ids": sorted(ids),
            "skipped_unchanged": len(known) - len(moved), "failed": len(refused),
            "deferred_to_full_sync": len(landed.orders) - len(known), "refused_orders": refused,
            "unparseable": sum(why.startswith("unparseable") for _, why in refused),
            "expenses_deleted": sum(gone for _, gone in costs),
            "expenses": sum(kept for kept, _ in costs)}


async def hand_over(landing: str, payloads: Sequence[Any], *, force_update: bool = False,
                    skip_products: bool = False) -> Dict[str, Any]:
    batch = list(payloads)
    if landing == "orders":
        return await _orders(batch, force_update=force_update, skip_products=skip_products)
    if landing == "buyers":
        return {"buyers": len(batch), "skipped": []}
    from core.k2_journal import LANDINGS

    assert landing in LANDINGS, landing
    return {landing.replace("-", "_"): len(batch)}
