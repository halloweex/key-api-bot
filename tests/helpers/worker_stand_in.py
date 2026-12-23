"""The Rust worker, stood in for: `core.k2_executor.hand_over` for a test that
drives a sync step to the database with no worker running.

К2's landings are written by the worker alone, so a test of what a step or a
repair does around its write needs something to write. This writes a batch
into the test Postgres and answers as the worker answers, by Python's own
writers while they are in the tree. What the worker itself writes is the К2
harness's to prove (`tests/integration/test_rust_k2_live.py`), never a test
that uses this.

Used through the fixture `the_worker_stands_in` (`tests/conftest.py`).
"""
from __future__ import annotations

from typing import Any, Dict, Sequence


async def hand_over(landing: str, payloads: Sequence[Any], *, force_update: bool = False,
                    skip_products: bool = False) -> Dict[str, Any]:
    from datetime import datetime, timezone

    from core import (
        landing_rows, pg_buyers_write, pg_catalogue_write, pg_expense_types_write,
        pg_inventory_write, pg_managers_write, pg_orders_write)

    batch = list(payloads)
    if landing == "orders":
        result, expenses = await pg_orders_write.upsert_orders_with_expenses(
            batch, force_update=force_update, skip_products=skip_products)
        return {"orders": result.count, "changed_ids": list(result.changed_ids),
                "skipped_unchanged": result.skipped_unchanged, "failed": result.failed,
                "deferred_to_full_sync": result.deferred_to_full_sync,
                "refused_orders": [[oid, why] for oid, why in result.refused],
                "unparseable": result.unparseable,
                "expenses_deleted": result.expenses_deleted, "expenses": expenses}
    if landing == "buyers":
        from core.models import Buyer

        # The step's reading of KeyCRM's answers (`fetch_buyers_by_ids`).
        read = [Buyer.from_api(answer) for answer in batch
                if answer and isinstance(answer, dict)]
        skipped: list = []
        written = await pg_buyers_write.upsert_buyers(
            sorted((b for b in read if b), key=lambda b: b.id), skipped_out=skipped)
        return {"buyers": written, "skipped": skipped}
    if landing == "products":
        return {"products": await pg_catalogue_write.upsert_products(
            landing_rows.product_rows(batch))}
    if landing == "categories":
        return {"categories": await pg_catalogue_write.upsert_categories(
            landing_rows.category_rows(batch))}
    if landing == "managers":
        return {"managers": await pg_managers_write.upsert_managers(
            landing_rows.manager_rows(batch), set_at=datetime.now(timezone.utc))}
    if landing == "offers":
        return {"offers": await pg_inventory_write.upsert_offers(
            landing_rows.offer_rows(batch))}
    if landing == "stocks":
        return {"stocks": (await pg_inventory_write.upsert_stocks(batch))[0]}
    assert landing == "expense-types", landing
    return {"expense_types": await pg_expense_types_write.upsert_expense_types(
        landing_rows.expense_type_rows(batch))}
