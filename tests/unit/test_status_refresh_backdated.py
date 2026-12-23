"""The 05:15 status refresh reaches the backdated orders its fetch cannot.

KeyCRM lets a B2B order's `ordered_at` sit weeks after its `created_at`, and
does not move `updated_at` when a status changes. `refresh_order_statuses`
fetches by `created_between` over 30 days, so an order created 35 days ago and
ordered 5 days ago is outside the fetch while its order date is inside every
window that reads it. The weekly full sync skips it as unchanged, and
`dq_reconciliation` repairs only the orders we do not hold, so a status that
moved on it was STATUS_DRIFT, CRITICAL, every morning.

Until OD-10 (2026-09-30) the legacy 06:00 `reconciliation_check` repaired it:
its fetch was padded by 30 days for exactly this. The job was retired and its
repair was kept. The refresh now re-fetches those orders by id.
The store's selection runs as real SQL on a real Postgres here, in Kyiv
dates, because the boundary is a date and the store reads dates in Kyiv. It
ran on a DuckDB file until step 14's S14-09 deleted DuckDB's selection: the
store's method is `pg_orders_read.backdated_order_ids` (`tests/pg_orders_seed.py`).
"""
from __future__ import annotations

from datetime import datetime, timedelta
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest

from core import pg_orders_write
from core.store import AnalyticsStore
from tests.helpers.app_client import signed_in
from tests.helpers.orders_sync import (
    keycrm_serving_orders, order_payload, orders_held, orders_in_postgres, versions_of)
from tests.pg_orders_seed import insert_orders, needs_pg, pg_orders  # noqa: F401 — the fixture

pytestmark = pytest.mark.usefixtures("the_worker_stands_in")

KYIV = ZoneInfo("Europe/Kyiv")


def _kyiv_noon(days_ago: int) -> datetime:
    return (datetime.now(KYIV) - timedelta(days=days_ago)).replace(
        hour=12, minute=0, second=0, microsecond=0)


async def _insert(pool, oid, *, created: datetime, ordered: datetime):
    await insert_orders(pool, oid, total=5000.0, ordered_at=ordered, created_at=created)


@needs_pg
class TestFindBackdatedOrderIds:
    @pytest.mark.asyncio
    async def test_it_selects_orders_dated_into_the_window_and_created_before_it(
        self, pg_orders,
    ):
        store, pool = pg_orders
        since = _kyiv_noon(30).date()
        # The review's case: created 35 days ago, ordered 5 days ago.
        await _insert(pool, 777, created=_kyiv_noon(35), ordered=_kyiv_noon(5))
        # Dated weeks ahead of a creation long before the window.
        await _insert(pool, 778, created=_kyiv_noon(100), ordered=_kyiv_noon(-2))
        # Created on the window's first day, ordered after it.
        await _insert(pool, 779, created=_kyiv_noon(30), ordered=_kyiv_noon(29))
        # Created and ordered inside the window: the fetch returns it.
        await _insert(pool, 1, created=_kyiv_noon(5), ordered=_kyiv_noon(5))
        # Created and ordered on the first day: the fetch returns it.
        await _insert(pool, 2, created=_kyiv_noon(30), ordered=_kyiv_noon(30))
        # Ordered before the window: nothing reads it as recent.
        await _insert(pool, 3, created=_kyiv_noon(40), ordered=_kyiv_noon(35))
        # Ordered before it was created: created inside, so fetched.
        await _insert(pool, 4, created=_kyiv_noon(3), ordered=_kyiv_noon(10))

        assert await store.find_backdated_order_ids(since) == [777, 778, 779]

    @pytest.mark.asyncio
    async def test_the_boundary_is_the_kyiv_date(self, pg_orders):
        """23:30 Kyiv is the next day in UTC+4 and the same day in UTC. The
        store reads it as Kyiv reads it."""
        store, pool = pg_orders
        since = _kyiv_noon(30).date()
        late = datetime.combine(since - timedelta(days=1), datetime.min.time(),
                                tzinfo=KYIV).replace(hour=23, minute=30)
        await _insert(pool, 10, created=late, ordered=late + timedelta(hours=1))
        await _insert(pool, 11, created=late, ordered=late)
        assert await store.find_backdated_order_ids(since) == [10]

    @pytest.mark.asyncio
    async def test_nothing_backdated_is_nothing_to_do(self, pg_orders):
        store, _pool = pg_orders
        assert await store.find_backdated_order_ids(_kyiv_noon(30).date()) == []

    @pytest.mark.asyncio
    async def test_the_batch_is_bounded(self, pg_orders):
        store, pool = pg_orders
        for oid in range(1, 8):
            await _insert(pool, oid, created=_kyiv_noon(40), ordered=_kyiv_noon(3))
        assert await store.find_backdated_order_ids(
            _kyiv_noon(30).date(), limit=3) == [1, 2, 3]


class _KeyCRM:
    """Serves the list only for a `created_between` window that holds an
    order's creation date, and every order by id. That is how KeyCRM answers."""

    def __init__(self, orders):
        self.orders = {o["id"]: o for o in orders}
        self.windows, self.by_id = [], []

    async def paginate(self, endpoint, params=None, page_size=50):
        lo, hi = (part.strip()[:10] for part in
                  params["filter[created_between]"].split(","))
        self.windows.append((lo, hi))
        yield [o for o in self.orders.values()
               if lo <= o["created_at"][:10] <= hi]

    async def get_order(self, order_id, include=None):
        self.by_id.append(order_id)
        return self.orders.get(order_id)


def _keycrm_order(oid, *, created: datetime, ordered: datetime, status_id: int):
    return {"id": oid, "status_id": status_id, "grand_total": 5000.0,
            "created_at": created.isoformat(), "ordered_at": ordered.isoformat(),
            "source_id": 1, "manager_id": 15}


async def _refresh(store, client, upsert):
    """`refresh_order_statuses` against `store`, with KeyCRM and the order
    writer replaced — the writer is chain 3's business, tested there."""
    from unittest.mock import AsyncMock

    from core import sync_service as sync_module

    service = sync_module.SyncService(store)
    store.refresh_warehouse_layers = AsyncMock(return_value={"status": "success"})

    async def get_client():
        return client

    with patch.object(sync_module, "get_async_client", new=get_client), \
            patch.object(service, "_upsert_orders_with_expenses", side_effect=upsert):
        return await service.refresh_order_statuses(days_back=30)


class TestTheRefreshReachesThem:
    @needs_pg
    @pytest.mark.asyncio
    async def test_a_status_moved_on_a_backdated_order_is_written(self, monkeypatch):
        """The review's reproduction, end to end through the admin's door:
        Postgres holds order 777 at status 12, KeyCRM says 19 under the same
        `updated_at`, and the window's listing does not return it. KeyCRM is
        asked for 777 alone, and the cancellation is written and archived
        once; order 1, in the window and unchanged, gains no version."""
        created, ordered, recent = _kyiv_noon(35), _kyiv_noon(5), _kyiv_noon(3)
        async with orders_in_postgres(), signed_in("admin") as admin:
            await pg_orders_write.upsert_orders_with_expenses([
                order_payload(777, created=created, ordered=ordered),
                order_payload(1, created=recent)])
            served = keycrm_serving_orders(monkeypatch, [
                order_payload(1, created=recent),
                order_payload(777, created=created, ordered=ordered, status=19, group=6)])

            r = await admin.post("/api/sync/refresh-statuses",
                                 params={"days": 30, "background": "false"})

            assert r.status_code == 200, r.text
            assert r.json()["stats"]["backdated"] == {"found": 1, "repaired": 1, "failed": 0}
            assert served.by_id == [777]
            assert (await orders_held())[777]["status"] == 19
            assert await versions_of(777) == [("create", 12), ("change", 19)]
            assert await versions_of(1) == [("create", 12)]

    @needs_pg
    @pytest.mark.asyncio
    async def test_with_none_backdated_nothing_is_fetched_by_id(self, pg_orders):
        store, _pool = pg_orders
        client = _KeyCRM([_keycrm_order(1, created=_kyiv_noon(3),
                                        ordered=_kyiv_noon(3), status_id=12)])

        async def upsert(orders, force_update=False, skip_products=False):
            return len(orders), 0

        stats = await _refresh(store, client, upsert)
        assert client.by_id == [] and stats["backdated"] == {"found": 0}

    @pytest.mark.asyncio
    async def test_a_failure_there_costs_the_refresh_nothing(self, tmp_path, caplog):
        """The window pass has committed by then; the by-id pass says why it
        did not run and the job still returns its stats."""
        client = _KeyCRM([_keycrm_order(1, created=_kyiv_noon(3),
                                        ordered=_kyiv_noon(3), status_id=12)])

        async def upsert(orders, force_update=False, skip_products=False):
            return len(orders), 0

        class Broken(AnalyticsStore):
            async def find_backdated_order_ids(self, since, limit=200):
                raise OSError("disk")

        stats = await _refresh(Broken(), client, upsert)
        assert stats["orders"] == 1
        assert stats["backdated"] == {"error": "OSError"}
        assert "backdated orders were not re-fetched" in caplog.text
