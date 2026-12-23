"""What the archive's two liveness checks make of a restored `manager_comment`.

The two comment backfills — the admin endpoint and the CLI — fill in a comment
KeyCRM has always held (`pg_orders_write.restore_manager_comments`).
`manager_comment` is a versioned column, so the row is archived like any other,
under `kind = 'backfill'` (owner decision OD-20 (b), 2026-09-17), and the two
checks exclude that kind as they exclude the migration's `'baseline'`. Nothing
is skipped and nothing is renamed: the label is what lets the checks tell an
operator's run from the writer's output.

Executed against a real PostgreSQL, because every claim here is a claim about
what a statement counts. The restore itself is proved in
`tests/integration/test_orders_chain_writer.py`.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core.store import AnalyticsStore
from tests.helpers.orders_sync import orders_in_postgres

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = [pytest.mark.usefixtures("the_worker_stands_in"),
              pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")]

# Far above anything the rest of the suite uses, so the rows this test writes
# and deletes cannot be another module's.
IDS = (971001, 971002, 971003)
WHEN = "2026-08-20T12:00:00+00:00"


def _payload(order_id: int, comment=None) -> dict:
    return {
        "id": order_id, "source_id": 1, "status_id": 12, "status_group_id": 4,
        "grand_total": "100.00", "ordered_at": WHEN, "created_at": WHEN,
        "updated_at": WHEN, "buyer": {"id": 500}, "manager": {"id": 4},
        "manager_comment": comment, "promocode": None,
        "products": [{"name": "Товар", "quantity": 1, "price_sold": "100.00",
                      "offer": {"product_id": 701}}],
    }


async def _clean(pool):
    async with pool.acquire() as conn:
        await conn.execute(
            "DELETE FROM app.order_versions WHERE order_id = ANY($1::int[])", list(IDS))
        await conn.execute(
            "DELETE FROM bronze.order_products WHERE order_id = ANY($1::int[])", list(IDS))
        await conn.execute(
            "DELETE FROM bronze.orders WHERE id = ANY($1::int[])", list(IDS))


@pytest_asyncio.fixture
async def stores(tmp_path, monkeypatch):
    """Postgres holding three orders with no comment, and a version of each,
    landed through the sync's one order call site by the worker's stand-in."""
    monkeypatch.setenv("KS_PG_DSN", DSN)
    monkeypatch.delenv("KS_MIRROR_LANDING", raising=False)

    store = AnalyticsStore()
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    await _clean(pool)

    # The write stamps the order tables' watermarks, which later modules read:
    # `orders_in_postgres` puts them back as they were.
    async with orders_in_postgres(DSN):
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
             patch("core.pg.require_revision", new=AsyncMock()):
            from core.sync_service import SyncService

            await SyncService(store)._upsert_orders_with_expenses(
                [_payload(i) for i in IDS])
            yield store, pool

        await _clean(pool)
    await pool.close()


class TestWhatTheLivenessChecksMakeOfIt:
    """1,500 rows in a day is the shape of the writer having stopped
    discriminating — and it is also a shape a backfill run could take. The
    kind is what tells them apart, and it has to, because no threshold can:
    the two are the same number.

    Not today's number. Measured on production 2026-09-17, one run would be
    ~26 rows: **0** orders diverge between the stores right now, and of the
    10,192 NULL comments in DuckDB's 730-day window only 26 are website
    orders, which are the only ones a KeyCRM re-fetch could fill. 1,500 is
    chosen here because it is the first number above the threshold, not
    because it is expected."""

    @staticmethod
    async def _insert(pool, kind: str, count: int):
        async with pool.acquire() as conn:
            await conn.executemany(
                "INSERT INTO app.order_versions (order_id, kind) VALUES ($1, $2)",
                [(IDS[0], kind)] * count,
            )

    @staticmethod
    def _flooding(issues):
        return [i for i in issues if i.check_name == "order_versions_flooding"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["backfill", "baseline"])
    async def test_fifteen_hundred_rows_of_a_kind_the_writer_never_writes_are_not_a_flood(
            self, stores, kind):
        """`backfill` is an operator's comment restore (OD-20 (b)); `baseline`
        is revision 0010's seed, one row per order held, all stamped `now()` —
        the first run of the check filed `order_versions_flooding` over it
        (46,695 rows on production). Neither is the writer having stopped
        telling a change from a re-write."""
        from core.mirror_reconciliation import (
            ORDER_VERSIONS_FLOOD_PER_DAY,
            ORDER_VERSIONS_RECENT_SQL,
            reconcile_order_versions,
        )

        _store, pool = stores
        async with pool.acquire() as conn:
            base = await conn.fetchval(
                ORDER_VERSIONS_RECENT_SQL,
                datetime.now(timezone.utc) - timedelta(hours=24))
        assert base < ORDER_VERSIONS_FLOOD_PER_DAY, (
            "another module left a day's worth of versions behind; this test "
            "measures a delta and cannot start above the threshold")

        await self._insert(pool, kind, 1500)
        assert not self._flooding(await reconcile_order_versions())

    @pytest.mark.asyncio
    async def test_fifteen_hundred_changes_still_is(self, stores):
        from core.mirror_reconciliation import reconcile_order_versions

        _store, pool = stores
        await self._insert(pool, "change", 1500)
        found = self._flooding(await reconcile_order_versions())
        assert found and found[0].count >= 1500

    @pytest.mark.asyncio
    async def test_a_backfill_does_not_answer_for_the_writer_being_alive(self, stores):
        """The stall check reads the newest version, and a backfill must not
        be it: a run on a Tuesday would otherwise certify the sync as alive
        until Wednesday, which is the one day nobody is looking."""
        from core.mirror_reconciliation import ORDER_VERSIONS_NEWEST_SQL

        _store, pool = stores
        async with pool.acquire() as conn:
            before = await conn.fetchval(ORDER_VERSIONS_NEWEST_SQL)
            assert before is not None, (
                "the fixture's own write should have archived versions; an empty "
                "archive here means the helper is not writing at all")
            await conn.execute(
                "INSERT INTO app.order_versions (order_id, kind) VALUES ($1, 'backfill')",
                IDS[0])
            assert await conn.fetchval(ORDER_VERSIONS_NEWEST_SQL) == before
            await conn.execute(
                "INSERT INTO app.order_versions (order_id, kind) VALUES ($1, 'change')",
                IDS[0])
            assert await conn.fetchval(ORDER_VERSIONS_NEWEST_SQL) > before
