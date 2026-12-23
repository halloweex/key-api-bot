"""Chain 3's rows in a real Postgres, as Python still writes and reads them.

The orders, their line items and their expenses are the Rust worker's
(`tests/integration/test_rust_k2_live.py`). Python writes the ledger of ids
KeyCRM could not supply and fills in a comment the stored row lacks
(`core.pg_orders_write`), and the store's selections read the orders. The
orders here are written by the worker's stand-in through
`SyncService._upsert_orders_with_expenses`, the door every order step uses.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from core import chain_latch, pg_orders_write as chain

DSN = os.getenv("KS_PG_DSN")
pytestmark = [pytest.mark.usefixtures("the_worker_stands_in"),
              pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")]

BASE = 990_400
T0 = datetime(2026, 9, 20, 12, 0, tzinfo=timezone.utc)
TABLES = ("bronze.order_products", "bronze.expenses", "bronze.orders",
          "app.order_backfill_misses")


def _payload(oid: int, *, updated: datetime = T0, comment="utm_source=ig") -> dict:
    return {
        "id": oid, "source_id": 1, "status_id": 12, "status_group_id": 4,
        "grand_total": "100.00", "ordered_at": T0.isoformat(),
        "created_at": T0.isoformat(), "updated_at": updated.isoformat(),
        "buyer": {"id": 5401}, "manager": {"id": 4},
        "manager_comment": comment, "promocode": None,
        "products": [{"name": f"Товар {i}", "quantity": 1, "price_sold": "50.00",
                      "offer": {"product_id": 700 + i}} for i in range(2)],
    }


async def _clean(pool):
    async with pool.acquire() as conn:
        for table in TABLES:
            await conn.execute(f"DELETE FROM {table}")
        # Append-only for every writer in the repository; a test removes only
        # the archive rows of the orders it wrote.
        await conn.execute(
            "DELETE FROM app.order_versions WHERE order_id BETWEEN $1 AND $2",
            BASE, BASE + 99)
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key LIKE 'owner:%'")
        await conn.execute(
            "DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
            ["bronze.orders", "bronze.order_products", "bronze.expenses"])


@pytest_asyncio.fixture
async def stores(monkeypatch):
    from core.store import AnalyticsStore

    monkeypatch.setenv("KS_PG_DSN", DSN)
    store = AnalyticsStore()
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=4)
    await _clean(pool)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
         patch("core.pg.require_revision", new=AsyncMock()):
        yield store, pool
    await _clean(pool)
    await pool.close()


async def _sync(store, payloads):
    from core.sync_service import SyncService

    await SyncService(store)._upsert_orders_with_expenses(payloads)


async def _versions(pool, oid):
    async with pool.acquire() as conn:
        return [(r["kind"], r["status_id"], r["manager_comment"]) for r in await conn.fetch(
            "SELECT kind, status_id, manager_comment FROM app.order_versions "
            "WHERE order_id = $1 ORDER BY id", oid)]


async def _lines(pool, oid):
    async with pool.acquire() as conn:
        return [r["id"] for r in await conn.fetch(
            "SELECT id FROM bronze.order_products WHERE order_id = $1 ORDER BY id", oid)]


async def _comment(pool, oid):
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT manager_comment FROM bronze.orders WHERE id = $1", oid)


class TestTheMissesLedger:
    @pytest.mark.asyncio
    async def test_routed_and_dated_by_the_web_clock(self, stores):
        store, pool = stores
        stamp = datetime(2026, 9, 30, 6, 0, tzinfo=timezone.utc)
        with patch.object(chain, "_now_utc", return_value=stamp):
            assert await store.record_backfill_misses({BASE: "not_in_keycrm"}) == 1
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT checked_at, reason FROM app.order_backfill_misses "
                "WHERE order_id = $1", BASE)
        assert (row["checked_at"], row["reason"]) == (stamp, "not_in_keycrm")


class TestTheCommentRestore:
    @pytest.mark.asyncio
    async def test_only_a_null_comment_is_filled_and_archived_as_backfill(self, stores):
        store, pool = stores
        await _sync(store, [_payload(BASE, comment=None), _payload(BASE + 1)])
        restored = await chain.restore_manager_comments(
            {BASE: "utm_source=fb", BASE + 1: "utm_source=tt"})
        assert restored == [BASE]
        assert await _comment(pool, BASE) == "utm_source=fb"
        assert await _comment(pool, BASE + 1) == "utm_source=ig"
        assert await _versions(pool, BASE) == [
            ("create", 12, None), ("backfill", 12, "utm_source=fb")]
        # Headers only: the basket is not touched.
        assert await _lines(pool, BASE) == [BASE * 1000, BASE * 1000 + 1]

    @pytest.mark.asyncio
    async def test_the_row_its_version_and_the_claim_are_one_transaction(self, stores):
        """The archive has no backfill: a version written in a transaction of
        its own could be lost while the row it describes stays. Mutation: the
        restore writes outside the transaction it claims in."""
        store, pool = stores
        await _sync(store, [_payload(BASE, comment=None)])
        await chain.restore_manager_comments({BASE: "utm_source=fb"})
        async with pool.acquire() as conn:
            written = {
                await conn.fetchval("SELECT xmin::text FROM bronze.orders WHERE id = $1", BASE),
                await conn.fetchval("SELECT xmin::text FROM app.order_versions "
                                    "WHERE order_id = $1 AND kind = 'backfill'", BASE)}
            owners = {r["x"] for r in await conn.fetch(
                "SELECT xmin::text AS x FROM meta.chain_watermarks WHERE key LIKE 'owner:%'")}
        assert len(written) == 1 and owners == written
        assert await chain_latch.read_owners(pool) == {
            t: chain_latch.latched_at(chain.CHAIN) for t in chain.CHAIN_TABLES}


class TestTheSelectionsReadPostgres:
    @pytest.mark.asyncio
    async def test_latest_order_time_and_gaps_come_from_the_chain_s_store(self, stores):
        store, _pool = stores
        later = T0 + timedelta(hours=3)
        await _sync(store, [_payload(BASE), _payload(BASE + 3, updated=later)])
        assert await store.get_latest_order_time() == later
        await store.record_backfill_misses({BASE + 1: "not_in_keycrm"})
        gaps = await store.find_order_id_gaps(limit=10)
        assert BASE + 2 in gaps and BASE + 1 not in gaps
