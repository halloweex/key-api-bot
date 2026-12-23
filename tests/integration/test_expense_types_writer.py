"""Chain 6a: the expense-type dictionary around the Rust worker's write, on a
real Postgres (DN-26).

The worker writes `bronze.expense_types`; what it writes is
`tests/integration/test_rust_k2_live.py`'s to prove. Here is what Python does
beside it: the weekly full sync, the only path KeyCRM serves the dictionary
to, moves the chain's watermark once the worker has answered; and the standing
watch reads the table as it stands — clean, emptied, or carrying a name that
went round the worker's parse.

The dictionary is 27 rows, production's size. The names are synthetic.
"""
from __future__ import annotations

import os
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from core import pg_chain_invariants as inv
from core.write_chains import EXPENSE_TYPES

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

TABLE = "bronze.expense_types"
KEY = "last_sync_expense_types"


async def _clean(pool):
    async with pool.acquire() as conn:
        await conn.execute(f"DELETE FROM {TABLE}")
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key LIKE 'owner:%' OR key = $1", KEY)
        await conn.execute(
            "DELETE FROM meta.mirror_state WHERE table_name = $1", TABLE)


@pytest_asyncio.fixture
async def pool(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
    live = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    await _clean(live)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=live)), \
         patch("core.pg.require_revision", new=AsyncMock()):
        yield live
    await _clean(live)
    await live.close()


# ─── the full sync ───────────────────────────────────────────────────────────


class _Client:
    def __init__(self, payload):
        self.payload = payload

    async def paginate(self, endpoint, params=None, page_size=50):
        if endpoint == "order/expense-type":
            yield self.payload
        return


async def _full_sync(payload):
    from core import sync_service as sync_module
    from core.store import AnalyticsStore

    service = sync_module.SyncService(AnalyticsStore())
    service.sync_managers = AsyncMock(return_value=0)
    service.sync_offers = AsyncMock(return_value=0)
    service.sync_stocks = AsyncMock(return_value=0)
    service._fetch_orders_with_date_filter = AsyncMock(return_value=[])
    client = _Client(payload)

    async def _get_client():
        return client

    with patch.object(sync_module, "get_async_client", new=_get_client):
        return await service.full_sync(days_back=30)


class TestTheFullSync:
    @pytest.mark.asyncio
    async def test_a_dictionary_the_worker_wrote_moves_the_watermark(
            self, pool, the_worker_stands_in):
        payload = [{"id": i, "name": f"Витрата {i}"} for i in range(1, 28)]
        stats = await _full_sync(payload)

        assert stats["expense_types"] == 27 and "expense_types_error" not in stats
        async with pool.acquire() as conn:
            assert await conn.fetchval(
                "SELECT value FROM meta.chain_watermarks WHERE key = $1", KEY)


# ─── the standing watch, on the real table ───────────────────────────────────


class TestTheStandingWatch:
    @pytest.fixture(autouse=True)
    def _this_chain_alone(self, monkeypatch):
        """Every chain is watched; this chain's reader, alone."""
        every = inv.watched_chains
        monkeypatch.setattr(inv, "watched_chains", lambda: {
            name: at for name, at in every().items() if name == EXPENSE_TYPES.CHAIN})

    @pytest_asyncio.fixture
    async def written(self, pool):
        """The dictionary as the worker leaves it: every name a display name."""
        async with pool.acquire() as conn:
            await conn.executemany(
                f"INSERT INTO {TABLE} (id, name, alias, is_active) VALUES ($1, $2, $3, TRUE)",
                [(i, f"Витрата {i}", f"cost_{i}") for i in range(1, 28)])
        return pool

    async def _findings(self, pool):
        facts = await inv.read_facts(pool=pool)
        return {i.check_name: i for i in inv.check_chain_invariants(facts)}, facts

    @pytest.mark.asyncio
    async def test_the_written_dictionary_is_clean_and_a_bypassed_parse_is_named(
        self, written,
    ):
        found, facts = await self._findings(written)
        assert facts.expense_types == inv.ExpenseTypes(rows=27)
        assert found == {}

        async with written.acquire() as conn:
            await conn.execute(
                f"UPDATE {TABLE} SET name = 'dictionaries.expense_types.kind_5' "
                "WHERE id IN (5, 11)")
            # An underscore is LIKE's wildcard; a name that differs from the
            # prefix only there is a display name and must not be counted.
            await conn.execute(
                f"UPDATE {TABLE} SET name = 'dictionaries.expenseXtypes.kind' WHERE id = 7")
        found, _ = await self._findings(written)
        issue = found[inv.NAME_UNRESOLVED]
        assert issue.count == 2 and issue.sample_ids == (5, 11)

    @pytest.mark.asyncio
    async def test_an_emptied_dictionary_is_critical(self, written):
        async with written.acquire() as conn:
            await conn.execute(f"DELETE FROM {TABLE}")

        found, _ = await self._findings(written)
        assert found[inv.DICTIONARY_EMPTY].severity.value == "CRITICAL"
