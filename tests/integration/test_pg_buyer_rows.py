"""A buyer written again reaches the search index, on a real PostgreSQL.

The index is built from what `bronze.*` stamped since its last run
(`pg_search_index_read.high_watermark`, `buyers_frame`), so a buyer renamed in
KeyCRM is found there only because the worker's upsert moves `mirrored_at` on
an update as on an insert. The statement is the one the worker is held to
(`rust/contract/buyers.json`); an order that moves its buyer is
`tests/integration/test_dashboard_two_engines.py`'s.

The id comes from far above production's range and is removed afterwards,
because the database is shared with the rest of the suite.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

CONTRACT = json.loads((Path(__file__).resolve().parents[2] / "rust" / "contract"
                       / "buyers.json").read_text(encoding="utf-8"))
BUYER = 9_600_004


@pytest_asyncio.fixture
async def pg(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    await pool.execute("DELETE FROM bronze.buyers WHERE id = $1", BUYER)
    try:
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
             patch("core.pg.require_revision", new=AsyncMock()):
            yield pool
    finally:
        await pool.execute("DELETE FROM bronze.buyers WHERE id = $1", BUYER)
        await pool.close()


async def _written(pool, name):
    """The buyer as the worker writes it: every other column empty."""
    values = {"id": BUYER, "full_name": name}
    await pool.execute(CONTRACT["upsert_sql"],
                       *(values.get(column) for column in CONTRACT["columns"]))


async def _mirrored_at(pool):
    return await pool.fetchval("SELECT mirrored_at FROM bronze.buyers WHERE id = $1", BUYER)


@pytest.mark.asyncio
async def test_an_update_moves_mirrored_at_and_the_search_index_sees_it(pg):
    from core import pg_search_index_read

    await _written(pg, "Покупець 4")
    first = await _mirrored_at(pg)
    since = await pg_search_index_read.high_watermark()
    assert since >= first

    await _written(pg, "Покупець Перейменований")

    assert await _mirrored_at(pg) > first, "an UPDATE left mirrored_at alone"
    frame = await pg_search_index_read.buyers_frame(since)
    assert dict(zip(frame["id"], frame["full_name"])).get(BUYER) == (
        "Покупець Перейменований"), "the index would never pick up the rename"
