"""`core/purchase_stops.py` on a live Postgres: the marks as the server keeps
them (revision 0045).

`tests/unit/test_purchase_stops.py` holds the revision's text, the body and
the routes; this holds what only the server can say:

- the partial indexes keep one standing mark per product and per brand key;
- a second press answers the mark that stands;
- two presses at once make one mark;
- bringing a good back keeps its history;
- a product's mark carries its name from the catalogue;
- the revision's first rows are the owner's decisions.

Invented ids and brands, far from the catalogue's (the repository is public).
Every row a test makes is deleted after it by id: the application never
deletes a mark, a test may. Skipped without `KS_PG_DSN`.
"""
from __future__ import annotations

import asyncio
import os

import pytest
import pytest_asyncio
from unittest.mock import AsyncMock, patch

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

PRODUCT = 990_001          # no KeyCRM product has an id this large today
BRAND = "Invented Brand Ω"


@pytest_asyncio.fixture
async def pool(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
    pool = await asyncpg.create_pool(DSN, min_size=2, max_size=4)
    try:
        async with pool.acquire() as conn:
            before = await conn.fetchval("SELECT coalesce(max(id), 0) FROM app.purchase_stops")
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)):
            yield pool
    finally:
        try:
            async with pool.acquire() as conn:
                await conn.execute("DELETE FROM app.purchase_stops WHERE id > $1", before)
        finally:
            await pool.close()


@pytest.mark.asyncio
async def test_a_second_press_answers_the_mark_that_stands(pool):
    from core import purchase_stops as ps

    first, made = await ps.stop(ps.StopIn(PRODUCT, None, "gone"), by=42)
    assert made and first.product_id == PRODUCT and first.stopped_by == 42
    again, made = await ps.stop(ps.StopIn(PRODUCT, None, None), by=43)
    assert not made and again == first
    assert (await ps.standing()).of(PRODUCT, None) == first


@pytest.mark.asyncio
async def test_a_brand_is_one_mark_whatever_its_case_and_spaces(pool):
    from core import purchase_stops as ps

    first, made = await ps.stop(ps.StopIn(None, BRAND, None), by=None)
    assert made
    again, made = await ps.stop(ps.StopIn(None, f"  {BRAND.upper()} ", None), by=None)
    assert not made and again.id == first.id
    stops = await ps.standing()
    assert stops.of(None, BRAND.lower()) == first
    async with pool.acquire() as conn:
        key = await conn.fetchval("SELECT brand_key FROM app.purchase_stops WHERE id = $1", first.id)
    assert key == ps.brand_key(BRAND)


@pytest.mark.asyncio
async def test_two_presses_at_once_make_one_mark(pool):
    from core import purchase_stops as ps

    results = await asyncio.gather(*(ps.stop(ps.StopIn(PRODUCT + 1, None, None), by=i)
                                     for i in range(4)))
    assert sum(made for _, made in results) == 1
    assert len({mark.id for mark, _ in results}) == 1


@pytest.mark.asyncio
async def test_bringing_a_good_back_keeps_the_history(pool):
    from core import purchase_stops as ps

    first, _ = await ps.stop(ps.StopIn(PRODUCT + 2, None, None), by=42)
    await ps.restore(first.id, by=43)
    assert (await ps.standing()).of(PRODUCT + 2, None) is None
    with pytest.raises(ps.StopNotFound):
        await ps.restore(first.id, by=43)
    second, made = await ps.stop(ps.StopIn(PRODUCT + 2, None, None), by=42)
    assert made and second.id != first.id
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, restored_by, restored_at IS NOT NULL AS restored "
            "FROM app.purchase_stops WHERE product_id = $1 ORDER BY id", PRODUCT + 2)
    assert [tuple(r) for r in rows] == [(first.id, 43, True), (second.id, None, False)]


@pytest.mark.asyncio
async def test_a_product_s_mark_carries_its_name(pool):
    """The page names a stopped good that left its list long ago: the name
    comes from bronze.products, on the mark as made and as read."""
    from core import purchase_stops as ps

    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO bronze.products (id, name) VALUES ($1, 'Invented Cream')",
                           PRODUCT + 4)
    try:
        made, _ = await ps.stop(ps.StopIn(PRODUCT + 4, None, None), by=None)
        assert made.name == "Invented Cream"
        assert (await ps.standing()).of(PRODUCT + 4, None).name == "Invented Cream"
        brand, _ = await ps.stop(ps.StopIn(None, BRAND, None), by=None)
        assert brand.name is None
    finally:
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM bronze.products WHERE id = $1", PRODUCT + 4)


@pytest.mark.asyncio
async def test_the_server_refuses_a_mark_that_is_both_or_neither(pool):
    async with pool.acquire() as conn:
        for product, brand, key in ((PRODUCT + 3, "B", "b"), (None, None, None), (None, "B", None)):
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(
                    "INSERT INTO app.purchase_stops (product_id, brand, brand_key) "
                    "VALUES ($1, $2, $3)", product, brand, key)


@pytest.mark.asyncio
async def test_the_first_rows_are_the_owner_s_decisions(pool):
    """The revision ran into an empty table here, as on production. Kills: a
    decision missing from the insert, or the brand keyed otherwise than the
    module keys it."""
    from core import purchase_stops as ps

    async with pool.acquire() as conn:
        first = await conn.fetch(
            "SELECT product_id, brand, brand_key, stopped_by FROM app.purchase_stops "
            "WHERE note LIKE '%(the owner, 2026-12-07)' ORDER BY id")
    assert {r["product_id"] for r in first if r["product_id"]} == {
        437, 439, 442, 444, 447, 449, 450, 451, 452, 744}
    assert [(r["brand"], r["brand_key"]) for r in first if r["brand"]] == [
        ("Orgahue", ps.brand_key("Orgahue"))]
    assert all(r["stopped_by"] is None for r in first)
