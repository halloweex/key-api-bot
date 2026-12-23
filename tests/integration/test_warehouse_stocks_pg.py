"""`core.warehouse_stocks` on a live Postgres: the breakdown replaced whole,
the day photographed once, and the page's query. Invented goods and figures.
Skipped without `KS_PG_DSN`."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio

asyncpg = pytest.importorskip("asyncpg")

from core import warehouse_stocks as ws  # noqa: E402

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

KYIV = ZoneInfo("Europe/Kyiv")
TODAY = datetime.now(timezone.utc).astimezone(KYIV).date()
TABLES = (f"{ws.STOCKS_TABLE}, {ws.HISTORY_TABLE}, silver.orders, bronze.order_products,"
          " app.sku_inventory_status")


def _stock(offer, *places):
    return {"id": offer, "quantity": sum(p[1] for p in places),
            "warehouse": [{"id": w, "name": f"W{w}", "quantity": q, "reserve": r}
                          for w, q, r in places]}


@pytest_asyncio.fixture
async def pool(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
    made = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    clean = (f"TRUNCATE {TABLES}", "DELETE FROM meta.mirror_state WHERE table_name = $1")
    try:
        await made.execute(clean[0])
        await made.execute(clean[1], ws.STOCKS_TABLE)
        with patch("core.pg.get_pool", new=AsyncMock(return_value=made)):
            yield made
        await made.execute(clean[0])
        await made.execute(clean[1], ws.STOCKS_TABLE)
    finally:
        await made.close()


@pytest.mark.asyncio
async def test_each_sync_replaces_and_the_day_is_photographed_once(pool):
    """Kills: a row KeyCRM no longer serves surviving, or a later sync
    rewriting or doubling the day's photograph."""
    assert await ws.land([_stock(1, (1, 5, 2), (2, 0, 0)), _stock(2, (2, 3, 0))]) == 3
    assert await ws.land([_stock(1, (1, 4, 0))]) == 1

    now = await pool.fetch(f"SELECT offer_id, warehouse_id, quantity, reserve FROM {ws.STOCKS_TABLE}")
    assert [tuple(r) for r in now] == [(1, 1, 4, 0)]
    history = await pool.fetch(f"SELECT * FROM {ws.HISTORY_TABLE} ORDER BY offer_id")
    assert [tuple(r) for r in history] == [(TODAY, 1, 1, 5, 2), (TODAY, 2, 2, 3, 0)]
    stamp = await pool.fetchrow(
        "SELECT last_rows, failures_since_ok FROM meta.mirror_state WHERE table_name = $1",
        ws.STOCKS_TABLE)
    assert tuple(stamp) == (1, 0)


@pytest.mark.asyncio
async def test_a_failure_keeps_the_last_breakdown_and_is_stamped(pool):
    await ws.land([_stock(1, (1, 5, 2))])
    await ws.land_quietly([{"id": 1, "quantity": 5}])
    assert await pool.fetchval(f"SELECT COUNT(*) FROM {ws.STOCKS_TABLE}") == 1
    row = await pool.fetchrow(
        "SELECT failures_since_ok, last_error FROM meta.mirror_state WHERE table_name = $1",
        ws.STOCKS_TABLE)
    assert tuple(row) == (1, "BreakdownMissing")


@pytest.mark.asyncio
async def test_the_page(pool, tmp_path, monkeypatch):
    from tests.integration.pg_tab_seed import store_that_never_reaches_duckdb

    # Product 10 has two offers; 30 is an offer the catalogue does not know.
    await ws.land([_stock(1, (1, 2, 3), (2, 4, 1)), _stock(2, (1, 0, 0), (2, 1, 0)),
                   _stock(3, (1, 50, 0), (2, 0, 0)), _stock(30, (1, 7, 0))])
    await pool.executemany(
        "INSERT INTO app.sku_inventory_status (offer_id, product_id, sku, name, brand, quantity,"
        " reserve, price, purchased_price, first_seen_at, updated_at)"
        " VALUES ($1,$2,$3,$4,'Brand A',0,0,100,50,$5,now())",
        [(1, 10, "S1", "Two Size Cream", TODAY), (2, 10, "S2", "Two Size Cream", TODAY),
         (3, 11, "S3", "Store Toner", TODAY)])
    # (order, days ago, product, units, sales type, returned)
    orders = [(1, 1, 10, 4, "retail", False), (2, 30, 10, 2, "retail", False),
              (3, 31, 10, 90, "retail", False),     # before the window
              (4, 0, 10, 90, "retail", False),      # today is not complete
              (5, 2, 10, 90, "retail", True),       # returned
              (6, 2, 10, 90, "b2b", False),         # not the website
              (7, 3, 11, 15, "offline", False)]
    day = {ago: TODAY - timedelta(days=ago) for _, ago, *_ in orders}
    await pool.executemany(
        "INSERT INTO silver.orders (id, source_id, status_id, grand_total, ordered_at, buyer_id,"
        " manager_id, order_date, is_return, sales_type, is_active_source, source_name,"
        " is_new_customer, buyer_first_order_date, promocode)"
        " VALUES ($1, 4, 1, 100, $2, 1, NULL, $3, $4, $5, TRUE, 'src', FALSE, $3, NULL)",
        [(o, datetime.combine(day[ago], datetime.min.time(), KYIV), day[ago], ret, kind)
         for o, ago, _p, _q, kind, ret in orders])
    await pool.executemany(
        "INSERT INTO bronze.order_products (id, order_id, product_id, name, quantity, price_sold)"
        " VALUES ($1,$2,$3,'line',$4,100)",
        [(o * 1000 + 1, o, p, q) for o, _ago, p, q, *_ in orders])

    store = store_that_never_reaches_duckdb(tmp_path, monkeypatch, "/inventory")
    got = await store.get_warehouse_stocks()

    assert got["stale"] is False and got["asOf"]
    # Offer 1 is over-reserved in the warehouse: nothing available, never -1.
    assert got["totals"] == {"all": {"units": 61, "goods": 3},
                             "warehouse": {"units": 57, "goods": 2},
                             "store": {"units": 4, "goods": 1}}
    assert [(g["id"], g["warehouse"], g["store"], g["sold"]) for g in got["onlineOut"]] == [(10, 0, 4, 6)]
    assert [(g["id"], g["sold"], g["move"]) for g in got["toStore"]] == [(11, 15, 7)]
