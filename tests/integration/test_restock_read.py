"""«Дозаказ» read from a live Postgres: `RESTOCK_SQL` and `core.restock` on
invented products (the repository is public: no production figures).

`tests/unit/test_restock.py` holds the arithmetic on rows; this holds the
query that makes the rows: the days with nothing to sell, walked back from
today's stock through `app.stock_movements`; a promotion's days left out; a
sale on a day the records call empty; paid lines against everything that left
the shelf; the purchase price; the last arrival, which an `initial` is not.

Dates are counted back from Kyiv's today, the server's (`TODAY_IN_KYIV`).
Skipped without `KS_PG_DSN`, as every Postgres-touching test here.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio
from unittest.mock import AsyncMock, patch

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

KYIV = ZoneInfo("Europe/Kyiv")
TODAY = datetime.now(timezone.utc).astimezone(KYIV).date()


def _day(ago: int) -> date:
    return TODAY - timedelta(days=ago)


def _at(ago: int, hour: int) -> datetime:
    d = _day(ago)
    return datetime(d.year, d.month, d.day, hour, tzinfo=KYIV)


# (product, offer, name, brand, price, purchased_price, quantity, reserve)
PRODUCTS = [
    (101, 1101, "Steady Water Cream", "Brand A", 400, 100, 50, 0),
    (102, 1102, "Gap Glow Serum", "Brand A", 600, 200, 25, 0),
    (103, 1103, "Mixed Outflow Toner", "Brand B", 300, 0, 80, 5),
    (104, 1104, "Long Gone Mask", "Brand B", 500, 150, 0, 0),
]
# A second offer of 103 with a price: the average ignores the 0.
EXTRA_OFFERS = [(103, 1113, 300, 120, 0, 0)]

# The promotion: three days, planned now. A second one, cancelled, counts for
# nothing.
PROMO_DAYS = (5, 3)       # from 5 days ago to 3 days ago
CANCELLED_DAYS = (20, 18)

_order_ids = iter(range(5000, 9000))


def _order(ago, product, qty, price, *, sales_type="retail", active=True, ret=False):
    return (next(_order_ids), ago, product, qty, price, sales_type, active, ret)


ORDERS = [
    # 101: ten units every ten days, in stock throughout; one sale inside the
    # promotion, which the pace must not see, and one today, not a whole day.
    *[_order(ago, 101, 10, 400) for ago in range(10, 91, 10)],
    _order(4, 101, 30, 400),
    _order(0, 101, 7, 400),
    # 102: sold before and after a gap of thirty days with nothing, and one
    # unit inside the gap, which proves that day was not empty.
    _order(70, 102, 10, 600),
    _order(45, 102, 1, 600),
    _order(10, 102, 15, 600),
    # 103: every kind of line on one day each.
    _order(40, 103, 4, 300),                                # retail, paid
    _order(39, 103, 6, 280, sales_type="b2b"),              # wholesale, paid
    _order(38, 103, 3, 300, sales_type="internal"),         # left the shelf, unpaid
    _order(37, 103, 2, 1),                                  # a ₴1 giveaway
    _order(36, 103, 5, 300, active=False),                  # not a revenue source
    _order(35, 103, 9, 300, ret=True),                      # a return: nothing
    # 104: sold in four months of the last twelve, the last 75 days ago.
    _order(75, 104, 5, 500),
    _order(110, 104, 6, 500),
    _order(140, 104, 4, 500),
    _order(200, 104, 5, 500),
]

# 102's history, walked back from 25 available now:
#   initial 0→20 (100 days ago), out 20→0 (61 days ago), in 0→40 (30 days
#   ago), out 40→25 (10 days ago).
MOVEMENTS = [
    (9001, 1102, 102, "initial", 0, 20, 20, 0, 0, _at(100, 10)),
    (9002, 1102, 102, "stock_out", 20, 0, -20, 0, 0, _at(61, 12)),
    (9003, 1102, 102, "stock_in", 0, 40, 40, 0, 0, _at(30, 9)),
    (9004, 1102, 102, "stock_out", 40, 25, -15, 0, 0, _at(10, 12)),
    # 104 went to zero 70 days ago and stayed there.
    (9005, 1104, 104, "stock_out", 6, 0, -6, 0, 0, _at(70, 15)),
]


async def _seed(conn):
    await conn.execute(
        "TRUNCATE silver.orders, bronze.order_products, bronze.offers, bronze.offer_stocks,"
        " app.sku_inventory_status, app.stock_movements, app.promotion_versions")
    offers = [(o, p, f"S{o}") for p, o, *_ in PRODUCTS] + [(o, p, f"S{o}") for p, o, *_ in EXTRA_OFFERS]
    await conn.executemany("INSERT INTO bronze.offers (id, product_id, sku) VALUES ($1,$2,$3)", offers)
    stocks = ([(o, f"S{o}", pr, co, q, r) for _p, o, _n, _b, pr, co, q, r in PRODUCTS]
              + [(o, f"S{o}", pr, co, q, r) for _p, o, pr, co, q, r in EXTRA_OFFERS])
    await conn.executemany(
        "INSERT INTO bronze.offer_stocks (id, sku, price, purchased_price, quantity, reserve)"
        " VALUES ($1,$2,$3,$4,$5,$6)", stocks)
    await conn.executemany(
        "INSERT INTO app.sku_inventory_status (offer_id, product_id, sku, name, brand,"
        " quantity, reserve, price, purchased_price, first_seen_at, updated_at)"
        " VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,now())",
        [(o, p, f"S{o}", n, b, q, r, pr, co, _day(400)) for p, o, n, b, pr, co, q, r in PRODUCTS])
    await conn.executemany(
        "INSERT INTO silver.orders (id, source_id, status_id, grand_total, ordered_at, buyer_id,"
        " manager_id, order_date, is_return, sales_type, is_active_source, source_name,"
        " is_new_customer, buyer_first_order_date, promocode)"
        " VALUES ($1, 4, 1, $2, $3, 1, NULL, $4, $5, $6, $7, 'src', FALSE, $4, NULL)",
        [(oid, qty * price, _at(ago, 11), _day(ago), ret, st, active)
         for oid, ago, _p, qty, price, st, active, ret in ORDERS])
    await conn.executemany(
        "INSERT INTO bronze.order_products (id, order_id, product_id, name, quantity, price_sold)"
        " VALUES ($1,$2,$3,$4,$5,$6)",
        [(oid * 1000 + 1, oid, p, f"line{oid}", qty, price)
         for oid, _ago, p, qty, price, *_ in ORDERS])
    await conn.executemany(
        "INSERT INTO app.stock_movements (id, offer_id, product_id, movement_type, quantity_before,"
        " quantity_after, delta, reserve_before, reserve_after, recorded_at, source)"
        " VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'sync')", MOVEMENTS)
    await conn.executemany(
        "INSERT INTO app.promotion_versions (promotion_id, version, source, status, name,"
        " starts_on, ends_on, kind, scope) VALUES ($1,$2,'form',$3,$4,$5,$6,'other','store')",
        [(1, 1, "planned", "Invented sale", _day(PROMO_DAYS[0]), _day(PROMO_DAYS[1])),
         (2, 1, "planned", "Called off", _day(CANCELLED_DAYS[0]), _day(CANCELLED_DAYS[1])),
         (2, 2, "cancelled", "Called off", _day(CANCELLED_DAYS[0]), _day(CANCELLED_DAYS[1]))])


@pytest_asyncio.fixture
async def store(tmp_path, monkeypatch):
    from tests.integration.pg_tab_seed import store_that_never_reaches_duckdb

    monkeypatch.setenv("KS_PG_DSN", DSN)
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    try:
        async with pool.acquire() as conn:
            await _seed(conn)
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)):
            yield store_that_never_reaches_duckdb(tmp_path, monkeypatch, "/inventory")
    finally:
        await pool.close()


async def _rows(store):
    from core import restock
    from core.repositories.inventory import RESTOCK_SQL

    rows = await store._inventory_rows(RESTOCK_SQL)
    assert all(len(r) == len(restock.COLUMNS) for r in rows)
    return {r[0]: dict(zip(restock.COLUMNS, r)) for r in rows}


@pytest.mark.asyncio
async def test_a_promotion_s_days_are_left_out_of_the_window(store):
    rows = await _rows(store)
    r = rows[101]
    assert (r["days90"], r["days180"]) == (87, 177)   # three days of the planned one; none of the cancelled
    assert r["out90"] == 0
    assert r["u90_all"] == 90                         # the 30 sold in the promotion and today's 7 are not here
    assert r["today"] == TODAY


@pytest.mark.asyncio
async def test_days_with_nothing_to_sell_come_from_the_movements(store):
    r = (await _rows(store))[102]
    # Empty from 61 days ago at noon to 30 days ago at nine: the whole days
    # 60..31, thirty, less the one with a sale.
    assert r["out90"] == 29
    # And before its first stock, 100 days ago: the days 180..101 are empty too.
    assert r["out180"] == 29 + 80
    assert r["min_avail"] == 0
    assert r["last_in"] == _day(30)                   # the delivery, not the initial


@pytest.mark.asyncio
async def test_paid_lines_against_everything_that_left_the_shelf(store):
    r = (await _rows(store))[103]
    assert r["u90_all"] == 4 + 6 + 3 + 2 + 5          # every line but the return
    assert r["u90"] == 4 + 6                          # retail and wholesale
    assert r["bu90"] == 6
    assert float(r["rev90"]) == 4 * 300 + 6 * 280
    assert float(r["cost"]) == 120                    # the offer priced at 0 has no price
    assert float(r["gp90"]) == (4 * 300 + 6 * 280) - 10 * 120
    assert r["available"] == 75                       # quantity less reserve


@pytest.mark.asyncio
async def test_the_answer_judges_each_product(store):
    answer = await store.get_restock(14, shows_profit=True)
    items = {i["id"]: i for i in answer["items"]}

    gap = items[102]
    # 26 units over the 58 ordinary days it had something to sell (87 less
    # 29 empty), not over 90.
    assert gap["outDays90"] == 29
    assert gap["unitsMonth"] == pytest.approx(26 / 58 * 30)

    gone = items[104]
    assert gone["status"] == "long_out"
    assert gone["monthsSold12"] >= 3

    staff = await store.get_restock(14, shows_profit=False)
    assert all(i["gpMonth"] is None for i in staff["items"])
    assert staff["showsProfit"] is False


@pytest.mark.asyncio
async def test_a_mark_stops_a_product_or_its_whole_brand(store):
    """«Больше не закупаем», read with the list: a product's own mark, a
    brand's mark whatever its case, nothing to order for either, and nothing
    once the marks are taken back. Written through `core.purchase_stops`, the
    table's one writer."""
    from core import purchase_stops as ps

    own, _ = await ps.stop(ps.StopIn(product_id=101, brand=None, note=None), by=None)
    whole, _ = await ps.stop(ps.StopIn(product_id=None, brand="BRAND B", note=None), by=None)
    try:
        items = {i["id"]: i for i in (await store.get_restock(14, shows_profit=True))["items"]}
        assert items[101]["stop"] == {
            "id": own.id, "brand": None, "since": own.stopped_at.astimezone(KYIV).date().isoformat(),
        }
        assert items[101]["orderQty"] is None
        assert items[103]["stop"]["id"] == items[104]["stop"]["id"] == whole.id
        assert items[103]["stop"]["brand"] == "BRAND B"
        assert items[104]["orderQty"] is None
        assert items[102]["stop"] is None
    finally:
        await ps.restore(own.id, by=None)
        await ps.restore(whole.id, by=None)
    after = {i["id"]: i for i in (await store.get_restock(14, shows_profit=True))["items"]}
    assert [after[p]["stop"] for p in (101, 103, 104)] == [None, None, None]
