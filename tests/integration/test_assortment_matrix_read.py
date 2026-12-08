"""The two queries behind `/api/assortment/matrix`, on a live Postgres.

`tests/unit/test_assortment_matrix.py` holds the rule on rows; this holds the
queries that make the rows (`FACTS_SQL`, `FIRST_ORDERS_SQL`), on invented
products and customers — the repository is public: no production figures.

What they must get right, each on an order of its own below: the window is
six full months, its end exclusive; retail is `retail` and `offline`, never
wholesale, a return or a source that is not revenue; a ₴1 gift is no sale;
profit is at the average purchase price of the product's offers, an offer
priced at 0 left out; a product the catalogue does not hold has no row; and a
new customer is one whose first retail order, returns not counted, falls in
the window — a first order of gifts only included.

The window is passed in, so the dates are fixed rather than counted from
today. Skipped without `KS_PG_DSN`, as every Postgres-touching test here; the
tables it fills are emptied before and after.
"""
from __future__ import annotations

import os
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio
from unittest.mock import AsyncMock, patch

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

KYIV = ZoneInfo("Europe/Kyiv")
TODAY = date(2026, 12, 7)
START, END = date(2026, 6, 1), date(2026, 12, 1)
JUN, JUL, AUG, SEP, OCT, NOV = (date(2026, m, 1) for m in range(6, 12))

TABLES = ("silver.orders", "bronze.order_products", "bronze.offers",
          "bronze.offer_stocks", "app.sku_inventory_status")

# (offer, product, name, price, purchased_price, first_seen). Product 4 has an
# offer and a cost but is not in the catalogue.
OFFERS = [
    (2101, 1, "Water Cream", 500, 200, date(2025, 1, 10)),
    (2111, 1, "Water Cream", 520, 0, date(2025, 3, 1)),        # no purchase price: not averaged
    (2102, 2, "Glow Serum", 800, 300, date(2026, 2, 1)),
    (2103, 3, "Тестер Water Cream", 500, 50, date(2025, 1, 10)),
    (2105, 5, "Calming Toner", 300, 0, date(2026, 1, 2)),      # no purchase price at all
    (2104, 4, "Retired Mask", 600, 250, None),
]

# (order, buyer, day, sales_type, active source, return, [(product, qty, price)])
ORDERS = [
    (1, 1, date(2026, 5, 31), "retail", True, False, [(1, 1, 500)]),    # the day before the window
    (2, 1, date(2026, 6, 15), "retail", True, False, [(1, 2, 500)]),
    (3, 2, date(2026, 7, 3), "offline", True, False, [(1, 1, 450)]),    # the shop
    (4, 3, date(2026, 8, 20), "b2b", True, False, [(1, 10, 400)]),      # wholesale
    (5, 4, date(2026, 9, 5), "retail", True, True, [(1, 3, 500)]),      # returned
    (6, 5, date(2026, 10, 10), "retail", False, False, [(1, 1, 500)]),  # not a revenue source
    (7, 6, date(2026, 11, 30), "retail", True, False, [(1, 1, 500), (2, 1, 1)]),  # with a ₴1 gift
    (8, 7, date(2026, 12, 1), "retail", True, False, [(1, 1, 500)]),    # the window's end
    (9, 8, date(2026, 6, 20), "retail", True, False, [(2, 1, 800)]),
    (10, 9, date(2026, 9, 12), "retail", True, False, [(3, 1, 500)]),   # a tester
    (11, 10, date(2026, 10, 1), "retail", True, False, [(5, 2, 300)]),  # no purchase price
    (12, 11, date(2026, 7, 7), "retail", True, False, [(4, 1, 600)]),   # not in the catalogue
    (13, 12, date(2026, 6, 2), "retail", True, True, [(1, 1, 500)]),    # a return first...
    (14, 12, date(2026, 8, 14), "retail", True, False, [(1, 1, 500)]),  # ...so this is the first order
    (15, 13, date(2026, 6, 9), "b2b", True, False, [(2, 5, 700)]),      # wholesale first...
    (16, 13, date(2026, 9, 18), "retail", True, False, [(2, 1, 800)]),  # ...so this is the first retail one
    (17, 14, date(2026, 10, 21), "retail", True, False, [(2, 1, 1)]),   # a gift and nothing else
    (18, None, date(2026, 7, 25), "retail", True, False, [(1, 1, 500)]),  # nobody's
    (19, 15, date(2026, 8, 5), "retail", True, False, [(5, 1, 300)]),   # two orders on one day:
    (20, 15, date(2026, 8, 5), "retail", True, False, [(1, 1, 500)]),   # the lower id is the first
]


async def _clear(conn):
    await conn.execute(f"TRUNCATE {', '.join(TABLES)}")


async def _seed(conn):
    await _clear(conn)
    await conn.executemany(
        "INSERT INTO bronze.offers (id, product_id, sku) VALUES ($1,$2,$3)",
        [(o, p, f"S{o}") for o, p, *_ in OFFERS])
    await conn.executemany(
        "INSERT INTO bronze.offer_stocks (id, sku, price, purchased_price, quantity, reserve)"
        " VALUES ($1,$2,$3,$4,5,0)",
        [(o, f"S{o}", price, cost) for o, _p, _n, price, cost, _f in OFFERS])
    await conn.executemany(
        "INSERT INTO app.sku_inventory_status (offer_id, product_id, sku, name, brand,"
        " quantity, reserve, price, purchased_price, first_seen_at, updated_at)"
        " VALUES ($1,$2,$3,$4,'Brand',5,0,$5,$6,$7,now())",
        [(o, p, f"S{o}", n, price, cost, seen)
         for o, p, n, price, cost, seen in OFFERS if seen is not None])
    await conn.executemany(
        "INSERT INTO silver.orders (id, source_id, status_id, grand_total, ordered_at, buyer_id,"
        " manager_id, order_date, is_return, sales_type, is_active_source, source_name,"
        " is_new_customer, buyer_first_order_date, promocode)"
        " VALUES ($1, 4, 1, $2, $3, $4, NULL, $5, $6, $7, $8, 'src', FALSE, NULL, NULL)",
        [(oid, sum(q * p for _pr, q, p in lines),
          datetime(day.year, day.month, day.day, 12, tzinfo=KYIV), buyer, day, ret, st, active)
         for oid, buyer, day, st, active, ret, lines in ORDERS])
    await conn.executemany(
        "INSERT INTO bronze.order_products (id, order_id, product_id, name, quantity, price_sold)"
        " VALUES ($1,$2,$3,$4,$5,$6)",
        [(oid * 1000 + i, oid, product, f"line {oid}.{i}", qty, price)
         for oid, *_rest, lines in ORDERS
         for i, (product, qty, price) in enumerate(lines, start=1)])


@pytest_asyncio.fixture
async def seeded(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    try:
        async with pool.acquire() as conn:
            await _seed(conn)
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)):
            yield pool
    finally:
        try:
            async with pool.acquire() as conn:
                await _clear(conn)
        finally:
            await pool.close()


async def _fetch(sql):
    from core import pg_inventory_read

    return await pg_inventory_read.fetch(sql, (START, END))


@pytest.mark.asyncio
async def test_the_facts_of_each_product(seeded):
    from core import assortment_matrix as am

    rows = {r[0]: r[1:] for r in await _fetch(am.FACTS_SQL)}
    # The catalogue decides who has a row: 4 sold, and is not in it.
    assert sorted(rows) == [1, 2, 3, 5]

    # Water Cream at 200, the offer priced at 0 left out of the average:
    # June 2 × 300; July the shop's 250 and nobody's 300; August 300 twice;
    # November 300. Not the day before the window or its end, wholesale, the
    # return, nor the source that is not revenue.
    name, price, first_seen, months, gp, brand = rows[1]
    assert (name, price, first_seen, months, brand) == (
        "Water Cream", Decimal("520"), date(2025, 1, 10), 4, "Brand")
    assert gp == Decimal(600 + 550 + 600 + 300)

    # Glow Serum: June and September; the ₴1 gifts and the wholesale order
    # are no sales.
    assert rows[2][3:5] == (2, Decimal(1000))

    # The tester has its row: the rule in Python leaves it out, by name.
    assert rows[3][3:5] == (1, Decimal(450))

    # No purchase price: it sold in two months, and earned nothing countable.
    assert rows[5][3:5] == (2, Decimal(0))


@pytest.mark.asyncio
async def test_the_first_orders_of_the_new_customers(seeded):
    from core import assortment_matrix as am

    rows = sorted(await _fetch(am.FIRST_ORDERS_SQL), key=lambda r: (r[0], r[1] or 0))
    assert rows == [
        (2, 1, JUL),
        (6, 1, NOV),        # the ₴1 gift beside it is no product of the order
        (8, 2, JUN),
        (9, 3, SEP),
        (10, 5, OCT),
        (11, 4, JUL),
        (12, 1, AUG),       # the return in June was not a first order
        (13, 2, SEP),       # nor was the wholesale one
        (14, None, OCT),    # gifts only: a new customer all the same
        (15, 5, AUG),       # the first of two orders that day
    ]
    # Not new: buyer 1's first order is the day before the window and buyer
    # 7's on its end; 3 bought only wholesale, 4 only returned, 5 bought on a
    # source that is not revenue; the order with no buyer is nobody's.


@pytest.mark.asyncio
async def test_the_answer_end_to_end(seeded):
    from core import assortment_matrix as am

    answer = (await am.compute(TODAY)).as_json(include_profit=True)
    assert answer["window"] == {"from": "2026-06-01", "to": "2026-11-30"}
    assert answer["newCustomers"] == 10
    # Water Cream is two thirds of the profit (the tester's is not counted,
    # the toner's is nothing); Glow Serum would take it to all of it.
    # Nobody brought new customers in four months.
    assert answer["sizes"] == {"profit_core": 1, "traffic": 0}
    assert answer["members"] == [
        {"productId": 1, "roles": ["profit_core"], "retailGpMonth": 341.67,
         "coreMonths": 4, "coreMonthsOf": 6,
         "newCustomers": None, "newShare": None, "newMonths": None},
    ]


@pytest.mark.asyncio
async def test_a_standing_mark_takes_a_good_out(seeded):
    """Water Cream marked as no longer bought (`core/purchase_stops.py`): it
    is in neither matrix, and with it out nothing is left of the core. Its
    customers are still new customers. The mark is the test's own, removed
    after it; the revision's first rows name other products."""
    from core import assortment_matrix as am

    async with seeded.acquire() as conn:
        mark = await conn.fetchval(
            "INSERT INTO app.purchase_stops (product_id, note) VALUES (1, 'test') RETURNING id")
    try:
        answer = (await am.compute(TODAY)).as_json(include_profit=True)
        assert answer["members"] == []
        assert answer["newCustomers"] == 10
    finally:
        async with seeded.acquire() as conn:
            await conn.execute("DELETE FROM app.purchase_stops WHERE id = $1", mark)
