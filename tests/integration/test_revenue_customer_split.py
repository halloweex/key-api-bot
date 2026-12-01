"""`/api/revenue/customer-split` against the trend beside it, over Postgres.

The chart's toggle «Постоянные и новые» splits each sold bar into returning
and new customers' money, so the split is only right if its two parts add up
to the trend's bar: on every date, under every filter the header can set,
`returning + new` must be the trend's revenue (the measure the trend picks
included — goods value under a brand or a category). Both routes are called
as a signed-in visitor over Bronze seeded and Silver and Gold derived the way
production derives them (`tests/integration/pg_tab_seed.py`), so the trend's
Gold read and the split's Silver read meet on one store.

Returning is Silver's rule (`silver_recompute_ctes`): a buyer whose earliest
non-return order, on any source and of any sales type, is before the day. So
the fixture holds the three first purchases a retail-only rule would get
wrong — on Opencart, an internal shipment with no money, a b2b order — and a
return that is not a first purchase.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio

from core.duckdb_constants import B2B_MANAGER_ID
from tests.helpers.app_client import signed_in
from tests.helpers.dashboard_fixture import CATEGORIES, PRODUCTS
from tests.integration.pg_tab_seed import DSN, derive, needs_postgres, seed, tab_in_postgres

pytestmark = needs_postgres

KYIV = ZoneInfo("Europe/Kyiv")
STAFF = 34          # in neither the managers nor the classifications: `internal`
RETURN = 19         # a lost/cancel status: never revenue
OCTOBER = ("2026-10-01", "2026-10-31")

# (order_id, source_id, grand_total, day, buyer_id, manager_id, promocode, status)
ORDERS = [
    # A year earlier: buyer 1's first order, then a returning one, and one
    # with no buyer.
    (101, 1, 1000.0, date(2025, 10, 5), 1, None, None, 1),
    (102, 1, 500.0, date(2025, 10, 20), 1, None, None, 1),
    (103, 4, 300.0, date(2025, 10, 20), None, None, None, 1),
    # First purchases no retail rule would see: on Opencart (not revenue),
    # an internal shipment with no money, a b2b order.
    (301, 3, 120.0, date(2026, 9, 1), 3, None, None, 1),
    (302, 1, 0.0, date(2026, 9, 10), 4, STAFF, None, 1),
    (303, 1, 2000.0, date(2026, 9, 12), 5, B2B_MANAGER_ID, None, 1),
    # October 2026.
    (201, 1, 1200.0, date(2026, 10, 3), 1, None, "SAVE10", 1),    # returning
    (202, 1, 800.0, date(2026, 10, 3), 2, None, None, 1),         # buyer 2's first day
    (203, 2, 200.0, date(2026, 10, 3), 2, None, None, 1),         # the same first day
    (204, 1, 400.0, date(2026, 10, 10), 2, None, None, 1),        # buyer 2 again
    (205, 4, 350.0, date(2026, 10, 10), None, None, None, 1),     # no buyer, no lines
    (206, 1, 600.0, date(2026, 10, 10), 3, None, None, 1),        # first was on Opencart
    (207, 1, 900.0, date(2026, 10, 15), 4, None, None, 1),        # first was internal
    (208, 2, 700.0, date(2026, 10, 15), 5, None, None, 1),        # first was b2b
    (209, 1, 500.0, date(2026, 10, 15), 6, None, None, RETURN),   # a return: nothing
    (210, 1, 450.0, date(2026, 10, 15), 6, None, None, 1),        # so this is the first
    (211, 5, 1000.0, date(2026, 10, 20), 7, None, None, 1),       # the exhibition
    (212, 1, 300.0, date(2026, 10, 20), 1, B2B_MANAGER_ID, None, 1),
    (213, 1, 250.0, date(2026, 10, 20), 8, B2B_MANAGER_ID, None, 1),
    (214, 4, 640.0, date(2026, 10, 25), 9, None, "SAVE10", 1),
    (215, 3, 999.0, date(2026, 10, 25), 1, None, None, 1),        # Opencart: nothing
]

# (line_id, order_id, product_id, sold_name, quantity, price_sold). Products
# 100 and 400 are BrandA; 100, 200 and 400 sit under category 1 (Care),
# 300 under Makeup. Order 205 has no lines.
LINES = [
    (1, 201, 100, "Serum", 2, 500.0), (2, 201, 200, "Ampoule", 2, 100.0),
    (3, 202, 400, "Toner", 4, 200.0),
    (4, 203, 300, "Lipstick", 1, 200.0),
    (5, 204, 100, "Serum", 1, 400.0),
    (6, 206, 200, "Ampoule", 6, 100.0),
    (7, 207, 100, "Serum", 1, 500.0), (8, 207, 300, "Lipstick", 2, 200.0),
    (9, 208, 400, "Toner", 2, 350.0),
    (10, 209, 100, "Serum", 1, 500.0),
    (11, 210, 300, "Lipstick", 1, 450.0),
    (12, 211, 100, "Serum", 2, 500.0),
    (13, 212, 200, "Ampoule", 3, 100.0),
    (14, 213, 400, "Toner", 1, 250.0),
    (15, 214, 100, "Serum", 1, 500.0), (16, 214, 200, "Ampoule", 1, 140.0),
    (17, 215, 100, "Serum", 1, 999.0),
    (18, 101, 100, "Serum", 2, 500.0),
    (19, 102, 400, "Toner", 1, 500.0),
    (20, 103, 300, "Lipstick", 1, 300.0),
]

BUYERS = [(i, f"Buyer {i}", None) for i in range(1, 10)]
MANAGERS = [(B2B_MANAGER_ID, "Wholesale")]


async def _populate(conn, pool):
    await seed(
        conn, categories=CATEGORIES, products=PRODUCTS, buyers=BUYERS,
        managers=MANAGERS,
        orders=[(oid, src, status, total, datetime.combine(day, time(12), KYIV),
                 buyer, manager, promo)
                for oid, src, total, day, buyer, manager, promo, status in ORDERS],
        lines=LINES)
    await derive(pool)


@pytest_asyncio.fixture
async def shop(monkeypatch):
    async with tab_in_postgres(DSN, monkeypatch, _populate) as pool:
        yield pool


async def _both(params: dict) -> tuple:
    async with signed_in() as visitor:
        trend = await visitor.get("/api/revenue/trend", params=params)
        split = await visitor.get("/api/revenue/customer-split", params=params)
    assert trend.status_code == 200, trend.text
    assert split.status_code == 200, split.text
    return trend.json(), split.json()


def _assert_adds_up(trend: dict, split: dict, start: date) -> None:
    """Every split point is one of the trend's, its two parts add up to the
    trend's revenue there, and every day the trend sold on has a point."""
    monthly = split["granularity"] == "monthly"
    assert monthly == (trend.get("granularity") == "monthly")
    points = {p["date"]: p for p in split["points"]}
    assert len(points) == len(split["points"]), "a key answered twice"
    for i, (label, revenue) in enumerate(zip(trend["labels"], trend["revenue"])):
        key = label if monthly else (start + timedelta(days=i)).isoformat()
        point = points.pop(key, None)
        if point is None:
            assert revenue == 0, f"{key}: the trend sold ₴{revenue} and the split has no point"
        else:
            assert round(point["returning"] + point["new"], 2) == revenue, (key, point, revenue)
    assert not points, f"points the trend does not draw: {sorted(points)}"
    assert split["measure"] == trend["measure"]
    assert round(split["returning_total"] + split["new_total"], 2) == round(sum(trend["revenue"]), 2)


OCTOBER_PARAMS = {"start_date": OCTOBER[0], "end_date": OCTOBER[1]}

# Every filter the header sets, one at a time, and the sales types: Gold's
# roll-up, Gold's fine rows, Silver's orders (a promocode), the order lines (a
# brand, a category). Source 3, the one source the routes take that Gold is
# not asked about, is never revenue, and has a test of its own below.
FILTERS = [
    {},
    {"source_id": "1"},
    {"source_id": "4"},
    {"source_id": "2", "sales_type": "all"},
    {"brand": "BrandA"},
    {"brand": "Unknown"},
    {"category_id": "1"},
    {"promocode": "SAVE10"},
    {"brand": "BrandA", "promocode": "SAVE10"},
    {"sales_type": "all"},
    {"sales_type": "b2b"},
    {"sales_type": "exhibition"},
]


class TestItAddsUpToTheTrend:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("filters", FILTERS, ids=lambda f: "&".join(
        f"{k}={v}" for k, v in f.items()) or "none")
    async def test_on_every_date_under_every_filter(self, shop, filters):
        trend, split = await _both({**OCTOBER_PARAMS, **filters})
        _assert_adds_up(trend, split, date(2026, 10, 1))
        assert split["points"], "the fixture sells under every filter here"

    @pytest.mark.asyncio
    async def test_a_source_that_is_never_revenue_has_no_point(self, shop):
        """Opencart's orders (215, and buyer 3's first) are in Silver and in
        no total: the trend reads them on the order grain and draws zeros."""
        trend, split = await _both({**OCTOBER_PARAMS, "source_id": "3"})
        _assert_adds_up(trend, split, date(2026, 10, 1))
        assert split["points"] == []
        assert split["returning_share"] is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("params", [
        {"start_date": "2025-09-01", "end_date": "2026-10-31", "granularity": "monthly"},
        {"start_date": "2025-09-01", "end_date": "2026-10-31", "granularity": "monthly",
         "brand": "BrandA"},
        {"period": "all_time", "granularity": "monthly"},
        {"period": "all_time", "granularity": "monthly", "sales_type": "all"},
    ], ids=["range", "range-brand", "all_time", "all_time-all"])
    async def test_by_month(self, shop, params):
        trend, split = await _both(params)
        _assert_adds_up(trend, split, date(2025, 9, 1))
        assert split["granularity"] == "monthly"


class TestWhoIsReturning:
    @pytest.mark.asyncio
    async def test_retail_october(self, shop):
        """Buyer 2 is new on his first day, both orders of it, and returning
        a week later; the order with no buyer is new; buyers 3, 4 and 5 are
        returning, though their first orders were on Opencart, an internal
        shipment worth nothing and a b2b order; buyer 6's return is not a
        purchase, so the order beside it is his first."""
        _trend, split = await _both(OCTOBER_PARAMS)
        assert split["points"] == [
            {"date": "2026-10-03", "returning": 1200.0, "new": 1000.0},
            {"date": "2026-10-10", "returning": 1000.0, "new": 350.0},
            {"date": "2026-10-15", "returning": 1600.0, "new": 450.0},
            {"date": "2026-10-25", "returning": 0.0, "new": 640.0},
        ]
        assert (split["returning_total"], split["new_total"]) == (3800.0, 2440.0)
        assert split["returning_share"] == round(3800 / 6240, 4)
        # October 2025: buyer 1's second order against his first and the
        # order with no buyer.
        assert split["previous_returning_share"] == round(500 / 1800, 4)
        assert split["previous_period"] == {"start": "2025-10-01", "end": "2025-10-31"}
        assert split["measure"] == "revenue"

    @pytest.mark.asyncio
    async def test_a_brand_splits_its_lines_by_their_orders(self, shop):
        _trend, split = await _both({**OCTOBER_PARAMS, "brand": "BrandA"})
        assert split["points"] == [
            {"date": "2026-10-03", "returning": 1000.0, "new": 800.0},
            {"date": "2026-10-10", "returning": 400.0, "new": 0.0},
            {"date": "2026-10-15", "returning": 1200.0, "new": 0.0},
            {"date": "2026-10-25", "returning": 0.0, "new": 500.0},
        ]
        assert split["measure"] == "goods_value"

    @pytest.mark.asyncio
    async def test_a_sales_type_with_no_year_ago_has_no_share_then(self, shop):
        _trend, split = await _both({**OCTOBER_PARAMS, "sales_type": "b2b"})
        assert split["points"] == [
            {"date": "2026-10-20", "returning": 300.0, "new": 250.0}]
        assert split["previous_returning_share"] is None

    @pytest.mark.asyncio
    async def test_the_whole_history_has_no_year_ago(self, shop):
        _trend, split = await _both({"period": "all_time", "granularity": "monthly"})
        assert split["previous_returning_share"] is None
        assert split["previous_period"] is None
        assert {p["date"]: (p["returning"], p["new"]) for p in split["points"]} == {
            "10.2025": (500.0, 1300.0), "10.2026": (3800.0, 2440.0)}
