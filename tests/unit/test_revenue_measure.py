"""One question, two measures, and everybody who answers it.

"What did these filters sell?" is answered in three places on one page: the
cards (`/api/summary`), the chart (`/api/revenue/trend`, which the Rust
service answers) and the chart's split into returning and new customers
(`/api/revenue/customer-split`). Which of two measures they answer in depends
on the filter:

* a brand or a category selects part of an order, and `grand_total` cannot be
  split by it, so the answer is the value of the goods sold. The owner ruled
  on 2026-08-23 that it is counted honestly — every good of that brand across
  every order in the period, whatever the customer paid with — because those
  numbers are presented to suppliers, and what the customer paid with is not
  the supplier's business;
* a promocode, a source or a sales type selects whole orders, so the answer
  stays the money that came in.

The chart once switched on `bool(category_id or brand or promocode)`, so
applying a promocode changed the measure as a side effect, by ₴1.5M lifetime,
with nothing in the response saying so. Two 500s fell out of the same switch.
The cards did the opposite until 2026-11-27 and summed a promocode's lines.

Every test here seeds Bronze and lets Postgres derive Silver and Gold the way
production does (`tests/integration/pg_tab_seed.py`), and asks each of the
three; the chart where a Rust service is running
(`tests/helpers/rust_service.py`).
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple
from urllib.parse import urlencode

import pytest
import pytest_asyncio

from core.duckdb_constants import EXHIBITION_SOURCE_ID
from tests.helpers.app_client import signed_in
from tests.helpers.rust_service import needs_rust, service
from tests.integration.pg_tab_seed import (
    DSN, derive, needs_postgres, seed, store_that_never_reaches_duckdb, tab_in_postgres,
)

pytestmark = needs_postgres

WINDOW = (date.today() - timedelta(days=30), date.today())
CHART = pytest.param("chart", marks=needs_rust)
EVERYBODY = pytest.mark.parametrize("who", ["cards", "split", CHART])


async def _populate(conn, pool):
    """Three orders, one of which pays less than its goods are worth.

    Order 1  ₴1,000 grand_total, ₴1,000 of goods   — ordinary
    Order 2  ₴1,000 grand_total, ₴1,000 of goods   — ordinary, promocode SAVE
    Order 3    ₴200 grand_total, ₴1,000 of goods   — a certificate redemption:
             the goods were paid for when the certificate was sold, so only
             the top-up arrived. Goods ₴3,000 against revenue ₴2,200.

    Order 4, 45 days back, is another certificate redemption — ₴200 paid for
    ₴1,000 of goods — in the window before (`WINDOW`'s comparison), so the two
    measures differ there too.

    And order 9, ₴777 at the exhibition (source 5) with no lines: a sale Gold
    is not asked about by source and the order grain answers. Its sales type
    is `exhibition`, so no retail number below sees it.
    """
    now = datetime.now(timezone.utc).replace(hour=12, minute=0, second=0, microsecond=0)
    await seed(
        conn,
        categories=[(1, "Care", None)],
        products=[(100, "Serum", 1, "BrandA", "SKU-A", 500.0)],
        orders=[(oid, src, 1, total, now - timedelta(days=days), buyer, None, promo)
                for oid, total, days, src, promo, buyer in (
                    (1, 1000.0, 1, 4, None, 11), (2, 1000.0, 2, 4, "SAVE", 12),
                    (3, 200.0, 3, 4, None, 13), (4, 200.0, 45, 4, None, 14),
                    (9, 777.0, 1, EXHIBITION_SOURCE_ID, None, 99))],
        lines=[(lid, oid, 100, "Serum", 2, 500.0)
               for lid, oid in ((1, 1), (2, 2), (3, 3), (4, 4))])
    await derive(pool)


async def _populate_one_promocode_on_every_order(conn, pool):
    """Every order carries the promocode EVERY, so the order grain under it
    is asked about exactly the orders Gold folds — and beside the ordinary
    ones, each row on which the two paths' predicates could part:

    Order 1  ₴1,000, 2 days back                      — counts
    Order 2    ₴250, 4 days back                      — counts
    Order 3    ₴500, 5 days back at 23:00 UTC         — 4 days back in Kyiv
    Order 4    ₴700, a return (status 19)             — revenue nowhere
    Order 5    ₴900 on Opencart (source 3)            — not a revenue source
    Order 6  ₴2,000 by the wholesale manager (15)     — b2b: only under `all`
    Order 7    ₴300, 40 days back                     — the comparison window
    """
    now = datetime.now(timezone.utc)
    noon = now.replace(hour=12, minute=0, second=0, microsecond=0)
    late = now.replace(hour=23, minute=0, second=0, microsecond=0)
    await seed(
        conn,
        orders=[(oid, src, status, total, at, 20 + oid, manager, "EVERY")
                for oid, src, status, total, at, manager in (
                    (1, 4, 1, 1000.0, noon - timedelta(days=2), None),
                    (2, 4, 1, 250.0, noon - timedelta(days=4), None),
                    (3, 4, 1, 500.0, late - timedelta(days=5), None),
                    (4, 4, 19, 700.0, noon - timedelta(days=3), None),
                    (5, 3, 1, 900.0, noon - timedelta(days=3), None),
                    (6, 4, 1, 2000.0, noon - timedelta(days=2), 15),
                    (7, 4, 1, 300.0, noon - timedelta(days=40), None))])
    await derive(pool)


@pytest_asyncio.fixture
async def shop(monkeypatch):
    async with tab_in_postgres(DSN, monkeypatch, _populate):
        yield


@pytest_asyncio.fixture
async def every_order_promoted(monkeypatch):
    async with tab_in_postgres(DSN, monkeypatch, _populate_one_promocode_on_every_order):
        yield


async def _ask(who: str, **filters: Any) -> Dict[str, Any]:
    """What `who` answers over WINDOW."""
    params = {"start_date": WINDOW[0].isoformat(), "end_date": WINDOW[1].isoformat(), **filters}
    if who == "chart":
        async with service() as rust:
            response = await rust.trend(urlencode(params))
    else:
        path = {"cards": "/api/summary", "split": "/api/revenue/customer-split"}[who]
        async with signed_in() as visitor:
            response = await visitor.get(path, params=params)
    assert response.status_code == 200, response.text
    return response.json()


def _said(who: str, answer: Dict[str, Any]) -> Tuple[Optional[str], float]:
    """`(measure, total)`; the cards name no measure."""
    if who == "cards":
        return None, answer["totalRevenue"]
    total = (sum(answer["revenue"]) if who == "chart"
             else answer["returning_total"] + answer["new_total"])
    return answer["measure"], round(total, 2)


@EVERYBODY
class TestTheMeasureFollowsTheFilter:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("filters, measure, total", [
        pytest.param({}, "revenue", 2200.0,
                     id="money that came in: ₴1000 + ₴1000 + ₴200"),
        pytest.param({"brand": "BrandA"}, "goods_value", 3000.0,
                     id="a brand's goods: three orders × 2 × ₴500"),
        pytest.param({"category_id": 1}, "goods_value", 3000.0,
                     id="a category's goods"),
        pytest.param({"promocode": "SAVE"}, "revenue", 1000.0,
                     id="a promocode's orders: order 2's money"),
        pytest.param({"brand": "BrandA", "promocode": "SAVE"}, "goods_value", 1000.0,
                     id="a brand's goods in a promocode's orders"),
    ])
    async def test_and_the_answer_says_which(self, shop, who, filters, measure, total):
        """The ₴800 between the first two is order 3, the certificate: ₴1,000
        of goods for a ₴200 top-up."""
        named, sold = _said(who, await _ask(who, **filters))
        assert sold == total
        assert named == (None if who == "cards" else measure)


class TestASourceNoFilterOffers:
    @pytest.mark.asyncio
    async def test_the_exhibition_is_money_like_any_other(self, shop, tmp_path, monkeypatch):
        """No route takes source 5 as a filter and Gold is not asked about it
        by source; the order grain answers. The chart's statement for it once
        raised `Parameter argument/count mismatch`."""
        store = store_that_never_reaches_duckdb(tmp_path, monkeypatch, "the split")
        answer = await store.get_revenue_customer_split(
            *WINDOW, sales_type="all", source_id=EXHIBITION_SOURCE_ID)
        assert _said("split", answer) == ("revenue", 777.0)


class TestTheTwoOrderGrainPathsAgree:
    """The routing is only safe because Gold is a fast path for the shapes it
    is asked about, not a different question. With every order under one
    promocode, the answer Gold gives and the one a promocode sends to Silver's
    order grain are the same answer: the return, Opencart and (under retail)
    the b2b order left out by both, and the late order on its Kyiv day."""

    @EVERYBODY
    @pytest.mark.asyncio
    @pytest.mark.parametrize("sales_type, total", [("retail", 1750.0), ("all", 3750.0)])
    async def test_gold_and_silver_orders_give_the_same_answer(
            self, every_order_promoted, who, sales_type, total):
        gold = await _ask(who, sales_type=sales_type)
        orders = await _ask(who, sales_type=sales_type, promocode="EVERY")
        assert _said(who, gold)[1] == total
        assert orders == gold

    @needs_rust
    @pytest.mark.asyncio
    @pytest.mark.parametrize("sales_type, sold", [
        ("retail", {2: (1000.0, 1), 4: (750.0, 2)}),
        ("all", {2: (3000.0, 2), 4: (750.0, 2)}),
    ], ids=["retail", "all"])
    async def test_the_chart_draws_each_order_on_its_day(
            self, every_order_promoted, sales_type, sold):
        chart = await _ask("chart", sales_type=sales_type, promocode="EVERY")
        days = {label: (revenue, orders) for label, revenue, orders
                in zip(chart["labels"], chart["revenue"], chart["orders"])
                if revenue or orders}
        assert days == {(WINDOW[1] - timedelta(days=back)).strftime("%d.%m"): value
                        for back, value in sold.items()}
        assert chart["comparison"]["totals"]["previous"] == 300.0


class TestTheComparisonUsesTheSameMeasure:
    @needs_rust
    @pytest.mark.asyncio
    async def test_a_brand_comparison_is_goods_against_goods(self, shop):
        """Measuring the two periods differently makes the growth percentage a
        ratio between two different questions. The window before holds order
        4, ₴200 paid for ₴1,000 of BrandA: goods beside goods is 3,000 against
        1,000, money beside money 2,200 against 200."""
        goods = await _ask("chart", brand="BrandA")
        money = await _ask("chart")
        assert goods["comparison"]["totals"] == {
            "current": 3000.0, "previous": 1000.0, "growth_percent": 200.0}
        assert money["comparison"]["totals"] == {
            "current": 2200.0, "previous": 200.0, "growth_percent": 1000.0}
