"""`GET /api/revenue/customer-split`, without a database: what it refuses,
what it asks, and what it makes of the answer.

The chart's toggle «Постоянные и новые» asks it beside the trend, with the
trend's parameters. Its numbers against the trend's, on a real Postgres, are
`tests/integration/test_revenue_customer_split.py`; here are the parts that
need none — the 400s before anything is read, the refusal while Postgres is
down, the window it reads (the period through today, the same dates a year
earlier, none for the whole history), the slice each filter selects, and how
the rows become points.
"""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, List, Tuple
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest

from core import read_fallback
from core.validators import INT32_MAX
from tests.helpers.route_sweep import stores  # noqa: F401 — the fixture

KYIV = ZoneInfo("Europe/Kyiv")
TODAY = date(2026, 11, 18)          # the evening of the owner's mockup
ROUTE = "/api/revenue/customer-split"


class _Frozen(datetime):
    """15:00 in Kyiv on TODAY, for `parse_period` and the route alike."""

    @classmethod
    def now(cls, tz=None):
        moment = datetime(TODAY.year, TODAY.month, TODAY.day, 15, 0, tzinfo=KYIV)
        return moment.astimezone(tz) if tz else moment.replace(tzinfo=None)


@pytest.fixture
def frozen(monkeypatch):
    monkeypatch.setattr("core.filters.datetime", _Frozen)
    monkeypatch.setattr("web.routes.api.analytics._datetime", _Frozen)


@pytest.fixture
def postgres(monkeypatch, fresh_read_fallback):
    """The dashboard's router answering from rows the test sets: the day
    rows for the period, one totals row for the year ago. Every statement
    asked is kept, rendered, with its parameters."""
    asked: List[Tuple[str, List[Any]]] = []
    answers = {"days": [], "totals": [(0, 0)]}

    async def fetch(sql, params=()):
        asked.append((sql, list(params)))
        return answers["days"] if "GROUP BY x.order_date" in sql else answers["totals"]

    monkeypatch.setattr("core.pg_dashboard_read.fetch", fetch)
    monkeypatch.setattr("core.pg_lookups_read.fetch",
                        AsyncMock(return_value=[(1,), (2,), (3,)]))
    return asked, answers


def _get(client, **params) -> dict:
    response = client.get(ROUTE, params=params)
    assert response.status_code == 200, response.text
    return response.json()


# ─── Refused before anything is read ────────────────────────────────────────

class TestBadInputIsA400:
    @pytest.mark.parametrize("params,field", [
        ({"granularity": "weekly"}, "granularity"),
        ({"sales_type": "wholesale"}, "sales_type"),
        ({"period": "fortnight"}, "period"),
        ({"source_id": "5"}, "source_id"),
        ({"category_id": str(INT32_MAX + 1)}, "category_id"),
        ({"start_date": "2026-02-30", "end_date": "2026-03-31"}, "start_date"),
        ({"start_date": "2000-01-01", "end_date": "2099-12-31"}, "date_range"),
    ], ids=lambda v: v if isinstance(v, str) else None)
    def test_named_and_never_asked(self, admin_client, monkeypatch, params, field):
        monkeypatch.setattr(
            "web.services.dashboard_service.get_revenue_customer_split",
            AsyncMock(side_effect=AssertionError("asked the store")))
        response = admin_client.get(ROUTE, params=params)
        assert response.status_code == 400, response.text
        assert response.json() == {"detail": response.json()["detail"]}
        assert response.json()["detail"].startswith(f"{field}:"), response.text


# ─── Postgres down: a 503 naming the dashboard ──────────────────────────────

class TestARefusal:
    def test_is_a_503_naming_the_dashboard(self, admin_client, stores):  # noqa: F811
        response = admin_client.get(ROUTE, params={"period": "month"})
        assert response.status_code == 503, response.text
        assert response.json()["surface"] == "dashboard"
        assert "connection refused" not in response.text
        assert read_fallback.refusals()["dashboard"]["count"] >= 1

    def test_a_category_is_refused_by_the_filter_bar_first(self, admin_client, stores):  # noqa: F811
        response = admin_client.get(ROUTE, params={"period": "month", "category_id": "1"})
        assert response.status_code == 503, response.text
        assert response.json()["surface"] == "lookups"


# ─── The window ─────────────────────────────────────────────────────────────

class TestTheWindow:
    def test_the_month_through_today_and_the_same_dates_a_year_back(
            self, admin_client, frozen, postgres):
        asked, _answers = postgres
        out = _get(admin_client, period="month")
        assert [params[:2] for _sql, params in asked] == [
            [date(2026, 11, 1), TODAY], [date(2025, 11, 1), date(2025, 11, 18)]]
        assert (out["start_date"], out["end_date"]) == ("2026-11-01", "2026-11-18")
        assert out["previous_period"] == {"start": "2025-11-01", "end": "2025-11-18"}

    def test_a_past_month_is_read_whole(self, admin_client, frozen, postgres):
        asked, _answers = postgres
        _get(admin_client, period="last_month")
        assert [params[:2] for _sql, params in asked] == [
            [date(2026, 10, 1), date(2026, 10, 31)], [date(2025, 10, 1), date(2025, 10, 31)]]

    def test_the_days_ahead_are_never_asked(self, admin_client, frozen, postgres):
        asked, _answers = postgres
        _get(admin_client, start_date="2026-11-10", end_date="2026-12-10")
        assert asked[0][1][:2] == [date(2026, 11, 10), TODAY]

    def test_the_whole_history_asks_no_year_ago(self, admin_client, frozen, postgres):
        """`all_time` has nothing before it (`has_comparison`): one statement,
        and no share beside the chip."""
        asked, answers = postgres
        answers["days"] = [(date(2025, 11, 2), 300.0, 100.0)]
        out = _get(admin_client, period="all_time", granularity="monthly")
        assert len(asked) == 1
        assert asked[0][1][:2] == [date(2023, 12, 2), TODAY]
        assert out["previous_returning_share"] is None
        assert out["previous_period"] is None


# ─── The slice each filter selects ──────────────────────────────────────────

class TestTheSlice:
    def test_no_filter_reads_the_orders_money(self, admin_client, frozen, postgres):
        asked, _answers = postgres
        out = _get(admin_client, period="month")
        sql, params = asked[0]
        assert "FROM silver.orders x" in sql and "x.grand_total" in sql
        assert "x.sales_type = ?" in sql and params[2:] == ["retail"]
        assert "NOT x.is_return" in sql and "x.is_active_source" in sql
        assert out["measure"] == "revenue"

    def test_a_brand_reads_the_lines_value(self, admin_client, frozen, postgres):
        asked, _answers = postgres
        out = _get(admin_client, period="month", brand="BrandA")
        sql, params = asked[0]
        assert "FROM silver.order_lines x" in sql and "x.line_amount" in sql
        assert "LOWER(x.brand) = LOWER(?)" in sql and params[-1] == "BrandA"
        assert out["measure"] == "goods_value"

    def test_a_category_reads_its_tree(self, admin_client, frozen, postgres):
        asked, _answers = postgres
        _get(admin_client, period="month", category_id="1")
        sql, params = asked[0]
        assert "x.category_id IN (?,?,?)" in sql and params[-3:] == [1, 2, 3]

    def test_a_promocode_and_a_source_select_whole_orders(self, admin_client, frozen, postgres):
        asked, _answers = postgres
        _get(admin_client, period="month", promocode="SAVE10", source_id="4",
             sales_type="all")
        sql, params = asked[0]
        assert "FROM silver.orders x" in sql
        assert "x.sales_type" not in sql
        assert "x.source_id = ?" in sql and "UPPER(x.promocode) = UPPER(?)" in sql
        assert params[2:] == [4, "SAVE10"]

    def test_the_year_ago_has_the_same_slice(self, admin_client, frozen, postgres):
        asked, _answers = postgres
        _get(admin_client, period="month", brand="BrandA", sales_type="b2b")
        (_today_sql, today), (year_sql, year) = asked
        assert "FROM silver.order_lines x" in year_sql
        assert year[2:] == today[2:] == ["b2b", "BrandA"]

    def test_returning_is_a_buyer_not_new_and_new_is_the_rest(
            self, admin_client, frozen, postgres):
        """One predicate and its complement: no row in both, none in neither."""
        asked, _answers = postgres
        _get(admin_client, period="month")
        sql = asked[0][0]
        returning = "x.buyer_id IS NOT NULL AND NOT x.is_new_customer"
        assert f"CASE WHEN {returning} THEN x.grand_total ELSE 0 END" in sql
        assert f"CASE WHEN {returning} THEN 0 ELSE x.grand_total END" in sql


# ─── The answer ─────────────────────────────────────────────────────────────

class TestTheAnswer:
    def test_sold_days_keyed_by_their_date(self, admin_client, frozen, postgres):
        _asked, answers = postgres
        answers["days"] = [(date(2026, 11, 3), 2760.5, 1129.5),
                           (date(2026, 11, 7), 0.0, 400.0)]
        answers["totals"] = [(690.0, 310.0)]
        out = _get(admin_client, period="month")
        assert out["granularity"] == "daily"
        assert out["points"] == [
            {"date": "2026-11-03", "returning": 2760.5, "new": 1129.5},
            {"date": "2026-11-07", "returning": 0.0, "new": 400.0},
        ]
        assert (out["returning_total"], out["new_total"]) == (2760.5, 1529.5)
        assert out["returning_share"] == round(2760.5 / 4290, 4)
        assert out["previous_returning_share"] == 0.69

    def test_months_keyed_as_the_trend_keys_them(self, admin_client, frozen, postgres):
        _asked, answers = postgres
        answers["days"] = [(date(2026, 10, 30), 10.0, 5.0), (date(2026, 10, 31), 20.0, 0.0),
                           (date(2026, 11, 2), 7.25, 2.75)]
        out = _get(admin_client, start_date="2026-10-01", end_date="2026-11-30",
                   granularity="monthly")
        assert out["granularity"] == "monthly"
        assert out["points"] == [
            {"date": "10.2026", "returning": 30.0, "new": 5.0},
            {"date": "11.2026", "returning": 7.25, "new": 2.75},
        ]

    def test_nothing_sold_has_no_share(self, admin_client, frozen, postgres):
        out = _get(admin_client, period="month")
        assert out["points"] == []
        assert out["returning_share"] is None
        assert out["previous_returning_share"] is None


# ─── The store, called directly ─────────────────────────────────────────────

@pytest.mark.asyncio
async def test_the_store_refuses_naming_the_dashboard(monkeypatch, fresh_read_fallback):
    from core.store import AnalyticsStore

    monkeypatch.setattr("core.pg.get_pool", AsyncMock(side_effect=OSError("postgres down")))
    with pytest.raises(read_fallback.ReadUnavailable) as raised:
        await AnalyticsStore().get_revenue_customer_split(date(2026, 11, 1), TODAY)
    assert raised.value.surface == "dashboard"
