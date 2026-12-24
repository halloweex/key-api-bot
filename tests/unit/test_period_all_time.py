"""`all_time`: the whole history as a period, and the halves it has none of.

The owner asked for a period filter that shows every metric over the whole
history (2026-11-05). It is a shortcut like the others, from the first day
the store holds an order (`core.filters.HISTORY_START`) to today, so every
route that reads `period` answers it without learning anything new.

What it changes is what can be set beside it. Its previous period lies wholly
before the first order, so it is zeros, and a year back still covers two
thirds of the history — a baseline made of the same orders. So the routes
that compare ask `has_comparison` and leave that half out: the marketing
report reads neither of its two windows and its CSV carries no columns for
them, and the chart, which the Rust service answers, reads none beside it.

And the chart answers it by month when asked (`granularity=monthly`, which
the page sends for `all_time`): by day it is a thousand bars whose `dd.mm`
labels repeat every year. Its rules by month are
`rust/crates/ks-api/tests/trend_rules.rs`'s, and what it says of the whole
history is held over Postgres (tests/integration/test_period_all_time_pg.py).
"""
from __future__ import annotations

import re
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from core.filters import HISTORY_START, MAX_RANGE_DAYS, by_month, has_comparison, parse_period
from core.validators import validate_period

ROOT = Path(__file__).resolve().parents[2]
TODAY = date(2026, 11, 5)


class TestThePeriod:

    def test_from_the_first_order_to_today(self):
        r = parse_period("all_time", reference_date=TODAY)
        assert (r.start, r.end) == (date(2023, 12, 2), TODAY)

    def test_the_routes_accept_it(self):
        """Mutation: leave it out of `validate_period`'s set and every route
        answers it 400."""
        assert validate_period("all_time") == "all_time"
        assert validate_period("ALL_TIME") == "all_time"

    def test_only_it_has_nothing_to_be_compared_with(self):
        assert not has_comparison("all_time")
        for period in (None, "today", "week", "month", "last_month",
                       "last_7_days", "last_28_days", "custom"):
            assert has_comparison(period), period

    def test_the_page_starts_it_on_the_same_day(self):
        """The header line says the period in words from the page's own copy
        of the date (`utils/periodDates.ts`). Mutation: move either."""
        source = (ROOT / "web/frontend/src/utils/periodDates.ts").read_text()
        found = re.findall(r"export const HISTORY_START = '(\d{4}-\d{2}-\d{2})'", source)
        assert found == [HISTORY_START.isoformat()]

    @pytest.mark.parametrize("days", [0, 365 * 10])
    def test_it_fits_the_range_cap_for_a_decade(self, days):
        """Explicit dates over MAX_RANGE_DAYS are refused; a shortcut is not
        held to it, and this one grows by a day every day. It stays inside
        the cap to the end of 2033."""
        r = parse_period("all_time", reference_date=HISTORY_START + timedelta(days=days))
        assert (r.end - r.start).days + 1 <= MAX_RANGE_DAYS


class TestByMonth:

    def test_every_month_touched_with_its_days_inside(self):
        """The first and last month are partial, a month with no orders is a
        zero point, and orders stay integers."""
        daily = {date(2023, 12, 30): (10.0, 1), date(2024, 1, 31): (2.5, 2),
                 date(2024, 3, 1): (4.0, 1), date(2024, 3, 9): (99.0, 9)}
        assert by_month(date(2023, 12, 30), date(2024, 3, 1), daily) == [
            ("12.2023", 10.0, 1), ("01.2024", 2.5, 2),
            ("02.2024", 0.0, 0), ("03.2024", 4.0, 1)]

    def test_an_empty_range_is_no_months(self):
        assert by_month(date(2024, 2, 2), date(2024, 2, 1), {}) == []


# ─── Through the routes ───────────────────────────────────────────────────────

class TestTheInsightsRoute:

    def _spy(self, monkeypatch):
        from web.services import dashboard_service

        spy = AsyncMock(return_value={})
        monkeypatch.setattr(dashboard_service, "get_customer_insights", spy)
        return spy

    def test_an_unknown_granularity_is_named(self, admin_client, monkeypatch):
        self._spy(monkeypatch)
        r = admin_client.get("/api/customers/insights?period=month&granularity=weekly")
        assert r.status_code == 400
        assert r.json()["detail"].startswith("granularity")


