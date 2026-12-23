"""Step 1 of «Одна бронза»: the Gold reader.

Gold answers `/api/summary` and the daily revenue series from Postgres alone.
What is pinned is the reader's predicate — the roll-up row for all sources,
the fine rows for one — and the routing that keeps sources 3 and 5 away from
it (the owner's decision 5 for step 14): `/api/summary` answers zeros there,
though Gold could answer them.
"""
from __future__ import annotations

from datetime import date
from unittest.mock import AsyncMock

import pytest

from core import pg_gold_read


class TestTheGoldReader:
    def test_rollup_predicate_for_all_sources(self):
        params = [date(2026, 8, 1), date(2026, 8, 27)]
        where = pg_gold_read._predicate("retail", None, params)
        assert "source_id IS NULL" in where
        assert "sales_type = $3" in where
        assert params[2] == "retail"

    def test_fine_row_predicate_for_one_source(self):
        params = [date(2026, 8, 1), date(2026, 8, 27)]
        where = pg_gold_read._predicate("all", 4, params)
        assert "source_id = $3" in where
        assert "sales_type" not in where  # 'all' spans the types

    @pytest.mark.asyncio
    @pytest.mark.parametrize("source", [3, 5])
    async def test_a_source_gold_is_not_asked_about_never_reaches_it(
        self, monkeypatch, source,
    ):
        """A source DuckDB's Gold had no column for is not asked of
        Postgres's Gold either, which could answer it: `/api/summary`
        answers zeros, the owner's decision 5 for step 14. Mutation: route
        3 or 5 to `_pg_gold_summary` — the fetch is awaited and the zeros
        become the source's money."""
        from core.store import AnalyticsStore

        fetch = AsyncMock(return_value=(9, 900.0, 1, 10.0))
        monkeypatch.setattr(pg_gold_read, "fetch_summary", fetch)

        mixin = AnalyticsStore.__new__(AnalyticsStore)
        out = await mixin.get_summary_stats(
            date(2026, 8, 1), date(2026, 8, 27), source_id=source,
        )
        assert (out["totalOrders"], out["totalRevenue"], out["avgCheck"],
                out["totalReturns"], out["returnsRevenue"]) == (0, 0, 0, 0, 0)
        fetch.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("source", [None, 1, 2, 4])
    async def test_every_other_source_is_asked_of_gold(self, monkeypatch, source):
        from core.store import AnalyticsStore

        fetch = AsyncMock(return_value=(2, 300.0, 0, 0.0))
        monkeypatch.setattr(pg_gold_read, "fetch_summary", fetch)

        mixin = AnalyticsStore.__new__(AnalyticsStore)
        out = await mixin.get_summary_stats(
            date(2026, 8, 1), date(2026, 8, 27), source_id=source, sales_type="b2b",
        )
        assert out["totalRevenue"] == 300.0 and out["avgCheck"] == 150.0
        fetch.assert_awaited_once_with(
            date(2026, 8, 1), date(2026, 8, 27), "b2b", source)
