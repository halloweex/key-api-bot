"""Steps 5–6: silver in ClickHouse, Gold derived there, the archive inherited.

The Rust worker ships and derives them (К1); this holds what Python reads the
copy with and judges it by. The load-bearing test, one Silver from which
ClickHouse derives the Gold Postgres derives, both grains, at zero tolerance,
runs the worker itself: `test_one_silver_two_golds` in
`tests/integration/test_rust_k1_ch_sync.py`.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from core import ch_history, ch_silver
from core.ch_silver import SILVER_COLUMNS, compare_gold_cells, parse_tsv
from core.data_quality import Severity
from tests.helpers import ch_copy
from tests.helpers.recon_chains_ddl import declared_columns
from tests.helpers.recon_clickhouse import (
    FakeClickHouse, archive_in_postgres, clickhouse_at_the_transport,
)
from tests.integration.pg_tab_seed import needs_postgres


def _silver_row(**overrides):
    base = {
        "id": 1001, "source_id": 1, "status_id": 20,
        "grand_total": Decimal("1834.50"),
        "ordered_at": datetime(2026, 8, 27, 12, 30, 5, tzinfo=timezone.utc),
        "buyer_id": 7, "manager_id": None,
        "order_date": date(2026, 8, 27), "is_return": False,
        "sales_type": "retail", "is_active_source": True,
        "source_name": "Instagram", "is_new_customer": True,
        "buyer_first_order_date": date(2026, 8, 27), "promocode": None,
    }
    base.update(overrides)
    return tuple(base[c] for c in SILVER_COLUMNS)


def _gold_cell(**overrides):
    base = {
        "date": date(2026, 8, 27), "sales_type": "retail", "source_id": 1,
        "revenue": Decimal("1834.50"), "orders_count": 1,
        "unique_customers": 1, "new_customers": 1, "returning_customers": 0,
        "returns_count": 0, "returns_revenue": Decimal("0.00"),
        "avg_order_value": Decimal("1834.50"),
    }
    base.update(overrides)
    order = ("date", "sales_type", "source_id", "revenue", "orders_count",
             "unique_customers", "new_customers", "returning_customers",
             "returns_count", "returns_revenue", "avg_order_value")
    return tuple(base[c] for c in order)


def _written(rows) -> str:
    return ch_copy.render_tsv(rows, SILVER_COLUMNS, ch_silver._TYPES).decode("utf-8")


class TestSilverWireFormat:
    def test_round_trip_is_identity(self):
        rows = [
            _silver_row(),
            _silver_row(id=1002, is_return=True, buyer_id=None,
                        promocode="WELCOME", ordered_at=None),
            _silver_row(id=1003, sales_type="exhibition", source_id=5,
                        is_new_customer=False),
        ]
        assert parse_tsv(_written(rows)) == rows

    def test_a_datetime_without_an_offset_is_utc(self):
        # DateTime('UTC') is printed as bare seconds; read as anything else,
        # every order of the copy would differ by the container's offset.
        line = _written([_silver_row()])
        assert "+00" not in line and "2026-08-27 12:30:05" in line
        (row,) = parse_tsv(line)
        assert row[SILVER_COLUMNS.index("ordered_at")] == datetime(
            2026, 8, 27, 12, 30, 5, tzinfo=timezone.utc)

    def test_the_table_declares_exactly_the_columns_read(self):
        """The worker inserts the columns by name into the table its DDL
        creates, and the night reads SILVER_COLUMNS back by name. A set, so the
        statement's layout, types and column order stay its own."""
        assert declared_columns(ch_copy.silver_ddl()) == set(SILVER_COLUMNS)


class TestTheEngineVerdict:
    def test_identical_cells_no_findings(self):
        cells = [_gold_cell(), _gold_cell(source_id=None, sales_type="b2b")]
        assert compare_gold_cells(cells, list(cells)) == []

    def test_one_cent_on_avg_is_the_licensed_difference(self):
        pg = [_gold_cell()]
        ch = [_gold_cell(avg_order_value=Decimal("1834.51"))]
        assert compare_gold_cells(pg, ch) == []

    def test_two_cents_on_avg_is_not(self):
        pg = [_gold_cell()]
        ch = [_gold_cell(avg_order_value=Decimal("1834.52"))]
        (issue,) = compare_gold_cells(pg, ch)
        assert issue.check_name == "ch_engines_gold_mismatch"

    def test_a_cent_anywhere_else_is_a_defect(self):
        pg = [_gold_cell()]
        ch = [_gold_cell(revenue=Decimal("1834.51"))]
        (issue,) = compare_gold_cells(pg, ch)
        assert issue.severity is Severity.CRITICAL
        assert "revenue" in issue.description

    def test_uniq_counts_compare_exact(self):
        pg = [_gold_cell(unique_customers=48)]
        ch = [_gold_cell(unique_customers=47)]
        (issue,) = compare_gold_cells(pg, ch)
        assert "unique_customers" in issue.description

    def test_missing_and_extra_cells_are_named(self):
        pg = [_gold_cell(), _gold_cell(sales_type="b2b")]
        ch = [_gold_cell(), _gold_cell(sales_type="internal")]
        names = sorted(i.check_name for i in compare_gold_cells(pg, ch))
        assert names == ["ch_engines_gold_extra", "ch_engines_gold_missing"]


class TestTheArchiveCopy:
    @pytest.mark.asyncio
    async def test_unconfigured_stands_down(self, monkeypatch):
        monkeypatch.delenv("KS_CH_URL", raising=False)
        assert await ch_history.reconcile_ch_history() == []

    @needs_postgres
    @pytest.mark.asyncio
    @pytest.mark.parametrize("copy, expected", [
        pytest.param(range(9_995, 10_005), [], id="equal-buckets-mean-silence"),
        # One version below the copy's own MAX(id) lost: its bucket is short.
        # Mutation: invert or drop the bucket comparison.
        pytest.param([i for i in range(9_995, 10_005) if i != 10_001],
                     [("ch_history_buckets", "CRITICAL", 1, (1,))],
                     id="a-short-bucket-is-critical"),
    ])
    async def test_the_buckets_below_the_copy_s_ceiling(self, monkeypatch, copy, expected):
        """Ten versions in Postgres across two 10 000-id buckets, the ship
        healthy; ClickHouse holds `copy`."""
        now = datetime.now(timezone.utc)
        async with archive_in_postgres(monkeypatch) as archive:
            await archive.versions(range(9_995, 10_005), captured_at=now - timedelta(days=2))
            await archive.shipped(last_ok_at=now - timedelta(minutes=30))
            clickhouse_at_the_transport(monkeypatch, FakeClickHouse(archive=copy))
            found = await ch_history.reconcile_ch_history()
        assert [(i.check_name, i.severity.value, i.count, tuple(i.sample_ids))
                for i in found] == expected


class TestTheColumnListsHaveOneHome:
    """The review's finding: the copies restated their column lists, so a
    revision 0012 adding a column to Postgres would silently never reach
    ClickHouse while every round-trip check stayed green — the copy would be
    verifying itself against its own stale list. So what is compared is held
    to the tables Postgres holds, as migrated, and what the worker ships to
    the same lists (`tests/unit/test_rust_k1_contract.py`)."""

    @needs_postgres
    @pytest.mark.asyncio
    async def test_every_column_postgres_holds_is_compared(self):
        import asyncpg

        from core import ch_gold

        conn = await asyncpg.connect(os.environ["KS_PG_DSN"])
        try:
            rows = await conn.fetch(
                "SELECT table_schema || '.' || table_name AS t, column_name "
                "FROM information_schema.columns "
                "WHERE table_schema || '.' || table_name = ANY($1::text[])",
                ["silver.orders", "gold.daily_revenue"])
        finally:
            await conn.close()
        held = {}
        for r in rows:
            held.setdefault(r["t"], set()).add(r["column_name"])
        # Silver: what the night reads on both sides.
        assert held["silver.orders"] == set(ch_silver.SILVER_COLUMNS)
        # Gold: what the comparison reads, and the columns its codec parses.
        assert held["gold.daily_revenue"] == set(ch_silver.GOLD_COLUMNS) == set(ch_gold.COLUMNS)

    def test_clickhouse_s_gold_is_parsed_in_the_order_it_is_selected(self):
        """The read-back SELECTs ch_silver's Gold columns and parses the
        answer with ch_gold's codec, by position: a copy in another order
        would read every cell into the wrong column."""
        from core import ch_gold

        assert tuple(ch_gold.COLUMNS) == tuple(ch_silver.GOLD_COLUMNS)

    def test_type_maps_cover_exactly_the_shared_columns(self):
        assert set(ch_silver._TYPES) == set(ch_silver.SILVER_COLUMNS)

    def test_gold_type_map_covers_the_cell_shape_too(self):
        from core import ch_gold

        assert set(ch_gold._GOLD_TYPES) == set(ch_gold.COLUMNS)
