"""What is left of step 4 of «Одна бронза»: ClickHouse Gold as Python reads it.

The copy mode — `ship_gold`, `reconcile_ch_gold` and their five `ch_gold_*`
conditions — was deleted by the owner's decision O11 (a) (2026-11-11), and the
derivation that superseded it is the Rust worker's since К1's last step. What
stays is the TSV codec the night's comparison reads the table with, typed by
hand, so it is held to rows written as ClickHouse writes them
(`tests/helpers/ch_copy.py`) and to the table the worker creates.
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal

from core.ch_gold import COLUMNS, _GOLD_TYPES, parse_tsv
from tests.helpers import ch_copy
from tests.helpers.recon_chains_ddl import declared_columns


def _row(**overrides):
    """One gold cell with plausible defaults, positionally ordered."""
    base = {
        "date": date(2026, 8, 27),
        "sales_type": "retail",
        "source_id": 1,
        "revenue": Decimal("1834807.24"),
        "orders_count": 52,
        "unique_customers": 48,
        "new_customers": 7,
        "returning_customers": 41,
        "returns_count": 2,
        "returns_revenue": Decimal("1200.00"),
        "avg_order_value": Decimal("35284.75"),
    }
    base.update(overrides)
    return tuple(base[c] for c in COLUMNS)


def _written(rows) -> str:
    return ch_copy.render_tsv(rows, COLUMNS, _GOLD_TYPES).decode("utf-8")


class TestTheWireFormat:
    def test_round_trip_is_identity(self):
        rows = [
            _row(),
            _row(sales_type="b2b", source_id=None, revenue=Decimal("0.00")),
            _row(date=date(2024, 1, 1), sales_type="exhibition", source_id=5),
        ]
        assert parse_tsv(_written(rows)) == rows

    def test_a_roll_up_s_source_is_read_as_none(self):
        line = _written([_row(source_id=None)])
        assert line.split("\t")[2] == "\\N"
        assert parse_tsv(line)[0][COLUMNS.index("source_id")] is None

    def test_decimals_survive_as_decimals(self):
        (row,) = parse_tsv(_written([_row()]))
        assert isinstance(row[COLUMNS.index("revenue")], Decimal)
        assert row[COLUMNS.index("avg_order_value")] == Decimal("35284.75")

    def test_an_escaped_value_is_read_back_whole(self):
        hostile = _row(sales_type="re\ttail\\n")
        (back,) = parse_tsv(_written([hostile]))
        assert back == hostile

    def test_an_empty_table_is_no_rows(self):
        assert parse_tsv("") == []


class TestTheTableAndTheColumnListAgree:
    """The worker inserts the columns by name into the table its DDL creates,
    live and staging, and the comparison reads COLUMNS back by name: one the
    table lacks fails every night, one only the table has is judged by
    nothing. Compared as a set, so the statement's layout, types and column
    order stay its own."""

    def test_the_table_declares_exactly_the_columns_read(self):
        assert declared_columns(ch_copy.gold_ddl()) == set(COLUMNS)
