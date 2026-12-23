"""Python reads ClickHouse's copy as the Rust worker writes it.

The worker alone ships the copy since К1's last step. `rust/contract/ch_sync.json`
holds every text of Python's ship as it stood on the day it was deleted, and
nothing exports it any more: `cargo test -p ks-worker --test contract` holds
the worker to it, and this holds what is left of Python. The night's judge
(`core/ch_rust_shadow.py`) reads the copy by these columns, types and names,
and Postgres derives its own Gold by these measures, so read apart from the
worker it would name differences that are its own, or miss the copy's.

A column, a type or a measure that changes, changes in three places at once:
in `core`, in the worker, and in the file by hand.

THE WORKER'S ALONE

The tables' DDL, and the archive's columns: Python only counts the archive.
`tests/helpers/ch_copy.py` makes a copy out of them for the tests that need
one, and К1's harness makes the worker's.
"""
from __future__ import annotations

import json
import pathlib
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, List

import pytest

from core import ch_common, ch_gold, ch_history, ch_rust_shadow, ch_silver, pg_landing
from core.pg_gold import GOLD_COLUMNS
from core.pg_silver import SILVER_COLUMNS
from core.warehouse_sql import GOLD_MEASURES
from tests.helpers import ch_copy

CONTRACT: Dict[str, Any] = json.loads(
    (pathlib.Path(__file__).resolve().parents[2] / "rust" / "contract" / "ch_sync.json")
    .read_text(encoding="utf-8"))


def test_silvers_columns_are_shipped_and_read_as_the_same_types():
    assert [[c, ch_silver._TYPES[c]] for c in SILVER_COLUMNS] == CONTRACT["silver_columns"]


def test_golds_columns_and_measures_are_postgres_own():
    assert list(GOLD_COLUMNS) == CONTRACT["gold_columns"]
    assert [[name, text] for name, text in GOLD_MEASURES.items()] == CONTRACT["gold_measures"]


@pytest.mark.parametrize("grain, source, group", [
    ("derive_gold_fine", "source_id", "order_date, sales_type, source_id"),
    ("derive_gold_rollup", "NULL", "order_date, sales_type"),
])
def test_clickhouse_derives_gold_by_the_measures_postgres_does(grain, source, group):
    """The whole statement, both grains: two engines aggregate one Silver by
    one text, which is what makes a cell that differs a finding."""
    measures = ",\n    ".join(f"{text} AS {name}" for name, text in GOLD_MEASURES.items())
    assert CONTRACT[grain] == f"""
INSERT INTO gold.daily_revenue_staging
    ({', '.join(GOLD_COLUMNS)})
SELECT order_date AS date, sales_type, {source},
    {measures}
FROM silver.orders
GROUP BY {group}
"""


def test_the_copy_is_read_where_it_is_written(monkeypatch):
    monkeypatch.delenv(ch_history.DB_ENV, raising=False)
    tables, rows = CONTRACT["tables"], CONTRACT["state_rows"]
    assert ch_silver.SILVER_TABLE == tables["silver"]
    assert ch_silver.GOLD_TABLE == ch_gold.TABLE == tables["gold"]
    assert ch_history.table() == tables["history"]
    assert ch_rust_shadow.SILVER_SHIP == ch_silver.SILVER_STATE == rows["silver"]
    assert ch_rust_shadow.GOLD_SHIP == ch_silver.GOLD_STATE == ch_gold.STATE_ROW == rows["gold"]
    assert ch_history.STATE_ROW == rows["history"]
    assert ch_history.HEAL_ROW == rows["history_heal"]


def test_both_languages_stamp_one_table_by_one_rule():
    """`meta.mirror_state` has two writers, and its readers (`/api/health`, the
    judges, the worker's own first ship) ask no row who wrote it: a success
    clears the failures, a failure moves no success."""
    def words(sql: str) -> List[str]:
        return sql.split()

    assert words(pg_landing.WATERMARK_OK_SQL) == words(CONTRACT["mark_ok_sql"])
    assert words(pg_landing.RECORD_FAILURE_SQL) == words(CONTRACT["mark_failed_sql"])


# ─── TabSeparated ────────────────────────────────────────────────────────────

_CELLS = {
    "null": lambda text: None,
    "int": int,
    "decimal": Decimal,
    "str": str,
    "date": date.fromisoformat,
    "bool": lambda text: text == "true",
    "ts": datetime.fromisoformat,
}


def _sample(table: str) -> Dict[str, Any]:
    [sample] = [s for s in CONTRACT["tsv_samples"] if s["table"] == table]
    return {"rows": [[_CELLS[kind](text) for kind, text in row] for row in sample["rows"]],
            "rendered": sample["rendered"]}


def test_what_the_worker_escapes_python_unescapes():
    assert {raw: "\\" + letter for letter, raw in ch_common._UNESCAPES.items()} == {
        raw: escaped for raw, escaped in CONTRACT["escapes"]}


def test_silver_reads_back_as_postgres_holds_it():
    """The two sides of the night's comparison over one set of rows: what
    Postgres holds, and what the worker sent of it."""
    sample = _sample("silver")
    postgres = ch_rust_shadow.silver_rows(
        [dict(zip(SILVER_COLUMNS, row)) for row in sample["rows"]])
    assert len(postgres) > 1
    assert ch_silver.parse_tsv(sample["rendered"]) == postgres


@pytest.mark.parametrize("table", ["silver", "history"])
def test_a_tests_own_copy_is_written_as_the_worker_writes_it(table):
    sample = _sample(table)
    types = dict(CONTRACT[f"{table}_columns"])
    rendered = ch_copy.render_tsv(sample["rows"], list(types), types)
    assert rendered.decode("utf-8") == sample["rendered"]


def test_a_kyiv_day_is_one_day_in_both():
    """Either side of every clock change of 2024–2027: Python's days come from
    its own time zone data, the worker's from another copy of it."""
    dates = CONTRACT["kyiv_dates"]
    assert len(dates) > 100
    assert [[at, datetime.fromisoformat(at).astimezone(ch_rust_shadow.KYIV).date().isoformat()]
            for at, _ in dates] == dates
