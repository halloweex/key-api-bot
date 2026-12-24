"""ClickHouse's Silver and Gold, as Python reads and judges them.

The Rust worker writes both (`rust/crates/ks-worker/src/ch_sync.rs`, hourly,
since 2026-12-02): Postgres' `silver.orders` whole, into a staging table
swapped in by one `EXCHANGE TABLES`, and `gold.daily_revenue` derived from it
inside ClickHouse, both grains. Python's own ship, and the ship the 07:30 job
made of its own before it compared, went with К1's last step: that job judged
Python's derivation, never the copy the rest of the day reads.

What stays is the reading side: the columns' types and the codec that parses
the copy back, the comparison of the two engines' Gold, and the finding for a
night that did not compare it. `core/ch_rust_shadow.py` runs them, at night.

THE COMPARISON IS THE POINT

Two engines, two independent aggregations of one Silver, one answer: the only
independent check of Gold there is (OD-08 (a)). The worker renders the same
expressions Postgres does, the text of `warehouse_sql.GOLD_MEASURES`
(`rust/contract/ch_sync.json`, held to it by
`tests/unit/test_rust_k1_contract.py`), because they are ordinary aggregate
SQL ClickHouse 24.8 computes with the same meaning. So a cell that differs is
a difference between the engines, not between two hand-written queries.

The one licensed difference is `avg_order_value`: the engines divide DECIMALs
differently, so it may differ by one cent. Everything else, the three
`uniqExact` counts included, compares exact.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict, List, Sequence, Tuple

from core.ch_common import date_sample_id, parse_tsv as _parse_generic
from core.data_quality import IntegrityIssue, Severity
from core.pg_gold import GOLD_COLUMNS
from core.pg_silver import SILVER_COLUMNS

# The worker's ships, as `meta.mirror_state` rows.
SILVER_STATE = "clickhouse.silver_orders"
GOLD_STATE = "clickhouse.gold_daily_revenue"

SILVER_TABLE = "silver.orders"
GOLD_TABLE = "gold.daily_revenue"

# SILVER_COLUMNS is imported from core.pg_silver — the projection's own
# write order, one home; a test pins the identity.

# Column -> TSV type, what the parser below reads each cell as. The table the
# worker creates and the format it writes are held to it by the contract
# (`tests/unit/test_rust_k1_contract.py`).
_TYPES: Dict[str, str] = {
    "id": "int", "source_id": "int", "status_id": "int",
    "grand_total": "decimal", "ordered_at": "ts",
    "buyer_id": "int", "manager_id": "int", "order_date": "date",
    "is_return": "bool", "sales_type": "str", "is_active_source": "bool",
    "source_name": "str", "is_new_customer": "bool",
    "buyer_first_order_date": "date", "promocode": "str",
}


def parse_tsv(text):
    return _parse_generic(text, SILVER_COLUMNS, _TYPES)


def _key3(row: Tuple[Any, ...]) -> Tuple[Any, Any, Any]:
    return (row[0], row[1], row[2])


def _cell_order(key: Tuple[Any, Any, Any]) -> Tuple[Any, Any, int]:
    """How cells sort, the roll-up (`source_id` NULL) first in its day.

    Python cannot order `None` against an `int`, and a real divergence
    between the engines touches a day's fine rows and its roll-up together —
    so sorting the raw keys raised `TypeError` on exactly the shape this
    comparison exists for, and the run filed `gold_values_unwatched` in place
    of the finding (L2-01)."""
    return (key[0], key[1], -1 if key[2] is None else key[2])


def compare_gold_cells(
    pg_cells: Sequence[Tuple[Any, ...]],
    ch_cells: Sequence[Tuple[Any, ...]],
    *,
    max_samples: int = 10,
) -> List[IntegrityIssue]:
    """Two engines' Gold, cell by cell.

    Zero tolerance on every column except `avg_order_value`, which may differ
    by one cent because the engines divide DECIMALs differently — the same
    allowance `MATERIAL_THRESHOLDS` already documents for DuckDB↔PG. The
    `uniqExact` counts compare exact: an approximation is not an answer here.
    """
    issues: List[IntegrityIssue] = []
    want = {_key3(r): r for r in pg_cells}
    got = {_key3(r): r for r in ch_cells}
    columns = GOLD_COLUMNS
    avg_i = columns.index("avg_order_value")

    missing = sorted((k for k in want if k not in got), key=_cell_order)
    extra = sorted((k for k in got if k not in want), key=_cell_order)
    differing = []
    detail = ""
    for k, pg_row in want.items():
        ch_row = got.get(k)
        if ch_row is None:
            continue
        for i, (name, a, b) in enumerate(zip(columns, pg_row, ch_row)):
            if i == avg_i:
                if abs(Decimal(str(a)) - Decimal(str(b))) > Decimal("0.01"):
                    differing.append(k)
                    detail = detail or f"first: {k} {name} {a!r} vs {b!r}"
                    break
            elif a != b:
                differing.append(k)
                detail = detail or f"first: {k} {name} {a!r} vs {b!r}"
                break

    def _sid(k):
        return date_sample_id(k[0])

    if missing:
        issues.append(IntegrityIssue(
            check_name="ch_engines_gold_missing",
            table_name=GOLD_TABLE, severity=Severity.CRITICAL,
            count=len(missing),
            sample_ids=tuple(_sid(k) for k in missing[:max_samples]),
            description=(
                f"{len(missing)} Gold cell(s) Postgres computed have no "
                f"counterpart in ClickHouse's own derivation"
            ),
        ))
    if extra:
        issues.append(IntegrityIssue(
            check_name="ch_engines_gold_extra",
            table_name=GOLD_TABLE, severity=Severity.CRITICAL,
            count=len(extra),
            sample_ids=tuple(_sid(k) for k in extra[:max_samples]),
            description=(
                f"{len(extra)} Gold cell(s) ClickHouse derived that Postgres "
                f"did not — the two engines disagree on which cells exist"
            ),
        ))
    if differing:
        differing.sort(key=_cell_order)
        issues.append(IntegrityIssue(
            check_name="ch_engines_gold_mismatch",
            table_name=GOLD_TABLE, severity=Severity.CRITICAL,
            count=len(differing),
            sample_ids=tuple(_sid(k) for k in differing[:max_samples]),
            description=(
                f"{len(differing)} Gold cell(s) differ between the two "
                f"engines' independent aggregations of one silver; {detail}. "
                f"Same measures, so with an equal Silver (no "
                f"ch_silver_roundtrip beside this) it is an engine-semantics "
                f"defect, exactly what this comparison exists to catch"
            ),
        ))
    return issues


# ─── Whether anything is re-aggregating Gold (OD-08) ─────────────────────────
#
# The night's comparison (`core/ch_rust_shadow.py`) is the one independent
# re-aggregation of Gold there is: Postgres alone derives it, and nothing else
# recomputes a cell from Silver in another engine. The owner made ClickHouse
# required for the parallel period (OD-08 (a), 2026-09-30), so a night that
# did not compare the two Golds says so under one name, whatever the cause:
#
# - `KS_CH_URL` unset, or ClickHouse not answering;
# - the copy not comparable at any attempt: the worker did not ship it after
#   Postgres last rebuilt Silver, or its Gold was not derived from that ship;
# - the comparison raised;
# - both engines' Gold came back empty, which compares nothing.
#
# CRITICAL: a day without it is a day nobody checked Gold.
GOLD_UNWATCHED = "gold_values_unwatched"

# What only this comparison re-examines. A night that did not compare cannot
# announce any of them resolved; the job holds them.
GOLD_WATCH_CONDITIONS: Tuple[str, ...] = (
    "ch_silver_roundtrip",
    "ch_engines_gold_missing",
    "ch_engines_gold_extra",
    "ch_engines_gold_mismatch",
)


def gold_values_unwatched(reason: str) -> IntegrityIssue:
    """The finding for a run that had to compare the two engines' Gold and
    did not. CRITICAL, always: ClickHouse's derivation is the only independent
    check of Postgres' Gold (OD-08 (a))."""
    return IntegrityIssue(
        check_name="gold_values_unwatched",
        table_name=GOLD_TABLE, severity=Severity.CRITICAL, count=1,
        description=(
            f"ClickHouse's Gold was not compared with Postgres': {reason}. "
            f"Postgres alone derives Gold, so no second engine checked a single "
            f"Gold value. {', '.join(GOLD_WATCH_CONDITIONS)} are held as they "
            f"were, not cleared"
        ),
    )


def gold_unverified_conditions(issues: Sequence[IntegrityIssue]) -> List[str]:
    """The conditions a night could not re-examine because the comparison did
    not run — `_resolve_dq_layer`'s `unverified`."""
    if any(i.check_name == GOLD_UNWATCHED for i in issues):
        return list(GOLD_WATCH_CONDITIONS)
    return []
