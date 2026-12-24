"""gold.daily_revenue in ClickHouse, as Python reads it back.

The table is the Rust worker's (`rust/crates/ks-worker/src/ch_sync.rs`): it
creates it, and derives it inside ClickHouse from the Silver it ships. What
Python keeps is what the night's comparison reads it with: the column list
(`COLUMNS`, the same object as `core.pg_gold.GOLD_COLUMNS`) and the parser
typed to it. `TABLE` names the ClickHouse successor the DuckDB table fates
point to, and `STATE_ROW` the `meta.mirror_state` row the derivation writes
(`ch_silver.GOLD_STATE`).

Step 4 of «Одна бронза» copied Postgres' Gold here as it was, hourly, and
compared the copy. Step 5's derivation superseded it, and the owner's decision
O11 (a) (2026-11-11) deleted it with the five `ch_gold_*` conditions it filed;
those names are not reused.
"""
from __future__ import annotations

from core.ch_common import parse_tsv as _parse_generic
from core.pg_gold import GOLD_COLUMNS as COLUMNS

# The row in meta.mirror_state. Prefixed so the store is unmistakable in a
# listing where every other row is a Postgres table.
STATE_ROW = "clickhouse.gold_daily_revenue"

TABLE = "gold.daily_revenue"

# COLUMNS is imported from core.pg_gold.GOLD_COLUMNS — the one home for the
# cell shape; a test pins the identity so a 0012 cannot drift this copy.

_DECIMAL_COLUMNS = {"revenue", "returns_revenue", "avg_order_value"}
_INT_COLUMNS = {
    "orders_count", "unique_customers", "new_customers",
    "returning_customers", "returns_count",
}

_GOLD_TYPES = {
    "date": "date", "sales_type": "str",
    **{c: "int" for c in _INT_COLUMNS}, "source_id": "int",
    **{c: "decimal" for c in _DECIMAL_COLUMNS},
}


def parse_tsv(text):
    return _parse_generic(text, COLUMNS, _GOLD_TYPES)
