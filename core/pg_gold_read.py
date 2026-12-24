"""Reading gold.daily_revenue from Postgres — step 1 of «Одна бронза».

The one Gold primitive the dashboard's cards have: a period's totals, for
/api/summary. The chart's daily series is read from the same rows by the
service that answers it (`rust/crates/ks-api/src/gold.rs`).

NO FALLBACK SINCE STEP 14 (S14-06)

The dashboard's Gold reads Postgres. `KS_READ_GOLD`, which chose the engine
(`postgres` in production since 2026-08-28), chooses nothing now: the caller
(`_pg_gold_summary`) asks Postgres and nothing else, and a failure — a lost
DSN line included — is refused as a 503 naming `dashboard`
(`read_fallback.refuse`), which is what `KS_READ_FALLBACK=off` made of it
since 2026-10-09.

WHAT MAPS TO WHAT

DuckDB's Gold keyed on (date, sales_type) and split channels into columns;
Postgres keys on (date, sales_type, source_id) with `source_id IS NULL` as
the all-channels roll-up. So:

    all sources               → roll-up rows (source_id IS NULL)
    source_id in {1, 2, 4, 7} → the fine rows — including per-source returns,
                                which DuckDB had to fetch from Silver because
                                its Gold never grew return columns per channel

The caller's routing still mirrors DuckDB's own: sources DuckDB's Gold could
not answer (3, 5) never reach this reader. Postgres *could* answer them
from its fine rows — deliberately not done: parity first (`/api/summary`
answers those two with zeros, the owner's decision 5 for step 14), better
answers as their own change with their own verification. The offline store
(7, the owner's decision of 2026-11-15) had no DuckDB answer to keep, and is
read from the fine rows from its first day.
"""
from __future__ import annotations

import logging
from datetime import date
from typing import List, Optional, Tuple

logger = logging.getLogger(__name__)


def _predicate(
    sales_type: str, source_id: Optional[int], params: List[object],
) -> str:
    """The WHERE tail after the dates, which `params` already holds."""
    clauses = []
    if source_id is None:
        clauses.append("source_id IS NULL")
    else:
        params.append(source_id)
        clauses.append(f"source_id = ${len(params)}")
    if sales_type != "all":
        params.append(sales_type)
        clauses.append(f"sales_type = ${len(params)}")
    return " AND ".join(clauses)


async def fetch_summary(
    start_date: date,
    end_date: date,
    sales_type: str = "retail",
    source_id: Optional[int] = None,
) -> Tuple[int, float, int, float]:
    """(orders, revenue, returns, returns_revenue) for the period.

    One row of four aggregates. Unlike DuckDB — where per-source returns need
    a Silver query because Gold has no per-channel return columns — the fine
    rows here carry returns, so every case is one statement against one table.
    """
    from core.pg import get_pool

    params: List[object] = [start_date, end_date]
    where = _predicate(sales_type, source_id, params)
    pool = await get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f"""
            SELECT COALESCE(SUM(orders_count), 0),
                   COALESCE(SUM(revenue), 0),
                   COALESCE(SUM(returns_count), 0),
                   COALESCE(SUM(returns_revenue), 0)
            FROM gold.daily_revenue
            WHERE date BETWEEN $1 AND $2 AND {where}
            """,
            *params,
        )
    return (int(row[0]), float(row[1]), int(row[2]), float(row[3]))
