"""ClickHouse's copy, made by a test.

In production the Rust worker makes it, hourly
(`rust/crates/ks-worker/src/ch_sync.rs`), and К1's harness is the test of
that. A test that only needs a copy to read makes one here, out of the texts
the worker is held to (`rust/contract/ch_sync.json`): the three tables, the
wire format, and Gold derived inside ClickHouse from the Silver sent.

Never for production's ClickHouse: it drops the tables it makes.
"""
from __future__ import annotations

import json
import os
from datetime import timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Sequence, Tuple

import httpx

from core import ch_silver
from core.ch_common import _UNESCAPES, _auth_headers, execute
from core.pg_silver import SILVER_COLUMNS

CONTRACT: Dict[str, Any] = json.loads(
    (Path(__file__).resolve().parents[2] / "rust" / "contract" / "ch_sync.json")
    .read_text(encoding="utf-8"))

SILVER, GOLD = CONTRACT["tables"]["silver"], CONTRACT["tables"]["gold"]
STAGING = (CONTRACT["tables"]["silver_staging"], CONTRACT["tables"]["gold_staging"])


def silver_ddl(name: str = SILVER) -> str:
    return CONTRACT["silver_ddl"].format(name=name)


def gold_ddl(name: str = GOLD) -> str:
    return CONTRACT["gold_ddl"].format(name=name)


def history_ddl(name: str) -> str:
    return CONTRACT["history_ddl"].format(name=name)


def derive_gold_sql(table: str = GOLD) -> Tuple[str, str]:
    """Both grains' INSERTs, into `table` instead of the staging the worker fills."""
    fine, rollup = CONTRACT["derive_gold_fine"], CONTRACT["derive_gold_rollup"]
    return tuple(sql.replace(CONTRACT["tables"]["gold_staging"], table)  # type: ignore[return-value]
                 for sql in (fine, rollup))


# ─── The wire format, written ───────────────────────────────────────────────

_ESCAPES = {ord(char): "\\" + letter for letter, char in _UNESCAPES.items()}


def escape(value: str) -> str:
    return value.translate(_ESCAPES)


def _cell(value: Any, kind: str) -> str:
    if value is None:
        return "\\N"
    if kind == "bool":
        return "true" if value else "false"
    if kind == "ts":
        return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    if kind == "ts6":
        return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
    if kind == "date":
        return value.isoformat()
    if kind == "str":
        return escape(value)
    return str(value)


def render_tsv(rows: Iterable[Sequence[Any]], columns: Sequence[str],
               types: Dict[str, str]) -> bytes:
    """`rows` as ClickHouse reads TabSeparated: `core.ch_common.parse_tsv`'s
    inverse, held to the rows recorded in the contract."""
    lines = ["\t".join(_cell(value, types[name]) for name, value in zip(columns, row))
             for row in rows]
    return "".join(line + "\n" for line in lines).encode("utf-8")


async def insert(table: str, columns: Sequence[str], rows: Sequence[Sequence[Any]],
                 types: Dict[str, str]) -> None:
    body = render_tsv(rows, columns, types)
    async with httpx.AsyncClient(timeout=60) as client:
        response = await client.post(
            os.environ["KS_CH_URL"].rstrip("/") + "/", content=body, headers=_auth_headers(),
            params={"query": f"INSERT INTO {table} ({', '.join(columns)}) FORMAT TabSeparated"})
    assert response.status_code == 200, response.text[:600]


# ─── The copy ───────────────────────────────────────────────────────────────

async def empty_tables() -> None:
    """Silver's and Gold's tables, empty and in the shape the worker creates.
    Dropped first, staging too: another test may have left one in a shape of
    its own, and one EXCHANGE would swap it in."""
    for table in (SILVER, GOLD, *STAGING):
        await execute(f"CREATE DATABASE IF NOT EXISTS {table.split('.')[0]}")
        await execute(f"DROP TABLE IF EXISTS {table}")
    await execute(silver_ddl())
    await execute(gold_ddl())


async def ship(pool) -> List[Tuple[Any, ...]]:
    """Postgres' Silver copied and Gold derived from it, both ships stamped as
    the worker stamps them. The Silver sent."""
    async with pool.acquire() as conn:
        rows = [tuple(r) for r in await conn.fetch(
            f"SELECT {', '.join(SILVER_COLUMNS)} FROM silver.orders")]
        await empty_tables()
        if rows:
            await insert(SILVER, SILVER_COLUMNS, rows, ch_silver._TYPES)
        await conn.execute(CONTRACT["mark_ok_sql"], ch_silver.SILVER_STATE, len(rows))
        for sql in derive_gold_sql():
            await execute(sql)
        cells = int((await execute(f"SELECT count() FROM {GOLD}")).strip())
        await conn.execute(CONTRACT["mark_ok_sql"], ch_silver.GOLD_STATE, cells)
    return rows
