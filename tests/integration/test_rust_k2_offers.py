"""К2's harness for chain 1's offers: written by Python and by the Rust
worker from the same bytes, compared with tolerance zero (the plan, revision
4).

Python writes what it writes in production, `bronze.offers`, through
`AnalyticsStore.upsert_offers`, the path the inventory step takes. The worker
writes the shadow, `bronze.offers_rust`, and its row
`rust_shadow.bronze.offers` in `meta.mirror_state`, as its own login where the
harness made one (`deploy/rust/ks_rust_worker.sql`). Each batch is one file,
read by Python's `json` and by serde_json. Then the two tables are compared
row for row, with which rows the batch stamped, and whether each side wrote,
skipped rows or refused the batch.

The integers are the point: asyncpg's int4 encoder truncates a float and
sends `true` as 1, and the worker must store the same ids.

Two batches are expected to differ, and are named: a `NaN` id and a lone
surrogate are JSON Python's `json` reads and serde_json does not. Python
skips the row and writes the rest; the worker refuses the file.

The shadow table and its grants are made here, by the statements the
revision that brings the shadow to production will run. Until that revision
(after Z3) nothing in production holds them. Every name in it is synthetic.
"""
from __future__ import annotations

import json
import os
import subprocess
from typing import Any, Dict, List, Tuple
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

DSN = os.getenv("KS_PG_DSN")
pytestmark = [pytest.mark.usefixtures("the_worker_stands_in"),
              pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not os.getenv("KS_RUST_WORKER_BIN"),
        reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it",
    )]

LIVE = "bronze.offers"
SHADOW = "bronze.offers_rust"
SHADOWS = {SHADOW: LIVE}
STATE = "rust_shadow.bronze.offers"
CHAIN_KEYS = [f"owner:{table}" for table in (
    "bronze.offers", "bronze.offer_stocks", "app.stock_movements",
    "app.sku_inventory_status", "app.inventory_sku_history", "app.inventory_history")]
WORKER = "ks_rust_worker"
ANSWER, ERROR = "offers", "offers_error"

SHADOW_DDL = f"CREATE TABLE IF NOT EXISTS {SHADOW} (LIKE {LIVE} INCLUDING ALL)"
SHADOW_GRANTS = (
    f"GRANT USAGE ON SCHEMA bronze TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON {SHADOW} TO {WORKER}",
)

SEEDED = [(1, 10, "SKU-1"), (2, 20, None), (900, 90, "GONE")]
SEEDED_AT = "2001-01-01 00:00:00+00"


def _text(payloads: Any) -> str:
    return json.dumps(payloads, ensure_ascii=False)


def _offers() -> List[Dict[str, Any]]:
    """Production's shape: a few offers a product, most with a SKU."""
    rows: List[Dict[str, Any]] = []
    for i in range(1, 61):
        row: Dict[str, Any] = {"id": i, "product_id": i // 3 + 1}
        if i % 5:
            row["sku"] = f"SKU-{i}"
        rows.append(row)
    return rows


VALID = {"id": 50, "product_id": 5, "sku": "VALID"}


def _after_valid(raw: str) -> str:
    return _text([VALID]).rstrip("]") + ", " + raw + "]"


SKIPPED: List[Tuple[str, str]] = [
    ("no id", _text([VALID, {"product_id": 1}])),
    ("a string id", _text([VALID, {"id": "51", "product_id": 1}])),
    ("a list for an id", _text([VALID, {"id": [51], "product_id": 1}])),
    ("an id past int4", _text([VALID, {"id": 2 ** 31, "product_id": 1}])),
    ("a float past int4", _text([VALID, {"id": 1e10, "product_id": 1}])),
    ("an id past u64", _text([VALID, {"id": 10 ** 20, "product_id": 1}])),
    ("no product", _text([VALID, {"id": 51}])),
    ("a string product", _text([VALID, {"id": 51, "product_id": "1"}])),
    ("a number for a sku", _text([VALID, {"id": 51, "product_id": 1, "sku": 5}])),
    ("a NUL in a sku", _after_valid('{"id": 51, "product_id": 1, "sku": "a\\u0000b"}')),
]

WRITES, SKIPS, REFUSES, GAP = "writes", "skips", "refuses", "gap"
BATCHES: List[Tuple[str, str, str]] = [
    ("the production shape", _text(_offers()), WRITES),
    ("an offer moved to another product, and one no longer served is kept",
     _text([{"id": 1, "product_id": 11, "sku": "SKU-1-NEW"}, {"id": 2, "product_id": 20}]),
     WRITES),
    ("one id twice: the later payload wins",
     _text([{"id": 3, "product_id": 1, "sku": "A"}, {"id": 3, "product_id": 2}]), WRITES),
    ("one key twice in an object: the later value wins",
     '[{"id": 4, "product_id": 1, "product_id": 2}]', WRITES),
    ("asyncpg's integers: a float truncated, true as 1",
     _text([{"id": 5.9, "product_id": 7.5}, {"id": True, "product_id": 3},
            {"id": -6.9, "product_id": False}]), WRITES),
    ("the edges of int4",
     _text([{"id": 2 ** 31 - 1, "product_id": -2 ** 31}, {"id": -2 ** 31, "product_id": 1}]),
     WRITES),
    ("an empty batch", "[]", WRITES),
    ("every row skipped writes nothing and is no failure",
     _text([{"id": "1", "product_id": 1}, {"id": 2}]), WRITES),
    *[(f"skips a row: {label}", text, SKIPS) for label, text in SKIPPED],
    ("refused: a payload that is not an object", _text([VALID, "offer"]), REFUSES),
    ("refused: a payload that is null", _text([VALID, None]), REFUSES),
    ("gap: NaN for an id, which Python skips", _after_valid('{"id": NaN, "product_id": 1}'), GAP),
    ("gap: a lone surrogate, which Python skips",
     _after_valid('{"id": 51, "product_id": 1, "sku": "a\\ud800b"}'), GAP),
]


async def _clean(pool) -> None:
    async with pool.acquire() as conn:
        for table in (LIVE, SHADOW):
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", STATE)
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", CHAIN_KEYS)


async def _seed(pool) -> None:
    await _clean(pool)
    async with pool.acquire() as conn:
        for table in (LIVE, SHADOW):
            await conn.executemany(
                f"INSERT INTO {table} (id, product_id, sku, synced_at) "
                f"VALUES ($1, $2, $3, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)


@pytest_asyncio.fixture
async def stores():
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    async with pool.acquire() as conn:
        await conn.execute(SHADOW_DDL)
        if await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            for grant in SHADOW_GRANTS:
                await conn.execute(grant)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
            patch("core.pg.require_revision", new=AsyncMock()):
        yield pool
    await _clean(pool)
    await pool.close()


async def _python(path) -> Dict[str, Any]:
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_offers(payloads)}
    except Exception as exc:  # the offers step's failure
        return {"error": f"{type(exc).__name__}: {exc}"}


def _rust(path) -> Tuple[Dict[str, Any], int, str]:
    env = dict(os.environ)
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    process = subprocess.run(
        [os.environ["KS_RUST_WORKER_BIN"], "offers", "--payloads", str(path)],
        capture_output=True, text=True, timeout=120, env=env,
    )
    assert process.stdout.strip(), process.stderr[-4000:]
    return json.loads(process.stdout), process.returncode, process.stderr


async def _rows(pool, table: str) -> List[Tuple[Any, ...]]:
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(
            f"SELECT id, product_id, sku FROM {table} ORDER BY id")]


async def _touched(pool, table: str) -> Tuple[List[int], int]:
    """The rows a batch stamped, and how many stamps: one, the transaction's."""
    async with pool.acquire() as conn:
        ids = [r[0] for r in await conn.fetch(
            f"SELECT id FROM {table} WHERE synced_at > TIMESTAMPTZ '{SEEDED_AT}' ORDER BY id")]
        stamps = await conn.fetchval(
            f"SELECT count(DISTINCT synced_at) FROM {table} "
            f"WHERE synced_at > TIMESTAMPTZ '{SEEDED_AT}'")
    return ids, stamps


async def _state(pool) -> Tuple[Any, ...]:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT failures_since_ok, last_error IS NOT NULL, last_rows, "
            "last_ok_at IS NOT NULL FROM meta.mirror_state WHERE table_name = $1", STATE)
    return tuple(row) if row else ()


@pytest.mark.asyncio
@pytest.mark.parametrize("label, text, expected", BATCHES, ids=[b[0] for b in BATCHES])
async def test_python_and_rust_write_the_same_offers(stores, tmp_path, label, text, expected):
    pool = stores
    await _seed(pool)
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")

    python = await _python(path)
    rust, code, stderr = _rust(path)
    live, shadow = await _rows(pool, LIVE), await _rows(pool, SHADOW)
    state = await _state(pool)

    if expected == GAP:
        assert python == {"written": 1}, python
        assert ERROR in rust and code == 1, (rust, stderr[-2000:])
        assert shadow == SEEDED, f"{label}: a refused batch wrote the shadow"
        assert state[:2] == (1, True), state
        return

    assert ("error" in python) == (expected == REFUSES), f"{label}: Python {python}"
    assert ("error" in python) == (ERROR in rust), (python, rust)
    assert code == (1 if "error" in python else 0), stderr[-2000:]
    assert shadow == live, f"{label}: the shadow is not the offers"
    live_touched, live_stamps = await _touched(pool, LIVE)
    shadow_touched, shadow_stamps = await _touched(pool, SHADOW)
    assert shadow_touched == live_touched, f"{label}: the batch stamped other rows"
    assert live_stamps <= 1 and shadow_stamps <= 1, "a batch is one transaction"
    if "error" in python:
        assert live == SEEDED, f"{label}: Python's refusal wrote something"
        assert state[:2] == (1, True), state
    else:
        if expected == SKIPS:
            assert python == {"written": 1}, f"{label}: Python {python}"
        assert rust == {ANSWER: python["written"]}
        assert state == (0, False, python["written"], True)


@pytest.mark.asyncio
async def test_the_worker_writes_the_shadow_and_cannot_touch_the_offers(stores):
    async with stores.acquire() as conn:
        if not await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            pytest.fail(f"{WORKER} is not here: the harness makes it from "
                        "deploy/rust/ks_rust_worker.sql")
        can = {
            (table, privilege): await conn.fetchval(
                "SELECT has_table_privilege($1, $2, $3)", WORKER, table, privilege)
            for table in (LIVE, SHADOW)
            for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE")
        }
    assert {key for key, granted in can.items() if granted} == {
        (SHADOW, "SELECT"), (SHADOW, "INSERT"), (SHADOW, "UPDATE")}
