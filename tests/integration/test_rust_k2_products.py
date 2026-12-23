"""К2's harness for chain 6's products: written by Python and by the Rust
worker from the same bytes, compared with tolerance zero (the plan, revision
4).

Python writes what it writes in production, `bronze.products`, through
`AnalyticsStore.upsert_products`, the path both catalogue syncs take, stamps
its watermark, and then writes the catalogue's history, which the worker
leaves to the switch. The worker writes the shadow, `bronze.products_rust`,
and stamps `rust_shadow.bronze.products` with the same statement, as its own
login where the harness made one (`deploy/rust/ks_rust_worker.sql`). Each
batch is one file, read by Python's `json` and by serde_json. Then the two
tables are compared row for row, the price as Postgres stored it, with which
rows the batch touched, what each clock calls carried and retired, and
whether each side wrote or refused.

The price is the point: Python decides whether a float fits by its shortest
text and sends it by its binary value, so 2.675 is stored as 2.67, and the
worker must do both.

One batch is expected to differ, and is named: a `NaN` in a field nothing
reads. Python writes it, and the worker refuses it. `-0` as an id or a
category is read as Python's `json` reads it, the integer 0, since К2 step
5a (`Landing::ship_text`).

The shadow table and its grants are made here, by the statements the
revision that brings the shadow to production will run. Until that revision
(after Z3) nothing in production holds them. Every name in it is synthetic:
the repository is public.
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
# Two markers, as the other К2 harnesses have: CI's suite has a Postgres and
# no worker, so the store's skip says "needs a live PostgreSQL" and the
# worker's must not name Postgres.
pytestmark = [pytest.mark.usefixtures("the_worker_stands_in"),
              pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not os.getenv("KS_RUST_WORKER_BIN"),
        reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it",
    )]

LIVE = "bronze.products"
SHADOW = "bronze.products_rust"
# Each shadow, and the live table it stands beside.
SHADOWS = {SHADOW: LIVE}
STATE = "rust_shadow.bronze.products"
# The chain's rows a Python write leaves in `meta.chain_watermarks`.
CHAIN_KEYS = ["owner:bronze.categories", "owner:bronze.products", "writes:bronze.products"]
WORKER = "ks_rust_worker"
ANSWER, ERROR = "products", "products_error"
COLUMNS = "id, name, category_id, brand, sku, price"

SHADOW_DDL = f"CREATE TABLE IF NOT EXISTS {SHADOW} (LIKE {LIVE} INCLUDING ALL)"
SHADOW_GRANTS = (
    f"GRANT USAGE ON SCHEMA bronze TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON {SHADOW} TO {WORKER}",
)

# The catalogue as an earlier sync left it, in both tables, in id order.
SEEDED = [
    (1, "Стара назва", 2, "Old Brand", "SKU-1", None),
    (2, "Unchanged", None, None, None, None),
    (900, "Kept, though no longer served", 1, None, "GONE", None),
]
SEEDED_AT = "2001-01-01 00:00:00+00"


def _text(payloads: Any) -> str:
    return json.dumps(payloads, ensure_ascii=False)


def _brand(name: str) -> List[Dict[str, Any]]:
    return [{"uuid": "CT_1001", "name": "Brand", "value": [name]}]


def _catalogue() -> List[Dict[str, Any]]:
    """Production's shapes: a brand in most products, a price as a float or
    a whole number, a `min_price` on some, a SKU on most."""
    rows: List[Dict[str, Any]] = []
    for i in range(1, 41):
        row: Dict[str, Any] = {"id": i, "name": f"Товар {i}", "category_id": i % 7 or None}
        if i % 3:
            row["custom_fields"] = _brand(f"Brand {i % 5}")
        if i % 4:
            row["sku"] = f"SKU-{i}"
        row["price"] = (i * 37.5) if i % 2 else i * 100
        if i % 6 == 0:
            row["min_price"] = i * 10.25
        rows.append(row)
    return rows


VALID = {"id": 11, "name": "Valid", "price": 1.5}


def _after_valid(raw: str) -> str:
    """A payload written as JSON text by hand, after a valid one."""
    return _text([VALID]).rstrip("]") + ", " + raw + "]"


REFUSED: List[Tuple[str, str]] = [
    ("a null name", _text([VALID, {"id": 12, "name": None}])),
    ("a float id", _text([VALID, {"id": 12.0, "name": "x"}])),
    ("a string category", _text([VALID, {"id": 12, "name": "x", "category_id": "2"}])),
    ("a brand that is not text",
     _text([VALID, {"id": 12, "name": "x", "custom_fields": [{"uuid": "CT_1001", "value": [7]}]}])),
    ("custom fields that are an object",
     _text([VALID, {"id": 12, "name": "x", "custom_fields": {"uuid": "CT_1001"}}])),
    ("custom fields that are text", _text([VALID, {"id": 12, "name": "x", "custom_fields": "B"}])),
    ("a field before the brand that is not an object",
     _text([VALID, {"id": 12, "name": "x", "custom_fields": ["x"] + _brand("B")}])),
    ("a number for a sku", _text([VALID, {"id": 12, "name": "x", "sku": 7}])),
    ("a NUL in a sku", _after_valid('{"id": 12, "name": "x", "sku": "a\\u0000b"}')),
    ("a price as text", _text([VALID, {"id": 12, "name": "x", "price": "12.50"}])),
    ("true for a price", _text([VALID, {"id": 12, "name": "x", "price": True}])),
    ("a price that rounds past the column",
     _text([VALID, {"id": 12, "name": "x", "price": 9999999999.995}])),
    ("a whole price past the column",
     _text([VALID, {"id": 12, "name": "x", "price": 10000000000}])),
    ("NaN for a price", _after_valid('{"id": 12, "name": "x", "price": NaN}')),
    ("a payload that is not an object", _text([VALID, "product"])),
]

WRITES, REFUSES, GAP = "writes", "refuses", "gap"
BATCHES: List[Tuple[str, str, str]] = [
    ("the production shape", _text(_catalogue()), WRITES),
    ("a rename in place, and a product no longer served is kept",
     _text([{"id": 1, "name": "Нова назва", "custom_fields": _brand("New Brand"), "price": 99.9},
            {"id": 2, "name": "Unchanged"}]), WRITES),
    ("one id twice: the later payload wins",
     _text([{"id": 3, "name": "First", "sku": "A"}, {"id": 3, "name": "Second"}]), WRITES),
    ("one key twice in an object: the later value wins",
     '[{"id": 4, "name": "First", "name": "Second"}]', WRITES),
    ("the brand: by name, the first field decides, a value that is no list",
     _text([{"id": 5, "name": "x", "custom_fields": [{"uuid": "CT_9", "name": "Brand", "value": ["B"]}]},
            {"id": 6, "name": "x", "custom_fields": [{"name": "Brand", "value": []}] + _brand("Later")},
            {"id": 7, "name": "x", "custom_fields": [{"uuid": "CT_1001", "value": "A"}]},
            {"id": 8, "name": "x", "custom_fields": _brand("A") + ["after the brand"]}]), WRITES),
    ("prices: min_price or price, rounded as Postgres rounds them",
     _text([{"id": 20, "name": "a", "min_price": 100, "price": 200},
            {"id": 21, "name": "b", "min_price": 0, "price": 200},
            {"id": 22, "name": "c", "price": 2.675},
            {"id": 23, "name": "d", "price": 0.125},
            {"id": 24, "name": "e", "price": -0.125},
            {"id": 25, "name": "f", "price": 9999999999.99},
            {"id": 26, "name": "g", "price": 9999999999},
            {"id": 27, "name": "h", "price": 1e-30},
            {"id": 28, "name": "i", "price": 0.005}]), WRITES),
    ("-0 as a price is zero on both sides", _after_valid('{"id": 12, "name": "x", "price": -0}'),
     WRITES),
    ("a name absent is Unknown", _text([{"id": 9}]), WRITES),
    ("the edges of int4",
     _text([{"id": 2 ** 31 - 1, "name": "Max", "category_id": -2 ** 31},
            {"id": -2 ** 31, "name": "Min", "category_id": 2 ** 31 - 1}]), WRITES),
    ("an empty batch writes nothing, the clocks included", "[]", WRITES),
    *[(f"refused: {label}", text, REFUSES) for label, text in REFUSED],
    ("-0 for an id", _after_valid('{"id": -0, "name": "Zero"}'), WRITES),
    ("-0 for a category", _after_valid('{"id": 12, "name": "x", "category_id": -0}'), WRITES),
    ("gap: NaN where nothing reads it", '[{"id": 13, "name": "x", "extra": NaN}]', GAP),
]


async def _clean(pool) -> None:
    async with pool.acquire() as conn:
        for table in (LIVE, SHADOW):
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute(
            "DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])", [LIVE, STATE])
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", CHAIN_KEYS)


async def _seed(pool) -> None:
    await _clean(pool)
    async with pool.acquire() as conn:
        for table in (LIVE, SHADOW):
            await conn.executemany(
                f"INSERT INTO {table} ({COLUMNS}, mirrored_at) "
                f"VALUES ($1, $2, $3, $4, $5, $6, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)


@pytest_asyncio.fixture
async def stores():
    """A live Postgres with the shadow and its grants, and the Python
    writer's pool pointed at it."""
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
    """What the catalogue syncs do with the payloads, and what they record."""
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_products(payloads)}
    except Exception as exc:  # `full_sync`'s `products_error`
        return {"error": f"{type(exc).__name__}: {exc}"}


def _rust(path) -> Tuple[Dict[str, Any], int, str]:
    env = dict(os.environ)
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    process = subprocess.run(
        [os.environ["KS_RUST_WORKER_BIN"], "products", "--payloads", str(path)],
        capture_output=True, text=True, timeout=120, env=env,
    )
    assert process.stdout.strip(), process.stderr[-4000:]
    return json.loads(process.stdout), process.returncode, process.stderr


async def _rows(pool, table: str) -> List[Tuple[Any, ...]]:
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(f"SELECT {COLUMNS} FROM {table} ORDER BY id")]


async def _touched(pool, table: str) -> Tuple[List[int], int]:
    async with pool.acquire() as conn:
        ids = [r[0] for r in await conn.fetch(
            f"SELECT id FROM {table} WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}' ORDER BY id")]
        stamps = await conn.fetchval(
            f"SELECT count(DISTINCT mirrored_at) FROM {table} "
            f"WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}'")
    return ids, stamps


async def _clock(pool, table: str, state: str) -> Tuple[List[int], List[int], List[int]]:
    """Carried (on `last_ok_at`), retired (older) and written round it
    (newer), by the state row's clock; nothing before the first write."""
    async with pool.acquire() as conn:
        ok_at = await conn.fetchval(
            "SELECT last_ok_at FROM meta.mirror_state WHERE table_name = $1", state)
        if ok_at is None:
            return [], [], []
        rows = await conn.fetch(f"SELECT id, mirrored_at FROM {table} ORDER BY id")
    return ([r[0] for r in rows if r[1] == ok_at], [r[0] for r in rows if r[1] < ok_at],
            [r[0] for r in rows if r[1] > ok_at])


async def _state(pool) -> Tuple[Any, ...]:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT failures_since_ok, last_error IS NOT NULL, last_rows, "
            "last_ok_at IS NOT NULL FROM meta.mirror_state WHERE table_name = $1", STATE)
    return tuple(row) if row else ()


@pytest.mark.asyncio
@pytest.mark.parametrize("label, text, expected", BATCHES, ids=[b[0] for b in BATCHES])
async def test_python_and_rust_write_the_same_catalogue(stores, tmp_path, label, text,
                                                        expected):
    pool = stores
    await _seed(pool)
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")

    python = await _python(path)
    rust, code, stderr = _rust(path)
    live, shadow = await _rows(pool, LIVE), await _rows(pool, SHADOW)
    state = await _state(pool)

    if expected == GAP:
        assert "error" not in python, python
        assert ERROR in rust and code == 1, (rust, stderr[-2000:])
        assert shadow == SEEDED, f"{label}: a refused batch wrote the shadow"
        assert state[:2] == (1, True) and not state[3], f"{label}: {state}"
        return

    assert ("error" in python) == (expected == REFUSES), f"{label}: Python {python}"
    assert ("error" in python) == (ERROR in rust), (python, rust)
    assert code == (1 if "error" in python else 0), stderr[-2000:]
    assert shadow == live, f"{label}: the shadow is not the catalogue"
    live_touched, live_stamps = await _touched(pool, LIVE)
    shadow_touched, shadow_stamps = await _touched(pool, SHADOW)
    assert shadow_touched == live_touched, f"{label}: the batch touched other rows"
    assert live_stamps <= 1 and shadow_stamps <= 1, "a batch is one transaction"
    assert await _clock(pool, SHADOW, STATE) == await _clock(pool, LIVE, LIVE), (
        f"{label}: the clocks disagree on what was carried and what retired")
    if "error" in python:
        assert live == SEEDED, f"{label}: Python's refusal wrote something"
        assert state[:2] == (1, True) and not state[3], state
    elif python["written"] == 0:
        assert rust == {ANSWER: 0}
        assert state == (), f"{label}: an empty batch stamped the clock"
    else:
        assert rust == {ANSWER: python["written"]}
        assert state == (0, False, python["written"], True)


@pytest.mark.asyncio
async def test_a_price_is_stored_as_postgres_rounds_its_binary_value(stores, tmp_path):
    """2.675 is 2.67499999… in binary, and 0.125 is exact: Postgres stores
    2.67 and 0.13, on both sides."""
    from decimal import Decimal

    pool = stores
    await _seed(pool)
    path = tmp_path / "payloads.json"
    path.write_text(_text([{"id": 22, "name": "c", "price": 2.675},
                           {"id": 23, "name": "d", "price": 0.125}]), encoding="utf-8")
    assert await _python(path) == {"written": 2}
    assert _rust(path)[0] == {ANSWER: 2}
    for table in (LIVE, SHADOW):
        prices = {row[0]: row[5] for row in await _rows(pool, table)}
        assert (prices[22], prices[23]) == (Decimal("2.67"), Decimal("0.13")), table


@pytest.mark.asyncio
async def test_a_refusal_counts_and_a_success_starts_over(stores, tmp_path):
    pool = stores
    await _seed(pool)
    bad, good = tmp_path / "bad.json", tmp_path / "good.json"
    bad.write_text(_text([{"id": 12, "name": None}]), encoding="utf-8")
    good.write_text(_text(_catalogue()), encoding="utf-8")

    for _ in range(2):
        assert ERROR in _rust(bad)[0]
    assert await _state(pool) == (2, True, None, False)
    assert _rust(good)[0] == {ANSWER: 40}
    assert await _state(pool) == (0, False, 40, True)
    assert ERROR in _rust(bad)[0]
    assert await _state(pool) == (1, True, 40, True), "a failure keeps the last success"


@pytest.mark.asyncio
async def test_the_worker_writes_the_shadow_and_cannot_touch_the_catalogue(stores):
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
