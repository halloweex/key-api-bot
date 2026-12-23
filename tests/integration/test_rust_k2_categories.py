"""К2's harness for chain 6's category tree: written by Python and by the
Rust worker from the same bytes, compared with tolerance zero (the plan,
revision 4).

Python writes what it writes in production, `bronze.categories`, through
`AnalyticsStore.upsert_categories`, the one path the full sync takes, and
stamps its watermark in `meta.mirror_state`. The Rust worker writes the
shadow, `bronze.categories_rust`, and stamps the shadow's row
`rust_shadow.bronze.categories` with the same statement, as its own login
where the harness made one (`deploy/rust/ks_rust_worker.sql`), so a grant it
lacks fails here. Each batch is one file: Python reads it with `json`, the
worker with serde_json, so both start from the same bytes. Then the two
tables are compared row for row, with which rows the batch touched, which
rows the clock calls carried and which retired, and whether each side wrote
or refused.

One batch is expected to differ, and is named: a `NaN` in a field nothing
reads is JSON Python's `json` reads and serde_json does not. Python writes
it, and the worker refuses it. A refusal, never a different row, and it
moves no clock, so it retires nothing. `-0` for an id or a parent is read as
Python's `json` reads it, the integer 0, since К2 step 5a
(`Landing::ship_text`).

The shadow table and its grants are made here, by the statements the
revision that brings the shadow to production will run. Until that revision
(after Z3) nothing in production holds them.

Runs where `rust/harness/k2.sh` or CI's `k2` job starts it: a throwaway
Postgres 17.2 (`postgres/initdb`, `alembic upgrade head`) and the worker
built from `rust/`. It empties the tables it uses. Every name in it is
synthetic: the repository is public.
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
# no worker, so the store's skip says "needs a live PostgreSQL" (the CI step
# that refuses store skips reads that phrase) and the worker's must not name
# Postgres.
pytestmark = [pytest.mark.usefixtures("the_worker_stands_in"),
              pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not os.getenv("KS_RUST_WORKER_BIN"),
        reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it",
    )]

LIVE = "bronze.categories"
SHADOW = "bronze.categories_rust"
# Each shadow, and the live table it stands beside.
SHADOWS = {SHADOW: LIVE}
STATE = "rust_shadow.bronze.categories"
# The chain's rows a Python write leaves in `meta.chain_watermarks`: the
# catalogue's two owner rows and the categories' record of write instants.
CHAIN_KEYS = ["owner:bronze.categories", "owner:bronze.products", "writes:bronze.categories"]
WORKER = "ks_rust_worker"
ANSWER, ERROR = "categories", "categories_error"

# What the revision that brings the shadow to production runs; until then,
# this harness.
SHADOW_DDL = f"CREATE TABLE IF NOT EXISTS {SHADOW} (LIKE {LIVE} INCLUDING ALL)"
SHADOW_GRANTS = (
    f"GRANT USAGE ON SCHEMA bronze TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON {SHADOW} TO {WORKER}",
)

# The tree as an earlier full sync left it, in both tables, in id order.
SEEDED = [
    (1, "Стара назва", None),
    (2, "Unchanged", 1),
    (900, "Kept, though no longer served", None),
]
SEEDED_AT = "2001-01-01 00:00:00+00"


def _text(payloads: Any) -> str:
    return json.dumps(payloads, ensure_ascii=False)


def _tree() -> List[Dict[str, Any]]:
    """Production's size and shape: about thirty categories, four roots and
    their children, one root with an explicit null parent."""
    rows: List[Dict[str, Any]] = []
    for i in range(1, 29):
        row: Dict[str, Any] = {"id": i, "name": f"Категорія {i}"}
        if i > 4:
            row["parent_id"] = (i - 1) % 4 + 1
        elif i == 4:
            row["parent_id"] = None
        rows.append(row)
    return rows


VALID = {"id": 11, "name": "Valid"}


def _after_valid(raw: str) -> str:
    """A payload written as JSON text by hand, after a valid one."""
    return _text([VALID]).rstrip("]") + ", " + raw + "]"


# Each after a valid payload, so a refusal that wrote half is caught.
REFUSED: List[Tuple[str, str]] = [
    ("a null name", _text([VALID, {"id": 12, "name": None}])),
    ("a number for a name", _text([VALID, {"id": 12, "name": 5}])),
    ("a list for a name", _text([VALID, {"id": 12, "name": ["x"]}])),
    ("a NUL in a name", _after_valid('{"id": 12, "name": "a\\u0000b"}')),
    ("a lone surrogate in a name", _after_valid('{"id": 12, "name": "a\\ud800b"}')),
    ("a string id", _text([VALID, {"id": "12", "name": "x"}])),
    ("a float id", _text([VALID, {"id": 12.0, "name": "x"}])),
    ("true for an id", _text([VALID, {"id": True, "name": "x"}])),
    ("no id", _text([VALID, {"name": "x"}])),
    ("an id past int4", _text([VALID, {"id": 2 ** 31, "name": "x"}])),
    ("an id past u64", _text([VALID, {"id": 10 ** 20, "name": "x"}])),
    ("NaN for an id", _after_valid('{"id": NaN, "name": "x"}')),
    ("a string parent", _text([VALID, {"id": 12, "name": "x", "parent_id": "1"}])),
    ("a float parent", _text([VALID, {"id": 12, "name": "x", "parent_id": 1.0}])),
    ("true for a parent", _text([VALID, {"id": 12, "name": "x", "parent_id": True}])),
    ("a parent past int4", _text([VALID, {"id": 12, "name": "x", "parent_id": 2 ** 31}])),
    ("a payload that is not an object", _text([VALID, "category"])),
    ("a payload that is null", _text([VALID, None])),
]

WRITES, REFUSES, GAP = "writes", "refuses", "gap"
BATCHES: List[Tuple[str, str, str]] = [
    ("the production shape", _text(_tree()), WRITES),
    ("a rename in place, and a category no longer served is kept",
     _text([{"id": 1, "name": "Догляд за обличчям"}, {"id": 2, "name": "Креми", "parent_id": 1}]),
     WRITES),
    ("one id twice: the later payload wins",
     _text([{"id": 3, "name": "First", "parent_id": 1}, {"id": 3, "name": "Second"}]), WRITES),
    ("one key twice in an object: the later value wins",
     '[{"id": 4, "name": "First", "name": "Second"}]', WRITES),
    ("a name absent is Unknown, an empty one is kept",
     _text([{"id": 5}, {"id": 6, "name": ""}]), WRITES),
    ("a parent absent or null",
     _text([{"id": 7, "name": "x"}, {"id": 8, "name": "y", "parent_id": None}]), WRITES),
    ("the edges of int4",
     _text([{"id": 2 ** 31 - 1, "name": "Max", "parent_id": -2 ** 31},
            {"id": -2 ** 31, "name": "Min", "parent_id": 2 ** 31 - 1}]), WRITES),
    ("an empty batch writes nothing, the clocks included", "[]", WRITES),
    *[(f"refused: {label}", text, REFUSES) for label, text in REFUSED],
    # `-0` is Python's 0.
    ("-0 for an id", _after_valid('{"id": -0, "name": "Zero"}'), WRITES),
    ("-0 for a parent", _after_valid('{"id": 12, "name": "x", "parent_id": -0}'), WRITES),
    # The named difference: a batch Python writes and the worker refuses.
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
                f"INSERT INTO {table} (id, name, parent_id, mirrored_at) "
                f"VALUES ($1, $2, $3, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)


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
    """What `full_sync` does with the payloads, and what it records."""
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_categories(payloads)}
    except Exception as exc:  # `full_sync`'s `categories_error`
        return {"error": f"{type(exc).__name__}: {exc}"}


def _rust(path) -> Tuple[Dict[str, Any], int, str]:
    env = dict(os.environ)
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    process = subprocess.run(
        [os.environ["KS_RUST_WORKER_BIN"], "categories", "--payloads", str(path)],
        capture_output=True, text=True, timeout=120, env=env,
    )
    assert process.stdout.strip(), process.stderr[-4000:]
    return json.loads(process.stdout), process.returncode, process.stderr


async def _rows(pool, table: str) -> List[Tuple[Any, ...]]:
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(
            f"SELECT id, name, parent_id FROM {table} ORDER BY id")]


async def _touched(pool, table: str) -> Tuple[List[int], int]:
    """The rows a batch wrote, and how many stamps they carry: one, because a
    batch is one transaction and `now()` is the transaction's."""
    async with pool.acquire() as conn:
        ids = [r[0] for r in await conn.fetch(
            f"SELECT id FROM {table} WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}' ORDER BY id")]
        stamps = await conn.fetchval(
            f"SELECT count(DISTINCT mirrored_at) FROM {table} "
            f"WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}'")
    return ids, stamps


async def _clock(pool, table: str, state: str) -> Tuple[List[int], List[int], List[int]]:
    """What the retired clock says of every row: carried by the last write
    (`mirrored_at` is the state row's `last_ok_at`), retired (older), or
    written round it (newer). Nothing at all before the first write."""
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
async def test_python_and_rust_write_the_same_tree(stores, tmp_path, label, text, expected):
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

    # Python first, so a batch both sides refuse cannot pass for one both
    # write, nor the other way round.
    assert ("error" in python) == (expected == REFUSES), f"{label}: Python {python}"
    assert ("error" in python) == (ERROR in rust), (python, rust)
    assert code == (1 if "error" in python else 0), stderr[-2000:]
    assert shadow == live, f"{label}: the shadow is not the tree"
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
async def test_a_category_not_served_is_retired_on_both_clocks(stores, tmp_path):
    """The writer never deletes: a full write that leaves a category out
    leaves its row older than the clock, retired, on both sides; the rows it
    carried sit exactly on the clock."""
    pool = stores
    await _seed(pool)
    path = tmp_path / "payloads.json"
    path.write_text(_text([{"id": 1, "name": "a"}, {"id": 2, "name": "b", "parent_id": 1},
                           {"id": 3, "name": "c"}]), encoding="utf-8")
    assert await _python(path) == {"written": 3}
    assert _rust(path)[0] == {ANSWER: 3}
    assert await _clock(pool, LIVE, LIVE) == ([1, 2, 3], [900], [])
    assert await _clock(pool, SHADOW, STATE) == ([1, 2, 3], [900], [])


@pytest.mark.asyncio
async def test_a_refusal_counts_and_a_success_starts_over(stores, tmp_path):
    """The shadow's row says what the other К2 shadows' say: failures in a
    row since the last success, the last error, the rows of the last success,
    and a failure moves no `last_ok_at`."""
    pool = stores
    await _seed(pool)
    bad, good = tmp_path / "bad.json", tmp_path / "good.json"
    bad.write_text(_text([{"id": 12, "name": None}]), encoding="utf-8")
    good.write_text(_text(_tree()), encoding="utf-8")

    for _ in range(2):
        assert ERROR in _rust(bad)[0]
    assert await _state(pool) == (2, True, None, False)
    assert _rust(good)[0] == {ANSWER: 28}
    assert await _state(pool) == (0, False, 28, True)
    async with pool.acquire() as conn:
        ok_at = await conn.fetchval(
            "SELECT last_ok_at FROM meta.mirror_state WHERE table_name = $1", STATE)
    assert ERROR in _rust(bad)[0]
    assert await _state(pool) == (1, True, 28, True), "a failure keeps the last success"
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT last_ok_at FROM meta.mirror_state WHERE table_name = $1", STATE) == ok_at


@pytest.mark.asyncio
async def test_the_worker_writes_the_shadow_and_cannot_touch_the_tree(stores):
    """The login the shadow ships as holds exactly what it writes."""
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
