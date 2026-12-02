"""К2's harness for chain 5's managers: written by Python and by the Rust
worker from the same bytes, compared with tolerance zero (the plan, revision
4).

Python writes what it writes in production through
`AnalyticsStore.upsert_managers`, the one path the managers step takes:
`bronze.managers`, and a baseline in `app.manager_classifications` for every
manager without one. The Rust worker writes the two shadows,
`bronze.managers_rust` and `app.manager_classifications_rust`, and their row
`rust_shadow.bronze.managers` in `meta.mirror_state`, as its own login where
the harness made one (`deploy/rust/ks_rust_worker.sql`), so a grant it lacks
fails here. Each batch is one file: Python reads it with `json`, the worker
with serde_json, so both start from the same bytes. Then the tables are
compared row for row, with which rows the batch touched, and whether each
side wrote, skipped rows or refused the batch.

The seed matters most. A manager a person classified against the constant
keeps that classification however often KeyCRM serves them again, and a
manager neither table holds is seeded from `RETAIL_MANAGER_IDS`. Both tables
start with such managers, and with one that has no classification at all,
which any batch that writes gives a baseline.

Three payloads are expected to differ, and are named. `NaN` and a lone
surrogate are JSON that Python's `json` reads and serde_json does not:
Python skips the row, and the worker refuses the file. `-0` is an integer to
Python and a float to serde_json: Python stores id 0, and the worker skips
the row. Either way the worker writes less, never a different row.

The shadow tables and their grants are made here, by the statements the
revision that brings them to production will run. Until that revision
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
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Tuple
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

DSN = os.getenv("KS_PG_DSN")
# Two markers, as the dictionary's harness has: CI's suite has a Postgres and
# no worker, so the store's skip says "needs a live PostgreSQL" (the CI step
# that refuses store skips reads that phrase) and the worker's must not name
# Postgres.
pytestmark = [
    pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not os.getenv("KS_RUST_WORKER_BIN"),
        reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it",
    ),
]

LIVE = "bronze.managers"
SHADOW = "bronze.managers_rust"
LIVE_CLASSIFICATIONS = "app.manager_classifications"
SHADOW_CLASSIFICATIONS = "app.manager_classifications_rust"
# Each shadow, and the live table it stands beside.
SHADOWS = {SHADOW: LIVE, SHADOW_CLASSIFICATIONS: LIVE_CLASSIFICATIONS}
STATE = "rust_shadow.bronze.managers"
OWNERS = ["owner:bronze.managers", "owner:app.manager_classifications"]
WORKER = "ks_rust_worker"
ANSWER, ERROR = "managers", "managers_error"

# What the revision that brings the shadows to production runs; until then,
# this harness. The worker's login holds USAGE on `app` already.
SHADOW_DDL = tuple(
    f"CREATE TABLE IF NOT EXISTS {shadow} (LIKE {live} INCLUDING ALL)"
    for shadow, live in SHADOWS.items())
SHADOW_GRANTS = (
    f"GRANT USAGE ON SCHEMA bronze TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON {SHADOW} TO {WORKER}",
    f"GRANT SELECT, INSERT ON {SHADOW_CLASSIFICATIONS} TO {WORKER}",
)

SEEDED_AT = "2001-01-01 00:00:00+00"
BASELINE = date(1970, 1, 1)
BASELINE_NOTE = "baseline frozen from managers.is_retail"
SET_BY = 77

# The managers as earlier syncs and a person left them, in both tables:
# (id, name, email, status, is_retail, first_order_date, last_order_date,
#  order_count), in id order.
SEEDED = [
    # A retail id a person moved to wholesale: the seed must not come back.
    (4, "Роздріб, тепер гурт", "four@example.com", "active", False,
     date(2024, 1, 5), date(2026, 10, 30), 812),
    # An id beside the list a person made retail.
    (30, "Гурт, тепер роздріб", None, "active", True,
     date(2025, 2, 1), date(2026, 11, 1), 97),
    # Present, with no classification at all: any batch that writes seeds it.
    (31, "Без класифікації", None, "blocked", False, None, None, 0),
    # No longer served by KeyCRM, and kept.
    (900, "Kept, though no longer served", "gone@example.com", "blocked", False,
     date(2023, 12, 2), date(2024, 3, 1), 5),
]
# (manager_id, is_retail, valid_from, valid_to, set_by, note), in key order.
SEEDED_INTERVALS = [
    (4, True, BASELINE, date(2025, 3, 1), None, BASELINE_NOTE),
    (4, False, date(2025, 3, 1), None, SET_BY, "moved to wholesale"),
    (30, False, BASELINE, date(2026, 1, 1), None, BASELINE_NOTE),
    (30, True, date(2026, 1, 1), None, SET_BY, "made retail"),
    (900, False, BASELINE, None, None, BASELINE_NOTE),
]


def _text(payloads: Any) -> str:
    return json.dumps(payloads, ensure_ascii=False)


def _staff() -> List[Dict[str, Any]]:
    """Production's size and shapes: thirty users, the retail ids and the two
    people's decisions among them, a name or a full name, active, blocked and
    pending, some without an email."""
    rows = []
    statuses = ("active", "blocked", "pending")
    for i in range(1, 31):
        row: Dict[str, Any] = {"id": i, "status": statuses[i % 3]}
        row["full_name" if i % 4 == 0 else "name"] = f"Менеджер {i}"
        if i % 5:
            row["email"] = f"manager{i}@example.com"
        rows.append(row)
    return rows


VALID = {"id": 50, "name": "Valid"}


def _after_valid(raw: str) -> str:
    """A payload written as JSON text by hand, after a valid one."""
    return _text([VALID]).rstrip("]") + ", " + raw + "]"


# Rows Python skips, each after a valid one, which the batch writes.
SKIPPED: List[Tuple[str, str]] = [
    ("a null name beside a null full_name",
     _text([VALID, {"id": 51, "name": None, "full_name": None}])),
    ("a number for a name", _text([VALID, {"id": 51, "name": 5}])),
    ("a list for a name", _text([VALID, {"id": 51, "name": ["x"]}])),
    ("a number for an email", _text([VALID, {"id": 51, "name": "x", "email": 7}])),
    ("a list for a status", _text([VALID, {"id": 51, "name": "x", "status": ["active"]}])),
    ("a string id", _text([VALID, {"id": "51", "name": "x"}])),
    ("a float id", _text([VALID, {"id": 51.0, "name": "x"}])),
    ("true for an id", _text([VALID, {"id": True, "name": "x"}])),
    ("no id", _text([VALID, {"name": "x"}])),
    ("an id past int4", _text([VALID, {"id": 2 ** 31, "name": "x"}])),
    ("an id past u64", _text([VALID, {"id": 10 ** 20, "name": "x"}])),
    ("a NUL in a name", _after_valid('{"id": 51, "name": "a\\u0000b"}')),
    ("a NUL in an email", _after_valid('{"id": 51, "name": "x", "email": "a\\u0000b"}')),
]

# Batches Python refuses whole, writing nothing.
REFUSED: List[Tuple[str, str]] = [
    ("every manager skipped", _text([{"id": "1", "name": "x"}, {"id": 2, "full_name": None}])),
    ("a payload that is not an object", _text([VALID, "manager"])),
    ("a payload that is null", _text([VALID, None])),
]

WRITES, SKIPS, REFUSES, GAP = "writes", "skips", "refuses", "gap"
BATCHES: List[Tuple[str, str, str]] = [
    ("the production shape", _text(_staff()), WRITES),
    ("a rename keeps a person's classification",
     _text([{"id": 4, "name": "Перейменований", "email": None, "status": "blocked"},
            {"id": 30, "full_name": "Повне ім'я"}]), WRITES),
    ("new managers: a retail id is seeded, another is not",
     _text([{"id": 8, "name": "Новий роздріб"}, {"id": 60, "name": "Новий інший"}]), WRITES),
    ("one id twice: the later payload wins",
     _text([{"id": 61, "name": "First"}, {"id": 61, "name": "Second", "status": "blocked"}]),
     WRITES),
    ("one key twice in an object: the later value wins",
     '[{"id": 62, "name": "First", "name": "Second"}]', WRITES),
    ("the name's fallbacks",
     _text([{"id": 63, "name": "", "full_name": "Full"}, {"id": 64}, {"id": 65, "name": None},
            {"id": 66, "name": 0, "full_name": "Zero"}, {"id": 67, "name": False}]), WRITES),
    ("the edges of int4",
     _text([{"id": 2 ** 31 - 1, "name": "Max"}, {"id": -2 ** 31, "name": "Min"}]), WRITES),
    ("an empty batch writes nothing, not even a baseline", "[]", WRITES),
    # Not "skipped": CI's guard reads that word in pytest's summary.
    *[(f"skips a row: {label}", text, SKIPS) for label, text in SKIPPED],
    *[(f"refused: {label}", text, REFUSES) for label, text in REFUSED],
    # The named differences: a file Python reads and the worker refuses.
    ("gap: NaN for an id, which Python skips", _after_valid('{"id": NaN, "name": "x"}'), GAP),
    ("gap: a lone surrogate, which Python skips",
     _after_valid('{"id": 51, "name": "a\\ud800b"}'), GAP),
]


async def _clean(pool) -> None:
    async with pool.acquire() as conn:
        for table in (LIVE_CLASSIFICATIONS, SHADOW_CLASSIFICATIONS, LIVE, SHADOW):
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", STATE)
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", OWNERS)


async def _seed(pool) -> None:
    await _clean(pool)
    set_at = datetime(2001, 1, 1, tzinfo=timezone.utc)
    async with pool.acquire() as conn:
        for table in (LIVE, SHADOW):
            await conn.executemany(
                f"INSERT INTO {table} (id, name, email, status, is_retail, "
                f"first_order_date, last_order_date, order_count, mirrored_at) "
                f"VALUES ($1, $2, $3, $4, $5, $6, $7, $8, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)
        for table in (LIVE_CLASSIFICATIONS, SHADOW_CLASSIFICATIONS):
            await conn.executemany(
                f"INSERT INTO {table} (manager_id, is_retail, valid_from, valid_to, set_by, "
                f"note, set_at, mirrored_at) "
                f"VALUES ($1, $2, $3, $4, $5, $6, $7, TIMESTAMPTZ '{SEEDED_AT}')",
                [interval + (set_at,) for interval in SEEDED_INTERVALS])


@pytest_asyncio.fixture
async def stores():
    """A live Postgres with the shadows and their grants, and the Python
    writer's pool pointed at it."""
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    async with pool.acquire() as conn:
        for ddl in SHADOW_DDL:
            await conn.execute(ddl)
        if await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            for grant in SHADOW_GRANTS:
                await conn.execute(grant)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
            patch("core.pg.require_revision", new=AsyncMock()):
        yield pool
    await _clean(pool)
    await pool.close()


async def _python(path) -> Dict[str, Any]:
    """What the managers step does with the payloads: the count it returns,
    or the failure it records."""
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_managers(payloads)}
    except Exception as exc:  # the step's `_managers_step_failed`
        return {"error": f"{type(exc).__name__}: {exc}"}


def _rust(path) -> Tuple[Dict[str, Any], int, str]:
    env = dict(os.environ)
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    process = subprocess.run(
        [os.environ["KS_RUST_WORKER_BIN"], "managers", "--payloads", str(path)],
        capture_output=True, text=True, timeout=120, env=env,
    )
    assert process.stdout.strip(), process.stderr[-4000:]
    return json.loads(process.stdout), process.returncode, process.stderr


async def _managers(pool, table: str) -> List[Tuple[Any, ...]]:
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(
            f"SELECT id, name, email, status, is_retail, first_order_date, "
            f"last_order_date, order_count FROM {table} ORDER BY id")]


async def _intervals(pool, table: str) -> List[Tuple[Any, ...]]:
    """Every interval, its clocks aside: `set_at` is each writer's own."""
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(
            f"SELECT manager_id, is_retail, valid_from, valid_to, set_by, note "
            f"FROM {table} ORDER BY manager_id, valid_from")]


async def _touched(pool, managers: str,
                   classifications: str) -> Tuple[List[int], List[int], int, int]:
    """The managers and the intervals a batch wrote; how many stamps they
    carry between them, one, because a batch is one transaction and `now()`
    is the transaction's; and how many `set_at` its baselines carry, one, the
    writer's clock read once."""
    since = f"mirrored_at > TIMESTAMPTZ '{SEEDED_AT}'"
    async with pool.acquire() as conn:
        ids = [r[0] for r in await conn.fetch(
            f"SELECT id FROM {managers} WHERE {since} ORDER BY id")]
        seeded = [r[0] for r in await conn.fetch(
            f"SELECT manager_id FROM {classifications} WHERE {since} ORDER BY manager_id")]
        stamps = await conn.fetchval(
            f"SELECT count(DISTINCT mirrored_at) FROM ("
            f"SELECT mirrored_at FROM {managers} WHERE {since} UNION ALL "
            f"SELECT mirrored_at FROM {classifications} WHERE {since}) AS written")
        clocks = await conn.fetchval(
            f"SELECT count(DISTINCT set_at) FROM {classifications} WHERE {since}")
    return ids, seeded, stamps, clocks


async def _state(pool) -> Tuple[Any, ...]:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT failures_since_ok, last_error IS NOT NULL, last_rows, "
            "last_ok_at IS NOT NULL FROM meta.mirror_state WHERE table_name = $1", STATE)
    return tuple(row) if row else ()


@pytest.mark.asyncio
@pytest.mark.parametrize("label, text, expected", BATCHES, ids=[b[0] for b in BATCHES])
async def test_python_and_rust_write_the_same_managers(stores, tmp_path, label, text,
                                                       expected):
    pool = stores
    await _seed(pool)
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")

    python = await _python(path)
    rust, code, stderr = _rust(path)
    live, shadow = await _managers(pool, LIVE), await _managers(pool, SHADOW)
    live_intervals = await _intervals(pool, LIVE_CLASSIFICATIONS)
    shadow_intervals = await _intervals(pool, SHADOW_CLASSIFICATIONS)
    state = await _state(pool)

    if expected == GAP:
        assert python == {"written": 1}, python
        assert ERROR in rust and code == 1, (rust, stderr[-2000:])
        assert (shadow, shadow_intervals) == (SEEDED, SEEDED_INTERVALS), (
            f"{label}: a refused batch wrote a shadow")
        assert state[:2] == (1, True), state
        return

    # Python first, so a batch both sides refuse cannot pass for one both
    # write, nor the other way round.
    assert ("error" in python) == (expected == REFUSES), f"{label}: Python {python}"
    assert ("error" in python) == (ERROR in rust), (python, rust)
    assert code == (1 if "error" in python else 0), stderr[-2000:]
    assert shadow == live, f"{label}: the shadow is not the managers"
    assert shadow_intervals == live_intervals, f"{label}: the shadow is not the classifications"
    live_ids, live_seeded, live_stamps, live_clocks = await _touched(
        pool, LIVE, LIVE_CLASSIFICATIONS)
    ids, seeded, stamps, clocks = await _touched(pool, SHADOW, SHADOW_CLASSIFICATIONS)
    assert (ids, seeded) == (live_ids, live_seeded), f"{label}: the batch touched other rows"
    assert live_stamps <= 1 and stamps <= 1, "a batch is one transaction"
    assert live_clocks <= 1 and clocks <= 1, "a batch reads its clock once"
    if "error" in python:
        assert (live, live_intervals) == (SEEDED, SEEDED_INTERVALS), (
            f"{label}: Python's refusal wrote something")
        assert state[:2] == (1, True), state
    else:
        if expected == SKIPS:
            assert python == {"written": 1}, f"{label}: Python {python}"
        assert rust == {ANSWER: python["written"]}
        assert state == (0, False, python["written"], True)


@pytest.mark.asyncio
async def test_a_persons_classification_outlives_every_sync(stores, tmp_path):
    """The seed goes into the insert alone. Managers 4 and 30, whom a person
    classified against the constant, keep that after KeyCRM serves them
    again, on both sides; a new retail id is seeded; and manager 31, who had
    no classification, gets a baseline though the batch never named them."""
    pool = stores
    await _seed(pool)
    path = tmp_path / "payloads.json"
    path.write_text(_text([{"id": 4, "name": "x"}, {"id": 30, "name": "y"},
                           {"id": 8, "name": "z"}]), encoding="utf-8")
    assert await _python(path) == {"written": 3}
    assert _rust(path)[0] == {ANSWER: 3}
    for managers, classifications in ((LIVE, LIVE_CLASSIFICATIONS),
                                      (SHADOW, SHADOW_CLASSIFICATIONS)):
        retail = {row[0]: row[4] for row in await _managers(pool, managers)}
        assert (retail[4], retail[30], retail[8], retail[31]) == (False, True, True, False), (
            managers)
        intervals = await _intervals(pool, classifications)
        baselines = {row[0]: row[1] for row in intervals if row[2] == BASELINE}
        assert (baselines[8], baselines[31]) == (True, False), classifications
        assert [row for row in intervals if row[0] in (4, 30)] == [
            row for row in SEEDED_INTERVALS if row[0] in (4, 30)], classifications


@pytest.mark.asyncio
async def test_minus_zero_is_an_integer_to_python_and_a_float_to_the_worker(stores, tmp_path):
    """The module's docs name it: Python stores a manager with id 0, and the
    worker skips that row and writes the rest."""
    pool = stores
    await _seed(pool)
    path = tmp_path / "payloads.json"
    path.write_text(_after_valid('{"id": -0, "name": "Zero"}'), encoding="utf-8")
    assert await _python(path) == {"written": 2}
    rust, code, stderr = _rust(path)
    assert (rust, code) == ({ANSWER: 1}, 0), stderr[-2000:]
    live, shadow = await _managers(pool, LIVE), await _managers(pool, SHADOW)
    assert 0 in [row[0] for row in live]
    assert shadow == [row for row in live if row[0] != 0]
    live_intervals = await _intervals(pool, LIVE_CLASSIFICATIONS)
    assert await _intervals(pool, SHADOW_CLASSIFICATIONS) == [
        row for row in live_intervals if row[0] != 0]


@pytest.mark.asyncio
async def test_a_refusal_counts_and_a_success_starts_over(stores, tmp_path):
    """The shadows' row says what К1's and the dictionary's say: failures in
    a row since the last success, the last error, the rows of the last
    success."""
    pool = stores
    await _seed(pool)
    bad, good = tmp_path / "bad.json", tmp_path / "good.json"
    bad.write_text(_text([{"id": 12, "full_name": None}]), encoding="utf-8")
    good.write_text(_text(_staff()), encoding="utf-8")

    for _ in range(2):
        assert ERROR in _rust(bad)[0]
    assert (await _state(pool))[:2] == (2, True)
    assert _rust(good)[0] == {ANSWER: 30}
    assert await _state(pool) == (0, False, 30, True)
    assert ERROR in _rust(bad)[0]
    assert await _state(pool) == (1, True, 30, True), "a failure keeps the last success"


@pytest.mark.asyncio
async def test_the_worker_writes_the_shadows_and_cannot_touch_the_live_tables(stores):
    """The login the shadows ship as holds exactly what it writes: the
    managers' shadow upserted, the classifications' only inserted into."""
    async with stores.acquire() as conn:
        if not await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            pytest.fail(f"{WORKER} is not here: the harness makes it from "
                        "deploy/rust/ks_rust_worker.sql")
        can = {
            (table, privilege): await conn.fetchval(
                "SELECT has_table_privilege($1, $2, $3)", WORKER, table, privilege)
            for table in (LIVE, SHADOW, LIVE_CLASSIFICATIONS, SHADOW_CLASSIFICATIONS)
            for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE")
        }
    assert {key for key, granted in can.items() if granted} == {
        (SHADOW, "SELECT"), (SHADOW, "INSERT"), (SHADOW, "UPDATE"),
        (SHADOW_CLASSIFICATIONS, "SELECT"), (SHADOW_CLASSIFICATIONS, "INSERT")}
