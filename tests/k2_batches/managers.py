"""The К2 harness's batches of the managers: the payloads, the tables they are
written over, the door they go through and the readers of what came of them.

KeyCRM's users, over a seed holding people's classifications, which no sync
may move.
Run by `tests/integration/test_rust_k2_live.py`, against what Python's writer did
with each (`tests/helpers/k2_golden.py`).
"""
from __future__ import annotations

import json
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Tuple


LIVE = "bronze.managers"
LIVE_CLASSIFICATIONS = "app.manager_classifications"
OWNERS = ["owner:bronze.managers", "owner:app.manager_classifications"]
ANSWER = "managers"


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
        for table in (LIVE_CLASSIFICATIONS, LIVE):
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", OWNERS)


async def _seed(pool) -> None:
    await _clean(pool)
    set_at = datetime(2001, 1, 1, tzinfo=timezone.utc)
    async with pool.acquire() as conn:
        await conn.executemany(
            f"INSERT INTO {LIVE} (id, name, email, status, is_retail, "
            f"first_order_date, last_order_date, order_count, mirrored_at) "
            f"VALUES ($1, $2, $3, $4, $5, $6, $7, $8, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)
        await conn.executemany(
            f"INSERT INTO {LIVE_CLASSIFICATIONS} (manager_id, is_retail, valid_from, valid_to, set_by, "
            f"note, set_at, mirrored_at) "
            f"VALUES ($1, $2, $3, $4, $5, $6, $7, TIMESTAMPTZ '{SEEDED_AT}')",
            [interval + (set_at,) for interval in SEEDED_INTERVALS])


async def _door(path) -> Dict[str, Any]:
    """What the managers step does with the payloads: the count it returns,
    or the failure it records."""
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_managers(payloads)}
    except Exception as exc:  # the step's `_managers_step_failed`
        return {"error": f"{type(exc).__name__}: {exc}"}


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
