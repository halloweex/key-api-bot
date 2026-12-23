"""The К2 harness's batches of the category tree: the payloads, the tables they are
written over, the door they go through and the readers of what came of them.

The whole tree each time, as `full_sync` hands it over.
Run by `tests/integration/test_rust_k2_live.py`, against what Python's writer did
with each (`tests/helpers/k2_golden.py`).
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Tuple


LIVE = "bronze.categories"
# The chain's rows a Python write leaves in `meta.chain_watermarks`: the
# catalogue's two owner rows and the categories' record of write instants.
CHAIN_KEYS = ["owner:bronze.categories", "owner:bronze.products", "writes:bronze.categories"]
ANSWER = "categories"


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
        await conn.execute(f"DELETE FROM {LIVE}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", LIVE)
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", CHAIN_KEYS)


async def _seed(pool) -> None:
    await _clean(pool)
    async with pool.acquire() as conn:
        await conn.executemany(
            f"INSERT INTO {LIVE} (id, name, parent_id, mirrored_at) "
            f"VALUES ($1, $2, $3, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)


async def _door(path) -> Dict[str, Any]:
    """What `full_sync` does with the payloads, and what it records."""
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_categories(payloads)}
    except Exception as exc:  # `full_sync`'s `categories_error`
        return {"error": f"{type(exc).__name__}: {exc}"}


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
