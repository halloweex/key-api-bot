"""The К2 harness's batches of the expense-type dictionary: the payloads, the tables they are
written over, the door they go through and the readers of what came of them.

Its harness's batches are `full_sync`'s: the whole dictionary, a refused one
among them, and the parses the port was checked on.
Run by `tests/integration/test_rust_k2_live.py`, against what Python's writer did
with each (`tests/helpers/k2_golden.py`).
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Tuple


LIVE = "bronze.expense_types"
OWNER = "owner:bronze.expense_types"
KEY = "dictionaries.expense_types."
ANSWER = "expense_types"


# The dictionary as an earlier sync left it, in both tables.
SEEDED = [
    (1, "Стара назва", "old_alias", True),
    (2, "Unchanged", None, False),
    (900, "Kept, though no longer served", "kept", None),
]
SEEDED_AT = "2001-01-01 00:00:00+00"


def _dictionary() -> List[Dict[str, Any]]:
    """Production's size and shapes, as the chain's own writer test builds
    them: a display name, a key with an alias, a key without one."""
    rows = []
    for i in range(1, 28):
        if i % 3 == 1:
            row: Dict[str, Any] = {"id": i, "name": f"Витрата {i}", "alias": f"cost_{i}"}
        elif i % 3 == 2:
            row = {"id": i, "name": f"{KEY}kind_{i}", "alias": f"alias_for_{i}"}
        else:
            row = {"id": i, "name": f"{KEY}bare_kind_{i}"}
        if i % 5 == 0:
            row["is_active"] = False
        elif i % 7 == 0:
            row["is_active"] = True
        rows.append(row)
    return rows


def _text(payloads: Any) -> str:
    return json.dumps(payloads, ensure_ascii=False)


VALID = {"id": 11, "name": "Valid"}

# Each after a valid payload, so a refusal that wrote half is caught.
REFUSED: List[Tuple[str, Any]] = [
    ("a null name", {"id": 12, "name": None}),
    ("a number for a name", {"id": 12, "name": 5}),
    ("a truthy alias on a key that is not text", {"id": 12, "name": KEY + "x", "alias": 7}),
    ("a stored alias that is not text", {"id": 12, "name": "x", "alias": 7}),
    ("a falsy alias that is not text", {"id": 12, "name": KEY + "x", "alias": 0}),
    ("is_active a number", {"id": 12, "name": "x", "is_active": 1}),
    ("is_active text", {"id": 12, "name": "x", "is_active": "true"}),
    ("a string id", {"id": "12", "name": "x"}),
    ("no id", {"name": "x"}),
    ("an id past int4", {"id": 2147483648, "name": "x"}),
    ("a huge id", {"id": 10 ** 20, "name": "x"}),
    ("a payload that is not an object", "delivery"),
]

WRITES, REFUSES, GAP = "writes", "refuses", "gap"
BATCHES: List[Tuple[str, str, str]] = [
    ("the production shape", _text(_dictionary()), WRITES),
    ("a rename in place, and a type no longer served is kept",
     _text([{"id": 1, "name": "Доставка Нова пошта", "alias": "np"},
            {"id": 2, "name": KEY + "bank_fee"}]), WRITES),
    ("one id twice: the later payload wins",
     _text([{"id": 3, "name": "First"}, {"id": 3, "name": "Second", "alias": "second"}]), WRITES),
    ("one key twice in an object: the later value wins",
     '[{"id": 4, "name": "First", "name": "Second"}]', WRITES),
    ("float ids truncate and true is 1",
     _text([{"id": 5.0, "name": "Five"}, {"id": 6.9, "name": "Six"},
            {"id": -7.5, "name": "Minus seven"}, {"id": True, "name": "One"}]), WRITES),
    ("the edges of int4",
     _text([{"id": 2147483647, "name": "Max"}, {"id": -2147483648, "name": "Min"}]), WRITES),
    ("defaults and falsy aliases",
     _text([{"id": 8}, {"id": 9, "name": "x", "is_active": None},
            {"id": 10, "name": KEY + "return_shipping", "alias": ""}]), WRITES),
    ("an empty batch", "[]", WRITES),
    *[(f"refused: {label}", _text([VALID, bad]), REFUSES) for label, bad in REFUSED],
    ("refused: a NUL in a name", _text([VALID]).rstrip("]") + ', {"id": 12, "name": "a\\u0000b"}]',
     REFUSES),
    ("refused: a lone surrogate",
     _text([VALID]).rstrip("]") + ', {"id": 12, "name": "a\\ud800b"}]', REFUSES),
    ("refused: NaN for an id", _text([VALID]).rstrip("]") + ', {"id": NaN, "name": "x"}]', REFUSES),
    # Titled as CPython titles it since К2 step 5a: final sigma, a digraph, a
    # ligature, an apostrophe.
    ("titlecasing text that is not ASCII",
     _text([{"id": 13, "name": KEY + "x", "alias": "доставка_курʼєром"},
            {"id": 15, "name": KEY + "x", "alias": "ΣΑΣ_σας ǆemal ﬁle"},
            {"id": 16, "name": KEY + "пакування"}]), WRITES),
    # The one named difference.
    ("gap: NaN where nothing reads it", '[{"id": 14, "name": "x", "extra": NaN}]', GAP),
]


async def _clean(pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute(f"DELETE FROM {LIVE}")
        await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = $1", OWNER)


async def _seed(pool) -> None:
    await _clean(pool)
    async with pool.acquire() as conn:
        await conn.executemany(
            f"INSERT INTO {LIVE} (id, name, alias, is_active, mirrored_at) "
            f"VALUES ($1, $2, $3, $4, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)


async def _door(path) -> Dict[str, Any]:
    """What `full_sync` does with the payloads, and what it records."""
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_expense_types(payloads)}
    except Exception as exc:  # `full_sync`'s `expense_types_error`
        return {"error": f"{type(exc).__name__}: {exc}"}


async def _rows(pool, table: str) -> List[Tuple[Any, ...]]:
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(
            f"SELECT id, name, alias, is_active FROM {table} ORDER BY id")]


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
