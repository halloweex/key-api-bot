"""The К2 harness's batches of the catalogue: the payloads, the tables they are
written over, the door they go through and the readers of what came of them.

The whole catalogue each time, as the hourly step hands it over.
Run by `tests/integration/test_rust_k2_live.py`, against what Python's writer did
with each (`tests/helpers/k2_golden.py`).
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Tuple


LIVE = "bronze.products"
# The chain's rows a Python write leaves in `meta.chain_watermarks`.
CHAIN_KEYS = ["owner:bronze.categories", "owner:bronze.products", "writes:bronze.products"]
ANSWER = "products"
COLUMNS = "id, name, category_id, brand, sku, price"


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
        await conn.execute(f"DELETE FROM {LIVE}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", LIVE)
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", CHAIN_KEYS)


async def _seed(pool) -> None:
    await _clean(pool)
    async with pool.acquire() as conn:
        await conn.executemany(
            f"INSERT INTO {LIVE} ({COLUMNS}, mirrored_at) "
            f"VALUES ($1, $2, $3, $4, $5, $6, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)


async def _door(path) -> Dict[str, Any]:
    """What the catalogue syncs do with the payloads, and what they record."""
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_products(payloads)}
    except Exception as exc:  # `full_sync`'s `products_error`
        return {"error": f"{type(exc).__name__}: {exc}"}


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
