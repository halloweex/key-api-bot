"""The К2 harness's batches of the offers: the payloads, the tables they are
written over, the door they go through and the readers of what came of them.

The offer-to-product map the inventory step hands over first.
Run by `tests/integration/test_rust_k2_live.py`, against what Python's writer did
with each (`tests/helpers/k2_golden.py`).
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Tuple


LIVE = "bronze.offers"
CHAIN_KEYS = [f"owner:{table}" for table in (
    "bronze.offers", "bronze.offer_stocks", "app.stock_movements",
    "app.sku_inventory_status", "app.inventory_sku_history", "app.inventory_history")]
ANSWER = "offers"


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
        await conn.execute(f"DELETE FROM {LIVE}")
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", CHAIN_KEYS)


async def _seed(pool) -> None:
    await _clean(pool)
    async with pool.acquire() as conn:
        await conn.executemany(
            f"INSERT INTO {LIVE} (id, product_id, sku, synced_at) "
            f"VALUES ($1, $2, $3, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)


async def _door(path) -> Dict[str, Any]:
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_offers(payloads)}
    except Exception as exc:  # the offers step's failure
        return {"error": f"{type(exc).__name__}: {exc}"}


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
