"""The К2 harness's batches of the stock levels: the payloads, the tables they are
written over, the door they go through and the readers of what came of them.

The levels, and by them the movements: over offers and levels an earlier sync
left, some of whose rows the batch does not name.
Run by `tests/integration/test_rust_k2_live.py`, against what Python's writer did
with each (`tests/helpers/k2_golden.py`).
"""
from __future__ import annotations

import json
from decimal import Decimal
from typing import Any, Dict, List, Tuple, Union


from tests.k2_batches import offers as offers_k2


LIVE = "bronze.offer_stocks"
LIVE_MOVES = "app.stock_movements"
LIVE_SEQUENCE = "app.stock_movements_id_seq"
CHAIN_KEYS = offers_k2.CHAIN_KEYS
ANSWER = "stocks"


SEEDED_AT = "2001-01-01 00:00:00+00"
SEEDED_OFFERS = [(1, 10, "SKU-1"), (2, 20, None), (3, 30, "SKU-3"), (900, 90, "GONE"),
                 (901, 91, None)]
SEEDED = [
    (1, "SKU-1", Decimal("10.00"), Decimal("5.00"), 5, 0),
    (2, None, None, None, 3, 1),
    (900, "GONE", Decimal("1.00"), None, 7, 0),
    (901, None, None, None, -2 ** 31, 0),
]
SEEDED_MOVES = [(100, 1, 10, "initial", 0, 5, 5, 0, 0)]
SEEDED_ID = 100

LEVEL_COLUMNS = "id, sku, price, purchased_price, quantity, reserve"
MOVE_COLUMNS = ("offer_id, product_id, movement_type, quantity_before, quantity_after, "
                "delta, reserve_before, reserve_after, source")


def _text(payloads: Any) -> str:
    return json.dumps(payloads, ensure_ascii=False)


def _stocks() -> List[Dict[str, Any]]:
    """Production's shape: most offers carry stock, a few move, most priced."""
    rows: List[Dict[str, Any]] = []
    for i in range(1, 61):
        row: Dict[str, Any] = {"id": i, "quantity": i % 7, "reserve": 1 if i % 5 == 0 else 0}
        if i % 4:
            row.update(sku=f"SKU-{i}", price=round(100 + i * 1.5, 2),
                       purchased_price=round(40 + i * 0.75, 2))
        rows.append(row)
    return rows


VALID = {"id": 50, "quantity": 2, "sku": "VALID", "price": 1.5}


def _after_valid(raw: str) -> str:
    return _text([VALID]).rstrip("]") + ", " + raw + "]"


SKIPPED: List[Tuple[str, str]] = [
    ("no id", _text([VALID, {"quantity": 1}])),
    ("a null id", _text([VALID, {"id": None}])),
    ("a string id", _text([VALID, {"id": "51"}])),
    ("a list for an id", _text([VALID, {"id": [51]}])),
    ("an id past int4", _text([VALID, {"id": 2 ** 31}])),
    ("a float past int4", _text([VALID, {"id": 1e10}])),
    ("an id past u64", _text([VALID, {"id": 10 ** 20}])),
    ("a null quantity", _text([VALID, {"id": 51, "quantity": None}])),
    ("a string quantity", _text([VALID, {"id": 51, "quantity": "1"}])),
    ("a null reserve", _text([VALID, {"id": 51, "reserve": None}])),
    ("a reserve past int4", _text([VALID, {"id": 51, "reserve": -2 ** 31 - 1}])),
    ("a number for a sku", _text([VALID, {"id": 51, "sku": 5}])),
    ("a NUL in a sku", _after_valid('{"id": 51, "sku": "a\\u0000b"}')),
    ("text that is no number", _text([VALID, {"id": 51, "price": "abc"}])),
    ("a price too large", _text([VALID, {"id": 51, "price": 1e10}])),
    ("a price that rounds too large", _text([VALID, {"id": 51, "price": "9999999999.995"}])),
    ("an infinity spelled with an underscore",
     _text([VALID, {"id": 51, "purchased_price": "in_f"}])),
    ("a zero whose exponent does not fit", _text([VALID, {"id": 51, "price": "0e10"}])),
    ("a list of one for a price", _text([VALID, {"id": 51, "price": [1]}])),
    ("an object for a price", _text([VALID, {"id": 51, "price": {}}])),
    ("a row that is text", _text([VALID, "stock"])),
    ("a row that is null", _text([VALID, None])),
]

# Rows Python's write refuses alone (asyncpg's encoder, or Postgres, raises
# `DataError`, and `upsert_stocks` writes the batch row by row): the rest is
# written, that row is not.
REFUSED_ALONE: List[Tuple[str, str]] = [
    ("places past asyncpg's limit", _text([VALID, {"id": 51, "price": "1e-16384"}])),
    ("a change past int4", _text([VALID, {"id": 901, "quantity": 2 ** 31 - 1}])),
]

# What the worker refuses where Python goes on, and how many rows Python
# wrote: JSON Python's `json` reads and serde_json does not, refused whole.
GAPS: List[Tuple[str, str, int]] = [
    ("NaN for an id, whose row Python skips", _after_valid('{"id": NaN}'), 1),
    ("a quantity past a double, whose row Python skips",
     _after_valid('{"id": 51, "quantity": 1e400}'), 1),
    ("a lone surrogate in a sku, whose row Python skips",
     _after_valid('{"id": 51, "sku": "a\\ud800b"}'), 1),
]

WRITES, SKIPS = "writes", "skips"
Expected = Union[str, Tuple[str, int]]
BATCHES: List[Tuple[str, str, Expected]] = [
    ("the production shape", _text(_stocks()), WRITES),
    ("a level that did not move records nothing",
     _text([{"id": 1, "quantity": 5, "reserve": 0, "sku": "SKU-1", "price": 10,
             "purchased_price": 5}]), WRITES),
    ("in, out and a reserve change",
     _text([{"id": 1, "quantity": 9}, {"id": 2, "quantity": 1, "reserve": 1},
            {"id": 900, "quantity": 7, "reserve": 3}]), WRITES),
    ("one id twice: the later payload wins, one movement",
     _text([{"id": 1, "quantity": 6}, {"id": 1, "quantity": 2}]), WRITES),
    ("one key twice in an object: the later value wins",
     '[{"id": 2, "quantity": 9, "quantity": 4}]', WRITES),
    ("the raw values: 3.0 is 3, 2.5 is sent as 2, true is 1",
     _text([{"id": 2, "quantity": 3.0, "reserve": 1.0}, {"id": 3, "quantity": 2.5},
            {"id": True, "quantity": True}]), WRITES),
    ("a new offer without stock records nothing, a reserve alone is initial",
     _text([{"id": 10, "quantity": 0}, {"id": 11, "reserve": 2}, {"id": 12, "quantity": -1}]),
     WRITES),
    ("money as asyncpg sends it",
     _text([{"id": 4, "price": 2.675, "purchased_price": "2.675"},
            {"id": 5, "price": " 1_000.5 ", "purchased_price": "1e3"},
            {"id": 6, "price": -12.345, "purchased_price": True},
            {"id": 7, "price": "9999999999.994", "purchased_price": 5e-324},
            {"id": 8, "price": "0e9", "purchased_price": "1e-16383"},
            {"id": 9, "price": "12.34500000000000000000000000000000001",
             "purchased_price": 0.125}]), WRITES),
    ("the edges of int4",
     _text([{"id": 2 ** 31 - 1, "quantity": 2 ** 31 - 1, "reserve": -2 ** 31},
            {"id": -2 ** 31, "quantity": 1}]), WRITES),
    ("an empty batch", "[]", WRITES),
    ("every row skipped writes nothing and is no failure",
     _text([{"id": "1"}, {"quantity": 1}]), WRITES),
    ("NaN as a text price, which Python stores",
     _text([VALID, {"id": 51, "price": "NaN", "purchased_price": "N_a_N"}]), WRITES),
    ("a list of three for a price, which Python reads as a tuple",
     _text([VALID, {"id": 51, "price": [0, [1, 2], -2], "purchased_price": [1, [5], "n"]}]),
     WRITES),
    ("digits and spaces outside ASCII, which Python reads",
     _text([VALID, {"id": 51, "price": "١٢", "purchased_price": "\u00a0１.５\u3000"}]),
     WRITES),
    *[(f"skips a row: {label}", text, SKIPS) for label, text in SKIPPED],
    *[(f"refuses a row alone: {label}", text, SKIPS) for label, text in REFUSED_ALONE],
    *[(f"gap: {label}", text, ("gap", n)) for label, text, n in GAPS],
]

# How many movements Python records for each batch that writes, so a batch
# cannot pass by recording none on both sides.
MOVED = {
    "the production shape": 53,
    "a level that did not move records nothing": 0,
    "in, out and a reserve change": 3,
    "one id twice: the later payload wins, one movement": 1,
    "one key twice in an object: the later value wins": 1,
    "the raw values: 3.0 is 3, 2.5 is sent as 2, true is 1": 2,
    "a new offer without stock records nothing, a reserve alone is initial": 1,
    "money as asyncpg sends it": 0,
    "the edges of int4": 2,
    "an empty batch": 0,
    "every row skipped writes nothing and is no failure": 0,
    "NaN as a text price, which Python stores": 1,
    "a list of three for a price, which Python reads as a tuple": 1,
    "digits and spaces outside ASCII, which Python reads": 1,
}


async def _clean(pool) -> None:
    async with pool.acquire() as conn:
        for table in (LIVE, LIVE_MOVES, offers_k2.LIVE):
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", CHAIN_KEYS)


async def _seed(pool) -> None:
    await _clean(pool)
    async with pool.acquire() as conn:
        await conn.executemany(
            f"INSERT INTO {offers_k2.LIVE} (id, product_id, sku, synced_at) "
            f"VALUES ($1, $2, $3, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED_OFFERS)
        await conn.executemany(
            f"INSERT INTO {LIVE} ({LEVEL_COLUMNS}, mirrored_at) "
            f"VALUES ($1, $2, $3, $4, $5, $6, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)
        await conn.executemany(
            f"INSERT INTO {LIVE_MOVES} (id, offer_id, product_id, movement_type, "
            f"quantity_before, quantity_after, delta, reserve_before, reserve_after, "
            f"recorded_at, source) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, "
            f"TIMESTAMPTZ '{SEEDED_AT}', 'sync')", SEEDED_MOVES)


async def _door(path) -> Dict[str, Any]:
    from core.store import AnalyticsStore

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        return {"written": await AnalyticsStore().upsert_stocks(payloads)}
    except Exception as exc:  # the stock step's failure
        return {"error": f"{type(exc).__name__}: {exc}"}


async def _levels(pool, table: str) -> List[Tuple[Any, ...]]:
    """The levels, a NaN as its text: `Decimal('NaN')` equals nothing,
    itself included."""
    async with pool.acquire() as conn:
        return [tuple("NaN" if isinstance(v, Decimal) and v.is_nan() else v for v in r)
                for r in await conn.fetch(
                    f"SELECT {LEVEL_COLUMNS} FROM {table} ORDER BY id")]


async def _moves(pool, table: str) -> List[Tuple[Any, ...]]:
    """The movements a batch recorded, in their order, ids apart."""
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(
            f"SELECT {MOVE_COLUMNS} FROM {table} "
            f"WHERE recorded_at > TIMESTAMPTZ '{SEEDED_AT}' ORDER BY id")]


async def _touched(pool, table: str) -> Tuple[List[int], int]:
    """The rows a batch stamped, and how many stamps: one, the transaction's."""
    async with pool.acquire() as conn:
        ids = [r[0] for r in await conn.fetch(
            f"SELECT id FROM {table} WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}' ORDER BY id")]
        stamps = await conn.fetchval(
            f"SELECT count(DISTINCT mirrored_at) FROM {table} "
            f"WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}'")
    return ids, stamps


async def _astray(pool, levels: str, moves: str) -> Tuple[int, int]:
    """New movements not stamped with their offer's instant, and new
    movements at or below a stored id."""
    async with pool.acquire() as conn:
        unstamped = await conn.fetchval(
            f"SELECT count(*) FROM {moves} m WHERE m.recorded_at > TIMESTAMPTZ '{SEEDED_AT}' "
            f"AND NOT EXISTS (SELECT 1 FROM {levels} s "
            f"WHERE s.id = m.offer_id AND s.mirrored_at = m.recorded_at)")
        below = await conn.fetchval(
            f"SELECT count(*) FROM {moves} "
            f"WHERE recorded_at > TIMESTAMPTZ '{SEEDED_AT}' AND id <= $1", SEEDED_ID)
    return unstamped, below
