"""The contract the Rust stock load (rust/crates/ks-worker) is held to.

The plan's К2 (revision 4): chain 1's stock levels, and the movements they
imply, ported to Rust and written beside `bronze.offer_stocks` and
`app.stock_movements` before they ever write them. Exported here, from the
Python modules that own them, into `rust/contract/stocks.json`:

* the tables, the movements' allocator and both column lists, the movements'
  source and their four verdicts;
* every statement `core.pg_inventory_write.upsert_stocks` sends in its
  transaction, in order: the read of the stored levels and of the offers'
  products, the batch's instant, the upsert, the allocator's floor and the
  movements, which the port sends to its shadows and, switched, to the live
  tables, and the owner-row claim, which the live write checks instead;
* the tables whose owner rows that claim writes, in their order
  (`core.pg_inventory_write.CHAIN_TABLES`);
* what `core.pg_inventory_write.stock_refusal` says of every payload below
  and, for a row it lets through, what Postgres stores from what asyncpg is
  handed: the integers as its int4 encoder sends them, the money as
  `Decimal(value)` rounded half away from zero to the cent;
* which rows `_deduplicated` keeps, in its order;
* the movements `core.landing_rows.plan_stock_movements` plans over a stored
  state, as asyncpg sends them, or that asyncpg cannot send one.

A case marked `gap` is one the port refuses the batch on where Python goes on
(`ks_worker::landing::stocks`, "WHERE RUST DOES OTHERWISE"). What is recorded
for it is still Python's; the Rust side holds only that it refuses. Since К2
step 5a no case is: a NaN, a list of three, digits outside ASCII and places
past asyncpg's limit are each written as Python writes them. A row whose money
asyncpg's encoder refuses (more than 16 383 places) is recorded with
`past_asyncpg`: Python's write meets a `DataError` and writes the batch row by
row, so that row alone is not written.

`rust/crates/ks-worker/tests/k2_stocks_contract.rs` holds the Rust side to the
file, and `tests/unit/test_rust_k2_stocks_contract.py` holds the file to the
app. The write is the harness's to prove
(`tests/integration/test_rust_k2_stocks.py`). Every payload is synthetic.

Regenerate (in the Python image CI uses):

    python tests/rust_k2_stocks_contract.py
"""
from __future__ import annotations

import asyncio
import json
import pathlib
import re
import sys
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "stocks.json"

CLAIM = "<chain_latch.claim>"
GAP = "gap"
INT32 = (-2 ** 31, 2 ** 31 - 1)

CASES: List[Tuple[Any, ...]] = [
    ("a stock row", {"id": 501, "quantity": 3, "reserve": 1, "sku": "S-501",
                     "price": 450.0, "purchased_price": 200.0}),
    ("no quantity and no reserve are 0", {"id": 502}),
    ("extra fields are ignored", {"id": 503, "quantity": 1, "warehouse": [{"a": 1}]}),
    ("a null sku and null prices", {"id": 504, "sku": None, "price": None,
                                    "purchased_price": None}),
    # asyncpg's int4 encoder: a float truncated, a boolean as 0 or 1.
    ("a float quantity is truncated", {"id": 505, "quantity": 2.9, "reserve": -1.9}),
    ("true for an id, false for a reserve", {"id": True, "quantity": 1, "reserve": False}),
    ("the edges of int4", {"id": 2 ** 31 - 1, "quantity": -2 ** 31, "reserve": 2 ** 31 - 1}),
    ("a float at the edge", {"id": 2147483647.9, "quantity": 0}),
    # The money: `Decimal(value)`, then the cent, half away from zero.
    ("a float price by its binary value", {"id": 506, "price": 2.675, "purchased_price": 0.125}),
    ("a text price as written", {"id": 507, "price": "2.675", "purchased_price": "-2.675"}),
    ("spaces around and underscores", {"id": 508, "price": " 1_000.5 ",
                                       "purchased_price": "\x0b7\x1c"}),
    ("underscores anywhere", {"id": 509, "price": "1__0", "purchased_price": "_1_"}),
    ("an exponent, and a point with nothing after", {"id": 510, "price": "1e3",
                                                     "purchased_price": "5."}),
    ("a sign and a point first", {"id": 511, "price": "+.5", "purchased_price": "-0"}),
    ("a negative float", {"id": 512, "price": -12.345}),
    ("true for a price", {"id": 513, "price": True, "purchased_price": False}),
    ("a tiny price is no cents", {"id": 514, "price": "1e-30", "purchased_price": 5e-324}),
    ("integer prices", {"id": 515, "price": 9999999999, "purchased_price": 0}),
    ("the largest cent", {"id": 516, "price": "9999999999.994", "purchased_price": 9999999999.99}),
    ("a zero whose exponent still fits", {"id": 517, "price": "0e9"}),
    ("places up to asyncpg's limit", {"id": 518, "price": "1e-16383"}),
    ("a long fraction", {"id": 519, "price": "0.004999999999999999999999999999999999",
                         "purchased_price": "12.34500000000000000000000000000000001"}),
    # Refused rows, by the column `stock_refusal` names first.
    ("no id", {"quantity": 1}),
    ("a null id", {"id": None}),
    ("a string id", {"id": "520"}),
    ("a list for an id", {"id": [520]}),
    ("an id past int4", {"id": 2 ** 31}),
    ("a float past int4", {"id": 1e10}),
    ("an id past u64", {"id": 10 ** 20}),
    ("a null quantity", {"id": 521, "quantity": None}),
    ("a string quantity", {"id": 522, "quantity": "1"}),
    ("a null reserve", {"id": 523, "reserve": None}),
    ("a reserve past int4", {"id": 524, "reserve": -2 ** 31 - 1}),
    ("a number for a sku", {"id": 525, "sku": 5}),
    ("a NUL in a sku", {"id": 526, "sku": "a\x00b"}),
    ("text that is no number", {"id": 527, "price": "abc"}),
    ("text with a space inside", {"id": 528, "price": "1 0"}),
    ("a point alone", {"id": 529, "price": "."}),
    ("an exponent with no digits", {"id": 530, "price": "1e"}),
    ("two signs", {"id": 531, "price": "+-1"}),
    ("a NaN with letters after", {"id": 532, "price": "nanx"}),
    ("a float price too large", {"id": 533, "price": 1e10}),
    ("an integer price too large", {"id": 534, "price": 10 ** 10}),
    ("a price that rounds too large", {"id": 535, "price": "9999999999.995"}),
    ("an infinite price", {"id": 536, "price": "-Infinity"}),
    ("an infinity spelled with an underscore", {"id": 537, "purchased_price": "in_f"}),
    ("a zero whose exponent does not fit", {"id": 538, "price": "0e10"}),
    ("a list of one for a price", {"id": 539, "price": [1]}),
    ("an object for a price", {"id": 540, "price": {}}),
    ("a good price, then a bad cost", {"id": 541, "price": 1, "purchased_price": "x"}),
    ("the id before the quantity", {"id": "x", "quantity": None}),
    ("a row that is text", "stock"),
    ("a row that is null", None),
    ("a row that is a number", 5),
    # The port refused the batch on each of these until К2 step 5a.
    ("NaN as text", {"id": 542, "price": "NaN"}),
    ("NaN spelled with underscores", {"id": 543, "purchased_price": "N_a_N"}),
    ("a list of three, read as a tuple", {"id": 544, "price": [0, [1, 2], -2]}),
    ("a NaN tuple", {"id": 547, "price": [1, [5], "n"]}),
    ("digits outside ASCII", {"id": 545, "price": "١٢"}),
    ("digits and spaces outside ASCII", {"id": 548, "purchased_price": "\u00a0１.５\u3000"}),
    ("places past asyncpg's limit", {"id": 546, "price": "1e-16384"}),
    ("a cost past asyncpg's limit", {"id": 549, "purchased_price": "0e-20000"}),
]

DEDUPE: List[Tuple[str, List[Any]]] = [
    ("one id twice: the later row, where it last stands",
     [{"id": 5, "quantity": 1}, {"id": 6}, {"id": 5, "quantity": 2}]),
    ("an int and a float that are equal are one id", [{"id": 5}, {"id": 5.0}, {"id": 5.5}]),
    ("true is 1 and false is 0", [{"id": True}, {"id": 1}, {"id": 0}, {"id": False}]),
    ("a string id is an id of its own", [{"id": "5"}, {"id": 5}]),
    ("ids no dict can hold come last, as given", [{"id": [7]}, {"id": 1}, {"id": {"a": 1}}]),
    ("rows with no id share one key", ["text", {"quantity": 1}, {"id": None}, 5, {"id": 2}]),
]

PLANS: List[Dict[str, Any]] = [
    {"label": "a new offer with stock is initial; with none, or below zero, nothing",
     "current": [], "products": [[1, 10]],
     "batch": [{"id": 1, "quantity": 3, "reserve": 1}, {"id": 2, "quantity": 0},
               {"id": 3, "reserve": 2}, {"id": 4, "quantity": -1}]},
    {"label": "in, out, a reserve change, and nothing when nothing moved",
     "current": [[1, 5, 0], [2, 5, 0], [3, 5, 0], [4, 5, 1]], "products": [[1, 10], [2, 20]],
     "batch": [{"id": 1, "quantity": 7}, {"id": 2, "quantity": 2},
               {"id": 3, "quantity": 5, "reserve": 2}, {"id": 4, "quantity": 5, "reserve": 1}]},
    {"label": "the raw values: 3.0 is 3, 2.5 moves 1.5 and is sent as 2, true is 1",
     "current": [[5, 3, 0], [6, 1, 0], [1, 0, 0]], "products": [[6, 60]],
     "batch": [{"id": 5.0, "quantity": 3.0}, {"id": 6, "quantity": 2.5},
               {"id": True, "quantity": True}]},
    {"label": "a fall below zero, and a stored level below zero",
     "current": [[11, -2, 0], [12, 1, 0]], "products": [],
     "batch": [{"id": 11, "quantity": 0}, {"id": 12, "quantity": -3.5}]},
    {"label": "one offer twice and a refused row plan one movement",
     "current": [[13, 1, 0]], "products": [],
     "batch": [{"id": 13, "quantity": 2}, {"id": "x"}, {"id": 13, "quantity": 4}]},
    {"label": "a change past int4 cannot be sent",
     "current": [[14, -2 ** 31, 0]], "products": [],
     "batch": [{"id": 14, "quantity": 2 ** 31 - 1}]},
]


def _as_json(value: Any) -> Any:
    """The value as both sides read it: through JSON."""
    return json.loads(json.dumps(value, ensure_ascii=False))


def _column(why: Optional[str]) -> Optional[str]:
    if why is None:
        return None
    return "row" if why.startswith("the row ") else why.split(" ", 1)[0]


def _cents(value: Any) -> Optional[str]:
    """What Postgres stores from what asyncpg is handed: `Decimal(value)`,
    rounded half away from zero to the cent; NaN as NaN, which NUMERIC stores
    without a sign or a payload."""
    if value is not None and Decimal(value).is_nan():
        return "NaN"
    if value is None:
        return None
    sent = Decimal(value)
    if not sent.is_finite():
        return str(sent)
    return str(sent.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


# asyncpg's binary NUMERIC encoder (`pgproto` `numeric_encode_binary`):
# `ValueError: cannot encode Decimal value into numeric: exponent is too
# small`, which asyncpg raises as `DataError` at the execute.
MAX_DSCALE = 0x3FFF


def _past_asyncpg(value: Any) -> bool:
    if value is None:
        return False
    exponent = Decimal(value).as_tuple().exponent
    return isinstance(exponent, int) and -exponent > MAX_DSCALE


def _judged(payload: Any) -> Dict[str, Any]:
    from core.pg_inventory_write import _as_int4, stock_refusal

    why = stock_refusal(payload)
    judged: Dict[str, Any] = {"refused": _column(why), "why": why}
    if why is None:
        judged["past_asyncpg"] = any(
            _past_asyncpg(payload.get(column)) for column in ("price", "purchased_price"))
        judged["sent"] = {
            "id": _as_int4(payload.get("id")),
            "sku": payload.get("sku"),
            "price": _cents(payload.get("price")),
            "purchased_price": _cents(payload.get("purchased_price")),
            "quantity": _as_int4(payload.get("quantity", 0)),
            "reserve": _as_int4(payload.get("reserve", 0)),
        }
    return judged


def _kept_places(batch: List[Any]) -> List[int]:
    """`_deduplicated`'s rows, as their places in the batch."""
    from core.pg_inventory_write import _deduplicated

    return [max(i for i, row in enumerate(batch) if row is kept)
            for kept in _deduplicated(batch)]


def _planned(case: Dict[str, Any]) -> Dict[str, Any]:
    """The movements as asyncpg sends them, after the batch's own rules."""
    from core.landing_rows import plan_stock_movements
    from core.pg_inventory_write import _as_int4, _deduplicated, _kept, _stock_id, stock_refusal

    kept = _kept(_deduplicated(_as_json(case["batch"])), stock_refusal, "stock", _stock_id)
    movements = plan_stock_movements(
        kept,
        current={i: (q, r) for i, q, r in case["current"]},
        product_map={i: p for i, p in case["products"]})
    sent: List[List[Any]] = []
    for movement in movements:
        row: List[Any] = []
        for value in movement:
            if value is None or isinstance(value, str):
                row.append(value)
                continue
            number = _as_int4(value)
            if not INT32[0] <= number <= INT32[1]:
                return {"error": "a movement asyncpg cannot send"}
            row.append(number)
        sent.append(row)
    return {"movements": sent}


def _transaction() -> List[str]:
    """Every statement `upsert_stocks` sends for one new offer with stock, in
    order, through a pool that records them; the latch is not taken, the
    claim is named."""
    from core import pg_inventory_write as chain

    sent: List[str] = []

    class _Transaction:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class _Conn:
        def transaction(self):
            return _Transaction()

        async def execute(self, sql, *args):
            sent.append(sql)
            return "SELECT 1"

        async def executemany(self, sql, args):
            sent.append(sql)

        async def fetch(self, sql, *args):
            sent.append(sql)
            return []

        async def fetchval(self, sql, *args):
            sent.append(sql)
            return datetime(2001, 1, 1, tzinfo=timezone.utc)

    class _Acquire:
        async def __aenter__(self):
            return _Conn()

        async def __aexit__(self, *exc):
            return False

    class _Pool:
        def acquire(self, timeout=None):
            return _Acquire()

    async def _claim(conn, tables, stamp):
        sent.append(CLAIM)

    with patch("core.pg.get_pool", new=AsyncMock(return_value=_Pool())), \
            patch("core.pg.require_revision", new=AsyncMock()), \
            patch.object(chain, "_latch", return_value="stamp"), \
            patch.object(chain.chain_latch, "claim", new=_claim):
        asyncio.run(chain.upsert_stocks([{"id": 1, "quantity": 3}]))
    return sent


def render() -> str:
    from core import pg_inventory_write as chain
    from core.landing_rows import (
        MOVEMENT_IN,
        MOVEMENT_INITIAL,
        MOVEMENT_OUT,
        MOVEMENT_RESERVE,
        STOCK_MOVEMENT_COLUMNS,
    )

    transaction = _transaction()

    def one(prefix: str) -> str:
        found = [sql for sql in transaction if sql.startswith(prefix)]
        assert len(found) == 1, (prefix, transaction)
        return found[0]

    def named(pattern: str, sql: str) -> str:
        match = re.search(pattern, sql)
        assert match, (pattern, sql)
        return match.group(1)

    levels = one("SELECT id, quantity, reserve FROM ")
    products = one("SELECT id, product_id FROM ")
    upsert = one("INSERT INTO bronze.offer_stocks ")
    floor = one("SELECT setval(")
    insert = one("INSERT INTO app.stock_movements ")
    contract = {
        "about": "Generated by tests/rust_k2_stocks_contract.py from the Python app; "
                 "regenerate with `python tests/rust_k2_stocks_contract.py`. Do not edit.",
        "tables": {
            "stocks": named(r"^INSERT INTO (\S+) ", upsert),
            "movements": named(r"^INSERT INTO (\S+) ", insert),
            "sequence": named(r"^SELECT setval\('([^']+)'", floor),
            "offers": named(r" FROM (\S+)$", products),
        },
        "stock_columns": named(r"^INSERT INTO \S+ \(([^)]*)\)", upsert).split(", "),
        "movement_columns": list(STOCK_MOVEMENT_COLUMNS) + ["recorded_at", "source"],
        "levels_sql": levels,
        "products_sql": products,
        "now_sql": one("SELECT now()"),
        "upsert_sql": upsert,
        "floor_sql": floor,
        "movements_sql": insert,
        "transaction": transaction,
        "chain_tables": list(chain.CHAIN_TABLES),
        "movement_source": chain.MOVEMENT_SOURCE,
        "movement_types": {"initial": MOVEMENT_INITIAL, "in": MOVEMENT_IN,
                           "out": MOVEMENT_OUT, "reserve": MOVEMENT_RESERVE},
        "money": list(chain._MONEY),
        "parse_cases": [
            {"label": label, "payload": _as_json(payload), "gap": GAP in rest,
             "python": _judged(_as_json(payload))}
            for label, payload, *rest in CASES],
        "dedupe_cases": [
            {"label": label, "batch": _as_json(batch), "kept": _kept_places(_as_json(batch))}
            for label, batch in DEDUPE],
        "plan_cases": [
            {**case, "batch": _as_json(case["batch"]), "python": _planned(case)}
            for case in PLANS],
    }
    return json.dumps(contract, ensure_ascii=False, indent=1) + "\n"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
