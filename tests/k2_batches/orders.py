"""The К2 harness's batches of the orders: the payloads, the tables they are
written over, the door they go through and the readers of what came of them.

The orders with their lines and expenses, each batch with the flags of the
step it stands for: the minute's, a repair's forced write, the 05:15 refresh's.
Run by `tests/integration/test_rust_k2_live.py`, against what Python's writer did
with each (`tests/helpers/k2_golden.py`).
"""
from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from typing import Any, Dict, List, Tuple


LIVE, LIVE_LINES = "bronze.orders", "bronze.order_products"
LIVE_EXPENSES = "bronze.expenses"
ANSWER = "orders"
COLUMNS = ("id, source_id, status_id, status_group_id, grand_total, ordered_at, created_at, "
           "updated_at, buyer_id, manager_id, manager_comment, promocode, products_total, "
           "total_discount, discount_amount, discount_percent, discount_data")
LINE_COLUMNS = ("id, order_id, product_id, name, quantity, price_sold, price, total_discount, "
                "discount_percent, discount_amount, loyalty_discount, individual_discount")
EXPENSE_COLUMNS = ("id, order_id, expense_type_id, amount, description, status, payment_date, "
                   "created_at")


SEEDED_AT = "2001-01-01 00:00:00+00"


def _at(text: str) -> datetime:
    return datetime.fromisoformat(text)


# The tables as an earlier sync left them, in both stores.
SEEDED = [
    (1, 4, 1, 4, Decimal("100.00"), _at("2026-01-01T09:00:00+00:00"),
     _at("2026-01-01T08:00:00+00:00"), _at("2026-01-01T10:00:00+00:00"), 501, 4,
     "UTM: kept", None, None, None, None, None, None),
    (2, 1, 1, None, Decimal("50.00"), _at("2026-01-02T09:00:00+00:00"), None, None,
     None, None, None, "OLD", None, None, None, None, None),
    (3, 2, 1, 4, Decimal("70.00"), _at("2026-01-03T09:00:00+00:00"), None,
     _at("2026-01-05T00:00:00+00:00"), 503, None, None, None, None, None, None, None, None),
    (900, 4, 19, 6, Decimal("10.00"), _at("2025-01-01T09:00:00+00:00"), None,
     _at("2025-01-01T10:00:00+00:00"), None, None, "kept, no longer served", None,
     None, None, None, None, None),
]
SEEDED_LINES = [
    (1000, 1, 77, "Old A", 1, Decimal("60.00")) + (None,) * 6,
    (1001, 1, 78, "Old B", 1, Decimal("40.00")) + (None,) * 6,
    (2000, 2, None, "Old C", 1, Decimal("50.00")) + (None,) * 6,
    (900000, 900, 1, "Kept", 1, Decimal("10.00")) + (None,) * 6,
]
SEEDED_EXPENSES = [
    (9001, 1, 1, Decimal("70.00"), "Доставка", "paid", _at("2026-01-01T12:00:00+00:00"),
     _at("2026-01-01T11:00:00+00:00")),
    (9002, 1, 2, Decimal("15.50"), None, None, None, None),
    (9003, 2, 1, Decimal("40.00"), "Комісія", None, None, None),
    (9004, 2, 3, Decimal("5.00"), None, None, None, None),
    (9900, 900, 1, Decimal("10.00"), "kept, no longer served", None, None, None),
]


def _text(payloads: Any) -> str:
    return json.dumps(payloads, ensure_ascii=False)


def _line(n: int, **changes: Any) -> Dict[str, Any]:
    line = {"name": f"Товар {n}", "quantity": 1 + n % 3, "price_sold": 100 + n * 12.5,
            "offer": {"product_id": n, "sku": f"SKU-{n}"}}
    line.update(changes)
    return line


def _cost(eid: Any, amount: Any = 1, **fields: Any) -> Dict[str, Any]:
    cost = {"id": eid, "amount": amount}
    cost.update(fields)
    return cost


# Order 1's two expenses as KeyCRM lists them, in their state.
STORED_9001 = _cost(9001, 70, expense_type_id=1, description="Доставка", status="paid",
                    payment_date="2026-01-01T15:00:00+03:00", created_at="2026-01-01T11:00:00Z")
STORED_9002 = _cost(9002, 15.5, expense_type_id=2)


def _order(oid: Any, **changes: Any) -> Dict[str, Any]:
    order = {"id": oid, "source_id": 4, "status_id": 1, "status_group_id": 4,
             "grand_total": 100.5, "ordered_at": "2026-02-01T10:00:00+04:00",
             "created_at": "2026-02-01 09:00:00+04:00", "updated_at": "2026-02-01T11:00:00Z",
             "buyer": {"id": 500, "full_name": "Покупець"}, "manager": {"id": 4},
             "products": [_line(1)]}
    order.update(changes)
    return order


def _shop() -> List[Dict[str, Any]]:
    """Production's shapes: offsets of +04:00 and Z, fractions of a second,
    a discount on some, no manager or buyer on some, up to three lines."""
    orders = []
    for i in range(10, 50):
        order = _order(
            i, source_id=(1, 2, 4, 7)[i % 4], status_id=1 + i % 20,
            status_group_id=None if i % 9 == 0 else 1 + i % 6,
            grand_total=(i * 37.5) if i % 2 else i * 100,
            ordered_at=f"2026-02-{1 + i % 27:02d}T{i % 24:02d}:{i % 60:02d}:00+04:00",
            updated_at=f"2026-02-{1 + i % 27:02d}T{i % 24:02d}:30:00.{i:06d}Z",
            buyer={"id": 500 + i, "full_name": "Покупець"},
            products=[_line(i * 10 + n) for n in range(i % 4)])
        if i % 5 == 0:
            order.update(products_total=i * 110, total_discount=i * 10, discount_percent=9.0909,
                         discount_data={"loyalty": {"percent": 5, "amount": i * 1.5}},
                         promocode=f"PROMO{i}")
        if i % 7 == 0:
            order.update(manager=None, buyer=None, manager_comment=f"UTM: utm_source=s{i}")
        orders.append(order)
    return orders


WRITES, GAP, RAISES = "writes", "gap", "raises"
# What the worker refused until К2 step 5a, written as Python writes it.
READ_AS_PYTHON: List[Tuple[str, str]] = [
    ("a timestamp without an offset",
     _text([_order(70), _order(71, updated_at="2026-02-01T11:00:00")])),
    ("an ordered_at and an updated_at without an offset, on a stored order",
     _text([_order(1, ordered_at="2026-01-02T10:00:00",
                   updated_at="2026-01-02T10:00:00")])),
    ("-0 as an id", '[{"id": -0, "source_id": 4, "status_id": 1, '
     '"ordered_at": "2026-02-01T10:00:00Z"}]'),
    ("a quantity with an underscore", _text([_order(72, products=[_line(1, quantity="1_0")])])),
    ("a quantity in digits outside ASCII",
     _text([_order(78, products=[_line(1, quantity="\u0662")])])),
    ("a grand total in digits outside ASCII", _text([_order(75), _order(76, grand_total="١٢")])),
    ("a discount written outside ASCII", _text([_order(77, products_total="\xa012")])),
    ("discount_data holding -0.0", _text([_order(79, discount_data={"a": -0.0})])),
    ("-0 as an expense id",
     '[{"id": 91, "source_id": 4, "status_id": 1, "ordered_at": "2026-02-01T10:00:00Z", '
     '"expenses": [{"id": -0, "amount": 1}]}]'),
    ("an expense timestamp without an offset",
     _text([_order(92, expenses=[_cost(9801, payment_date="2026-02-01T10:00:00",
                                       created_at=20260201)])])),
    ("an amount in digits outside ASCII",
     _text([_order(93, expenses=[_cost(9802, "١٢"), _cost(9805, "\u3000１_２.５\xa0")])])),
    ("a listed expense id with an underscore", _text([_order(94, expenses=[_cost("9_803")])])),
    ("an amount past asyncpg's places costs its order alone",
     _text([_order(97, expenses=[_cost(9806)]),
            _order(98, expenses=[_cost(9804, "1e-20000")]),
            _order(99, expenses=[_cost(9807, "1e-16383")])])),
]
PLAIN, FORCED, REFRESH = (), ("--force-update",), ("--force-update", "--skip-products")
BATCHES: List[Tuple[str, str, Tuple[str, ...], str]] = [
    ("the production shape", _text(_shop()), PLAIN, WRITES),
    ("the production shape, forced", _text(_shop()), FORCED, WRITES),
    ("a newer payload moves the header and replaces the lines, the comment kept",
     _text([_order(1, updated_at="2026-01-02T00:00:00Z", products=[_line(5)])]), PLAIN, WRITES),
    ("an older or equal payload is skipped",
     _text([_order(3, updated_at="2026-01-04T00:00:00Z"),
            _order(1, updated_at="2026-01-01T10:00:00+00:00")]), PLAIN, WRITES),
    ("forced, an equal payload is written and an older one is not",
     _text([_order(3, updated_at="2026-01-04T00:00:00Z"),
            _order(1, updated_at="2026-01-01T14:00:00+04:00")]), FORCED, WRITES),
    ("no updated_at never rewrites a stored one, and does write a NULL one",
     _text([_order(1, updated_at=None), _order(2, updated_at=None)]), PLAIN, WRITES),
    ("the 05:15 refresh: headers only, an unknown id deferred",
     _text([_order(1, updated_at="2026-01-02T00:00:00Z", status_id=19, products=[]),
            _order(50)]), REFRESH, WRITES),
    ("the refresh leaves the lines a payload would have replaced",
     _text([_order(2, products=[_line(1), _line(2)])]), REFRESH, WRITES),
    ("one id twice: the last copy, where the first stood, with every copy's lines",
     _text([_order(7, products=[_line(1), _line(2)]), _order(8),
            _order(7, grand_total=5, products=[_line(3)])]), PLAIN, WRITES),
    ("a refused order and its copies, a bad line, and the rest written",
     _text([_order(7), _order(7, products=None), _order(8),
            _order(9, products=[_line(1, name=None)]), _order(10, source_id="4")]),
     PLAIN, WRITES),
    ("an expense list nobody can walk refuses its order",
     _text([_order(11, expenses=[{"id": 1, "amount": 5}, "x"]), _order(12, expenses="x"),
            _order(13, expenses={})]), PLAIN, WRITES),
    ("dropped without ordered_at, and payloads that are not orders",
     _text([_order(14, ordered_at=None), _order(15, ordered_at="soon"), "order", None,
            [1], _order(16)]), PLAIN, WRITES),
    ("no id is order 0, and ids that are no integer",
     _text([{"ordered_at": "2026-02-01T10:00:00Z"}, _order("abc", products=[]),
            _order(1.5, products=[])]), PLAIN, WRITES),
    ("an id past u64 is refused on both sides", '[{"id": 100000000000000000000, '
     '"source_id": 4, "status_id": 1, "ordered_at": "2026-02-01T10:00:00Z", '
     '"products": [{"name": "x"}]}]', PLAIN, WRITES),
    ("money: the shortest text, half away from zero",
     _text([_order(20, grand_total=2.675, products=[_line(1, price_sold=0.125),
                                                    _line(2, price_sold=-0.125)]),
            _order(21, grand_total="3676.50", products=[_line(3, price_sold="12")]),
            _order(22, grand_total=9999999999.99), _order(23, grand_total=True),
            _order(24, grand_total=1e10), _order(25, grand_total="nan")]), PLAIN, WRITES),
    ("discounts, as text, past their column and not finite",
     _text([_order(30, products_total="4085.00", total_discount=" 409.005 ",
                   discount_amount=1e10, discount_percent="Infinity",
                   discount_data={"b": [1, 2.0, "щ\n"], "a\u0000": None, "c": 1e16},
                   products=[_line(1, price="1.005", total_discount=0.00005,
                                   loyalty_discount="x", individual_discount=-0.001)]),
            _order(31, discount_data=[], promocode="")]), PLAIN, WRITES),
    ("timestamps: offsets, fractions, basic forms and ones nobody reads",
     _text([_order(40, ordered_at="2026-02-01T10:00:00.123456789+05:30",
                   created_at="20260201T100000Z", updated_at="2026-W05-7 23:59:59-00:00:01.5"),
            _order(41, created_at="2026-02-30T00:00:00Z", updated_at="2026-02-01T24:00+04:00"),
            _order(42, ordered_at="2026-02-01TZ")]), PLAIN, WRITES),
    ("an instant past year 9999 is written order by order",
     _text([_order(43), _order(44, ordered_at="9999-12-31T23:00:00-02:00"), _order(45)]),
     PLAIN, WRITES),
    ("the status object, the group's int() and the defaults",
     _text([_order(46, status_id=None, status_group_id=None,
                   status={"id": 5, "status_group_id": "2"}),
            _order(47, status_id="", status_group_id=6.9, buyer={"name": "no id"},
                   manager={"name": "no id"}, products=[{}])]), PLAIN, WRITES),
    ("underscores and spaces outside ASCII, as float() and Decimal() read them",
     _text([_order(80, grand_total="1_000.5", products_total="_4_085_",
                   total_discount="1__0", discount_amount="N_a_N",
                   discount_percent=" 1_0.5_e-1 ",
                   products=[_line(1, price_sold="1_2.5", price="_1_0.0_5")]),
            _order(81, grand_total="\xa0250\u3000"),
            _order(82, grand_total="1__0")]), PLAIN, WRITES),
    ("floats on a tie in discount_data, as repr writes them",
     _text([_order(83, discount_data={"a": 27595006953357.3125,
                                      "b": [1767992716437333.25, -152485417165623.625]})]),
     PLAIN, WRITES),
    ("expenses: the new written, those in their state left, their cents compared",
     _text([_order(1, updated_at="2026-01-02T00:00:00Z",
                   expenses=[dict(STORED_9001, amount=70.004), STORED_9002,
                             _cost(9101, "120.00", expense_type_id=4, description="Пакування",
                                   status="new", payment_date="2026-02-01 10:00:00+04:00")]),
            _order(61, expenses=[_cost(9102, 0.5), {"id": 9103}])]), PLAIN, WRITES),
    ("expenses KeyCRM no longer lists are deleted, all for an empty list, none without the key",
     _text([_order(1, expenses=[STORED_9001]), _order(2, expenses=[]), _order(3)]),
     PLAIN, WRITES),
    ("an expense any payload lists is never deleted: one moved is rewritten under its order",
     _text([_order(1, expenses=[]), _order(2, expenses=[STORED_9002])]), PLAIN, WRITES),
    ("a refused header writes its expenses and deletes none, an undated payload does both",
     _text([_order(1, grand_total=1e10, expenses=[_cost(9105, 3)]),
            _order(2, ordered_at=None, expenses=[_cost(9003, 41)]),
            _order(3, products=None, expenses=[_cost(9106)])]), PLAIN, WRITES),
    ("expenses Postgres would refuse are skipped, the rest written",
     _text([_order(62, expenses=[
         {"amount": 1}, _cost(None), _cost("9201"), _cost(9202.5), _cost(9203, None),
         _cost(9204, True), _cost(9205, "abc"), _cost(9206, 1e10), _cost(9207, "9999999999.995"),
         _cost(9208, description=5), _cost(9209, status="a\x00b"),
         _cost(9210, expense_type_id=2 ** 31), _cost(2 ** 31), _cost(9211, [1, 2, 3]),
         _cost(9212, "NaN"), _cost(9213, expense_type_id="1"),
         _cost(9214, 9999999999.99, description="the largest")])]), PLAIN, WRITES),
    ("one expense per id, the last given: 5 and 5.0 are one key, and so are true and 1",
     _text([_order(63, expenses=[_cost(9301), _cost(9302, 2), _cost(9301.0, 3)]),
            _order(64, expenses=[_cost(9302, 4), _cost(9303, 5), _cost(True, 6), _cost(1, 7)])]),
     PLAIN, WRITES),
    ("an expense's money: its binary value, half away from zero",
     _text([_order(65, expenses=[_cost(9401, 2.675), _cost(9402, "2.675"), _cost(9403, 0.125),
                                 _cost(9404, -0.125), _cost(9405, " 1_0 "), _cost(9406, "1e-50"),
                                 _cost(9407, 1.005), _cost(9408, -0.0)])]), PLAIN, WRITES),
    ("expense timestamps: offsets, numbers and what nobody reads",
     _text([_order(66, expenses=[
         _cost(9501, payment_date="2026-02-01T10:00:00.123456789+05:30",
               created_at="20260201T100000Z"),
         _cost(9502, payment_date="soon", created_at=True),
         _cost(9503, payment_date=[1], created_at={"a": 1}),
         _cost(9504, payment_date=2026.5, created_at=""),
         _cost(9505, payment_date="2026-02-30T00:00:00Z", created_at=False)])]), PLAIN, WRITES),
    ("an expense instant past year 9999 is written order by order; one under no order is left",
     _text([_order(67, expenses=[_cost(9601)]),
            _order(68, expenses=[_cost(9602, payment_date="9999-12-31T23:00:00-02:00")]),
            _order(69, expenses=[_cost(9603)]),
            _order(70, ordered_at=None,
                   expenses=[_cost(9604, created_at="0001-01-01T00:00:00+01:00")])]),
     PLAIN, WRITES),
    ("the 05:15 refresh writes expenses, an order it defers included",
     _text([_order(1, updated_at="2026-01-02T00:00:00Z", status_id=19, products=[],
                   expenses=[dict(STORED_9001, amount=71)]),
            _order(50, expenses=[_cost(9701)])]), REFRESH, WRITES),
    ("orders and expenses in their state write nothing",
     _text([_order(1, updated_at="2026-01-01T10:00:00+00:00",
                   expenses=[STORED_9001, STORED_9002])]), PLAIN, WRITES),
    ("an empty batch writes nothing, the clocks included", "[]", PLAIN, WRITES),
    ("a batch of refusals writes nothing", _text([_order(60, source_id=None)]), PLAIN, WRITES),
    *[(f"reads as Python: {label}", text, PLAIN, WRITES) for label, text in READ_AS_PYTHON],
    ("gap: discount_data past 2^63", _text([_order(73, discount_data={"a": 2 ** 64})]),
     PLAIN, GAP),
    ("gap: discount_data with two keys that are one, beside an order to write",
     _text([_order(84, discount_data={"a": 1, "a\x00": 2}), _order(85)]), PLAIN, GAP),
    ("gap: NaN where nothing reads it",
     '[{"id": 74, "source_id": 4, "status_id": 1, "ordered_at": "2026-02-01T10:00:00Z", '
     '"extra": NaN}]', PLAIN, GAP),
    ("gap: a listing under an order id past int4, beside an order to write",
     _text([_order(95), _order(2 ** 31, ordered_at=None, expenses=[])]), PLAIN, GAP),
    ("raises: an expense id that is a list", _text([_order(96, expenses=[_cost([1])])]),
     PLAIN, RAISES),
    ("raises: a listing under an order id past int4, and nothing else to write",
     _text([_order(2 ** 31, ordered_at=None, expenses=[])]), PLAIN, RAISES),
    ("an order in its state whose expenses moved: one changed, one new, one dropped, no header",
     _text([_order(1, updated_at="2026-01-01T10:00:00+00:00",
                   expenses=[dict(STORED_9001, amount=71), _cost(9107, 4)])]), PLAIN, WRITES),
    ("headers that moved leave the expenses in their state alone, and their stamp; null lists none",
     _text([_order(1, updated_at="2026-01-02T00:00:00Z", expenses=[STORED_9001, STORED_9002]),
            _order(2, expenses=None)]), PLAIN, WRITES),
    ("an expense that moved in one column alone is written, whichever the column",
     _text([_order(1, expenses=[dict(STORED_9001, status="new"),
                                dict(STORED_9002, expense_type_id=4)]),
            _order(2, expenses=[_cost(9003, 40, expense_type_id=1, description="Інше"),
                                _cost(9004, 5, expense_type_id=3,
                                      payment_date="2026-02-01T10:00:00Z")]),
            _order(900, expenses=[_cost(9900, 10, expense_type_id=1,
                                        description="kept, no longer served",
                                        created_at="2026-02-01T10:00:00Z")])]), PLAIN, WRITES),
]


async def _clean(pool) -> None:
    from core.pg_orders_write import CHAIN_TABLES

    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM app.order_versions")
        for table in (LIVE_LINES, LIVE, LIVE_EXPENSES):
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute(
            "DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
            [LIVE, LIVE_LINES, LIVE_EXPENSES])
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])",
            [f"owner:{table}" for table in CHAIN_TABLES])


async def _seed(pool) -> None:
    await _clean(pool)
    async with pool.acquire() as conn:
        await conn.executemany(
            f"INSERT INTO {LIVE} ({COLUMNS}, mirrored_at) VALUES "
            f"({', '.join(f'${i}' for i in range(1, 18))}, TIMESTAMPTZ '{SEEDED_AT}')",
            SEEDED)
        await conn.executemany(
            f"INSERT INTO {LIVE_LINES} ({LINE_COLUMNS}, mirrored_at) VALUES "
            f"({', '.join(f'${i}' for i in range(1, 13))}, TIMESTAMPTZ '{SEEDED_AT}')",
            SEEDED_LINES)
        await conn.executemany(
            f"INSERT INTO {LIVE_EXPENSES} ({EXPENSE_COLUMNS}, mirrored_at) VALUES "
            f"({', '.join(f'${i}' for i in range(1, 9))}, TIMESTAMPTZ '{SEEDED_AT}')",
            SEEDED_EXPENSES)


async def _rows(pool, table: str, columns: str) -> List[Tuple[Any, ...]]:
    # `discount_data` as Postgres prints it: one text per value.
    columns = columns.replace("discount_data", "discount_data::text")
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(f"SELECT {columns} FROM {table} ORDER BY id")]


async def _tables(pool, headers: str, lines: str, costs: str) -> Tuple[List[Any], ...]:
    return (await _rows(pool, headers, COLUMNS), await _rows(pool, lines, LINE_COLUMNS),
            await _rows(pool, costs, EXPENSE_COLUMNS))


async def _touched(pool, table: str) -> Tuple[List[int], int]:
    async with pool.acquire() as conn:
        ids = [r[0] for r in await conn.fetch(
            f"SELECT id FROM {table} WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}' ORDER BY id")]
        stamps = await conn.fetchval(
            f"SELECT count(DISTINCT mirrored_at) FROM {table} "
            f"WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}'")
    return ids, stamps
