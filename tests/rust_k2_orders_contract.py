"""The contract the Rust order load (rust/crates/ks-worker) is held to.

The plan's К2 (revision 4): chain 3's order headers, their line items and
their expenses ported to Rust and written beside `bronze.orders`,
`bronze.order_products` and `bronze.expenses` before they ever write them. What the load does that
is a text or a rule is exported here, from the Python modules that own it,
into `rust/contract/orders.json`:

* the tables, their columns, the line id's stride, the discount columns'
  NUMERICs and the money's, the name of a line without one;
* every statement `core.pg_orders_write.upsert_orders_with_expenses` sends,
  in order, for the minute sync and for the 05:15 refresh: the decider's
  read, the header upsert, the lines' delete and insert and the two
  watermarks, which the port sends into its shadows, and the rest, which it
  leaves to the switch; and, for a batch whose expenses moved, the
  expenses' read, delete, upsert and watermark, with the capture of what
  was deleted, which it leaves to the switch too;
* what the live write (К2 step 4, `landing/orders/live.rs`) sends where the
  shadow leaves a step to the switch, in Python's words: the statement
  timeout, the tables whose owner rows the claim writes and the live write
  checks, the archive's capture and the label of a header that moved, and
  the capture of the deleted expenses with its state row and its timeout;
* what `core.landing_rows.landed_orders` makes of every payload below, and
  why `order_refusal` and `product_refusal` refuse it, word for word: the
  live write answers an order refused in those words (К2 step 5); what
  `expense_row` makes of every expense below, the column `expense_refusal`
  refuses it on and the cents it is compared in; `_keycrm_datetime`'s and
  `listed_expense_ids`' answers;
* CPython's own answers for the builtins the parse calls: `datetime.fromisoformat`,
  `int()`, `float()`, `core.landing_rows._discount` and `discount_data_json`.

`rust/crates/ks-worker/tests/k2_orders_contract.rs` holds the Rust side to
the file, and `tests/unit/test_rust_k2_orders_contract.py` holds the file to
the app. The batch's rules and the write are the harness's to prove against
a real Postgres (`tests/integration/test_rust_k2_orders.py`).

Every payload is synthetic: the repository is public.

Regenerate (in the Python image CI uses, Python 3.14):

    python tests/rust_k2_orders_contract.py
"""
from __future__ import annotations

import asyncio
import json
import pathlib
import re
import sys
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "orders.json"

# What the write does that is not a statement, named in its place.
CLAIM = "<chain_latch.claim>"
CAPTURE = "<analytics_captures.capture_in_transaction app.expense_deletions>"

# A KeyCRM order as the list serves it, with every field the parse reads.
ORDER: Dict[str, Any] = {
    "id": 1001, "source_id": 4, "status_id": 12, "status_group_id": 4,
    "grand_total": 3676.0,
    "ordered_at": "2026-01-02T10:00:00+04:00",
    "created_at": "2026-01-02 09:58:00+04:00",
    "updated_at": "2026-01-02T11:00:00.000000Z",
    "buyer": {"id": 501, "full_name": "Тестовий Покупець", "phone": ["+380000000001"],
              "email": [], "created_at": "2025-12-01T10:00:00+04:00",
              "shipping": [{"city": "Київ"}], "loyalty": []},
    "manager": {"id": 4, "name": "Менеджер"},
    "manager_comment": "UTM: utm_source=example",
    "promocode": "TEST10",
    "products_total": 4085, "total_discount": 409, "discount_amount": None,
    "discount_percent": 10, "discount_data": {"loyalty": {"percent": 5}},
    "products": [
        {"name": "Крем", "quantity": 2, "price_sold": 1500.5, "price": 1667.25,
         "total_discount": 166.75, "discount_percent": 10, "discount_amount": None,
         "offer": {"product_id": 77, "sku": "SKU-77"}},
        {"name": "Тонер", "quantity": 1, "price_sold": 675, "offer": None},
    ],
    "expenses": [{"id": 9001, "amount": 70, "expense_type_id": 1}],
}

_DROP = object()


def _with(**changes: Any) -> Dict[str, Any]:
    payload = json.loads(json.dumps(ORDER))
    for key, value in changes.items():
        if value is _DROP:
            payload.pop(key, None)
        else:
            payload[key] = value
    return payload


LINE = {"name": "x", "quantity": 1, "price_sold": 1}

# `(label, payload, with_products, gap)`: every shape the parse and the
# judgement distinguish. A gap is a payload the port refuses as a batch
# because it does not read it the way CPython does (the module's docs).
CASES: List[Tuple[str, Any, bool, bool]] = [
    ("an order as the list serves it", ORDER, True, False),
    ("the same, headers only", ORDER, False, False),
    ("the smallest order", {"ordered_at": "2026-01-02T10:00:00Z"}, True, False),
    ("no ordered_at is dropped", _with(ordered_at=_DROP), True, False),
    ("an empty ordered_at is dropped", _with(ordered_at=""), True, False),
    ("an ordered_at nobody reads is dropped", _with(ordered_at="yesterday"), True, False),
    ("a number for ordered_at raises", _with(ordered_at=20260102), True, False),
    ("a list for created_at raises", _with(created_at=["2026"]), True, False),
    ("false for updated_at is none", _with(updated_at=False), True, False),
    ("an updated_at nobody reads is none", _with(updated_at="2026-13-01T00:00:00Z"), True, False),
    ("a Z in the middle", _with(ordered_at="2026-01-02TZ10:00"), True, False),
    # The status.
    ("the status object's id and group",
     _with(status_id=_DROP, status_group_id=_DROP, status={"id": 5, "status_group_id": 2}),
     True, False),
    ("a status that is text raises", _with(status_id=_DROP, status="new"), True, False),
    ("a status that is text, with both keys given", _with(status="new"), True, False),
    ("a zero status is zero", _with(status_id=0), True, False),
    ("an empty status is zero", _with(status_id="", status_group_id=None), True, False),
    ("a float status is refused", _with(status_id=5.0), True, False),
    ("true for a status is refused", _with(status_id=True), True, False),
    ("a group as text", _with(status_group_id="6"), True, False),
    ("a group as a float is cut", _with(status_group_id=6.9), True, False),
    ("a group as true is 1", _with(status_group_id=True), True, False),
    ("a group as a list raises", _with(status_group_id=[6]), True, False),
    ("a group as text that is no integer raises", _with(status_group_id="6.0"), True, False),
    ("a group past int4", _with(status_group_id=2 ** 31), True, False),
    # The id and the source.
    ("no id is 0", _with(id=_DROP), True, False),
    ("a text id with lines raises", _with(id="1001"), True, False),
    ("a text id without lines is refused", _with(id="1001", products=[]), True, False),
    ("a float id is refused", _with(id=1001.0), True, False),
    ("true for an id is refused", _with(id=True), True, False),
    ("a null id with lines raises", _with(id=None), True, False),
    ("an id past int4", _with(id=2 ** 31), True, False),
    # An id past u64 is refused on both sides, but serde_json reads it as a
    # float, so its line ids are floats there: named in the module's docs,
    # pinned by the harness. Its header is worded as Python's int.
    ("an id past u64, headers only", _with(id=2 ** 64 + 5), False, False),
    ("an id under i64, headers only", _with(id=-2 ** 63 - 1), False, False),
    ("a null source is refused", _with(source_id=None), True, False),
    ("no source is 0", _with(source_id=_DROP), True, False),
    ("a text source is refused", _with(source_id="4"), True, False),
    # The money.
    ("no grand total is 0", _with(grand_total=_DROP), True, False),
    ("a grand total as text", _with(grand_total="3676.50"), True, False),
    ("a grand total as text with spaces", _with(grand_total=" 12.5\n"), True, False),
    ("a grand total as an integer", _with(grand_total=3676), True, False),
    ("true for a grand total is 1", _with(grand_total=True), True, False),
    ("a null grand total raises", _with(grand_total=None), True, False),
    ("a grand total that is no number raises", _with(grand_total="12,50"), True, False),
    ("a grand total of nan is refused", _with(grand_total="nan"), True, False),
    ("a grand total of -inf is refused", _with(grand_total="-Infinity"), True, False),
    ("a grand total past the column", _with(grand_total=1e10), True, False),
    ("a grand total that rounds past the column", _with(grand_total=9999999999.995), True, False),
    ("the largest grand total", _with(grand_total=9999999999.99), True, False),
    ("a grand total with a half cent", _with(grand_total=2.675), True, False),
    ("a grand total with underscores", _with(grand_total="1_000"), True, False),
    ("a grand total with spaces outside ASCII", _with(grand_total="\xa01_000.5\u3000"),
     True, False),
    ("a grand total in other digits", _with(grand_total="١٢"), True, False),
    # The buyer and the manager.
    ("no buyer", _with(buyer=None), True, False),
    ("an empty buyer", _with(buyer={}), True, False),
    ("a buyer without an id is 0", _with(buyer={"full_name": "x"}), True, False),
    ("a buyer that is text raises", _with(buyer="Покупець"), True, False),
    ("a buyer's created_at as a number raises", _with(buyer={"id": 1, "created_at": 5}), True, False),
    ("a buyer's created_at nobody reads", _with(buyer={"id": 1, "created_at": "soon"}), True, False),
    ("a buyer's phone as text", _with(buyer={"id": 1, "phone": "+380"}), True, False),
    ("a buyer's phone as a number raises", _with(buyer={"id": 1, "phone": 380}), True, False),
    ("a buyer's email as an object raises", _with(buyer={"id": 1, "email": {"a": 1}}), True, False),
    ("a buyer's empty phone object", _with(buyer={"id": 1, "phone": {}}), True, False),
    ("a buyer's address that is text raises", _with(buyer={"id": 1, "shipping": ["Київ"]}), True, False),
    ("a buyer's loyalty discount as text", _with(buyer={"id": 1, "loyalty": [{"discount": "5"}]}), True, False),
    ("a buyer's loyalty discount nobody reads raises",
     _with(buyer={"id": 1, "loyalty": [{"discount": "5%"}]}), True, False),
    ("a buyer's loyalty that is a number raises", _with(buyer={"id": 1, "loyalty": [5]}), True, False),
    ("a buyer's id as text is refused", _with(buyer={"id": "501"}), True, False),
    ("a buyer's id past int4", _with(buyer={"id": 2 ** 31}), True, False),
    ("no manager", _with(manager=None), True, False),
    ("a manager without an id is 0", _with(manager={"name": "x"}), True, False),
    ("a manager that is a number raises", _with(manager=4), True, False),
    ("a manager's id as a float is refused", _with(manager={"id": 4.0}), True, False),
    # The text.
    ("a comment that is a number is refused", _with(manager_comment=5), True, False),
    ("a comment with NUL is refused", _with(manager_comment="a\x00b"), True, False),
    ("an empty promocode is none", _with(promocode=""), True, False),
    ("a promocode that is a number is refused", _with(promocode=10), True, False),
    ("a promocode that is a list is refused", _with(promocode=["A"]), True, False),
    ("a comment that is a float is refused", _with(manager_comment=1.5), True, False),
    ("a comment that is an object is refused", _with(manager_comment={"a": 1}), True, False),
    ("a source that is a list is refused", _with(source_id=[4]), True, False),
    ("a source that is an object is refused", _with(source_id={"id": 4}), True, False),
    ("a manager's id as true is refused", _with(manager={"id": True}), True, False),
    ("a promocode that is false is none", _with(promocode=False), True, False),
    # The discounts.
    ("discounts as text", _with(products_total="4085.00", total_discount=" 409 ",
                                discount_amount="0", discount_percent="10.12345"), True, False),
    ("discounts that do not fit are none", _with(products_total=1e10, discount_percent="abc",
                                                 total_discount=True, discount_amount=[1]), True, False),
    ("discounts that are not finite are none", _with(products_total="Infinity",
                                                     total_discount="NaN"), True, False),
    ("a discount with an underscore", _with(products_total="4_085"), True, False),
    ("discounts with underscores anywhere",
     _with(products_total="_4_085_", total_discount="1__0", discount_amount="N_a_N",
           discount_percent=" 1_0.5_e-1 "), True, False),
    ("a discount written outside ASCII", _with(products_total="\xa012"), True, False),
    ("discount data with floats on a tie",
     _with(discount_data={"a": 27595006953357.3125, "b": [1767992716437333.25]}), True, False),
    ("discount data that is empty", _with(discount_data=[]), True, False),
    ("discount data that is text", _with(discount_data="loyalty"), True, False),
    ("discount data with NUL", _with(discount_data={"a\x00": "b\x00c"}), True, False),
    # The lines.
    ("no lines", _with(products=[]), True, False),
    ("no lines key", _with(products=_DROP), True, False),
    ("null lines raise", _with(products=None), True, False),
    ("lines that are an object raise", _with(products={"a": 1}), True, False),
    ("lines that are an empty object", _with(products={}), True, False),
    ("lines that are text raise", _with(products="x"), True, False),
    ("lines that are empty text", _with(products=""), True, False),
    ("lines that are zero raise", _with(products=0), True, False),
    ("a line that is text raises", _with(products=["x"]), True, False),
    ("a line without anything", _with(products=[{}]), True, False),
    ("a line with a null name is refused", _with(products=[dict(LINE, name=None)]), True, False),
    ("a line with a number for a name is refused", _with(products=[dict(LINE, name=5)]), True, False),
    ("a quantity as text", _with(products=[dict(LINE, quantity="3")]), True, False),
    ("a quantity as a float is cut", _with(products=[dict(LINE, quantity=2.7)]), True, False),
    ("a null quantity raises", _with(products=[dict(LINE, quantity=None)]), True, False),
    ("a quantity past int4 is refused", _with(products=[dict(LINE, quantity=2 ** 31)]), True, False),
    ("a null price raises", _with(products=[dict(LINE, price_sold=None)]), True, False),
    ("a price past the column is refused", _with(products=[dict(LINE, price_sold=1e10)]), True, False),
    ("an offer without a product is 0", _with(products=[dict(LINE, offer={"sku": "A"})]), True, False),
    ("an offer that is text raises", _with(products=[dict(LINE, offer="A")]), True, False),
    ("a product as text is refused", _with(products=[dict(LINE, offer={"product_id": "7"})]), True, False),
    ("the second line refuses its order",
     _with(products=[LINE, dict(LINE, name=None)]), True, False),
    ("a bad line, headers only", _with(products=[dict(LINE, name=None)]), False, False),
    ("a line that raises, headers only", _with(products=[dict(LINE, price_sold=None)]), False, False),
    ("a text id with lines, headers only", _with(id="1001"), False, False),
    ("line discounts", _with(products=[dict(LINE, price="1.005", loyalty_discount=2.5,
                                            individual_discount="x", total_discount=0.00005)]),
     True, False),
    # What the port did not read until К2 step 5a.
    ("an ordered_at without an offset", _with(ordered_at="2026-01-02T10:00:00"), True, False),
    ("an updated_at without an offset", _with(updated_at="2026-01-02T10:00:00"), True, False),
    ("a quantity with an underscore", _with(products=[dict(LINE, quantity="1_0")]), True, False),
    ("a quantity in other digits", _with(products=[dict(LINE, quantity="\u0662")]), True,
     False),
    ("discount data holding -0.0", _with(discount_data={"a": -0.0}), True, False),
    # What the port does not read.
    ("discount data with two keys that are one", _with(discount_data={"a": 1, "a\x00": 2}),
     True, True),
    ("discount data past 2^63", _with(discount_data={"a": 2 ** 64}), True, True),
    # Payloads that are not objects.
    ("a payload that is text", "order", True, False),
    ("a payload that is a list", [1], True, False),
    ("a payload that is null", None, True, False),
]


def _column(why: Optional[str]) -> Optional[str]:
    """The column a refusal names: it leads every reason. An expense's
    refusal is said only in the log, so the contract holds its column."""
    return re.match(r"[a-z_]+", why).group(0) if why else None


def _decimal(value: Any) -> Optional[str]:
    return None if value is None else str(value)


def _stamp(value: Optional[datetime]) -> Optional[str]:
    return None if value is None else value.isoformat()


def _row(row) -> Dict[str, Any]:
    from core.landing_rows import ORDER_DISCOUNT_NUMERICS

    return {
        "id": row.id, "source_id": row.source_id, "status_id": row.status_id,
        "status_group_id": None if row.status_group_id is None else str(row.status_group_id),
        "grand_total": repr(row.grand_total),
        "ordered_at": _stamp(row.ordered_at), "created_at": _stamp(row.created_at),
        "updated_at": _stamp(row.updated_at),
        "buyer_id": row.buyer_id, "manager_id": row.manager_id,
        "manager_comment": row.manager_comment, "promocode": row.promocode,
        "discounts": [_decimal(getattr(row, c)) for c in ORDER_DISCOUNT_NUMERICS],
        "discount_data": row.discount_data,
    }


def _line(line) -> Dict[str, Any]:
    from core.landing_rows import LINE_DISCOUNT_NUMERICS

    return {
        "id": repr(line.id), "order_id": line.order_id, "product_id": line.product_id,
        "name": line.name, "quantity": str(line.quantity),
        "price_sold": repr(line.price_sold),
        "discounts": [_decimal(getattr(line, c)) for c in LINE_DISCOUNT_NUMERICS],
    }


def _parsed(payload: Any, with_products: bool) -> Dict[str, Any]:
    from core.landing_rows import landed_orders
    from core.pg_orders_write import order_refusal, product_refusal

    landed = landed_orders([payload], with_products=with_products)
    if landed.refused:
        ((_, why),) = landed.refused
        # "unparseable: <type>: <message>": the type is the contract.
        return {"error": why.split(": ")[1]}
    if not landed.orders:
        return {"dropped": True}
    (row,) = landed.orders
    line_refused = next(((i, product_refusal(p)) for i, p in enumerate(landed.products)
                         if product_refusal(p)), None)
    return {
        "row": _row(row),
        "lines": [_line(p) for p in landed.products],
        "refused": order_refusal(row),
        "line_refused": None if line_refused is None else list(line_refused),
    }


def _expenses_raise(payload: Any) -> bool:
    """Whether the writer's `expense_rows([payload])` raises."""
    from core.landing_rows import expense_rows

    if not (isinstance(payload, dict) and payload.get("expenses")):
        return False
    try:
        expense_rows([payload])
    except Exception:
        return True
    return False


def _case(label: str, payload: Any, with_products: bool, gap: bool) -> Dict[str, Any]:
    try:
        python = _parsed(payload, with_products)
    except Exception as exc:  # pragma: no cover — a case the parse cannot finish
        python = {"raised": type(exc).__name__}
    return {"label": label, "payload": payload, "with_products": with_products, "gap": gap,
            "python": python}


# An expense as an order serves it, with every field the parse reads.
EXPENSE: Dict[str, Any] = {
    "id": 9001, "amount": 70, "expense_type_id": 1, "description": "Доставка",
    "status": "paid", "payment_date": "2026-01-02T12:00:00+04:00",
    "created_at": "2026-01-02T11:00:00.000000Z",
}


def _expense(**changes: Any) -> Dict[str, Any]:
    entry = dict(EXPENSE)
    for key, value in changes.items():
        if value is _DROP:
            entry.pop(key, None)
        else:
            entry[key] = value
    return entry


# `(label, order id, entry, gap)`: what `expense_row` makes of an entry under
# the order that carried it, and what `expense_refusal` says of it.
EXPENSE_ROW_CASES: List[Tuple[str, Any, Dict[str, Any], bool]] = [
    ("an expense as the order serves it", 1001, EXPENSE, False),
    ("the smallest expense", 1001, {"id": 1}, False),
    ("no amount is 0", 1001, _expense(amount=_DROP), False),
    ("a null amount is refused", 1001, _expense(amount=None), False),
    ("no id is refused", 1001, _expense(id=_DROP), False),
    ("no order is refused", None, EXPENSE, False),
    ("a text order is refused", "1001", EXPENSE, False),
    ("a float id is refused", 1001, _expense(id=9001.0), False),
    ("true for an id is refused", 1001, _expense(id=True), False),
    ("an id past int4", 1001, _expense(id=2 ** 31), False),
    ("a type as text is refused", 1001, _expense(expense_type_id="1"), False),
    ("no type", 1001, _expense(expense_type_id=None), False),
    ("a description that is a number is refused", 1001, _expense(description=5), False),
    ("a status with NUL is refused", 1001, _expense(status="a\x00b"), False),
    ("an amount as text", 1001, _expense(amount="120.50"), False),
    ("an amount as text with spaces and underscores", 1001, _expense(amount=" 1_000.5 "),
     False),
    ("a float with a half cent is its binary value", 1001, _expense(amount=2.675), False),
    ("text with a half cent is its number", 1001, _expense(amount="2.675"), False),
    ("a float on a cent's tie", 1001, _expense(amount=0.125), False),
    ("a negative tie", 1001, _expense(amount=-0.125), False),
    ("1.005 is 1.00", 1001, _expense(amount=1.005), False),
    ("the largest amount", 1001, _expense(amount=9999999999.99), False),
    ("an amount past the column", 1001, _expense(amount=1e10), False),
    ("text that rounds past the column", 1001, _expense(amount="9999999999.995"), False),
    ("a float that rounds past the column", 1001, _expense(amount=9999999999.995), False),
    ("true for an amount is refused", 1001, _expense(amount=True), False),
    ("a list for an amount is refused", 1001, _expense(amount=[1, 2, 3]), False),
    ("text that is no number", 1001, _expense(amount="12,50"), False),
    ("NaN as text", 1001, _expense(amount="NaN"), False),
    ("sNaN as text", 1001, _expense(amount="sNaN"), False),
    ("infinity as text", 1001, _expense(amount="-Infinity"), False),
    ("a tiny amount", 1001, _expense(amount="1e-50"), False),
    ("a huge exponent", 1001, _expense(amount="1e999999999"), False),
    ("-0.0 as an amount", 1001, _expense(amount=-0.0), False),
    ("timestamps nobody reads", 1001, _expense(payment_date="soon", created_at=True), False),
    ("timestamps that are false", 1001, _expense(payment_date=False, created_at=""), False),
    ("timestamps that are a list and a dict", 1001,
     _expense(payment_date=[1], created_at={"a": 1}), False),
    ("a Z in the middle", 1001, _expense(payment_date="2026-01-02TZ12:00"), False),
    ("a timestamp in a basic form", 1001, _expense(payment_date="20260102T120000+0400"), False),
    # What the port did not read until К2 step 5a. An amount past asyncpg's
    # places is judged and compared, and never sent (`past_asyncpg`).
    ("-0.0 as an id is a float", 1001, _expense(id=-0.0), False),
    ("a timestamp with no offset", 1001, _expense(payment_date="2026-01-02T12:00:00"), False),
    ("a timestamp that is an int is naive", 1001, _expense(created_at=20260102), False),
    ("an amount in other digits", 1001, _expense(amount="١٢"), False),
    ("an amount in other digits and spaces", 1001, _expense(amount="\u3000１_２.５\xa0"),
     False),
    ("an amount past 16 383 places", 1001, _expense(amount="1e-20000"), False),
    ("an amount just inside 16 383 places", 1001, _expense(amount="1e-16383"), False),
]

# `_keycrm_datetime`'s values: a timestamp is the `str()` of a true value.
KEYCRM_DATETIME_CASES: List[Any] = [
    "2026-01-02T12:00:00+04:00", "2026-01-02 12:00:00Z", "20260102T120000Z", "2026-01-02",
    "2026-01-02T12:00:00", "2026-01-02TZ12:00", "2026-01-02T12:00:00.123456789+05:30",
    "2026-W01-1T10:00+00:00", "2026-02-30T00:00:00Z", "9999-12-31T23:00:00-02:00", "soon",
    "", True, False, None, 0, 20260102, 202601021, 20260101112, 202601021123456,
    2026010211234567, -20260102, 20260101112.5, 2026.5, 1e20, 2 ** 64, [1], [], {"a": 1}, {},
]

# `listed_expense_ids`' lists, and the ones whose ids the port does not read.
LISTED_CASES: List[Any] = [
    None, [], {}, "x", 5, {"id": 1},
    [{"id": 1}, {"id": "2"}, {"id": 3.7}, {"id": True}, {"id": None}, {"id": [1]},
     {"id": "abc"}, "x", 5, {"id": " 7 "}, {"id": 2 ** 40}, {"id": -0.0}, {}, {"id": "-8"},
     {"id": 1e20}, {"id": "1.5"}, {"id": False}],
    [{"id": "1_0"}, {"id": "٧"}, {"id": "\xa0 8"}, {"id": "1__0"}],
]


# asyncpg's binary NUMERIC encoder (`pgproto` `numeric_encode_binary`) refuses
# a number with more places than this: `DataError` at the execute.
MAX_DSCALE = 0x3FFF


def _past_asyncpg(value: Any) -> bool:
    from decimal import Decimal, InvalidOperation

    if value is None or isinstance(value, bool):
        return False
    try:
        exponent = Decimal(value).as_tuple().exponent
    except (InvalidOperation, ValueError, TypeError):
        return False
    return isinstance(exponent, int) and -exponent > MAX_DSCALE


def _expense_case(label: str, order_id: Any, entry: Dict[str, Any], gap: bool) -> Dict[str, Any]:
    from core.landing_rows import expense_row
    from core.pg_orders_write import _cents, expense_refusal

    row = expense_row(order_id, entry)
    why = expense_refusal(row)
    return {
        "label": label, "order_id": order_id, "entry": entry, "gap": gap,
        "python": {
            "row": {"id": row.id, "order_id": row.order_id,
                    "expense_type_id": row.expense_type_id, "amount": row.amount,
                    "description": row.description, "status": row.status,
                    "payment_date": _stamp(row.payment_date),
                    "created_at": _stamp(row.created_at)},
            "refused": _column(why),
            "cents": None if why else str(_cents(row.amount)),
            "past_asyncpg": None if why else _past_asyncpg(row.amount),
        },
    }


def _expense_answers() -> Dict[str, Any]:
    from core.landing_rows import _keycrm_datetime
    from core.pg_orders_write import listed_expense_ids

    return {
        "expense_row_cases": [_expense_case(*case) for case in EXPENSE_ROW_CASES],
        "keycrm_datetime_cases": [{"value": v, "python": _stamp(_keycrm_datetime(v))}
                                  for v in KEYCRM_DATETIME_CASES],
        "listed_cases": [{"expenses": v, "python": sorted(str(i) for i in listed_expense_ids(v))}
                         for v in LISTED_CASES],
    }


# Expense lists: the one rule of theirs that refuses an order.
EXPENSE_CASES: List[Any] = [
    None, [], {}, "", 0, False, [{"id": 1}], [{"id": 1}, "x"], [None], {"id": 1}, "x", 5,
    True, [[1]], [{}],
]


# ─── CPython's builtins ──────────────────────────────────────────────────────

_DATES = ["2026-01-02", "20260102", "2026-W01-1", "2026W011", "2026-W01", "2026W01",
          "2020-W53-7", "2021-W53-1", "2026-W00-1", "2026-W01-8", "2026-123", "0001-01-01",
          "9999-12-31", "0000-01-01", "2024-02-29", "2026-02-29", "2026-13-01", "2026-12-32",
          "2026-1-02", "2026-01-2", "2026/01/02", "2026-0102", "202601-02"]
_TIMES = ["", "T10", "T10:30", "T10:30:45", "T10:30:45.5", "T10:30:45.123456",
          "T10:30:45.1234567", "T10:30:45,25", "T103045", "T103045.5", "T1030", " 10:30:45",
          "x10:30", "é10:30", "T24:00", "T24:00:00.000001", "T23:59:59.999999", "T25:00",
          "T10:60", "T10:30:60", "T10:3", "T10:30:", "T10.5", "T10:30.5", "T10:30:45.",
          "T10:30:45:00", "T1030:45", "T10:30:45x"]
_ZONES = ["", "Z", "+00:00", "+04:00", "-05:30", "+0530", "+05", "+05:99", "+23:59:59",
          "+24:00", "-23:59:59.999999", "+00:00:00.5", "Zx", "+5", "+05:30x", "-00:00"]


def _iso_texts() -> List[str]:
    texts = [d + t + z for d in _DATES[:3] for t in _TIMES for z in _ZONES[:4]]
    texts += [_DATES[0] + "T10:30:45" + z for z in _ZONES]
    texts += [d + "T10:30:45+04:00" for d in _DATES]
    texts += [d + t for d in _DATES[3:] for t in ("", "T00:00", "T24:00")]
    texts += ["", "2026", "2026-01", "short", "2026-W", "2026-W1", "2026-W01-", "2026W",
              "2026-01-02T", "2026-01-02 ", "2026-01-02\x0010:00", "2026-01-02T10:00\x00",
              "２０２６-01-02", "2026-01-02T10:00+04:00\x00x", "2026-12-31T24:00",
              "2026-02-28T24:00", "2024-02-29T24:00", "9999-12-31T24:00", "2026-04-30T24:00",
              "2026-01-02T10:00:00.000001Z", "2026-01-02 10:00:00+04:00"]
    return list(dict.fromkeys(texts))


def _iso(text: str) -> Optional[str]:
    try:
        return datetime.fromisoformat(text).isoformat()
    except ValueError:
        return None


INT_CASES: List[Any] = [7, 7.9, -7.9, True, False, 0.0, -0.5, 1e20, 1.5e300, " -007 ", "+0",
                        "7.0", "", "\x1c7", "\t7\n", "abc", "0x10", "--7", "+-7", "7 7", "- 7",
                        "1" * 4300, "1" * 4301, None, [7], {}, 2 ** 64,
                        # The shared `int(str)`: underscores between digits,
                        # digits and whitespace outside ASCII.
                        "1_0", "٧", "\xa07", "1__0", "_1", "1_", "\u3000-１_２\x85", "½"]
FLOAT_CASES: List[Any] = ["1.", ".5", " 2.5e1 ", "-Infinity", "nAn", "+inf", "  -nan ", "1e",
                          ".", "0x10", "infinit", "1e400", "1e-400", "\x1c1.5", "1.5\x00", "4.35",
                          "0.1", "123456789012345678901234567890", "1e+5", "1E-5", "+.5e1",
                          False, True, 7, 2 ** 64, None, [1], {}, "", "1 2",
                          # The shared `float(str)`: underscores between digits,
                          # whitespace outside ASCII.
                          "1_0", "\xa01", "1__0", "_1", "1_", "1_000.5", "1e1_0", "1_e5",
                          "\u3000 2.5 \x85", "\u200b1", "\x1c1.5\xa0",
                          # Digits outside ASCII.
                          "١", "١٢.5", "\xa0١", "１e２", "١٫٥"]
DISCOUNT_CASES: List[Any] = [409.005, "409.005", 2.675, -0.001, "1e-50", "9999999999.995",
                             "0e20", " 12 ", "\x1c12\x1d", "12.5\x00", "Infinity", "-Inf", "NaN",
                             "sNaN", "abc", True, False, None, [1], {"a": 1}, 10000000000, "-0",
                             "+.5", "5.", "1e999999999", "1e-999999999", "1.23456789", 0.125,
                             1e-7, 123456789.125, 0, 7, -7.5, "-0.00005", "0.00005", "  ",
                             "1e5", "1E-2",
                             # The shared `Decimal(str)`: every underscore dropped.
                             "4_085", "1__0", " _4_0.0_5_ ", "N_a_N", "in_f", "1e1_0", "_",
                             "\x1c_1\x1f", "-_0.00_5", "1_e_2", "s_NaN", "nan_x",
                             # Digits and whitespace outside ASCII.
                             "１２", "\xa012", "\u3000١_٢.٥\u2029", "1\xa02"]
DISCOUNT_GAPS: List[Any] = ["1e1000000000"]
JSON_CASES: List[Any] = [
    [], {}, None, "x", 5, True, [0], {"loyalty": {"percent": 5, "amount": 12.5}},
    {"b": [1, 2.0, "щ\n\x01"], "a\x00": None, "c": True}, {"a\x00z": 1, "ab": 2},
    {"я": 1, "a": 2, "Z": 3, "é": 4, "\U0001F600": 5}, [[[]], {"k": [{"x": None}]}],
    [1e16, 1e-5, 0.1, 100.0, -1.5, 1e15, 123456789.0, 1e-4, 5e-324, 9e18, -1.5e17],
    ["\"quoted\"", "back\\slash", "\b\f\n\r\t", "\x7f", " ", "тест"],
    [2 ** 63 - 1, -2 ** 63, 2 ** 64 - 1, 0, -1], {"": ""},
    # Exactly between two shortest texts: `repr` takes the even digit. Each
    # text is one serde_json reads as the double Python's `json` reads; it
    # does not read every 17-digit text so (its best-effort float parse).
    [27595006953357.3125, 1767992716437333.25, -152485417165623.625],
    # `-0.0` is a float, written as one; `-0` reaches the port as Python's 0.
    {"a": -0.0, "b": [0, -0.0]},
]
# A float of 2^63 or more is whole, and serde_json reads an integer past u64
# the same way: the two cannot be told apart, so every such number is a gap.
JSON_GAPS: List[Any] = [{"a": 1, "a\x00": 2}, {"a": 2 ** 64}, {"a": -2 ** 63 - 1},
                        [1.7976931348623157e308], [-9.3e18]]


def _attempt(call) -> Any:
    try:
        return call()
    except Exception as exc:
        return {"error": type(exc).__name__}


def _builtins() -> Dict[str, Any]:
    from core.landing_rows import _discount, discount_data_json

    def discounts(value: Any) -> Dict[str, Optional[str]]:
        return {f"{p},{s}": _decimal(_discount(value, (p, s))) for p, s in ((12, 2), (12, 4))}

    return {
        "iso_cases": [{"text": t, "python": _iso(t)} for t in _iso_texts()],
        "int_cases": [{"value": v, "python": _attempt(lambda v=v: str(int(v)))}
                      for v in INT_CASES],
        "float_cases": [{"value": v, "python": _attempt(lambda v=v: repr(float(v)))}
                        for v in FLOAT_CASES],
        "discount_cases": [{"value": v, "python": discounts(v)} for v in DISCOUNT_CASES],
        "discount_gaps": DISCOUNT_GAPS,
        "json_cases": [{"value": v, "python": discount_data_json(v)} for v in JSON_CASES],
        "json_gaps": JSON_GAPS,
    }


# ─── The write ───────────────────────────────────────────────────────────────

def _transaction(*, force_update: bool, skip_products: bool,
                 expenses: bool = False, kinds: Optional[List[str]] = None) -> List[str]:
    """Every statement `upsert_orders_with_expenses` sends for one order and
    its lines, in order, through a pool that records them. For the refresh
    the order is stored, older, so that it is written. The latch is not
    taken, and the claim is named rather than run.

    With `expenses` the order is stored and newer, so it is skipped, and its
    payload lists one expense that is new while a stored one it no longer
    lists is deleted: every statement of the expenses' write, the capture of
    what it deleted named rather than run.

    `kinds`, when given, collects the label the archive's capture is handed."""
    from core import pg_orders_write as chain
    from core.pg_order_versions import CAPTURE_SQL

    sent: List[str] = []
    stored = ([{"id": 1001, "updated_at": datetime(2000, 1, 1, tzinfo=timezone.utc)}]
              if skip_products else [])
    if expenses:
        stored = [{"id": 1001, "updated_at": datetime(2030, 1, 1, tzinfo=timezone.utc)}]
    stale = {"id": 9002, "order_id": 1001, "expense_type_id": 1, "amount": Decimal("5.00"),
             "description": None, "status": None, "payment_date": None, "created_at": None}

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
            return "UPDATE 1"

        async def executemany(self, sql, args):
            sent.append(sql)

        async def fetch(self, sql, *args):
            sent.append(sql)
            if sql == CAPTURE_SQL and kinds is not None:
                kinds.append(args[1])
            if "updated_at FROM bronze.orders" in sql:
                return stored
            return [stale] if expenses and "bronze.expenses" in sql else []

        async def fetchval(self, sql, *args):
            sent.append(sql)
            return "0"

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

    async def _capture(conn, table, sql, *args):
        assert table == "app.expense_deletions", table
        sent.append(CAPTURE)
        return True

    payload = ORDER if expenses else _with(expenses=_DROP)
    with patch.object(chain, "_pool", AsyncMock(return_value=_Pool())), \
            patch.object(chain, "_latch", return_value="stamp"), \
            patch.object(chain.chain_latch, "claim", new=_claim), \
            patch("core.analytics_captures.capture_in_transaction", new=_capture):
        result, _ = asyncio.run(chain.upsert_orders_with_expenses(
            [payload], force_update=force_update, skip_products=skip_products))
    if expenses:
        assert (result.changed_ids, result.expenses_deleted) == ([], 1), (result, sent)
    else:
        assert result.changed_ids == [1001], (result, sent)
    return sent


def render() -> str:
    from core import pg_landing
    from core import pg_orders_write as chain
    from core.landing_rows import (
        EXPENSE_COLUMNS, LINE_DISCOUNT_NUMERICS, LINE_ITEM_ID_STRIDE, ORDER_COLUMNS,
        ORDER_DISCOUNT_NUMERICS, ORDER_PRODUCT_COLUMNS,
    )
    from core import analytics_captures, pg_order_versions
    from core.models import OrderProduct
    from core.pg_orders_write import _MONEY

    kinds: List[str] = []
    transaction = _transaction(force_update=False, skip_products=False, kinds=kinds)
    refresh = _transaction(force_update=True, skip_products=True, kinds=kinds)
    with_expenses = _transaction(force_update=False, skip_products=False, expenses=True)
    expenses_upsert = pg_landing._statement("bronze.expenses", EXPENSE_COLUMNS)
    expenses_stored = chain._EXPENSES_STORED_SQL.format(cols=", ".join(EXPENSE_COLUMNS))
    for statement in (expenses_upsert, expenses_stored, expenses_stored + " FOR UPDATE",
                      chain._EXPENSES_DELETE_SQL, CAPTURE):
        assert statement in with_expenses, (statement, with_expenses)
    # The label the writer hands the archive, the same for the sync and the
    # refresh: what a header that moved is called there.
    assert len(kinds) == 2 and len(set(kinds)) == 1, kinds
    upserts = [s for s in transaction if s == pg_landing._ORDER_UPSERT]
    inserts = [s for s in transaction if s == pg_landing._ORDER_PRODUCT_INSERT]
    stamps = [s for s in transaction if s == pg_landing.WATERMARK_OK_SQL]
    assert len(upserts) == 1 and len(inserts) == 1 and len(stamps) == 2, transaction
    contract = {
        "about": "Generated by tests/rust_k2_orders_contract.py from the Python app; "
                 "regenerate with `python tests/rust_k2_orders_contract.py`. Do not edit.",
        "tables": [pg_landing.ORDERS_TABLE, pg_landing.ORDER_PRODUCTS_TABLE],
        "columns": list(ORDER_COLUMNS),
        "line_columns": list(ORDER_PRODUCT_COLUMNS),
        "line_item_id_stride": LINE_ITEM_ID_STRIDE,
        "unknown_name": OrderProduct.from_api({}).name,
        "order_discounts": [[c, list(d)] for c, d in ORDER_DISCOUNT_NUMERICS.items()],
        "line_discounts": [[c, list(d)] for c, d in LINE_DISCOUNT_NUMERICS.items()],
        "money": list(_MONEY),
        "upsert_sql": pg_landing._ORDER_UPSERT,
        "lines_insert_sql": pg_landing._ORDER_PRODUCT_INSERT,
        "watermark_sql": pg_landing.WATERMARK_OK_SQL,
        "transaction": transaction,
        "transaction_refresh": refresh,
        "expense_columns": list(EXPENSE_COLUMNS),
        "expenses_upsert_sql": expenses_upsert,
        "expenses_stored_sql": expenses_stored,
        "expenses_delete_sql": chain._EXPENSES_DELETE_SQL,
        "transaction_expenses": with_expenses,
        "chain_tables": list(chain.CHAIN_TABLES),
        "statement_timeout_sql": f"SET LOCAL statement_timeout = '{chain.STATEMENT_TIMEOUT}'",
        "versions_capture_sql": pg_order_versions.CAPTURE_SQL,
        "version_kind": kinds[0],
        "deletions_capture_sql": chain._EXPENSE_DELETIONS_CAPTURE_SQL,
        "deletions_state_row": analytics_captures.state_row("app.expense_deletions"),
        "capture_timeout_s": analytics_captures.CAPTURE_TIMEOUT_S,
        "parse_cases": [_case(*case) for case in CASES],
        "expense_cases": [{"expenses": e, "python": _expenses_raise(_with(expenses=e))}
                          for e in EXPENSE_CASES],
        **_expense_answers(),
        **_builtins(),
    }
    return json.dumps(contract, ensure_ascii=False, indent=1) + "\n"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
