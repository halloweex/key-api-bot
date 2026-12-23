"""Python's reading of a KeyCRM order, for what still reads one here.

The payloads KeyCRM serves are landed by the Rust worker, which reads each by
its own port of these rules (`rust/crates/ks-worker/src/landing/`). Until К2
step 5c every landing's parse was here, one reading for every store that
wanted it; the ones only a deleted writer read went with it. What is left has
a reader in Python:

- the orders, their line items and their expenses (`landed_orders`,
  `expense_row`): the 05:30 reconciliation compares KeyCRM's snapshot with the
  tables by them (`core.reconciliation_io`), and the discount backfill lands a
  page by them (`pg_orders_write.restore_discounts`). A rule of these that
  moved here alone would make the comparison judge by one reading what the
  worker wrote by another, so they are held to the contract the worker is held
  to (`rust/contract/orders.json`,
  `tests/unit/test_orders_rules_hold_the_contract.py`);
- `birthday_is_unreadable`, which the buyers step counts by;
- two constants the standing watch recognises the worker's writes by.

Pure: dict in, typed row out, no I/O, no store, no connection.

WHAT IS AND IS NOT A COLUMN HERE

Only facts that came from KeyCRM. `synced_at`, `first_seen_at` and
`update_count` are bookkeeping a store keeps about its own copy, and putting
them in a shared row would make every row look like a discrepancy to a
comparison.

Rows are NOT validated here. `id` may come back None and the database will
refuse it, which is where that refusal belongs (`pg_orders_write.
payload_refusal` says which orders it would refuse).
"""
from __future__ import annotations

import decimal
import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Dict, List, NamedTuple, Optional, Tuple, TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover — types only, no import cost at runtime
    from core.models import Order


# The verdict on a stock movement that is not a change: the first time the
# store ever saw the offer carrying stock. The worker names it so
# (`landing/stocks.rs`), and the standing watch counts a burst of them.
MOVEMENT_INITIAL = "initial"


# ─── Expenses ─────────────────────────────────────────────────────────────────
#
# The order-level costs KeyCRM serves with `include=expenses`.

class ExpenseRow(NamedTuple):
    """One order-level expense. Column order is the write order.

    `order_id` is not in the payload — it is the order the expense was served
    under — so it is passed in rather than read out.
    """
    id: Optional[int]
    order_id: Optional[int]
    expense_type_id: Optional[int]
    amount: float
    description: Optional[str]
    status: Optional[str]
    # Parsed, not passed through: KeyCRM sends ISO strings and asyncpg needs
    # datetimes. See `_keycrm_datetime`.
    payment_date: Optional[datetime]
    created_at: Optional[datetime]


_LOCALISATION_PREFIX = "dictionaries.expense_types."


def _keycrm_datetime(value: Any) -> Optional[datetime]:
    """A KeyCRM timestamp as a datetime, or None.

    THE BUG THIS EXISTS FOR

    KeyCRM serves these as ISO strings — `2026-09-07T14:31:22.000000Z`. DuckDB
    accepts the string and parses it on the way in; asyncpg does not, and
    raises `invalid input for query argument ... expected a datetime`. The
    first cut of `expense_row` passed the payload value straight through, so
    DuckDB was written and the mirror failed on all 66 rows of the first
    batch — caught within the minute by the failure watermark rather than the
    next morning, which is what that watermark is for.

    That is exactly the class "one parse, two stores" exists to prevent: a
    parse is not finished until it has produced a value *both* stores accept.

    `.replace("Z", "+00:00")` and the swallowed error are `core/models.py`'s
    handling of the same field, copied deliberately rather than improved: an
    unparseable stamp becomes NULL in both stores instead of failing the batch
    that carries it.

    ONE RESIDUAL DIFFERENCE, LEFT ALONE ON PURPOSE

    A KeyCRM stamp with no zone parses to a naive datetime, and the two stores
    then disagree about what it means: asyncpg reads naive as UTC, DuckDB reads
    it in the session timezone, which is `Europe/Kyiv` in these containers —
    three hours apart. Every value observed on production carries `Z`, so this
    is hypothetical; normalising it would change what DuckDB stores today on
    the strength of that hypothesis, and the daily comparison reports a
    three-hour difference loudly if it ever stops being one.
    """
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None


def expense_row(order_id: Optional[int], payload: Dict[str, Any]) -> ExpenseRow:
    """One KeyCRM expense payload as a row, under the order that carried it."""
    return ExpenseRow(
        id=payload.get("id"),
        order_id=order_id,
        expense_type_id=payload.get("expense_type_id"),
        # `0`, not None: the column is NOT NULL in both stores, and an expense
        # KeyCRM served without an amount is a zero-cost expense rather than a
        # write that fails the whole batch.
        amount=payload.get("amount", 0),
        description=payload.get("description"),
        status=payload.get("status"),
        payment_date=_keycrm_datetime(payload.get("payment_date")),
        created_at=_keycrm_datetime(payload.get("created_at")),
    )


# ─── Orders ───────────────────────────────────────────────────────────────────
#
# Orders arrive through `core.models.Order.from_api`, which already has one
# home and keeps it. What lived in two places was the shaping *after* that —
# the field mapping, the `buyer.id if buyer else None` dance, the synthetic
# line-item id — and that is what moves here, for the same reason the catalogue
# did: two stores, one rule.

# A line item's id is `order_id * STRIDE + position`. KeyCRM does serve its own
# `id` on each line, and this deliberately does not use it: the stored ids
# would change under every existing row and nothing in the warehouse could
# tell an id change from a data change.
#
# The stride bounds two things at once — products per order, and how far order
# ids can grow before the arithmetic collides. Measured on production
# 2026-08-24: the largest order carries **47** line items and the largest id is
# 46,489,001, so the ceiling is order id ~2.1M for a 32-bit column. Nothing to
# do yet; a note so the next person does not have to derive it.
LINE_ITEM_ID_STRIDE = 1000


class OrderRow(NamedTuple):
    """An order header as KeyCRM describes it. Column order is the write order.

    The five after `promocode` are the discount (revision 0038), appended so
    that every position before them keeps its meaning (`pg_landing` reads
    `grand_total` as `row[4]`)."""
    id: Optional[int]
    source_id: Optional[int]
    status_id: Optional[int]
    status_group_id: Optional[int]
    grand_total: float
    ordered_at: Optional[datetime]
    created_at: Optional[datetime]
    updated_at: Optional[datetime]
    buyer_id: Optional[int]
    manager_id: Optional[int]
    manager_comment: Optional[str]
    promocode: Optional[str]
    products_total: Optional[decimal.Decimal] = None
    total_discount: Optional[decimal.Decimal] = None
    discount_amount: Optional[decimal.Decimal] = None
    discount_percent: Optional[decimal.Decimal] = None
    # KeyCRM's `discount_data` as JSON text (`discount_data_json`).
    discount_data: Optional[str] = None


class OrderProductRow(NamedTuple):
    """One line item. Column order is the write order; the six after
    `price_sold` are the discount (revision 0038), appended like the
    header's. `total_discount` is per UNIT, as KeyCRM serves it."""
    id: int
    order_id: int
    product_id: Optional[int]
    name: str
    quantity: int
    price_sold: float
    price: Optional[decimal.Decimal] = None
    total_discount: Optional[decimal.Decimal] = None
    discount_percent: Optional[decimal.Decimal] = None
    discount_amount: Optional[decimal.Decimal] = None
    loyalty_discount: Optional[decimal.Decimal] = None
    individual_discount: Optional[decimal.Decimal] = None


ORDER_COLUMNS = OrderRow._fields
ORDER_PRODUCT_COLUMNS = OrderProductRow._fields

# ─── The discount columns (revision 0038) ────────────────────────────────────
#
# Until 2026-11-16 the parse kept `promocode` and nothing else of KeyCRM's
# discount, so "how many orders were bought at a discount" could be answered
# only by asking KeyCRM again, page by page. These are the figures it serves
# on `GET /order?include=products`, landed beside the order.
#
# THEY NEVER COST AN ORDER. `grand_total` and `price_sold` refuse the order
# when they cannot be read, because without them there is no order. A
# discount figure that cannot be read, or that its column cannot hold, lands
# as NULL and the order lands with it (`_discount`): an order lost to a
# malformed `loyalty_discount` would be revenue lost to a footnote.
#
# Each value is rounded here to its column's scale, half away from zero as
# Postgres rounds, so a row holds exactly what Postgres will store — which is
# what lets the backfill (`pg_orders_write.restore_discounts`) tell a
# discount already landed from one still owed by plain equality.
#
# `(precision, scale)` per column. Money KeyCRM states to the kopeck is
# NUMERIC(12,2), as `grand_total` and `price_sold` are. A percent, and a
# line's discount per unit — which an order-level percent spread over a
# line's units need not leave whole kopecks of — are NUMERIC(12,4).
ORDER_DISCOUNT_NUMERICS: Dict[str, Tuple[int, int]] = {
    "products_total": (12, 2),
    "total_discount": (12, 2),
    "discount_amount": (12, 2),
    "discount_percent": (12, 4),
}
LINE_DISCOUNT_NUMERICS: Dict[str, Tuple[int, int]] = {
    "price": (12, 2),
    "total_discount": (12, 4),
    "discount_percent": (12, 4),
    "discount_amount": (12, 4),
    "loyalty_discount": (12, 4),
    "individual_discount": (12, 4),
}
ORDER_DISCOUNT_COLUMNS: Tuple[str, ...] = (
    tuple(ORDER_DISCOUNT_NUMERICS) + ("discount_data",))
LINE_DISCOUNT_COLUMNS: Tuple[str, ...] = tuple(LINE_DISCOUNT_NUMERICS)
_ORDER, _LINE = ORDER_DISCOUNT_NUMERICS, LINE_DISCOUNT_NUMERICS


def _discount(value: Any, digits: Tuple[int, int]) -> Optional[decimal.Decimal]:
    """A discount figure as its column stores it, or None.

    None for anything `models.optional_decimal` cannot read and for a number
    the column cannot hold (`pg_numeric.refusal`); otherwise the number
    rounded to the column's scale, half away from zero."""
    from core.models import optional_decimal
    from core.pg_numeric import refusal

    number = optional_decimal(value)
    if number is None or refusal("discount", number, *digits, nullable=True):
        return None
    return number.quantize(decimal.Decimal(1).scaleb(-digits[1]),
                           rounding=decimal.ROUND_HALF_UP)


def _json_safe(value: Any) -> Any:
    """`value` with U+0000 removed from every string in it, keys included:
    Postgres' JSONB refuses `\\u0000`, as its TEXT refuses the character."""
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, dict):
        return {_json_safe(k) if isinstance(k, str) else k: _json_safe(v)
                for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    return value


def discount_data_json(value: Any) -> Optional[str]:
    """KeyCRM's `discount_data` as the JSON text `bronze.orders.discount_data`
    stores, or None.

    KeyCRM serves a dict (with a `loyalty` key when a loyalty programme
    applied), an empty list, or null. Empty — `[]`, `{}`, null, '' — is None:
    the three say the same thing, that nothing was recorded. Keys sorted, so
    one object is always one text. Anything JSON cannot carry as Postgres
    reads it (NaN, a lone surrogate, an object that is not JSON) is None, by
    the rule above: a discount figure never costs the order."""
    import json

    if not value or not isinstance(value, (dict, list)):
        return None
    try:
        text = json.dumps(_json_safe(value), ensure_ascii=False, sort_keys=True,
                          allow_nan=False)
        text.encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError):
        return None
    return text


@dataclass(frozen=True)
class LandedOrders:
    """One walk over a page of orders, both tables' worth of rows.

    `refused` is `(payload id, reason)` for every payload that could not be
    parsed at all — a line item's `price_sold` null, a `grand_total` that is
    not a number. Those orders are in neither list: one such payload used to
    raise out of the parse and take the whole page with it, so the order step
    failed on every tick and `last_sync_orders` never moved past it (L1-01).

    It was a NamedTuple of the two lists, and `orders, products =
    landed_orders(...)` still unpacks: `__iter__` yields exactly those two.
    """
    orders: List[OrderRow]
    products: List[OrderProductRow]
    refused: Tuple[Tuple[Any, str], ...] = ()

    def __iter__(self):
        return iter((self.orders, self.products))


# What a malformed payload raises in `Order.from_api` and the shaping after it
# (`float(None)`, `int("abc")`, `None["id"]`, `"x".get(...)`). Anything else is
# a defect in this module, not in the payload, and still raises.
_UNPARSEABLE = (TypeError, ValueError, KeyError, AttributeError,
                decimal.InvalidOperation, ArithmeticError)


def order_row(order: "Order") -> OrderRow:
    """One parsed order as a header row."""
    return OrderRow(
        id=order.id,
        source_id=order.source_id,
        status_id=order.status_id,
        status_group_id=order.status_group_id,
        grand_total=float(order.grand_total),
        ordered_at=order.ordered_at,
        created_at=order.created_at,
        updated_at=order.updated_at,
        buyer_id=order.buyer.id if order.buyer else None,
        manager_id=order.manager.id if order.manager else None,
        manager_comment=order.manager_comment,
        promocode=order.promocode,
        products_total=_discount(order.products_total, _ORDER["products_total"]),
        total_discount=_discount(order.total_discount, _ORDER["total_discount"]),
        discount_amount=_discount(order.discount_amount, _ORDER["discount_amount"]),
        discount_percent=_discount(order.discount_percent, _ORDER["discount_percent"]),
        discount_data=discount_data_json(order.discount_data),
    )


def order_product_rows(order: "Order") -> List[OrderProductRow]:
    """One parsed order's line items, with the synthetic ids the stores use."""
    return [
        OrderProductRow(
            id=order.id * LINE_ITEM_ID_STRIDE + position,
            order_id=order.id,
            product_id=item.product_id,
            name=item.name,
            quantity=item.quantity,
            price_sold=float(item.price_sold),
            price=_discount(item.price, _LINE["price"]),
            total_discount=_discount(item.total_discount, _LINE["total_discount"]),
            discount_percent=_discount(item.discount_percent, _LINE["discount_percent"]),
            discount_amount=_discount(item.discount_amount, _LINE["discount_amount"]),
            loyalty_discount=_discount(item.loyalty_discount, _LINE["loyalty_discount"]),
            individual_discount=_discount(item.individual_discount,
                                          _LINE["individual_discount"]),
        )
        for position, item in enumerate(order.products)
    ]


def landed_orders(
    payloads: List[Dict[str, Any]], *, with_products: bool = True,
) -> LandedOrders:
    """Parse a page of KeyCRM orders into rows for both stores.

    **An order with no `ordered_at` is dropped, header and line items alike.**
    That was the rule in `DuckDBStore.upsert_orders` (deleted in step 14's
    S14-09) and it is preserved exactly, including the part that matters here:
    the header is skipped and its products are skipped with it, so a store can
    never end up holding line items whose order it refused. Production has 0
    such orders today, which is why the rule has never been visible.

    Duplicates are NOT removed here: which copy of a repeated order wins is the
    writer's rule, the last one.
    """
    from core.models import Order

    orders: List[OrderRow] = []
    products: List[OrderProductRow] = []
    refused: List[Tuple[Any, str]] = []
    for payload in payloads:
        # Each payload on its own: one KeyCRM order the parse cannot read is
        # that order refused, never the page (`LandedOrders.refused`).
        try:
            order = Order.from_api(payload)
            if not order.ordered_at:
                continue
            header = order_row(order)
            lines = order_product_rows(order) if with_products else []
        except _UNPARSEABLE as exc:
            oid = payload.get("id") if isinstance(payload, dict) else None
            refused.append((oid, f"unparseable: {type(exc).__name__}: {exc}"))
            continue
        orders.append(header)
        products.extend(lines)
    return LandedOrders(orders=orders, products=products, refused=tuple(refused))


# ─── A buyer's birthday ───────────────────────────────────────────────────────
#
# KeyCRM serves whatever somebody typed. The worker reads one by the same
# grammar (`landing/buyers.rs`) and stores an unreadable one as NULL; the
# buyers step counts those.

# DuckDB 1.5.5's date grammar, as far as a birthday can reach it, measured
# against its own CAST in the test process (80 shapes, zero differences):
#
# - leading whitespace is DuckDB's six ASCII characters, not str.isspace's
#   Unicode set — a no-break space in front is refused;
# - a year of one or more ASCII digits, leading zeros allowed; one separator out
#   of - / \ or space, used twice; a month and a day of one or two digits;
# - after the day, anything that does not start with another digit — so
#   `1990-01-05T10:00`, `1990-01-05 garbage` and `1990-1-5-` are 5 January 1990,
#   `1990-01-051` is refused, and a day-first `05-01-1990` never reads as year 5;
# - one ASCII whitespace then `(BC)`, in any case, makes it Before Christ, which
#   Python cannot hold; `(BC)` with no space, or two spaces, is just garbage;
# - `epoch` alone is 1970-01-01.
# ASCII digits only: `\d` would read an Arabic-Indic numeral DuckDB refuses.
_DUCKDB_SPACE = " \t\n\v\f\r"
_DATE_HEAD = re.compile(r"([0-9]+)([-/\\ ])([0-9]{1,2})\2([0-9]{1,2})(?![0-9])")
_BC_TAIL = re.compile(r"[ \t\n\v\f\r]\(BC\)", re.IGNORECASE)


def _as_date(value: Any) -> Optional[date]:
    """A birthday as a date, or None when it cannot be one.

    Every string DuckDB's CAST accepts becomes the date DuckDB would have made —
    except a date DuckDB can hold and Python cannot (a year of 0, a BC year,
    a year past 9999), which becomes None: asyncpg could not have written it
    either. Everything DuckDB refuses becomes None instead of an exception, so
    one unreadable birthday costs that birthday and nothing else.

    One difference is deliberate: a LEADING run of NULs is skipped, where DuckDB
    refuses it — the rule that strips NUL from every text value, applied where
    it cannot change a date. A NUL after the day stays, and is DuckDB's
    trailing garbage like any other character; stripping it there would glue
    the digit behind it onto the day.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).lstrip(_DUCKDB_SPACE)
    if text.startswith("\x00"):
        text = text.lstrip(_DUCKDB_SPACE + "\x00")
    if text[:5].lower() == "epoch" and not text[5:].strip(_DUCKDB_SPACE):
        return date(1970, 1, 1)
    head = _DATE_HEAD.match(text)
    if head is None or _BC_TAIL.match(text, head.end()):
        return None
    try:
        return date(int(head.group(1)), int(head.group(3)), int(head.group(4)))
    except ValueError:  # 1990-02-30, month 13, year 0, year past 9999
        return None


def birthday_is_unreadable(value: Any) -> bool:
    """True when KeyCRM sent a birthday and it could not be read.

    Distinct from "no birthday": None means KeyCRM had nothing to say, and is
    not worth a warning."""
    return value is not None and _as_date(value) is None
