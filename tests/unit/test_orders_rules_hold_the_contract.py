"""Python reads a KeyCRM order as the Rust worker does.

The worker writes the orders by its own port of these rules. The 05:30
reconciliation (`core.reconciliation_io`) and the discount backfill
(`pg_orders_write.restore_discounts`) read the same payloads by Python's. Read
apart, the reconciliation would judge by one reading what was written by
another: a mismatch named every morning, or one that never is.

`rust/contract/orders.json` holds what Python did, case by case.
`cargo test -p ks-worker --test k2_orders_contract` holds the worker to it, and
this holds what is left of Python. A rule that changes, changes in three
places at once: in `core`, in the worker, and in the file by hand.

THE WORKER'S ALONE (`THE_WORKERS`)

The sections that describe the write Python no longer makes are not asked
here: its statements in their order (`transaction*`), the expenses' read,
delete and upsert, the owner rows it checks, its timeouts, the archive's label
and the deleted expenses it keeps. Nor are the values its port does not read
(`discount_gaps`, `json_gaps`), and whether asyncpg would have sent an amount
(`past_asyncpg`). The statements the two backfills still run are asked.
"""
from __future__ import annotations

import json
import pathlib
import re
from datetime import datetime
from typing import Any, Callable, Dict, Optional

import pytest

from core import landing_rows, pg_landing
from core import pg_orders_write as chain
from core.models import OrderProduct
from core.pg_order_versions import CAPTURE_SQL
from core.reconciliation_io import keycrm_expense_facts

CONTRACT: Dict[str, Any] = json.loads(
    (pathlib.Path(__file__).resolve().parents[2] / "rust" / "contract" / "orders.json")
    .read_text(encoding="utf-8"))

THE_WORKERS = {
    "about", "transaction", "transaction_refresh", "transaction_expenses",
    "expenses_upsert_sql", "expenses_stored_sql", "expenses_delete_sql",
    "chain_tables", "statement_timeout_sql", "version_kind", "deletions_capture_sql",
    "deletions_state_row", "capture_timeout_s", "discount_gaps", "json_gaps",
}

# The shape of a row, and the statements the two backfills write one by.
STATED: Dict[str, Any] = {
    "tables": [pg_landing.ORDERS_TABLE, pg_landing.ORDER_PRODUCTS_TABLE],
    "columns": landing_rows.ORDER_COLUMNS,
    "line_columns": landing_rows.ORDER_PRODUCT_COLUMNS,
    "expense_columns": landing_rows.ExpenseRow._fields,
    "line_item_id_stride": landing_rows.LINE_ITEM_ID_STRIDE,
    "unknown_name": OrderProduct.from_api({}).name,
    "order_discounts": list(landing_rows.ORDER_DISCOUNT_NUMERICS.items()),
    "line_discounts": list(landing_rows.LINE_DISCOUNT_NUMERICS.items()),
    "money": chain._MONEY,
    "upsert_sql": pg_landing._ORDER_UPSERT,
    "lines_insert_sql": pg_landing._ORDER_PRODUCT_INSERT,
    "watermark_sql": pg_landing.WATERMARK_OK_SQL,
    "versions_capture_sql": CAPTURE_SQL,
}


def _same(mine: Any, theirs: Any) -> bool:
    """Equal as JSON: 1, 1.0 and true are one value to Python's `==`, and
    three to Postgres."""
    return json.dumps(mine, sort_keys=True) == json.dumps(theirs, sort_keys=True)


def _text(value: Any) -> Optional[str]:
    return None if value is None else str(value)


def _stamp(value: Optional[datetime]) -> Optional[str]:
    return None if value is None else value.isoformat()


def _column(why: Optional[str]) -> Optional[str]:
    """The column a refusal names: it leads every reason."""
    return why and re.match(r"[a-z_]+", why)[0]


def _header(row: Any) -> Dict[str, Any]:
    said = row._asdict()
    for column in ("ordered_at", "created_at", "updated_at"):
        said[column] = _stamp(said[column])
    said["discounts"] = [_text(said.pop(c)) for c in landing_rows.ORDER_DISCOUNT_NUMERICS]
    return {**said, "status_group_id": _text(row.status_group_id),
            "grand_total": repr(row.grand_total)}


def _line(row: Any) -> Dict[str, Any]:
    said = row._asdict()
    said["discounts"] = [_text(said.pop(c)) for c in landing_rows.LINE_DISCOUNT_NUMERICS]
    return {**said, "id": repr(row.id), "quantity": str(row.quantity),
            "price_sold": repr(row.price_sold)}


def _order(case: Dict[str, Any]) -> Dict[str, Any]:
    """`landed_orders` of one payload, and why its header and its first bad
    line are refused."""
    landed = landing_rows.landed_orders([case["payload"]], with_products=case["with_products"])
    if landed.refused:
        ((_oid, why),) = landed.refused
        return {"error": why.split(": ")[1]}       # "unparseable: <type>: <text>"
    if not landed.orders:
        return {"dropped": True}
    (row,) = landed.orders
    bad = [[i, why] for i, why in enumerate(map(chain.product_refusal, landed.products)) if why]
    return {"row": _header(row), "lines": [_line(p) for p in landed.products],
            "refused": chain.order_refusal(row), "line_refused": bad[0] if bad else None}


def _expense(case: Dict[str, Any]) -> Dict[str, Any]:
    """`expense_row` of one entry, the column it is refused on, and its cents."""
    row = landing_rows.expense_row(case["order_id"], case["entry"])
    why = chain.expense_refusal(row)
    return {"row": {**row._asdict(), "payment_date": _stamp(row.payment_date),
                    "created_at": _stamp(row.created_at)},
            "refused": _column(why), "cents": None if why else str(chain._cents(row.amount)),
            "past_asyncpg": case["python"]["past_asyncpg"]}       # not asked


def _iso(text: str) -> Optional[str]:
    try:
        return datetime.fromisoformat(text).isoformat()
    except ValueError:
        return None


def _attempt(call: Callable[[], str]) -> Any:
    try:
        return call()
    except Exception as exc:  # noqa: BLE001 — the type is the answer
        return {"error": type(exc).__name__}


# What Python reads in one case of a section. The last three are CPython's own
# builtins, which the parse calls: an interpreter that reads a timestamp or a
# number otherwise would read the orders otherwise than the worker.
READS: Dict[str, Callable[[Dict[str, Any]], Any]] = {
    "parse_cases": _order,
    "expense_row_cases": _expense,
    "listed_cases": lambda c: sorted(map(str, chain.listed_expense_ids(c["expenses"]))),
    "keycrm_datetime_cases": lambda c: _stamp(landing_rows._keycrm_datetime(c["value"])),
    "discount_cases": lambda c: {
        "12,2": _text(landing_rows._discount(c["value"], (12, 2))),
        "12,4": _text(landing_rows._discount(c["value"], (12, 4)))},
    "json_cases": lambda c: landing_rows.discount_data_json(c["value"]),
    "iso_cases": lambda c: _iso(c["text"]),
    "int_cases": lambda c: _attempt(lambda: str(int(c["value"]))),
    "float_cases": lambda c: _attempt(lambda: repr(float(c["value"]))),
}


@pytest.mark.parametrize("section", STATED)
def test_a_row_and_the_backfills_statements_are_the_contracts(section):
    """Kills: a column, a scale or a statement that moved in Python alone."""
    assert _same(STATED[section], CONTRACT[section])


@pytest.mark.parametrize("section", READS)
def test_every_case_is_read_as_the_contract_says(section):
    """Kills: any rule of the parse, the refusals, the cents or the listed ids
    that moved in Python alone."""
    read = [(case, READS[section](case)) for case in CONTRACT[section]]
    assert read, "the contract lost its cases"
    assert [(case, mine) for case, mine in read if not _same(mine, case["python"])] == []


def test_an_order_is_refused_whole_over_its_parse_its_header_or_a_line():
    """`payload_refusal`, which keeps a refused order's expenses and discount
    out of the comparison. Kills: one that reads the header alone."""
    for case in CONTRACT["parse_cases"]:
        if not case["with_products"]:
            continue                               # it always reads the lines
        why, python = chain.payload_refusal(case["payload"]), case["python"]
        if "error" in python:
            assert why and why.startswith(f"unparseable: {python['error']}: "), case["label"]
        else:
            line = python.get("line_refused") or [None, None]
            assert why == (python.get("refused") or line[1]), case["label"]


def test_an_expense_list_that_refuses_its_order_is_not_compared():
    """The worker refuses the order over a list it cannot walk, and deletes
    none of its expenses. A value that is no list is never compared, refused
    or not. Kills: a list compared as far as it could be read."""
    for case in CONTRACT["expense_cases"]:
        compared = keycrm_expense_facts(case["expenses"], 1001) is not None
        readable = isinstance(case["expenses"], list) and not case["python"]
        assert compared == readable, case


def test_an_expense_is_stored_when_nothing_refuses_it():
    """`stored_expenses`, by which KeyCRM's side is counted. An entry without
    an id is neither kept nor refused: nothing could name it."""
    for case in CONTRACT["expense_row_cases"]:
        row = landing_rows.expense_row(case["order_id"], case["entry"])
        kept, refused = chain.stored_expenses([row])
        column = case["python"]["refused"]
        assert kept == ([] if column else [row]), case["label"]
        assert [_column(why) for _row, why in refused] == (
            [column] if column and row.id is not None else []), case["label"]


def test_every_other_section_is_the_workers():
    """Kills: a section added to the contract and asked of nobody here."""
    assert set(CONTRACT) == {"expense_cases"} | set(STATED) | set(READS) | THE_WORKERS
