"""The contract the Rust product load (rust/crates/ks-worker) is held to.

The plan's К2 (revision 4): chain 6's products ported to Rust and written
beside `bronze.products` before they ever write it. What the load does that
is a text or a rule is exported here, from the Python modules that own it,
into `rust/contract/products.json`:

* the table, its columns (`core.landing_rows.PRODUCT_COLUMNS`), the name of a
  payload without one, the brand's custom field and the price's NUMERIC;
* every statement `core.pg_catalogue_write.upsert_products` sends in its
  transaction, in order, and the history it writes after it: the upsert and
  the watermark, which the port sends into its shadow, and the chain's own,
  which it leaves to the switch;
* what `core.landing_rows.product_row` makes of every payload below, and the
  column `core.pg_catalogue_write._refusal` refuses it on, if any.

`rust/crates/ks-worker/tests/k2_products_contract.rs` holds the Rust side to
the file, and `tests/unit/test_rust_k2_products_contract.py` holds the file
to the app. What a price is stored as, and the batch's rules, are the
harness's to prove against a real Postgres
(`tests/integration/test_rust_k2_products.py`).

Every payload is synthetic: the repository is public.

Regenerate (in the Python image CI uses):

    python tests/rust_k2_products_contract.py
"""
from __future__ import annotations

import asyncio
import json
import pathlib
import re
import sys
from typing import Any, Dict, List, Tuple
from unittest.mock import AsyncMock, patch

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "products.json"

# What the transaction does that is not a statement, named in its place: the
# claim of the owner rows, and the history written after the commit.
CLAIM = "<chain_latch.claim>"
CAPTURE = "<run_own_transaction app.catalogue_versions>"

BRAND = {"uuid": "CT_1001", "value": ["Brand A"]}

# Every shape `product_row` and `_refusal` distinguish.
CASES: List[Tuple[str, Any]] = [
    # The shapes KeyCRM serves.
    ("a product", {"id": 1, "name": "Крем", "category_id": 2, "custom_fields": [BRAND],
                   "sku": "SKU-1", "price": 450.0}),
    ("no brand, no sku, no price", {"id": 2, "name": "x"}),
    ("no name is Unknown", {"id": 3}),
    ("an empty object", {}),
    # The brand.
    ("the brand by its name", {"id": 10, "name": "x",
                               "custom_fields": [{"uuid": "CT_9", "name": "Brand", "value": ["B"]}]}),
    ("the first value of several", {"id": 11, "name": "x",
                                    "custom_fields": [{"uuid": "CT_1001", "value": ["A", "B"]}]}),
    ("the first matching field decides", {"id": 12, "name": "x", "custom_fields": [
        {"name": "Brand", "value": []}, {"uuid": "CT_1001", "value": ["Later"]}]}),
    ("a value that is not a list", {"id": 13, "name": "x",
                                    "custom_fields": [{"uuid": "CT_1001", "value": "A"}]}),
    ("another field only", {"id": 14, "name": "x",
                            "custom_fields": [{"uuid": "CT_2", "name": "Colour", "value": ["red"]}]}),
    ("empty custom fields", {"id": 15, "name": "x", "custom_fields": []}),
    ("null custom fields", {"id": 16, "name": "x", "custom_fields": None}),
    ("an empty object for custom fields", {"id": 17, "name": "x", "custom_fields": {}}),
    ("a field after the brand is never read",
     {"id": 18, "name": "x", "custom_fields": [BRAND, "not an object"]}),
    ("a brand that is not text", {"id": 19, "name": "x",
                                  "custom_fields": [{"uuid": "CT_1001", "value": [7]}]}),
    ("custom fields that are an object", {"id": 20, "name": "x", "custom_fields": {"uuid": "CT_1001"}}),
    ("custom fields that are text", {"id": 21, "name": "x", "custom_fields": "Brand"}),
    ("custom fields that are a number", {"id": 22, "name": "x", "custom_fields": 5}),
    ("a field that is not an object", {"id": 23, "name": "x", "custom_fields": ["text", BRAND]}),
    # The price.
    ("min_price wins", {"id": 30, "name": "x", "min_price": 100, "price": 200}),
    ("a zero min_price falls through", {"id": 31, "name": "x", "min_price": 0, "price": 200}),
    ("an empty min_price falls through", {"id": 32, "name": "x", "min_price": "", "price": 2.5}),
    ("a float that rounds down in binary", {"id": 33, "name": "x", "price": 2.675}),
    ("the largest price", {"id": 34, "name": "x", "price": 9999999999.99}),
    ("a price that rounds past the column", {"id": 35, "name": "x", "price": 9999999999.995}),
    ("a negative one", {"id": 36, "name": "x", "price": -9999999999.995}),
    ("ten billion", {"id": 37, "name": "x", "price": 1e10}),
    ("the largest whole price", {"id": 38, "name": "x", "price": 9999999999}),
    ("a whole price past the column", {"id": 39, "name": "x", "price": 10000000000}),
    ("a price past u64", {"id": 40, "name": "x", "price": 10 ** 20}),
    ("a price as text", {"id": 41, "name": "x", "price": "12.50"}),
    ("true for a price", {"id": 42, "name": "x", "price": True}),
    ("a list for a price", {"id": 43, "name": "x", "price": [1]}),
    # The other columns.
    ("a null name", {"id": 50, "name": None}),
    ("a number for a name", {"id": 51, "name": 5}),
    ("a NUL in a name", {"id": 52, "name": "a\x00b"}),
    ("no id", {"name": "x"}),
    ("a string id", {"id": "53", "name": "x"}),
    ("a float id", {"id": 54.0, "name": "x"}),
    ("true for an id", {"id": True, "name": "x"}),
    ("an id past int4", {"id": 2 ** 31, "name": "x"}),
    ("a string category", {"id": 55, "name": "x", "category_id": "2"}),
    ("a float category", {"id": 56, "name": "x", "category_id": 2.0}),
    ("a category past int4", {"id": 57, "name": "x", "category_id": 2 ** 31}),
    ("a number for a sku", {"id": 58, "name": "x", "sku": 7}),
    ("a NUL in a sku", {"id": 59, "name": "x", "sku": "a\x00b"}),
    ("the id before the name", {"id": "60", "name": None}),
    ("the sku before the price", {"id": 61, "name": "x", "sku": 7, "price": "x"}),
    ("the edges of int4", {"id": 2 ** 31 - 1, "name": "Max", "category_id": -2 ** 31}),
    # Payloads that stop the batch.
    ("a payload that is text", "product"),
    ("a payload that is a list", [1, 2]),
    ("a payload that is null", None),
    ("a payload that is a number", 5),
]


def _judged(payload: Any) -> Dict[str, Any]:
    from core.landing_rows import product_row
    from core.pg_catalogue_write import PRODUCTS, _refusal

    try:
        row = product_row(payload)
    except Exception as exc:  # the type is the contract, the text is not
        return {"error": type(exc).__name__}
    why = _refusal(PRODUCTS, [row])
    # "<table> id <repr>: <column> …" or "<column>=<repr> …": the column.
    column = re.match(r"[a-z_]+", why.split(": ", 1)[1]).group(0) if why else None
    return {"row": row._asdict(), "refused": column, "why": why}


def _transaction() -> List[str]:
    """Every statement `upsert_products` sends for one product, in order,
    through a pool that records them, and the history after it. The latch is
    not taken, the claim and the capture are named rather than run, and the
    chain's record reads as empty."""
    from core import pg_catalogue_write as chain
    from core.landing_rows import ProductRow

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
            return "INSERT 0 1"

        async def executemany(self, sql, args):
            sent.append(sql)

        async def fetchval(self, sql, *args):
            sent.append(sql)
            return chain._EMPTY_RECORD_TEXT if "FOR UPDATE" in sql else None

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

    async def _capture(table, work):
        sent.append(CAPTURE.replace("app.catalogue_versions", table))

    with patch.object(chain, "_pool", AsyncMock(return_value=_Pool())), \
            patch.object(chain, "_latch", return_value="stamp"), \
            patch.object(chain.chain_latch, "claim", new=_claim), \
            patch.object(chain, "run_own_transaction", new=_capture):
        asyncio.run(chain.upsert_products([ProductRow(1, "x", None, None, None, None)]))
    return sent


def render() -> str:
    from core.landing_rows import (
        BRAND_FIELD_NAME, BRAND_FIELD_UUID, PRODUCT_COLUMNS, product_row,
    )
    from core.pg_catalogue_write import PRICE_NUMERIC, PRODUCTS
    from core.pg_landing import WATERMARK_OK_SQL

    transaction = _transaction()
    upserts = [sql for sql in transaction if sql.startswith(f"INSERT INTO {PRODUCTS} ")]
    watermarks = [sql for sql in transaction if sql == WATERMARK_OK_SQL]
    assert len(upserts) == 1 and len(watermarks) == 1, transaction
    assert transaction[-1] == CAPTURE, transaction
    contract = {
        "about": "Generated by tests/rust_k2_products_contract.py from the Python app; "
                 "regenerate with `python tests/rust_k2_products_contract.py`. Do not edit.",
        "table": PRODUCTS,
        "columns": list(PRODUCT_COLUMNS),
        "unknown_name": product_row({"id": 1}).name,
        "brand_field": {"uuid": BRAND_FIELD_UUID, "name": BRAND_FIELD_NAME},
        "price_numeric": list(PRICE_NUMERIC),
        "upsert_sql": upserts[0],
        "watermark_sql": watermarks[0],
        "transaction": transaction,
        "parse_cases": [{"label": label, "payload": payload, "python": _judged(payload)}
                        for label, payload in CASES],
    }
    return json.dumps(contract, ensure_ascii=False, indent=1) + "\n"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
