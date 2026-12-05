"""The contract the Rust offer load (rust/crates/ks-worker) is held to.

The plan's К2 (revision 4): chain 1's offers ported to Rust and written
beside `bronze.offers` before they ever write it. Exported here, from the
Python modules that own them, into `rust/contract/offers.json`:

* the table and its columns (`core.landing_rows.OFFER_COLUMNS`, then
  `synced_at`);
* every statement `core.pg_inventory_write.upsert_offers` sends in its
  transaction, in order: the upsert and the `synced_at` stamp, which the port
  sends into its shadow and, switched, into the live table, and the owner-row
  claim, which the live write checks instead;
* the tables whose owner rows that claim writes, in their order
  (`core.pg_inventory_write.CHAIN_TABLES`);
* what `core.landing_rows.offer_row` makes of every payload below, and the
  column `core.pg_inventory_write.offer_refusal` refuses the row on, if any.

`rust/crates/ks-worker/tests/k2_offers_contract.rs` holds the Rust side to the
file, and `tests/unit/test_rust_k2_offers_contract.py` holds the file to the
app. The batch's rules and the write are the harness's to prove
(`tests/integration/test_rust_k2_offers.py`). Every payload is synthetic.

Regenerate (in the Python image CI uses):

    python tests/rust_k2_offers_contract.py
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
PATH = ROOT / "rust" / "contract" / "offers.json"

CLAIM = "<chain_latch.claim>"

CASES: List[Tuple[str, Any]] = [
    ("an offer", {"id": 501, "product_id": 7, "sku": "SKU-7-50ml"}),
    ("no sku", {"id": 502, "product_id": 7}),
    ("a null sku", {"id": 503, "product_id": 7, "sku": None}),
    ("extra fields are ignored", {"id": 504, "product_id": 7, "properties": [{"a": 1}]}),
    ("an empty object", {}),
    # asyncpg's int4 encoder: a float truncated, a boolean as 0 or 1.
    ("a float id is truncated", {"id": 505.9, "product_id": 7}),
    ("a negative float id", {"id": -505.9, "product_id": 7}),
    ("true for an id", {"id": True, "product_id": 7}),
    ("false for a product", {"id": 506, "product_id": False}),
    ("a float product", {"id": 507, "product_id": 7.5}),
    ("the edges of int4", {"id": 2 ** 31 - 1, "product_id": -2 ** 31}),
    ("a float at the edge", {"id": 2147483647.9, "product_id": 1}),
    # Refused rows, by the column `offer_refusal` names first.
    ("no id", {"product_id": 7}),
    ("a null id", {"id": None, "product_id": 7}),
    ("a string id", {"id": "508", "product_id": 7}),
    ("a list for an id", {"id": [508], "product_id": 7}),
    ("an id past int4", {"id": 2 ** 31, "product_id": 7}),
    ("a float past int4", {"id": 1e10, "product_id": 7}),
    ("an id past u64", {"id": 10 ** 20, "product_id": 7}),
    ("no product", {"id": 509}),
    ("a string product", {"id": 510, "product_id": "7"}),
    ("a number for a sku", {"id": 511, "product_id": 7, "sku": 5}),
    ("a NUL in a sku", {"id": 512, "product_id": 7, "sku": "a\x00b"}),
    ("the id before the product", {"id": "x", "product_id": None}),
    # Payloads that stop the batch.
    ("a payload that is text", "offer"),
    ("a payload that is null", None),
    ("a payload that is a number", 5),
]


def _judged(payload: Any) -> Dict[str, Any]:
    from core.landing_rows import offer_row
    from core.pg_inventory_write import offer_refusal

    try:
        row = offer_row(payload)
    except Exception as exc:  # the type is the contract, the text is not
        return {"error": type(exc).__name__}
    why = offer_refusal(row)
    return {"row": row._asdict(),
            "refused": re.match(r"[a-z_]+", why).group(0) if why else None, "why": why}


def _transaction() -> List[str]:
    """Every statement `upsert_offers` sends for one offer, in order, through
    a pool that records them; the latch is not taken, the claim is named."""
    from core import pg_inventory_write as chain
    from core.landing_rows import OfferRow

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
            return "UPDATE 1"

        async def executemany(self, sql, args):
            sent.append(sql)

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
        asyncio.run(chain.upsert_offers([OfferRow(1, 2, None)]))
    return sent


def render() -> str:
    from core.landing_rows import OFFER_COLUMNS
    from core.pg_inventory_write import CHAIN_TABLES

    transaction = _transaction()
    upserts = [sql for sql in transaction if sql.startswith("INSERT INTO bronze.offers ")]
    stamps = [sql for sql in transaction if sql.startswith("UPDATE bronze.offers ")]
    assert len(upserts) == 1 and len(stamps) == 1, transaction
    contract = {
        "about": "Generated by tests/rust_k2_offers_contract.py from the Python app; "
                 "regenerate with `python tests/rust_k2_offers_contract.py`. Do not edit.",
        "table": "bronze.offers",
        "columns": list(OFFER_COLUMNS) + ["synced_at"],
        "upsert_sql": upserts[0],
        "synced_sql": stamps[0],
        "transaction": transaction,
        "chain_tables": list(CHAIN_TABLES),
        "parse_cases": [{"label": label, "payload": payload, "python": _judged(payload)}
                        for label, payload in CASES],
    }
    return json.dumps(contract, ensure_ascii=False, indent=1) + "\n"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
