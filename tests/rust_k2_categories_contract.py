"""The contract the Rust category load (rust/crates/ks-worker) is held to.

The plan's К2 (revision 4): chain 6's category tree ported to Rust and
written beside `bronze.categories` before it ever writes it. What the load
does that is a text or a rule is exported here, from the Python modules that
own it, into `rust/contract/categories.json`:

* the table and its columns (`core.landing_rows.CATEGORY_COLUMNS`) and the
  name of a payload without one;
* every statement `core.pg_catalogue_write.upsert_categories` sends in its
  transaction, in order: the upsert, which the port sends into its shadow;
  the watermark, whose statement stamps the shadow's state row too; and the
  chain's own, which it leaves to the switch;
* what `core.landing_rows.category_row` makes of every payload below, and the
  column `core.pg_catalogue_write._refusal` refuses it on, if any.

`rust/crates/ks-worker/tests/k2_categories_contract.rs` holds the Rust side
to the file, and `tests/unit/test_rust_k2_categories_contract.py` holds the
file to the app: a change to the parse, the refusals or the transaction fails
the Python suite until the file is regenerated, and then the Rust suite until
Rust follows. The batch's rules (the later payload of an id, id order, a
batch refused whole, an empty one writing nothing) and the write itself are
the harness's to prove against a real Postgres
(`tests/integration/test_rust_k2_categories.py`).

Every payload is synthetic: the repository is public.

Regenerate (in the Python image CI uses):

    python tests/rust_k2_categories_contract.py
"""
from __future__ import annotations

import asyncio
import json
import pathlib
import sys
from typing import Any, Dict, List, Tuple
from unittest.mock import AsyncMock, patch

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "categories.json"

# The chain's claim of its owner rows, patched out and named in its place.
CLAIM = "<chain_latch.claim>"

# Every shape `category_row` and `_refusal` distinguish.
CASES: List[Tuple[str, Any]] = [
    # The shapes KeyCRM serves.
    ("a root category", {"id": 1, "name": "Догляд за обличчям"}),
    ("a child", {"id": 2, "name": "Креми", "parent_id": 1}),
    ("a null parent", {"id": 3, "name": "Root", "parent_id": None}),
    ("extra fields are ignored",
     {"id": 4, "name": "x", "slug": "x", "nested": {"a": [1, {"b": None}]}}),
    # The name.
    ("no name is Unknown", {"id": 10}),
    ("an empty name is kept", {"id": 11, "name": ""}),
    ("a space is kept", {"id": 12, "name": " "}),
    ("an empty object", {}),
    # Refused, by the column `_refusal` names.
    ("a null name", {"id": 20, "name": None}),
    ("a number for a name", {"id": 21, "name": 5}),
    ("true for a name", {"id": 22, "name": True}),
    ("a list for a name", {"id": 23, "name": ["x"]}),
    ("an object for a name", {"id": 24, "name": {"uk": "x"}}),
    ("a NUL in a name", {"id": 25, "name": "a\x00b"}),
    ("no id", {"name": "x"}),
    ("a null id", {"id": None, "name": "x"}),
    ("a string id", {"id": "26", "name": "x"}),
    ("a float id", {"id": 27.0, "name": "x"}),
    ("a float id with a fraction", {"id": 28.5, "name": "x"}),
    ("true for an id", {"id": True, "name": "x"}),
    ("false for an id", {"id": False, "name": "x"}),
    ("a list for an id", {"id": [29], "name": "x"}),
    ("an id past int4", {"id": 2 ** 31, "name": "x"}),
    ("an id below int4", {"id": -2 ** 31 - 1, "name": "x"}),
    ("an id past u64", {"id": 10 ** 20, "name": "x"}),
    ("a string parent", {"id": 30, "name": "x", "parent_id": "1"}),
    ("a float parent", {"id": 31, "name": "x", "parent_id": 1.0}),
    ("true for a parent", {"id": 32, "name": "x", "parent_id": True}),
    ("a list for a parent", {"id": 33, "name": "x", "parent_id": [1]}),
    ("a parent past int4", {"id": 34, "name": "x", "parent_id": 2 ** 31}),
    ("the id is judged before the name", {"id": "35", "name": None}),
    ("the name before the parent", {"id": 36, "name": 5, "parent_id": "1"}),
    # The edges of int4.
    ("the largest id and parent", {"id": 2 ** 31 - 1, "name": "Max", "parent_id": 2 ** 31 - 1}),
    ("the smallest id and parent", {"id": -2 ** 31, "name": "Min", "parent_id": -2 ** 31}),
    ("zero", {"id": 0, "name": "Zero", "parent_id": 0}),
    # Payloads that stop the batch.
    ("a payload that is text", "category"),
    ("a payload that is a list", [1, 2]),
    ("a payload that is null", None),
    ("a payload that is a number", 5),
    ("a payload that is true", True),
]


def _judged(payload: Any) -> Dict[str, Any]:
    from core.landing_rows import category_row
    from core.pg_catalogue_write import CATEGORIES, _refusal

    try:
        row = category_row(payload)
    except Exception as exc:  # the type is the contract, the text is not
        return {"error": type(exc).__name__}
    why = _refusal(CATEGORIES, [row])
    # "<table> id <repr>: <column> is …": the column after the last ": ".
    return {"row": {"id": row.id, "name": row.name, "parent_id": row.parent_id},
            "refused": why.rsplit(": ", 1)[1].split(" ", 1)[0] if why else None,
            "why": why}


def _transaction() -> List[str]:
    """Every statement `upsert_categories` sends for one category, in order,
    through a pool that records them. The latch is not taken, the claim is
    named rather than run, and the chain's record reads as empty."""
    from core import pg_catalogue_write as chain
    from core.landing_rows import CategoryRow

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
            # The record, locked; then `last_ok_at` before this write.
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

    with patch.object(chain, "_pool", AsyncMock(return_value=_Pool())), \
            patch.object(chain, "_latch", return_value="stamp"), \
            patch.object(chain.chain_latch, "claim", new=_claim):
        asyncio.run(chain.upsert_categories([CategoryRow(1, "x", None)]))
    return sent


def render() -> str:
    from core.landing_rows import CATEGORY_COLUMNS, category_row
    from core.pg_catalogue_write import CATEGORIES
    from core.pg_landing import WATERMARK_OK_SQL

    transaction = _transaction()
    upserts = [sql for sql in transaction if sql.startswith(f"INSERT INTO {CATEGORIES} ")]
    watermarks = [sql for sql in transaction if sql == WATERMARK_OK_SQL]
    assert len(upserts) == 1 and len(watermarks) == 1, transaction
    contract = {
        "about": "Generated by tests/rust_k2_categories_contract.py from the Python app; "
                 "regenerate with `python tests/rust_k2_categories_contract.py`. Do not edit.",
        "table": CATEGORIES,
        "columns": list(CATEGORY_COLUMNS),
        "unknown_name": category_row({"id": 1}).name,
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
