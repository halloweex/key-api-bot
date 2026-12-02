"""The contract the Rust managers load (rust/crates/ks-worker) is held to.

The plan's К2 (revision 4): chain 5's managers ported to Rust and written
beside `bronze.managers` and `app.manager_classifications` before they ever
write them. What the load does that is a text or a rule is exported here,
from the Python modules that own it, into `rust/contract/managers.json`:

* the two tables, the row's fields (`core.landing_rows.ManagerRow`), the
  retail seed (`core.duckdb_constants.RETAIL_MANAGER_IDS`) and the name of a
  payload without one;
* every statement `core.pg_managers_write.upsert_managers` sends in its
  transaction, in order: the upsert and the baseline, which the port sends
  into its shadows, and the chain's own, which it leaves to the switch;
* what `core.landing_rows.manager_row` makes of every payload below, and the
  column `core.pg_managers_write._refusal` refuses the row on, if any.

`rust/crates/ks-worker/tests/k2_managers_contract.rs` holds the Rust side to
the file, and `tests/unit/test_rust_k2_managers_contract.py` holds the file
to the app: a change to the parse, the refusals or the transaction fails the
Python suite until the file is regenerated, and then the Rust suite until
Rust follows. The batch's rules (the later payload of an id, id order, a
batch refused whole) and the write itself are the harness's to prove against
a real Postgres (`tests/integration/test_rust_k2_managers.py`).

Every payload is synthetic: the repository is public.

Regenerate (in the Python image CI uses):

    python tests/rust_k2_managers_contract.py
"""
from __future__ import annotations

import asyncio
import json
import pathlib
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Tuple
from unittest.mock import AsyncMock, patch

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "managers.json"

# The chain's claim of its owner rows, patched out and named in its place.
CLAIM = "<chain_latch.claim>"

# Every shape `manager_row` and `_refusal` distinguish.
CASES: List[Tuple[str, Any]] = [
    # The shapes KeyCRM serves.
    ("a manager", {"id": 101, "name": "Тестовий Менеджер", "email": "m101@example.com",
                   "status": "active"}),
    ("a blocked manager without an email",
     {"id": 102, "name": "Blocked", "email": None, "status": "blocked"}),
    ("a pending manager", {"id": 103, "name": "Pending", "status": "pending"}),
    # The seed: an id in the list, and one beside it.
    *[(f"retail id {i} is seeded", {"id": i, "name": f"Retail {i}"})
      for i in (4, 8, 11, 16, 17, 19, 22)],
    ("an id beside the list is not seeded", {"id": 5, "name": "x"}),
    ("zero is not seeded", {"id": 0, "name": "Zero"}),
    # The name's fallbacks: `name or full_name`, then Unknown.
    ("full_name when name is absent", {"id": 110, "full_name": "Full Name"}),
    ("full_name when name is empty", {"id": 111, "name": "", "full_name": "Full Name"}),
    ("full_name when name is null", {"id": 112, "name": None, "full_name": "Full Name"}),
    ("full_name when name is zero", {"id": 113, "name": 0, "full_name": "Full Name"}),
    ("full_name when name is 0.0", {"id": 114, "name": 0.0, "full_name": "Full Name"}),
    ("full_name when name is false", {"id": 115, "name": False, "full_name": "Full Name"}),
    ("full_name when name is an empty list", {"id": 116, "name": [], "full_name": "Full Name"}),
    ("full_name when name is an empty object", {"id": 117, "name": {}, "full_name": "Full Name"}),
    ("Unknown without either", {"id": 118}),
    ("Unknown when name is null and full_name absent", {"id": 119, "name": None}),
    ("Unknown when name is empty and full_name absent", {"id": 120, "name": ""}),
    ("a space is a true name", {"id": 121, "name": " ", "full_name": "Full Name"}),
    ("name wins over full_name", {"id": 122, "name": "Name", "full_name": "Full Name"}),
    ("extra fields are ignored",
     {"id": 123, "name": "x", "role": "admin", "nested": {"a": [1, {"b": None}]}}),
    ("an empty object", {}),
    # Rows `_refusal` refuses, by the column it names first.
    ("a null full_name is a null name", {"id": 130, "full_name": None}),
    ("a null name and a null full_name", {"id": 131, "name": None, "full_name": None}),
    ("a number for a name", {"id": 132, "name": 5}),
    ("true for a name", {"id": 133, "name": True}),
    ("a list for a name", {"id": 134, "name": ["x"]}),
    ("an object for a name", {"id": 135, "name": {"first": "x"}}),
    ("a number for full_name", {"id": 136, "full_name": 7}),
    ("a NUL in a name", {"id": 137, "name": "a\x00b"}),
    ("a NUL in full_name", {"id": 138, "full_name": "a\x00b"}),
    ("a number for an email", {"id": 139, "name": "x", "email": 7}),
    ("a NUL in an email", {"id": 140, "name": "x", "email": "a\x00b"}),
    ("a list for a status", {"id": 141, "name": "x", "status": ["active"]}),
    ("true for a status", {"id": 142, "name": "x", "status": True}),
    ("no id", {"name": "x"}),
    ("a null id", {"id": None, "name": "x"}),
    ("a string id", {"id": "143", "name": "x"}),
    ("a float id", {"id": 144.0, "name": "x"}),
    ("a float id with a fraction", {"id": 145.5, "name": "x"}),
    ("true for an id", {"id": True, "name": "x"}),
    ("false for an id", {"id": False, "name": "x"}),
    ("a list for an id", {"id": [146], "name": "x"}),
    ("an id past int4", {"id": 2 ** 31, "name": "x"}),
    ("an id below int4", {"id": -2 ** 31 - 1, "name": "x"}),
    ("an id past u64", {"id": 10 ** 20, "name": "x"}),
    ("a retail float id is seeded and refused", {"id": 4.0, "name": "x"}),
    ("the id is judged before the name", {"id": "147", "name": 5}),
    ("the name before the email", {"id": 148, "name": 5, "email": 7}),
    ("the email before the status", {"id": 149, "name": "x", "email": 7, "status": 7}),
    # The edges of int4.
    ("the largest int4", {"id": 2 ** 31 - 1, "name": "Max"}),
    ("the smallest int4", {"id": -2 ** 31, "name": "Min"}),
    # Payloads that stop the batch.
    ("a payload that is text", "manager"),
    ("a payload that is a list", [1, 2]),
    ("a payload that is null", None),
    ("a payload that is a number", 5),
    ("a payload that is true", True),
]


def _judged(payload: Any) -> Dict[str, Any]:
    from core.landing_rows import manager_row
    from core.pg_managers_write import _refusal

    try:
        row = manager_row(payload)
    except Exception as exc:  # the type is the contract, the text is not
        return {"error": type(exc).__name__}
    why = _refusal(row)
    return {"row": {"id": row.id, "name": row.name, "email": row.email,
                    "status": row.status, "is_retail": row.is_retail},
            "refused": why.split(" ", 1)[0] if why else None,
            "why": why}


def _transaction() -> List[str]:
    """Every statement `upsert_managers` sends for one manager, in order,
    through a pool that records them. The latch is not taken, and the claim
    is named rather than run."""
    from core import pg_managers_write as chain
    from core.landing_rows import ManagerRow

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

        async def fetchval(self, sql, *args):
            sent.append(sql)
            return "5s"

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
        asyncio.run(chain.upsert_managers(
            [ManagerRow(1, "x", None, None, False)],
            set_at=datetime(2001, 1, 1, tzinfo=timezone.utc)))
    return sent


def render() -> str:
    from core.duckdb_constants import RETAIL_MANAGER_IDS
    from core.landing_rows import ManagerRow, manager_row
    from core.pg_managers_write import CHAIN_TABLES

    transaction = _transaction()
    upserts = [sql for sql in transaction if sql.startswith(f"INSERT INTO {CHAIN_TABLES[0]} ")]
    baselines = [sql for sql in transaction if sql.startswith(f"INSERT INTO {CHAIN_TABLES[1]} ")]
    assert len(upserts) == 1 and len(baselines) == 1, transaction
    contract = {
        "about": "Generated by tests/rust_k2_managers_contract.py from the Python app; "
                 "regenerate with `python tests/rust_k2_managers_contract.py`. Do not edit.",
        "tables": list(CHAIN_TABLES),
        "columns": list(ManagerRow._fields),
        "retail_manager_ids": list(RETAIL_MANAGER_IDS),
        "unknown_name": manager_row({"id": 1}).name,
        "upsert_sql": upserts[0],
        "baseline_sql": baselines[0],
        "transaction": transaction,
        "parse_cases": [{"label": label, "payload": payload, "python": _judged(payload)}
                        for label, payload in CASES],
    }
    return json.dumps(contract, ensure_ascii=False, indent=1) + "\n"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
