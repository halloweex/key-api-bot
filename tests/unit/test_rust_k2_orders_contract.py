"""The Rust order load's contract is what the Python app does today.

`rust/contract/orders.json` is what
`rust/crates/ks-worker/tests/k2_orders_contract.rs` holds the Rust port to
(plan, revision 4, К2). This holds the file to the app: a change to
`core.landing_rows.landed_orders`, `core.models.Order`, the refusals in
`core.pg_orders_write`, the statements `upsert_orders_with_expenses` sends or
the CPython builtins the parse calls fails here first, with the command that
regenerates the file, and the Rust suite then fails until the port follows.
The order load's drift sensor.
"""
from __future__ import annotations

import json

from tests.rust_k2_orders_contract import PATH, render


def test_the_contract_is_what_python_does_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "core/landing_rows.py, core/models.py, core/pg_orders_write.py or core/pg_landing.py "
        "moved what the order load does. Regenerate rust/contract/orders.json with "
        "`python tests/rust_k2_orders_contract.py`, then make rust/crates/ks-worker "
        "follow until `cargo test -p ks-worker` passes."
    )
