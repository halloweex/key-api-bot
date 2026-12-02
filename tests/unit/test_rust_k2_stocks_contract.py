"""The Rust stock load's contract is what the Python app does today.

`rust/contract/stocks.json` is what
`rust/crates/ks-worker/tests/k2_stocks_contract.rs` holds the Rust port to
(plan, revision 4, К2). This holds the file to the app: a change to
`core.pg_inventory_write.stock_refusal`, to `_deduplicated`, to
`core.landing_rows.plan_stock_movements` or to the statements `upsert_stocks`
sends fails here first, with the command that regenerates the file, and the
Rust suite then fails until the port follows. The stock levels' drift sensor.
"""
from __future__ import annotations

import json

from tests.rust_k2_stocks_contract import PATH, render


def test_the_contract_is_what_python_does_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "core/pg_inventory_write.py or core/landing_rows.py moved what the stock "
        "load does. Regenerate rust/contract/stocks.json with "
        "`python tests/rust_k2_stocks_contract.py`, then make rust/crates/ks-worker "
        "follow until `cargo test -p ks-worker` passes."
    )
