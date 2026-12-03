"""The Rust buyers load's contract is what the Python app does today.

`rust/contract/buyers.json` is what
`rust/crates/ks-worker/tests/k2_buyers_contract.rs` holds the Rust port to
(plan, revision 4, К2). This holds the file to the app: a change to
`core.models.Buyer.from_api`, to `core.landing_rows.parse_buyers`, to the
refusals, to the statements `core.pg_buyers_write.upsert_buyers` sends, to
the buyers step, or to CPython's own `fromisoformat`, `float()` and `repr()`
fails here first, with the command that regenerates the file, and the Rust
suite then fails until the port follows. The buyers' drift sensor.
"""
from __future__ import annotations

import json

from tests.rust_k2_buyers_contract import PATH, render


def test_the_contract_is_what_python_does_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "core/models.py, core/landing_rows.py, core/pg_buyers_write.py, "
        "core/pg_buyer_rows.py or core/sync_service.py moved what the buyers load "
        "does. Regenerate rust/contract/buyers.json with "
        "`python tests/rust_k2_buyers_contract.py`, then make rust/crates/ks-worker "
        "follow until `cargo test -p ks-worker` passes."
    )
