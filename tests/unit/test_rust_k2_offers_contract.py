"""The Rust offer load's contract is what the Python app does today.

`rust/contract/offers.json` is what
`rust/crates/ks-worker/tests/k2_offers_contract.rs` holds the Rust port to
(plan, revision 4, К2). This holds the file to the app: a change to
`core.landing_rows.offer_row`, to the refusals or to the statements
`core.pg_inventory_write.upsert_offers` sends fails here first, with the
command that regenerates the file, and the Rust suite then fails until the
port follows. The offers' drift sensor.
"""
from __future__ import annotations

import json

from tests.rust_k2_offers_contract import PATH, render


def test_the_contract_is_what_python_does_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "core/landing_rows.py or core/pg_inventory_write.py moved what the offer "
        "load does. Regenerate rust/contract/offers.json with "
        "`python tests/rust_k2_offers_contract.py`, then make rust/crates/ks-worker "
        "follow until `cargo test -p ks-worker` passes."
    )
