"""The Rust product load's contract is what the Python app does today.

`rust/contract/products.json` is what
`rust/crates/ks-worker/tests/k2_products_contract.rs` holds the Rust port to
(plan, revision 4, К2). This holds the file to the app: a change to
`core.landing_rows.product_row`, to the refusals or to the statements
`core.pg_catalogue_write.upsert_products` sends fails here first, with the
command that regenerates the file, and the Rust suite then fails until the
port follows. The catalogue's drift sensor.
"""
from __future__ import annotations

import json

from tests.rust_k2_products_contract import PATH, render


def test_the_contract_is_what_python_does_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "core/landing_rows.py or core/pg_catalogue_write.py moved what the product "
        "load does. Regenerate rust/contract/products.json with "
        "`python tests/rust_k2_products_contract.py`, then make rust/crates/ks-worker "
        "follow until `cargo test -p ks-worker` passes."
    )
