"""The Rust managers load's contract is what the Python app does today.

`rust/contract/managers.json` is what
`rust/crates/ks-worker/tests/k2_managers_contract.rs` holds the Rust port to
(plan, revision 4, К2). This holds the file to the app: a change to
`core.landing_rows.manager_row`, to the refusals or to the statements
`core.pg_managers_write.upsert_managers` sends fails here first, with the
command that regenerates the file, and the Rust suite then fails until the
port follows. The managers' drift sensor.
"""
from __future__ import annotations

import json

from tests.rust_k2_managers_contract import PATH, render


def test_the_contract_is_what_python_does_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "core/landing_rows.py or core/pg_managers_write.py moved what the managers "
        "load does. Regenerate rust/contract/managers.json with "
        "`python tests/rust_k2_managers_contract.py`, then make rust/crates/ks-worker "
        "follow until `cargo test -p ks-worker` passes."
    )
