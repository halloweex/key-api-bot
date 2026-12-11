"""The Rust derivation's contract is what the Python job does today.

`rust/contract/derive.json` is what `rust/crates/ks-worker/tests/k3_derive_contract.rs`
holds the Rust port to (the plan, revision 4, К3): every statement the
`pg_warehouse_derive` job sends, recorded from Python's own steps, and
`pg_derivation.due`'s answers. A change to any of those steps fails here
first, with the command that regenerates the file, and the Rust suite then
fails until the port follows.
"""
from __future__ import annotations

import json
from pathlib import Path

from tests.rust_k3_derive_contract import PATH, render

REPO = Path(__file__).resolve().parents[2]


def test_the_contract_is_what_python_does_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "The pg_warehouse_derive job moved what it sends or decides. Regenerate "
        "rust/contract/derive.json with `python tests/rust_k3_derive_contract.py` "
        "in the image CI uses, then make rust/crates/ks-worker follow until "
        "`cargo test -p ks-worker` passes."
    )


def test_the_floor_is_the_jobs():
    """The floor is read inline by the job (`_run_pg_derivation`); the
    contract names its variable and default, and this holds them to it."""
    contract = json.loads(PATH.read_text(encoding="utf-8"))
    source = (REPO / "core" / "scheduler.py").read_text(encoding="utf-8")
    spelled = f'os.getenv("{contract["floor_env"]}", "{contract["floor_default_s"]}")'
    assert source.count(spelled) == 1, spelled
