"""The shared CPython builtins' contract is what this Python does today.

`rust/contract/py.json` carries the Unicode tables `ks_worker::py` reads
(decimal digits, whitespace, the cased and case-ignorable characters, the
lower- and titlecase mappings) and CPython's answers to `int(str)`,
`float(str)`, `Decimal(str)` and `str.title()` over text outside ASCII, which
`rust/crates/ks-worker/tests/py_contract.rs` holds the port to (К2 step 5a).
This holds the file to the Python the app runs: a CPython whose Unicode moved
fails here first, with the command that regenerates the file — and the Rust
suite then fails until the port follows.
"""
from __future__ import annotations

import json

from tests.rust_py_contract import PATH, render


def test_the_contract_is_what_this_python_does_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "This Python reads text otherwise than rust/contract/py.json says. "
        "Regenerate it with `python tests/rust_py_contract.py` in the image CI "
        "uses, then make rust/crates/ks-worker follow until "
        "`cargo test -p ks-worker` passes."
    )
