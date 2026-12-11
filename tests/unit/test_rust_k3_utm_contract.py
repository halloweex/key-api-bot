"""The Rust UTM parse's contract is what the Python app does today.

`rust/contract/utm.json` is what `rust/crates/ks-worker/tests/k3_utm_contract.rs`
holds the Rust port to (the plan, revision 4, К3). This holds the file to the
app: a change to `core/utm_classify.py` — a rule, a pattern, the row's shape,
`RULE_VERSION` — or to the golden's comments fails here first, with the
command that regenerates the file, and the Rust suite then fails until the
port follows. A rule change is a reclassify decision (OD-06) in Python; this
makes it one for the worker's copy too.
"""
from __future__ import annotations

import json

from tests.rust_k3_utm_contract import PATH, render


def test_the_contract_is_what_python_does_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "core/utm_classify.py moved what the UTM parse writes for a comment. "
        "Regenerate rust/contract/utm.json with `python tests/rust_k3_utm_contract.py` "
        "in the image CI uses, then make rust/crates/ks-worker follow until "
        "`cargo test -p ks-worker` passes."
    )
