"""The load's contract is what this Python asks KeyCRM today.

`rust/contract/load.json` carries every question of the load, recorded from
the steps of `core.sync_service` that ask them, and the constants of
`core/keycrm.py` and `core/resilience.py`. `ks_worker::keycrm` reads the file
at build and is held to it by its own tests and by
`tests/integration/test_rust_k5_keycrm.py`. This holds the file to Python: a
question, a page size or a pause changed in Python only fails here first.
"""
from __future__ import annotations

import ast
import asyncio
import json
import re

from core import sync_service
from tests.rust_load_contract import PATH, asked_by, question_of, render


def test_the_contract_is_what_this_python_asks_today():
    assert json.loads(PATH.read_text(encoding="utf-8")) == json.loads(render()), (
        "Python asks KeyCRM otherwise than rust/contract/load.json says. "
        "Regenerate it with `python tests/rust_load_contract.py` in the image "
        "CI uses, then `cargo test -p ks-worker` and rust/harness/k5.sh."
    )


def test_the_load_asks_nothing_else():
    """Every call the load makes on the KeyCRM client: a new one is a new
    question, and belongs in STEPS and in the contract."""
    with open(sync_service.__file__, encoding="utf-8") as source:
        tree = ast.parse(source.read())
    asked = {
        (call.func.attr, call.args[0].value if call.func.attr == "paginate" else None)
        for call in ast.walk(tree)
        if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
        and ast.unparse(call.func.value) == "client"
    }
    assert asked == {
        ("paginate", "users"), ("paginate", "products"), ("paginate", "products/categories"),
        ("paginate", "order/expense-type"), ("paginate", "order"), ("fetch_all_offers", None),
        ("fetch_all_stocks", None), ("fetch_buyers_by_ids", None), ("get_order", None),
    }


def test_the_nightly_refresh_asks_the_creation_question_by_days():
    asked = question_of(asyncio.run(asked_by(
        lambda service, client: service.refresh_order_statuses(30), "filter[created_between]")))
    window = asked["params"][-1]
    assert re.fullmatch(r"\d{4}-\d\d-\d\d, \d{4}-\d\d-\d\d", window[1])
    window[1] = "{start}, {end}"
    contract = json.loads(PATH.read_text(encoding="utf-8"))
    assert asked == contract["questions"]["orders_created"]
