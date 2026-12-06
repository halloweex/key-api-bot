"""The Rust gender classifier's tables and contract are what Python does today.

`core/gender.py` and its Rust copy (`rust/crates/ks-worker/src/gender.rs`)
must decide every name alike: the hourly derivation keeps Python's, the
buyers' live write will use Rust's, and a verdict the two disagree on is a
customer labelled twice. Two files stand between them, both written by
`tests/rust_gender_contract.py` (the module's docs):

* `rust/contract/gender_tables.json`, which the Rust copy embeds and reads at
  run time — Python's tables, and what CPython does to the text;
* `rust/contract/gender.json`, which `cargo test -p ks-worker` holds it to —
  Python's tokens, roles and verdict for every case, and the digest of
  `core/gender.py`'s code, which the Rust copy pins.

A change to `core/gender.py`, `core/gender_data.py`, `RULES_VERSION` or the
interpreter's Unicode fails here first, with the command that regenerates
both; the Rust suite then fails until the copy follows. And the cases must
keep reaching every line of the classifier, so a branch added in Python
without a case fails here too. The gender drift sensor.
"""
from __future__ import annotations

import inspect
import json
import pathlib
import sys
import types
import unicodedata
from typing import Any, Dict, Set

from tests.rust_gender_contract import (
    PATH, TABLES_PATH, cases, render, render_tables, verdict_values,
)

REGENERATE = (
    "core/gender.py, core/gender_data.py, RULES_VERSION or the interpreter's "
    "Unicode moved what the classifier does. Regenerate rust/contract/gender.json "
    "and rust/contract/gender_tables.json with `python tests/rust_gender_contract.py` "
    "(Python 3.14, as CI runs it), then make rust/crates/ks-worker/src/gender.rs "
    "follow until `cargo test -p ks-worker` passes."
)

# The lines no name can reach, each with the reason. `_given_morphology` is
# only ever handed a token (never empty) or its homoglyph rendering (one
# letter for one letter), so its empty-token guard never fires. And the two
# male exception lists are folded into `_MALE` at import, so every key they
# hold that is not unisex is in the dictionary, which answers first: on the
# given name by `_lookup`, and on a role-free row by `_known`, which makes it
# no role-free row. The Rust copy keeps all three, as Python does.
UNREACHABLE = {
    'return None, "empty"',
    'return "m", "exception_male_vowel"',
    'return "m", "exception_male_o"',
}
# Run once at import to build the tables, never by `classify`.
IMPORT_TIME = {"at_least", "_fold_all"}


def _differences(stored: Dict[str, Any], fresh: Dict[str, Any]) -> str:
    """Each entry that differs, and its first difference: enough to act on
    from a CI log. A patch release of CPython can answer differently (3.14.2
    and a later 3.14 already part on `datetime.fromisoformat`), and the
    interpreter that disagrees may not be the one on the laptop."""
    lines = [f"this run: Python {sys.version.split()[0]}, "
             f"Unicode {unicodedata.unidata_version}"]
    for key in sorted(set(stored) | set(fresh)):
        old, new = stored.get(key), fresh.get(key)
        if old == new:
            continue
        if isinstance(old, list) and isinstance(new, list):
            at = next((i for i, (a, b) in enumerate(zip(old, new)) if a != b),
                      min(len(old), len(new)))
            shown = [json.dumps(side[at] if at < len(side) else None, ensure_ascii=False)[:300]
                     for side in (old, new)]
            lines.append(f"{key}: {len(old)} entries stored, {len(new)} now; "
                         f"first difference at {at}: {shown[0]} -> {shown[1]}")
        else:
            lines.append(f"{key}: {json.dumps(old, ensure_ascii=False)[:300]} -> "
                         f"{json.dumps(new, ensure_ascii=False)[:300]}")
    return "\n".join(lines)


def test_the_tables_are_what_python_holds_today():
    stored = json.loads(TABLES_PATH.read_text(encoding="utf-8"))
    fresh = json.loads(render_tables())
    assert stored == fresh, f"{REGENERATE}\n{_differences(stored, fresh)}"


def test_the_contract_is_what_python_does_today():
    stored = json.loads(PATH.read_text(encoding="utf-8"))
    fresh = json.loads(render())
    assert stored == fresh, f"{REGENERATE}\n{_differences(stored, fresh)}"


def _executable(code: types.CodeType) -> Set[int]:
    lines = {line for _, _, line in code.co_lines() if line is not None}
    lines.discard(code.co_firstlineno)
    for const in code.co_consts:
        if isinstance(const, types.CodeType):
            lines |= _executable(const)
    return lines


def test_the_cases_reach_every_line_of_the_classifier():
    """A branch Python gains without a case in the contract is a branch the
    Rust copy is never held to. Every function `classify` can reach, every
    line of it, by the contract's own names. Mutation: drop the cases of one
    layer, or add a branch to `core/gender.py`."""
    from core import gender

    path = pathlib.Path(gender.__file__).resolve()
    functions = [obj for name, obj in vars(gender).items()
                 if inspect.isfunction(obj) and obj.__module__ == gender.__name__
                 and name not in IMPORT_TIME]
    executable: Set[int] = set()
    for function in functions:
        executable |= _executable(function.__code__)
    executed: Set[int] = set()

    def local(frame, event, arg):
        if event == "line":
            executed.add(frame.f_lineno)
        return local

    def tracer(frame, event, arg):
        if pathlib.Path(frame.f_code.co_filename).resolve() == path:
            return local
        return None

    previous = sys.gettrace()
    sys.settrace(tracer)
    try:
        for _, name, _ in cases():
            gender.classify(name)
    finally:
        sys.settrace(previous)
    source = path.read_text(encoding="utf-8").splitlines()
    missed = {source[line - 1].strip() for line in executable - executed}
    assert missed == UNREACHABLE, sorted(missed - UNREACHABLE)


def test_every_dictionary_entry_is_in_a_case():
    """Every word of every table in `core/gender_data.py`, as written there,
    is a token of some case's name. Mutation: drop a block from the sweep."""
    from core import gender_data

    tokens = {token for _, name, _ in cases() if name for token in name.split()}
    blocks = [name for name, value in vars(gender_data).items()
              if name.isupper() and isinstance(value, str) and gender_data._words(value)]
    assert len(blocks) == 12, blocks
    missing = {(block, word) for block in blocks
               for word in gender_data._words(getattr(gender_data, block))
               if word not in tokens and word[:1].upper() + word[1:] not in tokens}
    assert not missing, sorted(missing)


def test_every_method_and_role_is_in_a_case():
    """The values a verdict can carry, read from `classify`'s own calls:
    each one is in the contract, so the Rust copy is held to each."""
    contract = json.loads(PATH.read_text(encoding="utf-8"))
    values = verdict_values()
    seen_methods = {case["verdict"][1] for case in contract["cases"]}
    seen_roles = {case["verdict"][3] for case in contract["cases"]} - {None}
    assert seen_methods == set(values["methods"])
    assert seen_roles == set(values["decided_from"])
    genders = {case["verdict"][0] for case in contract["cases"]}
    assert genders == {None, *contract["genders"]}
    confidences = {case["verdict"][2] for case in contract["cases"]}
    assert confidences == {None, *contract["confidence_ladder"]}
