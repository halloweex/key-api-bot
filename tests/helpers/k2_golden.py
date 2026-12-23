"""What Python's landing writers did with every batch of the К2 harness.

Until К2 step 5c the harness ran each batch twice, through Python's writers and
through the Rust worker, and compared what each answered, the tables after it
and the marks it raised for the derivation. Step 5c deleted Python's writers.
What they did was recorded from them first, run by run, and is read here
(`tests/integration/golden/k2_live.json.gz`): the worker is held to it as it
was held to them.

Frozen. Nothing writes the file. Every batch in it is invented. When what a
landing must do changes, the harness's test says what it must do instead of
Python, for the batches that move.

A run is kept under its test's name, as `[answer, tables, marks]`; a part the
test does not compare is null. JSON has no tuples, dates or exact numbers, so
each is one key beginning with `$` (`_read`).
"""
from __future__ import annotations

import functools
import gzip
import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Dict, Tuple

PATH = Path(__file__).resolve().parents[1] / "integration" / "golden" / "k2_live.json.gz"

_READ: Dict[str, Callable[[Any], Any]] = {
    "$tuple": lambda kept: tuple(_read(item) for item in kept),
    "$at": datetime.fromisoformat,
    "$on": date.fromisoformat,
    "$number": Decimal,
    "$dict": lambda kept: {_read(key): _read(value) for key, value in kept},
}


def _read(kept: Any) -> Any:
    if isinstance(kept, list):
        return [_read(item) for item in kept]
    if isinstance(kept, dict):
        if len(kept) == 1:
            (key, value), = kept.items()
            if key in _READ:
                return _READ[key](value)
        return {key: _read(value) for key, value in kept.items()}
    return kept


@functools.cache
def runs() -> Dict[str, Any]:
    return json.loads(gzip.decompress(PATH.read_bytes()))


def of(test: str) -> Tuple[Any, Any, Any]:
    """`(answer, tables, marks)` of Python's run in the test named `test`."""
    answer, tables, marks = _read(runs()[test])
    return answer, tables, marks
