"""What Python's `ch_sync` did over К1's fixture, recorded before it was deleted.

Until К1's last step the harness ran the hourly copy twice over one Postgres,
Python's and the Rust worker's, and compared every statement sent to
ClickHouse, the tables it left, the state rows and the answer. Python's went
in that step. What it did was recorded from it first, on the commit before,
and is read here (`tests/integration/golden/k1_ch_sync.json`): the worker is
held to it as it was held to Python.

Frozen. Nothing writes the file, and every order and version in it is invented
(`tests/rust_k1_fixture.py`). A run is kept under its name: the answer, the
statements in order (a text's number in `texts`, how many rows it carried and
their digest), `meta.mirror_state`'s rows, and each table's count and digest.
Rows are digested sorted: Postgres hands them over in no order it promises.

WHEN THE COPY MUST CHANGE. A change to Silver's projection or to a Gold
measure moves the rows, and the harness fails here. Its runs also hold the
copy to Postgres' own Silver and Gold, cell by cell, so when only the digests
moved and that comparison passes, the worker followed the change: the new
values, which the failure prints, replace these.
"""
from __future__ import annotations

import functools
import hashlib
import json
import re
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

PATH = Path(__file__).resolve().parents[1] / "integration" / "golden" / "k1_ch_sync.json"

# A statement and the rows it carried, as the worker's `--dump` lists them.
Sent = List[Tuple[str, Optional[bytes]]]


@functools.cache
def _recorded() -> Dict[str, Any]:
    return json.loads(PATH.read_text(encoding="utf-8"))


def run(name: str) -> Dict[str, Any]:
    """One recorded run, its statements as `(text, rows, digest)`."""
    kept = _recorded()["runs"][name]
    texts = _recorded()["texts"]
    return {
        "answer": kept["answer"],
        "statements": [(texts[i], rows, digest) for i, rows, digest in kept["statements"]],
        "states": {row: tuple(values) for row, values in kept["states"].items()},
        "tables": {table: tuple(kept_as) for table, kept_as in kept.get("tables", {}).items()},
    }


def _digest(lines: Iterable[bytes]) -> str:
    return hashlib.sha256(b"\n".join(sorted(lines))).hexdigest()


def statements(sent: Sent) -> List[Tuple[str, Optional[int], Optional[str]]]:
    """What was sent, in the shape a run keeps it."""
    out: List[Tuple[str, Optional[int], Optional[str]]] = []
    for sql, body in sent:
        if body is None:
            out.append((sql, None, None))
            continue
        lines = body.split(b"\n")
        assert lines.pop() == b"", f"{sql[:80]!r} carried a body that ends mid-row"
        out.append((sql, len(lines), _digest(lines)))
    return out


def answer(said: Dict[str, Any]) -> Dict[str, Any]:
    """The run's answer with each error down to ClickHouse's code: the rest of
    its text is the client's, and the two clients' differ."""
    def part(of: Dict[str, Any]) -> Dict[str, Any]:
        out = {k: v for k, v in of.items() if k not in ("error", "history")}
        if "error" in of:
            code = re.search(r"Code: \d+", of["error"])
            out["error"] = code.group(0) if code else "unreachable"
        return out
    return {**part(said), "history": part(said["history"])}


def table(text: str) -> Tuple[int, str]:
    """A table as ClickHouse prints it, sorted by its key."""
    return text.count("\n"), hashlib.sha256(text.encode("utf-8")).hexdigest()
