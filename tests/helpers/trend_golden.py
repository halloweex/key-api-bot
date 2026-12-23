"""What the Python app answered to `GET /api/revenue/trend`, in full.

The Rust service (`rust/crates/ks-api`) was held to the Python app request by
request until the app's copy of the route was deleted. Its answers were
recorded from it first, over every request of the harness
(tests/integration/test_rust_pilot_trend.py) and on the harness's seed
(tests/rust_pilot_fixture.py): `tests/integration/golden/rust_trend.json.xz`.
The service is held to them as it was held to the app.

Frozen. Nothing writes the file. Every order behind it is invented, and every
request is asked at an instant the harness pins, so it holds on any day. When
the chart must answer something else, the harness says what instead of Python,
for the requests that move.

In the file, `answers` is instant -> query -> an index into `bodies`, and a
body is `[status, content type, Vary, text]`, kept once however many requests
it answers. xz and not gz: the texts repeat the same days over and over, and
11 MB of them are 282 KB instead of 908.
"""
from __future__ import annotations

import functools
import json
import lzma
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Tuple

PATH = Path(__file__).resolve().parents[1] / "integration" / "golden" / "rust_trend.json.xz"


@dataclass(frozen=True)
class Answer:
    """One recorded answer, its parts under the names `httpx.Response` uses."""
    status_code: int
    headers: Mapping[str, Optional[str]]
    content: bytes

    @property
    def text(self) -> str:
        return self.content.decode()

    def json(self) -> Any:
        return json.loads(self.content)


@functools.cache
def _file() -> Dict[str, Any]:
    return json.loads(lzma.decompress(PATH.read_bytes()))


@functools.cache
def answers() -> Dict[Tuple[str, str], Answer]:
    """(query string, the instant it was asked at) -> Python's answer."""
    kept = _file()
    bodies = [Answer(status, {"content-type": content_type, "vary": vary}, text.encode())
              for status, content_type, vary, text in kept["bodies"]]
    return {(query, now): bodies[i]
            for now, queries in kept["answers"].items() for query, i in queries.items()}


# ─── How two answers are compared ───────────────────────────────────────────

def first_difference(a: Any, b: Any, path: str = "$") -> Optional[str]:
    """Where two parsed bodies part, typed: `0` is not `0.0`, nor `-0.0`."""
    if type(a) is not type(b):
        return f"{path}: {a!r} against {b!r}"
    if isinstance(a, dict):
        for key in sorted(set(a) | set(b)):
            if key not in a or key not in b:
                return f"{path}.{key}: only on one side"
            found = first_difference(a[key], b[key], f"{path}.{key}")
            if found:
                return found
        return None
    if isinstance(a, list):
        if len(a) != len(b):
            return f"{path}: {len(a)} items against {len(b)}"
        for i, (x, y) in enumerate(zip(a, b)):
            found = first_difference(x, y, f"{path}[{i}]")
            if found:
                return found
        return None
    return None if repr(a) == repr(b) else f"{path}: {a!r} against {b!r}"


def differs(expected: Any, got: Any) -> Optional[str]:
    """How `got` differs from `expected`, or None: the status, the content
    type, `Vary`, and the JSON once keys are sorted. Either is a response or a
    recorded `Answer`."""
    if expected.status_code != got.status_code:
        return f"status {expected.status_code} against {got.status_code}: {got.text[:200]}"
    # `Vary` is GZipMiddleware's `Accept-Encoding`, which the app's stack puts
    # on every answer with a body and the service sets without compressing
    # (`vary` in its http.rs).
    for name in ("content-type", "vary"):
        if expected.headers.get(name) != got.headers.get(name):
            return f"{name} {expected.headers.get(name)!r} against {got.headers.get(name)!r}"
    try:
        a, b = json.loads(expected.content), json.loads(got.content)
    except ValueError:
        return "a body that is not JSON"
    canonical = [json.dumps(x, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
                 for x in (a, b)]
    if canonical[0] == canonical[1]:
        return None
    return first_difference(a, b) or "the same values, differently serialised"
