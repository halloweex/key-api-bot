"""The ClickHouse plumbing of the modules that read it, in one home.

Extracted from ch_gold/ch_silver/ch_history after the review counted the
duplicates — in a series whose own manifest is «одно определение — один дом».
The per-table pieces stay where they belong (each copy owns its column list
and type map); what lives here is what was the same text three times: the HTTP
client and the parser of what it answers.

It reads. The Rust worker writes (`rust/crates/ks-worker`): the TSV renderer,
`ensure_database` and the `meta.mirror_state` stamps stood here until К1's
last step deleted Python's ship, and are the worker's now (`ks-core`'s `tsv`
and `watermark`, held to the texts recorded in `rust/contract/ch_sync.json`).

The HTTP client: httpx because it is already in the lock, credentials as
headers so they cannot leak into a logged query string, a fresh client per
statement because at a few statements an hour connection reuse buys nothing
worth a pooled resource's lifecycle.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Sequence, Tuple

URL_ENV = "KS_CH_URL"
USER_ENV = "KS_CH_USER"
PASSWORD_ENV = "KS_CH_PASSWORD"

TIMEOUT_S = 30.0


def configured() -> bool:
    return bool(os.getenv(URL_ENV, "").strip())


def _auth_headers() -> Dict[str, str]:
    headers = {"X-ClickHouse-User": os.getenv(USER_ENV, "ks_app").strip() or "ks_app"}
    password = os.getenv(PASSWORD_ENV, "")
    if password:
        headers["X-ClickHouse-Key"] = password
    return headers


async def execute(sql: str) -> str:
    """One ClickHouse HTTP round trip, the statement as the request's body."""
    import httpx

    url = os.getenv(URL_ENV, "").strip().rstrip("/") + "/"
    async with httpx.AsyncClient(timeout=TIMEOUT_S) as client:
        response = await client.post(
            url, content=sql.encode("utf-8"), headers=_auth_headers(),
        )
    if response.status_code != 200:
        raise RuntimeError(
            f"ClickHouse HTTP {response.status_code}: {response.text[:300]}"
        )
    return response.text


# ─── TSV, parsed by each table's own type map ────────────────────────────────
#
# Type keys: int · decimal · str · date · bool · ts (DateTime, seconds, UTC).

# ClickHouse's own TabSeparated escapes (L2-12). It writes \b, \f and \0 for
# backspace, form feed and NUL, and this read `\b` back as a plain "b": a
# promocode with a control character in it came back from the round trip as
# another string, and the zero-tolerance comparison blamed the copy.
_UNESCAPES = {"t": "\t", "n": "\n", "r": "\r", "\\": "\\",
              "b": "\x08", "f": "\x0c", "0": "\x00"}


def unescape(value: str) -> str:
    out: List[str] = []
    i = 0
    while i < len(value):
        ch = value[i]
        if ch == "\\" and i + 1 < len(value):
            nxt = value[i + 1]
            out.append(_UNESCAPES.get(nxt, nxt))
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def parse_tsv(
    text: str,
    columns: Sequence[str],
    types: Dict[str, str],
) -> List[Tuple[Any, ...]]:
    rows: List[Tuple[Any, ...]] = []
    for line in text.split("\n"):
        if not line:
            continue
        typed: List[Any] = []
        for name, cell in zip(columns, line.split("\t")):
            kind = types[name]
            if cell == "\\N":
                typed.append(None)
            elif kind == "bool":
                typed.append(cell == "true")
            elif kind == "ts":
                typed.append(
                    datetime.strptime(cell, "%Y-%m-%d %H:%M:%S")
                    .replace(tzinfo=timezone.utc)
                )
            elif kind == "date":
                typed.append(date.fromisoformat(cell))
            elif kind == "decimal":
                typed.append(Decimal(cell))
            elif kind == "int":
                typed.append(int(cell))
            else:
                typed.append(unescape(cell))
        rows.append(tuple(typed))
    return rows


def date_sample_id(d: date) -> int:
    """A cell's date rendered as the one int `IntegrityIssue.sample_ids`
    holds — yyyymmdd, enough to find the cell."""
    return d.year * 10000 + d.month * 100 + d.day
