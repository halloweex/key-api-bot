"""Batches as a hand-over and the Rust worker leave them in `meta.k2_journal`,
put straight into the table at any age: what the journal's trim
(`core/k2_journal.py`) and its watch (`core/k2_watch.py`) are tested over.

The marks of an `answer` are written out rather than read from the modules:
they are what the rows production already holds carry. Invented payloads only.
"""
from __future__ import annotations

import json
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional, Sequence

from core import k2_journal

MINUTE, HOUR, DAY = 60, 3_600, 86_400

# What a batch's row says: left with the worker and unanswered; written;
# written after its step stopped waiting, and not collected; refused.
OWED: Dict[str, Any] = {"waits": "worker"}
WRITTEN: Dict[str, Any] = {"waits": "worker", "orders": 1}
LATE: Dict[str, Any] = {**WRITTEN, "left": "2026-12-01T03:00:00+00:00"}
REFUSED: Dict[str, Any] = {"waits": "worker", "refused": "the write failed", "reason": "write"}
LATE_REFUSED: Dict[str, Any] = {**REFUSED, "left": "2026-12-01T03:00:00+00:00"}

_PUT = (
    "INSERT INTO meta.k2_journal (landing, payloads, live, answer, journalled_at, "
    "claimed_at, replayed_at) VALUES ($1, $2::bytea[], $3, $4::jsonb, "
    "now() - make_interval(secs => $5), now() - make_interval(secs => $6), "
    "now() - make_interval(secs => $7)) RETURNING id")
# The worker's own count before it writes a batch (`k2_live::BODIES_SQL`):
# short of its payloads, the batch is refused.
_WITHOUT_BODY = (
    "SELECT cardinality(j.payloads) - (SELECT count(*) FROM unnest(j.payloads) AS h(sha256) "
    "JOIN meta.k2_payloads p ON p.sha256 = h.sha256) FROM meta.k2_journal j WHERE j.id = $1")


async def put(conn: Any, landing: str = "orders", *, payloads: Sequence[Any] = (),
              handed: float = 0, claimed: Optional[float] = None,
              answered: Optional[float] = None, answer: Optional[Dict[str, Any]] = None,
              live: bool = True) -> int:
    """A batch handed over `handed` seconds ago, claimed and answered so many
    seconds ago (None: not yet), its payloads stored; its id."""
    hashes, bodies = k2_journal.encode(list(payloads))
    if bodies:
        await conn.executemany(k2_journal._STORE, list(bodies.items()))
    return int(await conn.fetchval(
        _PUT, landing, hashes, live, None if answer is None else json.dumps(answer),
        float(handed), claimed, answered))


async def ids(conn: Any) -> List[int]:
    return [r["id"] for r in await conn.fetch("SELECT id FROM meta.k2_journal ORDER BY id")]


async def bodies(conn: Any) -> List[Any]:
    """The `id` of each payload stored, in order."""
    rows = await conn.fetch("SELECT body FROM meta.k2_payloads")
    return sorted(json.loads(r["body"])["id"] for r in rows)


async def without_body(conn: Any, entry: int) -> int:
    """How many payloads of batch `entry` nothing stores."""
    return int(await conn.fetchval(_WITHOUT_BODY, entry))


async def clear(conn: Any) -> None:
    await conn.execute("DELETE FROM meta.k2_journal")
    await conn.execute("DELETE FROM meta.k2_payloads")


class OnConnection:
    """`core.pg.get_pool`'s answer over one connection: what the code under
    test asks runs inside the transaction the test rolls back."""

    def __init__(self, conn: Any):
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn
