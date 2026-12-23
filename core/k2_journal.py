"""The journal between Python's К2 steps and the Rust worker.

`core/k2_executor.py` hands every batch over through it: its tables, a
payload's text and hash (`encode`), and the landings' names are here.

`record` was its first use, and nothing in the app calls it since step 5c:
what Python's К2 writers were handed, journalled for the worker to replay
into its shadow (the Rust plan, revision 4, К2 step 3). Python has no К2
writer left to journal. It stays with the shadow, whose harness drives it,
until the shadow is dropped (`core/rust_k2_shadow.py`). The rest of this text
is about `record`.

WHAT IS JOURNALLED

Each call of a К2 writer, as the worker's command reads it
(`ks-worker <landing> --payloads FILE`): the landing, the orders' two flags,
and the batch — the same list the writer receives, in the same order:

- `expense-types`, `managers`, `categories`, `products`, `offers`, `stocks`:
  the KeyCRM payloads `AnalyticsStore.upsert_*` is handed;
- `orders`: what `core.sync_service.land_orders` hands
  `pg_orders_write.upsert_orders_with_expenses`, for every caller of it — the
  minute's window, the weekly full sync, the 05:15 status refresh, and the
  repairs by id, all through `SyncService._upsert_orders_with_expenses`;
- `buyers`: KeyCRM's payloads before `Buyer.from_api` reads them, at
  `core.sync_service.land_buyers`: the buyers step's fetch by id, and a
  portion of the admin's sync of every buyer
  (`web/routes/api/admin._sync_all_buyers`, since step 5c). The worker's
  port reads them the way the step does
  (`tests/rust_k2_buyers_contract.run_step`).

A payload is stored once, by the sha256 of its JSON text, and a batch names
its payloads by hash (revision 0041): the minute's window hands the writer the
trailing 24 hours of orders on every tick, almost none of them changed.

NEVER IN THE WAY

Journalling is best effort, before the write, and the write does not wait on
its outcome beyond `TIMEOUT_S`: a batch that cannot be journalled is lost to
the shadow, never to production. Each loss is counted on the state row
`rust_shadow.k2.journal` (`failures_since_ok`, `last_error`), which only a
seed resets, so the night's judge knows its shadow missed a batch.

THE BOUND

Nothing is journalled while `MAX_BACKLOG` batches wait for the worker, or
the bodies take `MAX_PAYLOAD_BYTES`: a stopped worker costs the shadow, not
the disk, and the loss is counted like any other. The judge empties what it
has compared (`core.rust_k2_shadow`).

Only while `KS_WORKER_SHADOW` lists `k2` — the variable the worker reads to
replay at all. Without it nothing here touches the database.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

SHADOW_ENV = "KS_WORKER_SHADOW"
SHADOW_NAME = "k2"

# The worker's command for each writer (revision 0041's CHECK).
LANDINGS = ("buyers", "categories", "expense-types", "managers", "offers", "orders",
            "products", "stocks")

STATE = "rust_shadow.k2.journal"
JOURNAL = "meta.k2_journal"
PAYLOADS = "meta.k2_payloads"

# A week of the minute's ticks waiting for a worker that stopped.
MAX_BACKLOG = 10_000
MAX_PAYLOAD_BYTES = 1 << 30
TIMEOUT_S = 5.0


class Bound(Exception):
    """The journal is full: the worker has stopped replaying."""


def configured() -> bool:
    """Whether `KS_WORKER_SHADOW` lists `k2`."""
    listed = os.getenv(SHADOW_ENV, "")
    return SHADOW_NAME in {name.strip() for name in listed.split(",")}


def encode(payloads: Sequence[Any]) -> Tuple[List[bytes], Dict[bytes, str]]:
    """Each payload's JSON text and its sha256, in the batch's order.

    `json.dumps` as the harness writes a batch file, but ASCII: a lone
    surrogate KeyCRM's JSON can carry is escaped rather than refused by the
    UTF-8 the database stores (the worker's serde_json refuses it either way,
    as its harness names). NaN is written as `NaN`, which the worker refuses
    as the harness names too."""
    hashes: List[bytes] = []
    bodies: Dict[bytes, str] = {}
    for payload in payloads:
        body = json.dumps(payload)
        digest = hashlib.sha256(body.encode("utf-8")).digest()
        hashes.append(digest)
        bodies.setdefault(digest, body)
    return hashes, bodies


_COUNT_BACKLOG = f"SELECT count(*) FROM {JOURNAL} WHERE replayed_at IS NULL AND NOT live"
_BODY_BYTES = f"SELECT pg_total_relation_size('{PAYLOADS}')"
_KNOWN = f"SELECT sha256 FROM {PAYLOADS} WHERE sha256 = ANY($1::bytea[])"
_STORE = (f"INSERT INTO {PAYLOADS} (sha256, body) VALUES ($1, $2) "
          "ON CONFLICT (sha256) DO NOTHING")
_APPEND = (f"INSERT INTO {JOURNAL} (landing, force_update, skip_products, payloads) "
           "VALUES ($1, $2, $3, $4::bytea[]) RETURNING id")
# A success moves the clock and leaves the count of losses alone: only a seed
# clears it, because a shadow that missed a batch stays wrong after the next.
_OK = (
    "INSERT INTO meta.mirror_state (table_name, last_attempted_at, last_ok_at, last_rows) "
    "VALUES ($1, now(), now(), $2) ON CONFLICT (table_name) DO UPDATE SET "
    "last_attempted_at = now(), last_ok_at = now(), last_rows = EXCLUDED.last_rows"
)
_LOST = (
    "INSERT INTO meta.mirror_state (table_name, last_attempted_at, failures_since_ok, "
    "last_error) VALUES ($1, now(), 1, $2) ON CONFLICT (table_name) DO UPDATE SET "
    "last_attempted_at = now(), failures_since_ok = meta.mirror_state.failures_since_ok + 1, "
    "last_error = EXCLUDED.last_error"
)


async def _append(landing: str, hashes: List[bytes], bodies: Dict[bytes, str], *,
                  force_update: bool, skip_products: bool) -> int:
    from core.pg import get_pool

    pool = await get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            backlog = await conn.fetchval(_COUNT_BACKLOG)
            if backlog >= MAX_BACKLOG:
                raise Bound(f"{backlog} batches wait for the worker")
            size = await conn.fetchval(_BODY_BYTES)
            if size >= MAX_PAYLOAD_BYTES:
                raise Bound(f"the payloads take {size} bytes")
            known = {bytes(r[0]) for r in await conn.fetch(_KNOWN, list(bodies))}
            new = [(digest, body) for digest, body in bodies.items() if digest not in known]
            if new:
                await conn.executemany(_STORE, new)
            entry = await conn.fetchval(_APPEND, landing, force_update, skip_products, hashes)
            await conn.execute(_OK, STATE, entry)
    return int(entry)


async def _count_loss(landing: str, why: str) -> None:
    from core.pg import get_pool

    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            await asyncio.wait_for(
                conn.execute(_LOST, STATE, f"{landing}: {why}"[:1000]), TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 — the loss is logged either way
        logger.warning("K2 journal: the loss of a %s batch was not counted either: %s",
                       landing, exc)


async def record(landing: str, payloads: Sequence[Any], *, force_update: bool = False,
                 skip_products: bool = False) -> Optional[int]:
    """Journal one writer call; its id, or None when nothing was journalled.

    Never raises for a К2 landing, and never takes more than `TIMEOUT_S` of
    the caller's: the write that follows is production's, the journal only
    the shadow's. A name that is not a landing is a caller's bug, and raises."""
    if not configured():
        return None
    if landing not in LANDINGS:
        raise ValueError(f"not a К2 landing: {landing!r}")
    try:
        hashes, bodies = await asyncio.to_thread(encode, list(payloads))
        return await asyncio.wait_for(
            _append(landing, hashes, bodies, force_update=force_update,
                    skip_products=skip_products),
            TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 — the shadow's loss, never production's
        why = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
        logger.warning("K2 journal: a %s batch of %d was not journalled: %s",
                       landing, len(payloads), why)
        await _count_loss(landing, why)
        return None
