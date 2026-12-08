"""К2 step 4: a writer whose landing is switched to Rust hands its batch to
the Rust worker through the journal and returns the worker's answer in place
of its own write (the Rust plan, revision 4).

THE SWITCH

`executor:k2:<landing>` in `meta.chain_watermarks`, the K0 switch's shape
(`core.job_lease`), written by `scripts/job_executor.py set k2:<landing>
rust` and read on every writer call. `python` — or no row — is Python's write,
as before step 4, and the way back: live, with nothing deployed or restarted.

THE HAND-OVER

1. The batch goes into `meta.k2_journal` the way the shadow's do (revision
   0041), marked `live`.
2. The worker, which looks for one every second (`k2_live::POLL`), claims
   the row — `claimed_at`, one conditional UPDATE, while
   the row is unanswered, unclaimed and younger than `WAIT_S` — writes the
   batch live with every side effect Python's writer has, and stamps its
   answer on the row.
3. Python reads the row every `POLL_S` for `WAIT_S`.

A batch is claimed once and in the order Python handed it: the worker's live
loop is one task claiming the oldest fresh row first.

THE FALLBACK

A batch the worker has not answered in `WAIT_S` is taken back: Python stamps
the row while it is still unanswered and unclaimed. If that takes it, the
worker never started, and never will (it claims only an unanswered, unclaimed
row younger than `WAIT_S`), and Python writes the batch itself, as before step
4. If the worker has claimed it, Python waits `CLAIM_WAIT_S` more for the
answer; past that it raises, and the caller's tick fails as a failed write
fails it today. A batch the worker refuses — a payload its port
does not read — is written by Python too. After a take-back Python stops
asking for `DOWN_S` and writes switched landings itself.

Since step 5a the worker refuses no batch for a reason that passes: while
the database is at a revision other than its build's it claims nothing, so
each batch is taken back here after `WAIT_S`; and a write that fails on the
connection, the pool, a conflict or a lock is written again by the worker
for up to `k2_live::RETRY_BUDGET` after its claim, well inside
`CLAIM_WAIT_S` (`tests/unit/test_k2_executor.py` holds the two together).

Every fallback is said in the log at ERROR and counted on the state row
`rust_k2.live` (`failures_since_ok`, `last_error`), which a write by the worker
resets; the nightly check (`core.rust_k2_shadow`) names them from the journal.
A stopped worker costs speed, never a batch.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Dict, Optional, Sequence, Tuple

from core import job_lease, k2_journal

logger = logging.getLogger(__name__)

STATE = "rust_k2.live"

# The worker takes a live row only while it is younger than WAIT_S (the
# worker's `k2_live::FRESH_S`, held equal by a test): after that, Python takes
# it back, so no batch is ever written late, over a newer one.
WAIT_S = 30.0
POLL_S = 0.1
CLAIM_WAIT_S = 120.0
DOWN_S = 300.0

FALLBACK = "fallback"
REFUSED = "refused"

# The landings the worker writes live, each added with its port's live write
# and its two-database harness. A switch on any other landing does nothing:
# Python writes it, and `scripts/job_executor.py` refuses to set it.
LIVE_LANDINGS: Tuple[str, ...] = ("expense-types", "managers", "categories", "products",
                                  "offers", "stocks", "orders", "buyers")

_down_until = 0.0


def switch_name(landing: str) -> str:
    """`k2:<landing>`, the name `scripts/job_executor.py` sets."""
    return f"k2:{landing}"


def switch_key(landing: str) -> str:
    """`executor:k2:<landing>`, the switch's row."""
    return job_lease.switch_key(switch_name(landing))


_APPEND = (f"INSERT INTO {k2_journal.JOURNAL} "
           "(landing, force_update, skip_products, payloads, live) "
           "VALUES ($1, $2, $3, $4::bytea[], TRUE) RETURNING id")
_READ = (f"SELECT replayed_at IS NOT NULL AS answered, answer "
         f"FROM {k2_journal.JOURNAL} WHERE id = $1")
_TAKE_BACK = (f"UPDATE {k2_journal.JOURNAL} SET replayed_at = now(), "
              "answer = $2::jsonb WHERE id = $1 AND replayed_at IS NULL "
              "AND claimed_at IS NULL")
_OK = (
    "INSERT INTO meta.mirror_state (table_name, last_attempted_at, last_ok_at, "
    "failures_since_ok, last_rows) VALUES ($1, now(), now(), 0, $2) "
    "ON CONFLICT (table_name) DO UPDATE SET last_attempted_at = now(), "
    "last_ok_at = now(), failures_since_ok = 0, last_rows = EXCLUDED.last_rows"
)
_FELL_BACK = (
    "INSERT INTO meta.mirror_state (table_name, last_attempted_at, failures_since_ok, "
    "last_error) VALUES ($1, now(), 1, $2) ON CONFLICT (table_name) DO UPDATE SET "
    "last_attempted_at = now(), failures_since_ok = meta.mirror_state.failures_since_ok + 1, "
    "last_error = EXCLUDED.last_error"
)


class WorkerHoldsBatch(RuntimeError):
    """The worker took the batch and has neither answered nor let it go."""


def _answer(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, str):
        raw = json.loads(raw)
    return dict(raw or {})


async def _executor(conn: Any, landing: str) -> str:
    return job_lease.executor_of(
        await conn.fetchval(job_lease.READ_SWITCH_SQL, switch_key(landing)))


async def _fell_back(landing: str, why: str) -> None:
    """Said at ERROR and counted; never raises, the write still happens."""
    from core.pg import get_pool

    logger.error("K2 live: Python writes a %s batch itself: %s", landing, why)
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            await asyncio.wait_for(
                conn.execute(_FELL_BACK, STATE, f"{landing}: {why}"[:1000]),
                k2_journal.TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 — logged above either way
        logger.warning("K2 live: the fallback was not counted either: %s", exc)


async def _journal(conn: Any, landing: str, payloads: Sequence[Any], *,
                   force_update: bool, skip_products: bool) -> int:
    hashes, bodies = await asyncio.to_thread(k2_journal.encode, list(payloads))
    async with conn.transaction():
        known = {bytes(r[0]) for r in await conn.fetch(k2_journal._KNOWN, list(bodies))}
        new = [(digest, body) for digest, body in bodies.items() if digest not in known]
        if new:
            await conn.executemany(k2_journal._STORE, new)
        entry = int(await conn.fetchval(_APPEND, landing, force_update, skip_products,
                                        hashes))
    return entry


async def _wait(pool: Any, entry: int, budget: float) -> Optional[Dict[str, Any]]:
    """The worker's answer within `budget`, or None. A connection per read:
    a wait of 30 s must not hold one of web's few."""
    deadline = time.monotonic() + budget
    while True:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(_READ, entry)
        if row is not None and row["answered"]:
            return _answer(row["answer"])
        if time.monotonic() >= deadline:
            return None
        await asyncio.sleep(POLL_S)


async def _take_back(pool: Any, entry: int, why: str) -> Optional[Dict[str, Any]]:
    """None when Python took the batch back; the worker's answer when the
    worker had claimed it. Raises `WorkerHoldsBatch` when a claimed batch has
    no answer `CLAIM_WAIT_S` later."""
    stamp = json.dumps({FALLBACK: "python", "why": why})
    async with pool.acquire() as conn:
        taken = await conn.execute(_TAKE_BACK, entry, stamp)
    if taken == "UPDATE 1":
        return None
    answer = await _wait(pool, entry, CLAIM_WAIT_S)
    if answer is None:
        raise WorkerHoldsBatch(
            f"the worker claimed К2 batch {entry} and has not answered in "
            f"{WAIT_S + CLAIM_WAIT_S:.0f} s")
    return answer


async def hand_over(landing: str, payloads: Sequence[Any], *, force_update: bool = False,
                    skip_products: bool = False) -> Optional[Dict[str, Any]]:
    """The worker's answer when `landing` is switched to Rust and the worker
    wrote the batch; None when Python writes it — not switched, or the
    fallback. A name that is not a landing is a caller's bug, and raises."""
    global _down_until
    if landing not in k2_journal.LANDINGS:
        raise ValueError(f"not a К2 landing: {landing!r}")
    if landing not in LIVE_LANDINGS:
        return None
    from core.pg import get_pool

    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            if await _executor(conn, landing) != job_lease.RUST:
                return None
    except Exception as exc:  # noqa: BLE001 — Python's write says the rest
        logger.warning("K2 live: the switch of %s could not be read (%s); Python writes",
                       landing, exc)
        return None
    if time.monotonic() < _down_until:
        await _fell_back(landing, f"the worker did not answer within {DOWN_S:.0f} s")
        return None
    try:
        async with pool.acquire() as conn:
            entry = await _journal(conn, landing, payloads, force_update=force_update,
                                   skip_products=skip_products)
        answer = await _wait(pool, entry, WAIT_S)
        if answer is None:
            answer = await _take_back(pool, entry, f"no answer in {WAIT_S:.0f} s")
            if answer is None:
                _down_until = time.monotonic() + DOWN_S
                await _fell_back(landing, f"batch {entry}: no answer in {WAIT_S:.0f} s")
                return None
    except WorkerHoldsBatch:
        raise
    except Exception as exc:  # noqa: BLE001 — the journal failed: Python writes
        await _fell_back(landing, f"not handed over: {type(exc).__name__}: {exc}")
        return None
    if REFUSED in answer:
        await _fell_back(landing, f"batch {entry} refused: {answer[REFUSED]}")
        return None
    try:
        async with pool.acquire() as conn:
            await conn.execute(_OK, STATE, entry)
    except Exception as exc:  # noqa: BLE001 — the write is done; the stamp is not
        logger.warning("K2 live: batch %d written, its state row not stamped: %s",
                       entry, exc)
    return answer
