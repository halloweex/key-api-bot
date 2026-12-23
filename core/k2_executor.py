"""К2's landings are written by the Rust worker alone: each step hands its batch
over through the journal and returns the worker's answer (the Rust plan,
revision 4: К2 step 4, and since step 5c with no other writer behind it).

THE HAND-OVER

1. The batch goes into `meta.k2_journal` the way the shadow's did (revision
   0041), marked `live` and carrying `WAITS` in its `answer`, which tells the
   worker it may claim it at any age (`k2_live::CLAIM_SQL`).
2. The worker, which looks for one every second (`k2_live::POLL`), claims
   the row — `claimed_at`, one conditional UPDATE, oldest first — writes the
   batch with every side effect the landing has, and stamps its answer on the
   row.
3. Python reads the row every `POLL_S`: `WAIT_S` for a claim, `CLAIM_WAIT_S`
   more for the answer to a claimed batch.

THE WORKER'S ALONE (the owner's decision of 2026-12-08)

Nothing Python does writes a batch the worker does not.

- **A batch is left with the worker.** One the worker has not answered in
  time is marked `LEFT` and `BatchWaits` is raised: the step does not move
  its watermark, and the data is fetched again once the batch is written.
- **One at a time, in order.** While a landing has a batch the worker may
  still claim and has not answered, its next call journals nothing and
  raises `BatchWaits` at once: the step skips the tick and says so. So
  batches are written in the order they were fetched, and an older one never
  lands over a newer one. A step asks `waiting` before it fetches, so a
  tick that would journal nothing asks KeyCRM nothing either; it asks
  Postgres only for a landing this process has met a batch of waiting for.
- **A claim a stopped worker left is the next one's.** A batch claimed and
  never answered — a deploy or a crash between the worker's claim and its
  stamp — holds its landing only until the worker runs again: it claims
  such a batch again, if it was claimed before it started, and writes it
  (`k2_live` "A CLAIM ITS PREDECESSOR LEFT"). A stop finishes the batch in
  flight first, so a deploy rarely leaves one.
- **A late answer is collected.** The next call for the landing reads every
  answer stamped after Python stopped waiting (`LEFT`), says it, stamps the
  state row and hands the answers to its caller under `LATE`, so the step
  counts what they wrote (the orders' `changed_ids`, which the adaptive
  backoff reads). What reads the tables — the search index by
  `mirrored_at`, the buyers' ids-diff — finds the rows themselves.
- **A refusal is nobody's write.** The worker refuses only what it cannot
  write (`k2_live::Reason`): `BatchRefused` is raised, the step fails as a
  failed write fails it, its watermark held, and its data is fetched again by
  the next sync and handed over again. One the worker refuses every time
  holds its step until the worker is fixed.
- **Said.** A batch waiting more than `WAITS_ALERT_S` raises
  `rust_k2_live_waits`, a refusal `rust_k2_live_refused`, through the alert
  gate, one bucket and one group per landing; the next batch of that landing
  the worker writes resolves both. The integrity job names them in the digest
  too, and finds the ones no step has come back to (`core/k2_watch.py`).

THE SWITCH'S ROW, AND THE WAY BACK

`executor:k2:<landing>` in `meta.chain_watermarks` chose between Python's
write and the worker's until step 5c deleted Python's. It says `rust` for
every landing in production, and nothing here reads it: a batch is handed
over whatever it says. The worker still reads it, and refuses a batch
`switch` while it says anything but `rust`, for the one image that can say
otherwise: a web from before step 5c, which writes a landing itself once the
row says `python`. That image is the way back to Python's write, over the
schema it requires (`core/pg.py`), and its own `scripts/job_executor.py` sets
the row; this build's refuses `python`.

On a database nobody has loaded, no row says `rust` and no chain's owner rows
stand, so the worker refuses every batch, `switch` and then `owner`.
`scripts/job_executor.py set k2:<landing> rust`, once a landing, is what a
person runs there: it claims the chain's owner rows, which the worker may
not write (`core.write_chains.LANDING_CHAINS`), and sets the row.

Since step 5a the worker refuses no batch for a reason that passes: while
the database is at a revision other than its build's it claims nothing; and
a write that fails on the connection, the pool, a conflict or a lock is
written again by the worker for up to `k2_live::RETRY_BUDGET` after its
claim, well inside `CLAIM_WAIT_S` (`tests/unit/test_k2_executor.py` holds the
two together).
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from core import job_lease, k2_journal

logger = logging.getLogger(__name__)

STATE = "rust_k2.live"

# How long the worker has to claim a batch, and then to answer it. The worker
# claims a live row without `WAITS` only while it is younger than WAIT_S
# (`k2_live::FRESH_S`, held equal by a test): every row journalled here
# carries the mark, and one without it is from before step 5b.
WAIT_S = 30.0
POLL_S = 0.1
CLAIM_WAIT_S = 120.0

REFUSED = k2_journal.REFUSED
REASON = "reason"
# The two refusals a person answers with `scripts/job_executor.py set
# k2:<landing> rust` (the module's docs): the switch's row does not say rust,
# and the chain's owner rows do not stand.
UNSET: Tuple[str, ...] = ("switch", "owner")

# A batch left with the worker carries `WAITS` until it is answered, and
# `LEFT` once Python has stopped waiting for it; the worker merges its answer
# into them (`k2_live::STAMP_SQL`). `LATE` is where `hand_over` hands its
# caller the answers it collected.
WAITS = k2_journal.WAITS
LEFT = k2_journal.LEFT
LATE = "late"

# A batch that has waited this long for the worker is said (`WAITS_CONDITION`).
WAITS_ALERT_S = 600.0
WAITS_CONDITION = "rust_k2_live_waits"
REFUSED_CONDITION = "rust_k2_live_refused"
ALERT_GROUP = "rust_k2_live"

# The landings this process has met a batch of waiting for: only for them
# does `waiting` ask Postgres. In memory, so after a restart the first
# hand-over finds the batch itself and raises.
_seen_waiting: set = set()


def switch_name(landing: str) -> str:
    """`k2:<landing>`, the name `scripts/job_executor.py` knows it by."""
    return f"k2:{landing}"


def switch_key(landing: str) -> str:
    """`executor:k2:<landing>`, the row the worker reads."""
    return job_lease.switch_key(switch_name(landing))


_APPEND = (f"INSERT INTO {k2_journal.JOURNAL} "
           "(landing, force_update, skip_products, payloads, live, answer) "
           "VALUES ($1, $2, $3, $4::bytea[], TRUE, $5::jsonb) RETURNING id")
_READ = (f"SELECT replayed_at IS NOT NULL AS answered, claimed_at IS NOT NULL AS claimed, "
         f"answer FROM {k2_journal.JOURNAL} WHERE id = $1")
# The oldest batch of the landing the worker may still claim and has not
# answered: one left with it, of any age, or one without the mark inside the
# wait, by the worker's own predicate.
_WAITING = (f"SELECT id, extract(epoch FROM now() - journalled_at)::float8 AS waited_s, "
            f"claimed_at IS NOT NULL AS claimed FROM {k2_journal.JOURNAL} "
            "WHERE live AND landing = $1 AND replayed_at IS NULL "
            f"AND (answer ? '{WAITS}' OR journalled_at > now() - make_interval(secs => $2)) "
            "ORDER BY id LIMIT 1")
_LEAVE = (f"UPDATE {k2_journal.JOURNAL} SET answer = COALESCE(answer, '{{}}'::jsonb) "
          f"|| jsonb_build_object('{LEFT}', now()) WHERE id = $1 AND replayed_at IS NULL")
_COLLECT = (f"WITH c AS (UPDATE {k2_journal.JOURNAL} SET answer = answer - '{LEFT}' "
            "WHERE live AND landing = $1 AND replayed_at IS NOT NULL "
            f"AND answer ? '{LEFT}' RETURNING id, answer) "
            "SELECT id, answer FROM c ORDER BY id")
_OK = (
    "INSERT INTO meta.mirror_state (table_name, last_attempted_at, last_ok_at, "
    "failures_since_ok, last_rows) VALUES ($1, now(), now(), 0, $2) "
    "ON CONFLICT (table_name) DO UPDATE SET last_attempted_at = now(), "
    "last_ok_at = now(), failures_since_ok = 0, last_rows = EXCLUDED.last_rows"
)


class BatchWaits(RuntimeError):
    """A batch of `landing` waits for the worker: the step does not move its
    watermark, and its data is fetched again once the batch is written.
    `journalled` says whether this call left a batch of its own."""

    def __init__(self, landing: str, entry: int, *, journalled: bool, waited_s: float):
        self.landing = landing
        self.entry = entry
        self.journalled = journalled
        self.waited_s = waited_s
        left = "left with the worker" if journalled else "journals nothing: batch"
        super().__init__(
            f"К2 {landing}: {left} {entry} unanswered after {waited_s:.0f} s; the data is "
            "fetched again once the worker has written it")


class BatchRefused(RuntimeError):
    """The worker refused a batch, and nobody writes it: the step fails as a
    failed write fails it, and its data is fetched again by the next sync."""

    def __init__(self, landing: str, entry: int, why: str):
        self.landing = landing
        self.entry = entry
        self.why = why
        super().__init__(f"К2 {landing}: the worker refused batch {entry}: {why}"[:1000])


def _answer(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, str):
        raw = json.loads(raw)
    return dict(raw or {})


def alert_group(landing: str) -> str:
    """The landing's own group: a batch another landing's worker writes
    resolves nothing of this one's."""
    return f"{ALERT_GROUP}:{landing}"


async def _alert(condition: str, landing: str, text: str) -> None:
    """Through the alert gate, one bucket per condition and landing; never
    raises."""
    try:
        from core.alerting import raise_alert

        await raise_alert(text, conditions=[condition], bucket=f"{condition}:{landing}",
                          group=alert_group(landing), parse_mode="")
    except Exception as exc:  # noqa: BLE001 — an alert must not break the sync
        logger.warning("K2 live: alert %s not raised: %s", condition, exc)


async def _resolve(landing: str) -> None:
    """A batch of `landing` written: what was raised for it has cleared."""
    try:
        from core.alerting import resolve_group

        await resolve_group(alert_group(landing))
    except Exception as exc:  # noqa: BLE001
        logger.warning("K2 live: %s not resolved: %s", alert_group(landing), exc)


def waits_text(landing: str, entry: int, waited_s: float, claimed: bool) -> str:
    """`WAITS_CONDITION`'s three lines."""
    return (f"К2 live: a {landing} batch waits for the Rust worker — {waited_s / 60:.0f} min\n"
            f"batch {entry}, {'claimed and unanswered' if claimed else 'not claimed'}; the "
            f"{landing} step skips every tick and holds its watermark\n"
            "→ Check docker logs ks-rust-worker and bring it back: nothing else writes "
            "this landing")


def refused_text(landing: str, entry: int, why: str, reason: Any = None) -> str:
    """`REFUSED_CONDITION`'s three lines."""
    lever = (f"scripts/job_executor.py set k2:{landing} rust, once" if reason in UNSET
             else "Read the batch's answer in meta.k2_journal; repeating, it is the worker's "
                  "to fix: nothing else writes this landing")
    return (f"К2 live: the Rust worker refused a {landing} batch, and nobody writes it "
            f"— batch {entry}\n"
            f"{' '.join(why.split())[:300]}\n"
            f"→ {lever}")


def _unmarked(answer: Dict[str, Any]) -> Dict[str, Any]:
    """The worker's answer without the marks the row carried."""
    answer.pop(WAITS, None)
    answer.pop(LEFT, None)
    return answer


async def _journal(conn: Any, landing: str, payloads: Sequence[Any], *,
                   force_update: bool, skip_products: bool) -> int:
    hashes, bodies = await asyncio.to_thread(k2_journal.encode, list(payloads))
    marker = json.dumps({WAITS: "worker"})
    async with conn.transaction():
        await conn.execute(k2_journal._SHARE, k2_journal.PAYLOADS_LOCK_KEY)
        known = {bytes(r[0]) for r in await conn.fetch(k2_journal._KNOWN, list(bodies))}
        new = [(digest, body) for digest, body in bodies.items() if digest not in known]
        if new:
            await conn.executemany(k2_journal._STORE, new)
        entry = int(await conn.fetchval(_APPEND, landing, force_update, skip_products,
                                        hashes, marker))
    return entry


async def _read(pool: Any, entry: int) -> Tuple[bool, bool, Optional[Dict[str, Any]]]:
    """`(answered, claimed, answer)` of the row."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(_READ, entry)
    if row is None:
        return False, False, None
    answered = bool(row["answered"])
    return answered, bool(row["claimed"]), _answer(row["answer"]) if answered else None


async def _wait(pool: Any, entry: int, budget: float) -> Optional[Dict[str, Any]]:
    """The worker's answer within `budget`, or None. A connection per read:
    a wait of 30 s must not hold one of web's few."""
    deadline = time.monotonic() + budget
    while True:
        answered, _, answer = await _read(pool, entry)
        if answered:
            return answer
        if time.monotonic() >= deadline:
            return None
        await asyncio.sleep(POLL_S)


async def _stamp_ok(pool: Any, entry: int) -> None:
    try:
        async with pool.acquire() as conn:
            await conn.execute(_OK, STATE, entry)
    except Exception as exc:  # noqa: BLE001 — the write is done; the stamp is not
        logger.warning("K2 live: batch %d written, its state row not stamped: %s",
                       entry, exc)


async def hand_over(landing: str, payloads: Sequence[Any], *, force_update: bool = False,
                    skip_products: bool = False) -> Dict[str, Any]:
    """The worker's answer to a batch it wrote. Raises `BatchWaits` and
    `BatchRefused` (the module's docs), and what journalling raises. A name
    that is not a landing is a caller's bug, and raises."""
    if landing not in k2_journal.LANDINGS:
        raise ValueError(f"not a К2 landing: {landing!r}")
    from core.pg import get_pool

    pool = await get_pool()
    held = await _held(pool, landing)
    if held is not None:
        _seen_waiting.add(landing)
        raise held
    _seen_waiting.discard(landing)
    late = await _collect(pool, landing)
    async with pool.acquire() as conn:
        entry = await _journal(conn, landing, payloads, force_update=force_update,
                               skip_products=skip_products)
    started = time.monotonic()
    answer = await _wait(pool, entry, WAIT_S)
    if answer is None and (await _read(pool, entry))[1]:
        answer = await _wait(pool, entry, CLAIM_WAIT_S)
    if answer is None:
        async with pool.acquire() as conn:
            left = await conn.execute(_LEAVE, entry)
        if left == "UPDATE 1":
            _seen_waiting.add(landing)
            waited_s = time.monotonic() - started
            logger.warning("K2 live: %s batch %d left with the worker, unanswered after "
                           "%.0f s: the step holds its watermark", landing, entry, waited_s)
            raise BatchWaits(landing, entry, journalled=True, waited_s=waited_s)
        answer = (await _read(pool, entry))[2] or {}
    answer = await _answered(pool, landing, entry, answer)
    if late:
        answer[LATE] = late
    return answer


async def waiting(landing: str) -> Optional[BatchWaits]:
    """What `hand_over` would raise at once for `landing`, or None: a step asks
    before it fetches, so a tick that would journal nothing asks KeyCRM
    nothing either. Asks Postgres only for a landing this process has met a
    batch of waiting for; None for any other, and for one with nothing
    unanswered. Never raises: the hand-over after it says what fails."""
    if landing not in _seen_waiting:
        return None
    from core.pg import get_pool

    try:
        held = await _held(await get_pool(), landing)
    except Exception as exc:  # noqa: BLE001 — the hand-over that follows says it
        logger.warning("K2 live: whether a %s batch waits could not be read: %s", landing, exc)
        return None
    if held is None:
        _seen_waiting.discard(landing)
    return held


async def _held(pool: Any, landing: str) -> Optional[BatchWaits]:
    """The batch of `landing` the worker may still claim and has not
    answered; past `WAITS_ALERT_S` raised as `WAITS_CONDITION`. The step
    that meets it says it."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(_WAITING, landing, WAIT_S)
    if row is None:
        return None
    entry, waited_s = int(row["id"]), float(row["waited_s"])
    if waited_s > WAITS_ALERT_S:
        await _alert(WAITS_CONDITION, landing,
                     waits_text(landing, entry, waited_s, bool(row["claimed"])))
    return BatchWaits(landing, entry, journalled=False, waited_s=waited_s)


async def _answered(pool: Any, landing: str, entry: int,
                    answer: Dict[str, Any]) -> Dict[str, Any]:
    """The worker's answer, said: `BatchRefused` for a refusal, which nobody
    writes."""
    if REFUSED in answer:
        why = str(answer[REFUSED])
        logger.error("K2 live: %s batch %d refused, and nobody writes it: %s", landing,
                     entry, why)
        await _alert(REFUSED_CONDITION, landing,
                     refused_text(landing, entry, why, answer.get(REASON)))
        raise BatchRefused(landing, entry, why)
    await _stamp_ok(pool, entry)
    await _resolve(landing)
    return _unmarked(answer)


async def _collect(pool: Any, landing: str) -> List[Dict[str, Any]]:
    """The answers to `landing`'s batches stamped after Python stopped waiting
    for them, each once: said, the state row stamped, a refusal raised as an
    alert. What was written, for the caller to count. A refusal is counted
    nowhere but the journal, which the integrity job reads
    (`core/k2_watch.py`)."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(_COLLECT, landing)
    late: List[Dict[str, Any]] = []
    for row in rows:
        entry, answer = int(row["id"]), _answer(row["answer"])
        if REFUSED in answer:
            why = str(answer[REFUSED])
            logger.error("K2 live: %s batch %d, left with the worker, was refused, and "
                         "nobody wrote it: %s", landing, entry, why)
            await _alert(REFUSED_CONDITION, landing,
                         refused_text(landing, entry, why, answer.get(REASON)))
            continue
        logger.info("K2 live: %s batch %d, left with the worker, was written: %s",
                    landing, entry, answer)
        await _stamp_ok(pool, entry)
        late.append(_unmarked(answer))
    if late:
        await _resolve(landing)
    return late
