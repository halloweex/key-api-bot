"""К2 step 4: a writer whose landing is switched to Rust hands its batch to
the Rust worker through the journal and returns the worker's answer in place
of its own write (the Rust plan, revision 4). Since step 5b the worker's
answer is the only write: Python waits for it.

THE SWITCH

`executor:k2:<landing>` in `meta.chain_watermarks`, the K0 switch's shape
(`core.job_lease`), written by `scripts/job_executor.py set k2:<landing>
rust` and read on every writer call. `python` — or no row — is Python's write,
as before step 4, and the way back: live, with nothing deployed or restarted.
A batch the worker claims after the switch is set back is refused `switch`
and written by Python, so setting it back also hands Python whatever waits.

THE HAND-OVER

1. The batch goes into `meta.k2_journal` the way the shadow's do (revision
   0041), marked `live`.
2. The worker, which looks for one every second (`k2_live::POLL`), claims
   the row — `claimed_at`, one conditional UPDATE, oldest first — writes the
   batch live with every side effect Python's writer has, and stamps its
   answer on the row.
3. Python reads the row every `POLL_S`: `WAIT_S` for a claim, `CLAIM_WAIT_S`
   more for the answer to a claimed batch.

THE WORKER'S ALONE (step 5b, the owner's decision of 2026-12-08)

A landing outside `TAKES_BACK` has no Python reserve: nothing Python does
writes its batch when the worker does not.

- **A batch is left with the worker.** It is journalled carrying `WAITS` in
  its `answer`, which tells the worker it may claim it at any age
  (`k2_live::CLAIM_SQL`). One the worker has not answered in time is marked
  `LEFT` and `BatchWaits` is raised: the step does not move its watermark,
  and the data is fetched again once the batch is written.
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
  write as Python would (`k2_live::Reason`): `BatchRefused` is raised, the
  step fails as a failed write fails it, its watermark held, and its data is
  fetched again by the next sync and handed over again. One the worker
  refuses every time holds its step until a person acts: `set k2:<landing>
  python` writes it. Two refusals are Python's write (`PYTHON_WRITES`): the
  switch set back (`switch`), as the switch says, and a chain whose owner
  rows do not stand (`owner`), whose first write takes the latch only
  Python takes.
- **The switch set back stands every batch aside.** With the switch at
  python, Python writes, and the batches left with the worker that it has
  not claimed — or claimed more than `CLAIM_WAIT_S` ago and never answered —
  are stamped refused `switch` by Python, as the worker would have answered
  them: none is written later over what Python wrote, and none holds the
  step once the switch says rust again.
- **Said.** A batch waiting more than `WAITS_ALERT_S` raises
  `rust_k2_live_waits`, a refusal `rust_k2_live_refused`, through the alert
  gate, one bucket and one group per landing; the next batch of that landing
  the worker writes resolves both. The nightly judge (`core.rust_k2_shadow`)
  names them in the digest too.

THE RESERVE (`TAKES_BACK`)

A landing in `TAKES_BACK` keeps step 4's fallback until its first live
write: a batch the worker has not claimed in `WAIT_S` is taken back — Python
stamps the row while it is still unanswered and unclaimed — and written by
Python, which then asks nobody for `DOWN_S`; one the worker refuses is
written by Python too. Without `WAITS` the worker claims such a row only
while it is younger than `WAIT_S`, so a late worker never writes it over a
newer one. Emptying the set is that landing's step 5b, one line. It is empty
since categories and expense types, the last two, had their first live write
in the weekly full sync of 2026-12-13.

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

# The worker claims an unmarked live row only while it is younger than WAIT_S
# (the worker's `k2_live::FRESH_S`, held equal by a test): Python takes a
# reserve landing's batch back after that, so the worker never writes it late.
WAIT_S = 30.0
POLL_S = 0.1
CLAIM_WAIT_S = 120.0
DOWN_S = 300.0

FALLBACK = "fallback"
REFUSED = "refused"
REASON = "reason"
# The refusal that is Python's write: the switch was set back to python
# between the hand-over and the worker's claim.
SWITCH_SET_BACK = "switch"
# The refusals Python writes on every landing: the switch set back, and a
# chain whose owner rows do not stand — its first write takes the latch,
# which only Python takes (decision 3 of step 14). Any other refusal of a
# landing outside `TAKES_BACK` is nobody's write (`BatchRefused`).
PYTHON_WRITES: Tuple[str, ...] = (SWITCH_SET_BACK, "owner")

# A batch left with the worker carries `WAITS` until it is answered, and
# `LEFT` once Python has stopped waiting for it; the worker merges its answer
# into them (`k2_live::STAMP_SQL`). `LATE` is where `hand_over` hands its
# caller the answers it collected.
WAITS = "waits"
LEFT = "left"
LATE = "late"

# The landings Python still takes back and writes when the worker does not
# answer, until each has had a live write. Empty since categories and expense
# types had theirs, in the weekly full sync of 2026-12-13: their step 5b. The
# reserve's code stays until step 5c deletes Python's writers.
TAKES_BACK: Tuple[str, ...] = ()

# The landings the worker writes live, each added with its port's live write
# and its two-database harness. A switch on any other landing does nothing:
# Python writes it, and `scripts/job_executor.py` refuses to set it.
LIVE_LANDINGS: Tuple[str, ...] = ("expense-types", "managers", "categories", "products",
                                  "offers", "stocks", "orders", "buyers")

# A batch that has waited this long for the worker is said (`WAITS_CONDITION`).
WAITS_ALERT_S = 600.0
WAITS_CONDITION = "rust_k2_live_waits"
REFUSED_CONDITION = "rust_k2_live_refused"
ALERT_GROUP = "rust_k2_live"

_down_until = 0.0

# The landings this process has met a batch of waiting for: only for them
# does `waiting` ask Postgres. In memory, so after a restart the first
# hand-over finds the batch itself and raises.
_seen_waiting: set = set()

# The answer Python stamps on a batch it stands aside: what the worker answers
# a batch whose switch is set back.
STOOD_ASIDE = {REFUSED: "the switch was set back to python before the worker answered",
               REASON: SWITCH_SET_BACK, "by": "python"}


def switch_name(landing: str) -> str:
    """`k2:<landing>`, the name `scripts/job_executor.py` sets."""
    return f"k2:{landing}"


def switch_key(landing: str) -> str:
    """`executor:k2:<landing>`, the switch's row."""
    return job_lease.switch_key(switch_name(landing))


_APPEND = (f"INSERT INTO {k2_journal.JOURNAL} "
           "(landing, force_update, skip_products, payloads, live, answer) "
           "VALUES ($1, $2, $3, $4::bytea[], TRUE, $5::jsonb) RETURNING id")
_READ = (f"SELECT replayed_at IS NOT NULL AS answered, claimed_at IS NOT NULL AS claimed, "
         f"answer FROM {k2_journal.JOURNAL} WHERE id = $1")
_TAKE_BACK = (f"UPDATE {k2_journal.JOURNAL} SET replayed_at = now(), "
              "answer = $2::jsonb WHERE id = $1 AND replayed_at IS NULL "
              "AND claimed_at IS NULL")
# The oldest batch of the landing the worker may still claim and has not
# answered: one left with it, of any age, or a reserve batch inside the wait.
_WAITING = (f"SELECT id, extract(epoch FROM now() - journalled_at)::float8 AS waited_s, "
            f"claimed_at IS NOT NULL AS claimed FROM {k2_journal.JOURNAL} "
            "WHERE live AND landing = $1 AND replayed_at IS NULL "
            f"AND (answer ? '{WAITS}' OR journalled_at > now() - make_interval(secs => $2)) "
            "ORDER BY id LIMIT 1")
# The batches left with the worker that it will not write now that the
# switch is set back: unclaimed, or claimed over `CLAIM_WAIT_S` ago and never
# answered. One UPDATE under the row's lock, as the worker's claim is: a row
# the worker is claiming again (`k2_live::CLAIM_SQL`) is read again once it
# commits, with a claim seconds old, and left; the worker then meets the
# switch and refuses it `switch`.
_STAND_ASIDE = (f"UPDATE {k2_journal.JOURNAL} SET replayed_at = now(), "
                "answer = COALESCE(answer, '{}'::jsonb) || $2::jsonb "
                f"WHERE live AND landing = $1 AND replayed_at IS NULL AND answer ? '{WAITS}' "
                "AND (claimed_at IS NULL OR claimed_at < now() - make_interval(secs => $3))")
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
_FELL_BACK = (
    "INSERT INTO meta.mirror_state (table_name, last_attempted_at, failures_since_ok, "
    "last_error) VALUES ($1, now(), 1, $2) ON CONFLICT (table_name) DO UPDATE SET "
    "last_attempted_at = now(), failures_since_ok = meta.mirror_state.failures_since_ok + 1, "
    "last_error = EXCLUDED.last_error"
)


class WorkerHoldsBatch(RuntimeError):
    """The worker took the batch and has neither answered nor let it go."""


class BatchWaits(WorkerHoldsBatch):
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


async def _executor(conn: Any, landing: str) -> str:
    return job_lease.executor_of(
        await conn.fetchval(job_lease.READ_SWITCH_SQL, switch_key(landing)))


async def _count(sql: str, landing: str, why: str) -> None:
    """A failure counted on the state row; never raises."""
    from core.pg import get_pool

    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            await asyncio.wait_for(conn.execute(sql, STATE, f"{landing}: {why}"[:1000]),
                                   k2_journal.TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 — logged by the caller either way
        logger.warning("K2 live: the state row was not stamped either: %s", exc)


async def _fell_back(landing: str, why: str) -> None:
    """Said at ERROR and counted; never raises, the write still happens."""
    logger.error("K2 live: Python writes a %s batch itself: %s", landing, why)
    await _count(_FELL_BACK, landing, why)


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
            "→ Check docker logs ks-rust-worker; scripts/job_executor.py set "
            f"k2:{landing} python has Python write it")


def refused_text(landing: str, entry: int, why: str) -> str:
    """`REFUSED_CONDITION`'s three lines."""
    return (f"К2 live: the Rust worker refused a {landing} batch, and nobody writes it "
            f"— batch {entry}\n"
            f"{' '.join(why.split())[:300]}\n"
            "→ Read the batch's answer in meta.k2_journal; repeating: "
            f"scripts/job_executor.py set k2:{landing} python")


def _unmarked(answer: Dict[str, Any]) -> Dict[str, Any]:
    """The worker's answer without the marks the row carried."""
    answer.pop(WAITS, None)
    answer.pop(LEFT, None)
    return answer


async def _journal(conn: Any, landing: str, payloads: Sequence[Any], *,
                   force_update: bool, skip_products: bool, waits: bool) -> int:
    hashes, bodies = await asyncio.to_thread(k2_journal.encode, list(payloads))
    marker = json.dumps({WAITS: "worker"}) if waits else None
    async with conn.transaction():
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


async def _stamp_ok(pool: Any, entry: int) -> None:
    try:
        async with pool.acquire() as conn:
            await conn.execute(_OK, STATE, entry)
    except Exception as exc:  # noqa: BLE001 — the write is done; the stamp is not
        logger.warning("K2 live: batch %d written, its state row not stamped: %s",
                       entry, exc)


async def hand_over(landing: str, payloads: Sequence[Any], *, force_update: bool = False,
                    skip_products: bool = False) -> Optional[Dict[str, Any]]:
    """The worker's answer when `landing` is switched to Rust and the worker
    wrote the batch; None when Python writes it — not switched, the switch
    set back, or a reserve landing's fallback. Raises `BatchWaits` and
    `BatchRefused` for a landing outside `TAKES_BACK` (the module's docs), and
    what reading the switch or journalling raises. A name that is not a
    landing is a caller's bug, and raises."""
    if landing not in k2_journal.LANDINGS:
        raise ValueError(f"not a К2 landing: {landing!r}")
    if landing not in LIVE_LANDINGS:
        return None
    from core.pg import get_pool

    if landing in TAKES_BACK:
        return await _with_reserve(landing, payloads, force_update=force_update,
                                   skip_products=skip_products)
    pool = await get_pool()
    async with pool.acquire() as conn:
        if await _executor(conn, landing) != job_lease.RUST:
            await _stand_aside(conn, landing)
            return None
    return await _the_workers(pool, landing, payloads, force_update=force_update,
                              skip_products=skip_products)


async def _stand_aside(conn: Any, landing: str) -> None:
    """The switch says python: the batches left with the worker stand aside
    (the module's docs), and Python writes."""
    _seen_waiting.discard(landing)
    done = await conn.execute(_STAND_ASIDE, landing, json.dumps(STOOD_ASIDE), CLAIM_WAIT_S)
    if done != "UPDATE 0":
        logger.warning("K2 live: the switch of %s is set back; Python writes, and the "
                       "batches left with the worker stand aside (%s)", landing, done)


async def waiting(landing: str) -> Optional[BatchWaits]:
    """What `hand_over` would raise at once for `landing`, or None: a step asks
    before it fetches, so a tick that would journal nothing asks KeyCRM
    nothing either. Asks Postgres only for a landing this process has met a
    batch of waiting for; None for any other, for one whose switch no longer
    says rust, and for one with nothing unanswered. Never raises: the
    hand-over after it says what fails."""
    if landing in TAKES_BACK or landing not in _seen_waiting:
        return None
    from core.pg import get_pool

    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            if await _executor(conn, landing) != job_lease.RUST:
                _seen_waiting.discard(landing)
                return None
        held = await _held(pool, landing)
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


async def _the_workers(pool: Any, landing: str, payloads: Sequence[Any], *,
                       force_update: bool, skip_products: bool) -> Optional[Dict[str, Any]]:
    """A landing with no Python reserve: one batch at a time, left with the
    worker until it answers."""
    held = await _held(pool, landing)
    if held is not None:
        _seen_waiting.add(landing)
        raise held
    _seen_waiting.discard(landing)
    late = await _collect(pool, landing)
    async with pool.acquire() as conn:
        entry = await _journal(conn, landing, payloads, force_update=force_update,
                               skip_products=skip_products, waits=True)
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
    if answer is None:
        return None
    if late:
        answer[LATE] = late
    return answer


async def _answered(pool: Any, landing: str, entry: int,
                    answer: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The worker's answer to a batch of a landing with no reserve, said:
    None for a refusal Python writes (`PYTHON_WRITES`), `BatchRefused` for
    any other."""
    if REFUSED in answer:
        why = str(answer[REFUSED])
        if answer.get(REASON) in PYTHON_WRITES:
            logger.warning("K2 live: %s batch %d refused (%s): Python writes it: %s",
                           landing, entry, answer.get(REASON), why)
            return None
        logger.error("K2 live: %s batch %d refused, and nobody writes it: %s", landing,
                     entry, why)
        await _alert(REFUSED_CONDITION, landing, refused_text(landing, entry, why))
        raise BatchRefused(landing, entry, why)
    await _stamp_ok(pool, entry)
    await _resolve(landing)
    return _unmarked(answer)


async def _collect(pool: Any, landing: str) -> List[Dict[str, Any]]:
    """The answers to `landing`'s batches stamped after Python stopped waiting
    for them, each once: said, the state row stamped, a refusal raised as an
    alert. What was written, for the caller to count. A refusal is counted
    nowhere but the journal, which the night reads (`rust_k2_live_refused`):
    the state row's failures are the reserve's fallbacks."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(_COLLECT, landing)
    late: List[Dict[str, Any]] = []
    for row in rows:
        entry, answer = int(row["id"]), _answer(row["answer"])
        if REFUSED in answer:
            if answer.get(REASON) in PYTHON_WRITES:
                # Nobody wrote it; its data is fetched again, and Python
                # writes it if the worker refuses it so again.
                continue
            why = str(answer[REFUSED])
            logger.error("K2 live: %s batch %d, left with the worker, was refused, and "
                         "nobody wrote it: %s", landing, entry, why)
            await _alert(REFUSED_CONDITION, landing, refused_text(landing, entry, why))
            continue
        logger.info("K2 live: %s batch %d, left with the worker, was written: %s",
                    landing, entry, answer)
        await _stamp_ok(pool, entry)
        late.append(_unmarked(answer))
    if late:
        await _resolve(landing)
    return late


async def _with_reserve(landing: str, payloads: Sequence[Any], *, force_update: bool,
                        skip_products: bool) -> Optional[Dict[str, Any]]:
    """Step 4's hand-over, for a landing in `TAKES_BACK`: what the worker does
    not answer in time, or refuses, Python writes."""
    global _down_until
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
                                   skip_products=skip_products, waits=False)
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
    await _stamp_ok(pool, entry)
    return answer
