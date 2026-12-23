"""The bound of the К2 journal on a real Postgres (`core.k2_journal.trim`, the
job `k2_journal_trim`): what goes, what stays at any age, and that no trim
takes a payload from under a batch that is being handed over.

One test a rule, over rows put at the ages it judges. The two transactions of
the race are driven by hand on two connections, the hand-over's by the
executor's own `_journal`. The journal and its payloads are emptied before and
after each test.

Each test names the mutation it kills.
"""
from __future__ import annotations

import asyncio
import os
import time
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import k2_executor, k2_journal
from tests.helpers.k2_journal_rows import (
    DAY, HOUR, LATE, LATE_REFUSED, MINUTE, OWED, REFUSED, WRITTEN, bodies, clear, ids, put,
    without_body)

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")


@pytest_asyncio.fixture
async def pool():
    """`core.pg.get_pool`'s answer, the journal empty before and after."""
    created = await asyncpg.create_pool(DSN, min_size=1, max_size=5)
    try:
        async with created.acquire() as conn:
            await clear(conn)
        with patch("core.pg.get_pool", new=AsyncMock(return_value=created)):
            yield created
    finally:
        async with created.acquire() as conn:
            await clear(conn)
        await created.close()


@pytest_asyncio.fixture
async def conn(pool):
    async with pool.acquire() as held:
        yield held


# ─── What goes, and what stays ──────────────────────────────────────────────

@pytest.mark.asyncio
async def test_an_answered_batch_goes_after_a_day_and_not_before(conn):
    """A day after its answer, however long it had waited for it. Kills:
    another age, a journal trimmed whole every night, and an age read off
    `journalled_at`, which takes the answer to a batch that waited two days
    the night it came."""
    await put(conn, handed=DAY + MINUTE, answered=DAY + MINUTE, answer=WRITTEN)
    young = await put(conn, handed=DAY - MINUTE, answered=DAY - MINUTE, answer=WRITTEN)
    waited = await put(conn, handed=3 * DAY, answered=HOUR, answer=WRITTEN)
    assert await k2_journal.trim(conn) == {"batches": 1, "payloads": 0}
    assert await ids(conn) == [young, waited]
    assert await k2_journal.trim(conn) == {"batches": 0, "payloads": 0}


@pytest.mark.asyncio
async def test_a_batch_the_worker_owes_an_answer_to_stays_at_any_age(conn):
    """Claimed or not: the worker writes it whenever it comes back, and needs
    its payloads for it. Kills: an unanswered batch trimmed by its age alone,
    which its step left with the worker and nobody would then write."""
    unclaimed = await put(conn, "categories", payloads=[{"id": 1}], handed=60 * DAY,
                          answer=OWED)
    claimed = await put(conn, "orders", payloads=[{"id": 2}], handed=60 * DAY,
                        claimed=60 * DAY, answer=OWED)
    left = await put(conn, "stocks", payloads=[{"id": 3}], handed=60 * DAY,
                     answer={**OWED, "left": "2026-10-24T03:00:00+00:00"})
    assert await k2_journal.trim(conn) == {"batches": 0, "payloads": 0}
    assert await ids(conn) == [unclaimed, claimed, left]
    assert await bodies(conn) == [1, 2, 3]


@pytest.mark.asyncio
async def test_a_late_answer_stays_until_its_landing_collects_it(pool, conn):
    """Written and refused alike, at any age: `categories` is asked once a
    week, and an answer trimmed before that is counted and said by nobody.
    Collected, it is an answered batch like any other. Kills: the `left` mark
    not read."""
    await put(conn, "categories", handed=9 * DAY, answered=8 * DAY, answer=LATE)
    await put(conn, "categories", handed=9 * DAY, answered=8 * DAY, answer=LATE_REFUSED)
    # Fifty newer refusals, so the late one is not kept for being among them.
    newer = [await put(conn, "categories", handed=7 * DAY, answered=7 * DAY, answer=REFUSED)
             for _ in range(50)]
    assert await k2_journal.trim(conn) == {"batches": 0, "payloads": 0}

    with patch("core.alerting.raise_alert", new=AsyncMock(return_value=1)), \
            patch("core.alerting.resolve_group", new=AsyncMock(return_value=0)), \
            patch.object(k2_executor, "_stamp_ok", new=AsyncMock()):
        assert await k2_executor._collect(pool, "categories") == [{"orders": 1}]
    assert await k2_journal.trim(conn) == {"batches": 2, "payloads": 0}
    assert await ids(conn) == newer


@pytest.mark.asyncio
async def test_the_newest_fifty_refusals_of_a_landing_stay_and_older_ones_go(conn):
    """By count and landing by landing: `orders` refusing every minute leaves
    the two `expense-types` refused in the autumn, and what is kept is its
    last fifty. Kills: one count over every landing, the oldest kept instead
    of the newest, another count, and refusals kept without a bound."""
    first = [await put(conn, "expense-types", handed=90 * DAY, answered=90 * DAY,
                       answer=REFUSED) for _ in range(2)]
    orders = [await put(conn, "orders", handed=(60 - n) * DAY, answered=(60 - n) * DAY,
                        answer=REFUSED) for n in range(53)]
    assert await k2_journal.trim(conn) == {"batches": 3, "payloads": 0}
    assert await ids(conn) == first + orders[3:]


@pytest.mark.asyncio
async def test_a_refusal_inside_the_day_stays_whatever_the_count(conn):
    """A refusal is an answered batch too, and the watch counts a day's
    (`core/k2_watch.py`). Kills: refusals trimmed by count alone, which says
    fifty of the hundreds a stuck landing made since yesterday."""
    today = [await put(conn, "orders", handed=HOUR, answered=HOUR, answer=REFUSED)
             for _ in range(55)]
    assert await k2_journal.trim(conn) == {"batches": 0, "payloads": 0}
    assert await ids(conn) == today


@pytest.mark.asyncio
async def test_a_batch_nobody_will_write_goes_after_an_hour_and_not_before(conn):
    """No answer and no mark that leaves it with the worker: an older image's,
    since every batch carries the mark now. Not before: the worker claims such
    a batch while it is fresh, and may be writing it.
    Kills: the orphans never trimmed (an `answer` that is NULL holds no mark,
    and `NOT (NULL ? 'waits')` is not true), and another age."""
    await put(conn, payloads=[{"id": 1}], handed=HOUR + MINUTE)
    await put(conn, payloads=[{"id": 2}], handed=30 * DAY, claimed=30 * DAY)
    await put(conn, payloads=[{"id": 3}], handed=HOUR + MINUTE, answer={})
    young = await put(conn, payloads=[{"id": 4}], handed=HOUR - MINUTE)
    assert await k2_journal.trim(conn) == {"batches": 3, "payloads": 3}
    assert await ids(conn) == [young]
    assert await bodies(conn) == [4]


@pytest.mark.asyncio
async def test_a_payload_goes_with_the_last_batch_that_names_it_and_not_before(conn):
    """A payload is stored once however many batches name it: the minute's
    window hands the same orders over for a day. Kills: a payload deleted with
    the first batch that named it, which leaves the others without a body, and
    one never deleted."""
    both, old, new, nobodys = ({"id": n} for n in (1, 2, 3, 4))
    first = await put(conn, payloads=[both, old], handed=2 * DAY, answered=2 * DAY,
                      answer=WRITTEN)
    last = await put(conn, payloads=[new, both, new], handed=HOUR, answered=HOUR,
                     answer=WRITTEN)
    await conn.executemany(k2_journal._STORE, list(k2_journal.encode([nobodys])[1].items()))
    assert await bodies(conn) == [1, 2, 3, 4]

    assert await k2_journal.trim(conn) == {"batches": 1, "payloads": 2}
    assert await ids(conn) == [last] and first != last
    assert await bodies(conn) == [1, 3] and await without_body(conn, last) == 0

    await conn.execute("UPDATE meta.k2_journal SET replayed_at = now() - interval '25 hours'")
    assert await k2_journal.trim(conn) == {"batches": 1, "payloads": 2}
    assert await bodies(conn) == []


# ─── The hand-over and the trim at once ─────────────────────────────────────

_WAITING_ON_THE_LOCK = (
    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
    "AND objsubid = 1 AND ((classid::bigint << 32) | objid::bigint) = $1 "
    "AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))")


async def _until_it_waits_or_ends(pool, task: asyncio.Task) -> None:
    """Until `task`'s transaction waits for the other's lock, or ended without
    waiting: what a missing lock does, for the test to judge by its result."""
    async with pool.acquire() as watcher:
        for _ in range(1000):
            if task.done() or await watcher.fetchval(_WAITING_ON_THE_LOCK,
                                                     k2_journal.PAYLOADS_LOCK_KEY):
                return
            await asyncio.sleep(0.01)
    raise AssertionError("the second transaction neither waited nor ended")


async def _hand_over(conn, landing: str, payload) -> int:
    return await k2_executor._journal(conn, landing, [payload], force_update=False,
                                      skip_products=False)


@pytest.mark.asyncio
async def test_a_payload_a_hand_over_found_stored_outlives_the_trim(pool):
    """The hand-over first: it has found the payload stored, by a batch the
    trim is about to delete, and has not committed the batch that names it.
    The trim waits for it and keeps the payload. Kills: a hand-over that takes
    no lock, or a trim that takes none — the worker then refuses the batch for
    want of its payload, and the landing's data waits for its next sync."""
    payload = {"id": 1}
    async with pool.acquire() as web, pool.acquire() as night:
        await put(night, payloads=[payload], handed=2 * DAY, answered=2 * DAY, answer=WRITTEN)
        handing = web.transaction()
        await handing.start()
        entry = await _hand_over(web, "orders", payload)
        trimming = asyncio.create_task(k2_journal.trim(night))
        await _until_it_waits_or_ends(pool, trimming)
        await handing.commit()
        gone = await trimming
        assert await without_body(web, entry) == 0
        assert await ids(web) == [entry] and gone == {"batches": 1, "payloads": 0}


@pytest.mark.asyncio
async def test_a_payload_the_trim_is_deleting_is_stored_again(pool):
    """The trim first: it has deleted the payload and has not committed. The
    hand-over waits for it, finds nothing stored and stores the payload again.
    Kills: a hand-over that reads what is stored before it takes the lock."""
    payload = {"id": 1}
    async with pool.acquire() as web, pool.acquire() as night:
        await put(night, payloads=[payload], handed=2 * DAY, answered=2 * DAY, answer=WRITTEN)
        trimming = night.transaction()
        await trimming.start()
        assert await k2_journal.trim(night) == {"batches": 1, "payloads": 1}
        handing = asyncio.create_task(_hand_over(web, "orders", payload))
        await _until_it_waits_or_ends(pool, handing)
        await trimming.commit()
        entry = await handing
        assert await without_body(web, entry) == 0
        assert await ids(web) == [entry]


@pytest.mark.asyncio
async def test_two_hand_overs_do_not_wait_for_each_other(pool):
    """The lock is shared between them: one landing's hand-over holds up no
    other's. Kills: every hand-over taking it alone."""
    async with pool.acquire() as one, pool.acquire() as other:
        handing = one.transaction()
        await handing.start()
        first = await _hand_over(one, "orders", {"id": 1})
        second = await asyncio.wait_for(_hand_over(other, "products", {"id": 2}), 5)
        await handing.commit()
        assert await ids(one) == [first, second]


# ─── The size, and the job ──────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_a_journal_past_its_bound_is_trimmed_in_seconds(conn):
    """2 000 minutes of batches of 200 payloads, two of them new a minute,
    over 5 000 bodies of 3 kB. The pool gives a statement 30 s
    (`core.pg.get_pool`), and a trim that needs more deletes nothing, that
    night and every night after. Kills: every batch's list searched once a
    payload (`sha256 = ANY(payloads)`)."""
    await conn.execute(
        "INSERT INTO meta.k2_payloads (sha256, body) SELECT sha256(convert_to(n::text, 'UTF8')), "
        "json_build_object('id', n, 'text', repeat('y', 3000))::text "
        "FROM generate_series(0, 4999) AS n")
    await conn.execute(
        "INSERT INTO meta.k2_journal (landing, payloads, live, answer, journalled_at, "
        "replayed_at) SELECT 'orders', ARRAY(SELECT sha256(convert_to((2 * minute + n)::text, "
        "'UTF8')) FROM generate_series(0, 199) AS n), true, '{\"orders\": 2, \"waits\": "
        "\"worker\"}', at, at FROM (SELECT minute, now() - make_interval(mins => minute, "
        "secs => 30) AS at FROM generate_series(0, 1999) AS minute) AS handed ORDER BY at")
    started = time.perf_counter()
    gone = await k2_journal.trim(conn)
    took = time.perf_counter() - started
    print(f"trimmed {gone} of 2000 batches over 5000 payloads in {took:.2f} s")
    # The day keeps minutes 0 to 1 439, which name payloads 0 to 3 077.
    assert gone == {"batches": 560, "payloads": 5000 - 3078}
    assert await bodies(conn) == list(range(3078))
    assert took < 10


@pytest.mark.asyncio
async def test_the_nightly_job_trims_through_the_pool_and_says_what_went(conn):
    """Kills: a job that answers without trimming."""
    from core.scheduler import BackgroundScheduler

    await put(conn, payloads=[{"id": 1}], handed=2 * DAY, answered=2 * DAY, answer=WRITTEN)
    kept = await put(conn, payloads=[{"id": 2}], handed=MINUTE, answer=OWED)
    assert await BackgroundScheduler()._run_k2_journal_trim() == {"batches": 1, "payloads": 1}
    assert await ids(conn) == [kept] and await bodies(conn) == [2]
