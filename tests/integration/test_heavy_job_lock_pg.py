"""The heavy-job lock's Postgres half on a real server (core/heavy_lock.py):
two holders, as web and another process would be, take turns on the key; the
holder is named in `pg_stat_activity`; a release frees it for the other side.

Runs wherever the suite has a Postgres (CI's pytest job)."""
from __future__ import annotations

import asyncio
from typing import Tuple

import asyncpg
import pytest

from core import heavy_lock
from core.heavy_lock import HeavyJobLock
from tests.integration.pg_tab_seed import DSN, needs_postgres

pytestmark = needs_postgres

_HOLDERS = """
SELECT count(*) FILTER (WHERE l.granted) AS held,
       count(*) FILTER (WHERE NOT l.granted) AS waiting,
       count(*) FILTER (WHERE l.granted AND a.application_name = $2) AS named
FROM pg_locks l
JOIN pg_stat_activity a ON a.pid = l.pid
WHERE l.locktype = 'advisory' AND l.objsubid = 1
  AND ((l.classid::bigint << 32) | l.objid::bigint) = $1
"""


async def _holders() -> Tuple[int, int, int]:
    conn = await asyncpg.connect(DSN)
    try:
        row = await conn.fetchrow(_HOLDERS, heavy_lock.HEAVY_LOCK_KEY,
                                  heavy_lock.APPLICATION_NAME)
    finally:
        await conn.close()
    return int(row["held"]), int(row["waiting"]), int(row["named"])


async def _settled(expected: Tuple[int, int, int]) -> Tuple[int, int, int]:
    """The holders once they read `expected`, or what they read after 5 s: a
    released session's backend ends a moment after its socket closes."""
    found = await _holders()
    for _ in range(50):
        if found == expected:
            break
        await asyncio.sleep(0.1)
        found = await _holders()
    return found


@pytest.mark.asyncio
async def test_two_holders_take_turns_on_the_key(monkeypatch):
    """Kills: a lock that only ever held in web's process, which is what this
    module replaces, or one the release does not free."""
    monkeypatch.setenv(heavy_lock.SWITCH_ENV, "on")
    web, other = HeavyJobLock(), HeavyJobLock()
    await web.acquire()
    try:
        assert web.held_in_postgres
        assert await _settled((1, 0, 1)) == (1, 0, 1)
        waiting = asyncio.ensure_future(other.acquire())
        assert await _settled((1, 1, 1)) == (1, 1, 1)
        assert not waiting.done()
    finally:
        web.release()
    await asyncio.wait_for(waiting, 10)
    try:
        assert other.held_in_postgres
        assert await _settled((1, 0, 1)) == (1, 0, 1)
    finally:
        other.release()
    assert await _settled((0, 0, 0)) == (0, 0, 0)


@pytest.mark.asyncio
async def test_a_bounded_wait_that_runs_out_leaves_the_key_to_its_holder(monkeypatch):
    """The admin's bounded wait, cut short while another process holds the
    key. Kills: the waiting session left behind — a backend waiting on a lock
    does not read its socket, so without `client_connection_check_interval`
    it stays queued and takes the key the moment the holder lets go, with
    nobody to release it."""
    monkeypatch.setenv(heavy_lock.SWITCH_ENV, "on")
    holder, waiter = HeavyJobLock(), HeavyJobLock()
    await holder.acquire()
    try:
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(waiter.acquire(), 0.5)
        assert not waiter.locked()
        assert await _settled((1, 0, 1)) == (1, 0, 1)
    finally:
        holder.release()
    assert await _settled((0, 0, 0)) == (0, 0, 0)
