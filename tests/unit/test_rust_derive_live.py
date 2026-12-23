"""What web does for `pg_warehouse_derive` while the Rust worker runs it
(`core/rust_derive_live.py`, К3 step 4), without a database: which tick
watches, what it pages and when. The runs themselves, the doors and the
switch are tests/integration/test_rust_k3_live.py's, in CI's `k3` job."""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, Optional
from unittest.mock import AsyncMock, patch

import pytest

from core import job_lease, pg_derivation, rust_derive_live
from core.rust_derive_live import JOB, SILENT_TICKS, Watch, watch
from tests.helpers.derivation import _verdict

SWITCHED = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)


def _run(run_id: int = 5, *, error: Optional[str] = None, minutes: int = 1,
         verdict: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    return {"id": run_id, "started_at": SWITCHED + timedelta(minutes=minutes), "error": error,
            "validation": None if error else json.dumps(verdict or _verdict())}


class _Conn:
    """The three reads the watch makes of the store beside the signal's."""

    def __init__(self, run: Optional[Dict[str, Any]]) -> None:
        self._run = run

    async def fetchrow(self, sql: str, *_args: Any) -> Any:
        assert "meta.derivation_runs" in sql
        return self._run

    async def fetchval(self, sql: str, *args: Any) -> Any:
        assert "meta.chain_watermarks" in sql and args == ("executor:pg_warehouse_derive",)
        return SWITCHED


class _Pool:
    def __init__(self, conn: _Conn) -> None:
        self._conn = conn

    def acquire(self) -> Any:
        conn = self._conn

        class _Acquired:
            async def __aenter__(self) -> _Conn:
                return conn

            async def __aexit__(self, *exc: Any) -> bool:
                return False

        return _Acquired()


@pytest.fixture
def web(monkeypatch):
    """Web's scheduler and a function that makes one tick of its watch: with
    this last run in the journal, this much owed, and this hold of its lock."""
    from core.scheduler import BackgroundScheduler

    monkeypatch.setattr(pg_derivation, "_signal_failures", 0)
    monkeypatch.delenv("KS_PG_SILVER_INTERVAL_S", raising=False)
    scheduler, memory = BackgroundScheduler(), Watch()
    raised, resolved = AsyncMock(return_value=1), AsyncMock(return_value=0)

    def tick(run=None, *, owed: bool = False, held_for: float = 0.0, read: Any = None) -> None:
        now = datetime.now(timezone.utc)
        signal = AsyncMock(side_effect=[read] if read else [(6 if owed else 5, 5, now)])
        with patch("core.pg.get_pool", AsyncMock(return_value=_Pool(_Conn(run)))), \
                patch("core.pg.require_revision", AsyncMock()), \
                patch.object(pg_derivation, "read_owed", signal), \
                patch.object(pg_derivation, "last_attempt_at",
                             AsyncMock(return_value=now - timedelta(minutes=30))), \
                patch.object(scheduler._heavy_job_lock, "held_for", return_value=held_for), \
                patch("core.alerting.raise_alert", raised), \
                patch("core.alerting.resolve_group", resolved):
            asyncio.run(asyncio.wait_for(watch(scheduler, memory), 5))

    return SimpleNamespace(tick=tick, raised=raised, resolved=resolved, memory=memory,
                           scheduler=scheduler)


def _keys(raised: AsyncMock) -> list:
    return [call.kwargs["conditions"][0] for call in raised.await_args_list]


def test_a_run_is_said_once_and_as_pythons_own_is(web):
    """Kills: a page a minute for one failed run, a verdict web words another
    way, and Python's last run before the switch said as the worker's."""
    before = _run(4, error="silver.orders: LockNotAvailableError: x", minutes=-1)
    web.tick(before)
    assert not web.raised.await_count and not web.resolved.await_count

    bad = {**_verdict(False), "missing_cells": 2, "partition_exhaustive": False,
           "unknown_sales_types": [{"sales_type": "<new>", "revenue": 1234.5}]}
    web.tick(_run(5, verdict=bad))
    web.tick(_run(5, verdict=bad))
    assert _keys(web.raised) == ["warehouse_pg:validation_failed",
                                 "warehouse_pg:sales_type_partition"]
    assert "missing cells 2" in web.raised.await_args_list[0].args[0]
    assert "&lt;new&gt;=₴1,234.50" in web.raised.await_args_list[1].args[0]
    [held] = web.resolved.await_args_list
    assert held.kwargs == {"still_firing": _keys(web.raised)}

    web.tick(_run(6))
    assert web.resolved.await_args.kwargs == {"still_firing": []}
    assert web.raised.await_count == 2


def test_a_failed_run_names_its_stage_its_words_and_the_workers_lever(web):
    web.tick(_run(error="gold.daily_revenue: Postgres: <b>\n" + "x" * 300))
    [page] = web.raised.await_args_list
    assert _keys(web.raised) == ["warehouse_pg:derive_failed"]
    first, lever = page.args[0].splitlines()
    assert first.startswith("Postgres derivation: failed at gold.daily_revenue in the Rust worker")
    assert "&lt;b&gt;" in first and "x" * 121 not in first
    assert lever.startswith("→ ") and rust_derive_live.FORCE in lever
    assert not web.resolved.await_count


def test_a_worker_that_does_not_run_what_is_due_is_paged(web):
    """Kills: a job handed to a worker that is down, refuses the revision or
    cannot sign in, said by nothing until the tables are ninety minutes old."""
    for _ in range(SILENT_TICKS - 1):
        web.tick(_run(), owed=True)
    assert not web.raised.await_count
    web.tick(_run(), owed=True)
    assert _keys(web.raised) == ["warehouse_pg:worker_silent"]
    said = web.raised.await_args.args[0]
    assert f"due for {SILENT_TICKS} minutes" in said and "docker logs ks-rust-worker" in said
    # A worker that hangs holds the job's lease, which Python's tick needs too:
    # taking the job back does not free it, a restart does.
    assert "docker restart ks-rust-worker" in said
    assert f"job_executor.py set {JOB} python" in said

    web.tick(_run(), owed=False)
    assert web.memory.due_ticks == 0 and web.raised.await_count == 1


def test_the_workers_last_good_run_clears_no_page_about_the_one_that_is_due(web):
    """A web that has just started remembers no run and says the last one again.
    Kills: `worker_silent` announced as resolved by every deploy of web while
    the worker is still down, and paged as a new incident a quarter of an hour
    later."""
    web.tick(_run(5), owed=True)
    [first] = web.resolved.await_args_list
    assert first.kwargs == {"still_firing": ["warehouse_pg:worker_silent"]}
    bad = {**_verdict(False), "missing_cells": 2}
    web.tick(_run(6, verdict=bad), owed=True)
    assert web.resolved.await_args.kwargs == {
        "still_firing": ["warehouse_pg:worker_silent", "warehouse_pg:validation_failed"]}

    web.tick(_run(7))       # the run that was late: made, and good
    assert web.resolved.await_args.kwargs == {"still_firing": []}


def test_a_run_waiting_for_a_long_job_of_webs_own_is_not_silence(web):
    """The Sunday full sync holds the heavy-job lock for longer than the page
    waits, and the worker is right to stand aside. The minute's order sync
    holds it too, at the very second of this tick: that one hides nothing.
    Kills: the first paged, or the second muting the page for good."""
    for _ in range(SILENT_TICKS * 2):
        web.tick(_run(), owed=True, held_for=600)
    assert web.memory.due_ticks == 0 and not web.raised.await_count
    for _ in range(SILENT_TICKS):
        web.tick(_run(), owed=True, held_for=2)
    assert _keys(web.raised) == ["warehouse_pg:worker_silent"]


def test_a_signal_web_cannot_read_counts_and_pages_as_on_its_own_tick(web):
    for _ in range(pg_derivation.SIGNAL_UNREADABLE_TICKS):
        web.tick(read=ConnectionError("gone"))
    assert _keys(web.raised) == ["warehouse_pg:signal_unreadable"]
    assert pg_derivation.signal_unreadable_ticks() == pg_derivation.SIGNAL_UNREADABLE_TICKS
    web.tick(_run())
    assert pg_derivation.signal_unreadable_ticks() == 0
    assert {"only_prefix": "warehouse_pg:signal_unreadable"} in [
        call.kwargs for call in web.resolved.await_args_list]


def test_a_watch_that_breaks_does_not_break_the_tick(web):
    web.tick({**_run(), "validation": "not json"})
    assert not web.raised.await_count


@pytest.mark.parametrize("job_id, decision, watched", [
    (JOB, job_lease.EXECUTED_BY_RUST, True),
    (JOB, job_lease.LEASE_HELD, False),
    ("ch_sync", job_lease.EXECUTED_BY_RUST, False),
    (JOB, None, False),
])
def test_only_a_tick_that_leaves_this_job_to_the_worker_watches(job_id, decision, watched):
    """Through the wrapper every scheduled run goes through. With no row the
    claim is a lease, Python runs the job and nothing here is touched."""
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.interval import IntervalTrigger

    from core.alerting import ALERT_CADENCE_S
    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    cadences = []

    async def seen(_scheduler: Any) -> None:
        cadences.append(ALERT_CADENCE_S.get())

    async def scenario() -> Any:
        s = BackgroundScheduler()
        s._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
        body = AsyncMock(return_value={"ran": True})
        s._add_job(job_id=job_id, name="n", description="d", func=body,
                   trigger=IntervalTrigger(minutes=1))
        claim = (job_lease.NotRunHere(job_id, decision, {}) if decision
                 else job_lease.unguarded(job_id))
        with patch.object(s, "_claim", new=AsyncMock(return_value=claim)):
            return await s._scheduler.get_job(job_id).func(), body.await_count

    with patch.object(rust_derive_live, "watch", new=seen):
        result, ran = asyncio.run(scenario())
    assert cadences == ([60.0] if watched else [])
    assert ran == (0 if decision else 1) and (result == {"ran": True}) is (not decision)


def test_the_forced_refresh_names_the_workers_own_lever():
    """`POST /api/warehouse/refresh` is a 409 while the job is the worker's.
    A lease held is another matter: the next try may be granted."""
    given = job_lease.NotRunHere(JOB, job_lease.EXECUTED_BY_RUST, {})
    held = job_lease.NotRunHere(JOB, job_lease.LEASE_HELD, {})
    assert rust_derive_live.FORCE in rust_derive_live.forced_here(given)
    assert rust_derive_live.forced_here(held) == ""


def test_how_long_webs_lock_is_held():
    """Kills: a job of web's queued behind a worker that hangs with the lock
    read as web's own long job, which would mute the page about that worker."""
    from core import heavy_lock

    async def scenario() -> list:
        lock, found = heavy_lock.HeavyJobLock(), []

        async def granted_late() -> None:
            await asyncio.sleep(0.05)
            found.append(lock.held_for())

        found.append(lock.held_for())
        with patch.object(heavy_lock, "in_postgres", return_value=True), \
                patch.object(heavy_lock, "_hold", new=granted_late):
            async with lock:
                await asyncio.sleep(0.05)
                found.append(lock.held_for())
        return found + [lock.held_for()]

    before, waiting, held, after = asyncio.run(scenario())
    assert before == waiting == after == 0.0 and 0.04 < held < 5
