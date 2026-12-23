"""The admin's sync of every buyer writes through the Rust worker, by the call
the buyers step writes by (К2 step 5c).

Until then `POST /api/sync/sync-all-buyers` was the one write of a К2 table
that went past the worker: its portions went straight into Python's writer.
Here the route's run is the app's, KeyCRM is faked at its HTTP transport, and
only the worker is stood in for, at `k2_executor.hand_over`; the run against
the real worker, compared with Python's write of the same listing, is
`tests/integration/test_rust_k2_live.py`. Each test names the mutation it
kills. Every buyer is invented.
"""
from __future__ import annotations

import ast
import asyncio
import logging
from pathlib import Path
from typing import Any, Dict, List

import httpx
import pytest

from core import k2_executor
from tests.helpers.buyers_fixture import buyer_payload, keycrm_serving_buyers
from tests.sessions import hardcoded_admin, session_cookie

REPO = Path(__file__).resolve().parents[2]
DOOR = "/api/sync/sync-all-buyers"


def _listed(buyer_id: int) -> Dict[str, Any]:
    """A buyer as the listing serves it: with the address and the loyalty
    programme that only this path asks KeyCRM for."""
    return {**buyer_payload(buyer_id, f"Покупець {buyer_id}"),
            "shipping": [{"city": f"Місто {buyer_id}", "region": "Область"}],
            "loyalty": [{"loyalty_program_name": "Клуб", "discount": buyer_id}]}


LISTING = [[_listed(1), _listed(2), _listed(3)], [_listed(4), _listed(5)]]


class _Worker:
    """`k2_executor.hand_over` as the worker answers it: each batch as it was
    handed over, whether the heavy-job lock was held for it, and one answer a
    batch, every buyer written unless a test says otherwise."""

    def __init__(self, lock: asyncio.Lock, answers: Dict[int, Any]):
        self.lock = lock
        self.answers = answers
        self.batches: List[List[Any]] = []
        self.locked: List[bool] = []

    async def hand_over(self, landing: str, payloads: Any, **flags: Any) -> Any:
        assert (landing, flags) == ("buyers", {}), (landing, flags)
        self.batches.append(list(payloads))
        self.locked.append(self.lock.locked())
        answer = self.answers.get(len(self.batches),
                                  {"buyers": len(payloads), "skipped": []})
        if isinstance(answer, Exception):
            raise answer
        return answer


class _Run:
    """One run of `_sync_all_buyers`, and what it touched."""

    def __init__(self, monkeypatch, *, pages=LISTING, answers=None, waiting=None,
                 portion: int = 2):
        from core import k2_journal, pg_buyer_sync_read, scheduler
        from core.store import AnalyticsStore

        self.lock = asyncio.Lock()
        self.worker = _Worker(self.lock, answers or {})
        self.requests = keycrm_serving_buyers(monkeypatch, pages)
        self.by_python: List[List[Any]] = []
        self.journalled: List[Any] = []
        self.store = AnalyticsStore()
        self.store.BUYER_WRITE_PORTION = portion

        class _Scheduler:
            _heavy_job_lock = self.lock

        async def held(landing):
            assert landing == "buyers"
            return waiting

        async def record(landing, payloads, **_flags):
            self.journalled.append((landing, list(payloads)))

        async def upsert(buyers, *, skipped_out=None):
            self.by_python.append([b.id for b in buyers])
            return len(buyers)

        async def count():
            return 10 + sum(len(batch) for batch in self.worker.batches)

        monkeypatch.setattr(scheduler, "get_scheduler", lambda: _Scheduler())
        monkeypatch.setattr(k2_executor, "hand_over", self.worker.hand_over)
        monkeypatch.setattr(k2_executor, "waiting", held)
        monkeypatch.setattr(k2_journal, "record", record)
        monkeypatch.setattr(self.store, "upsert_buyers", upsert, raising=False)
        monkeypatch.setattr(pg_buyer_sync_read, "count_buyers", count)

    def __call__(self) -> Any:
        from web.routes.api import admin

        try:
            return asyncio.run(admin._sync_all_buyers(self.store))
        finally:
            assert not self.lock.locked(), "the heavy-job lock left held"


def test_every_portion_goes_to_the_worker_as_keycrm_served_it(monkeypatch):
    """Kills: a portion written by Python past the worker; the worker handed
    the step's reading in place of KeyCRM's payloads, which would lose the
    city and region this path is run for; a payload repeated or lost at a
    portion's edge; a portion handed over without the lock."""
    run = _Run(monkeypatch)
    assert run() == {"status": "done", "buyers_fetched": 5, "buyers_written": 5,
                     "before_count": 10, "after_count": 15, "new_buyers": 5}
    first, second = LISTING
    assert run.worker.batches == [first[:2], [first[2], second[0]], [second[1]]]
    assert run.worker.locked == [True, True, True]
    assert run.by_python == [] and run.journalled == []


def test_the_written_count_is_the_workers_and_the_skipped_are_named(monkeypatch, caplog):
    """Kills: the run counting what it handed over instead of what was
    written, or the buyers the worker skipped lost from web's log, where
    Python's writer named them."""
    run = _Run(monkeypatch, answers={2: {"buyers": 1, "skipped": [4]}})
    with caplog.at_level(logging.WARNING, logger="web.routes.api.admin"):
        assert run()["buyers_written"] == 4
    assert "1 buyer(s) Postgres would refuse were skipped, ids [4]" in caplog.text


def test_a_payload_that_is_no_buyer_moves_no_other(monkeypatch):
    """The payloads and the buyers read from them are cut at the same places.
    Kills: a client that collects every payload, so that one KeyCRM serves
    empty shifts every later portion's payloads against its buyers."""
    run = _Run(monkeypatch, pages=[[_listed(1), {}, _listed(2), _listed(3)]])
    assert run()["buyers_fetched"] == 3
    assert run.worker.batches == [[_listed(1), _listed(2)], [_listed(3)]]


def test_a_portion_the_worker_does_not_answer_is_left_with_it_and_stops_the_run(monkeypatch):
    """What the step does with it: nothing is written beside the batch, and
    nothing handed over behind it. Kills: Python writing the portion itself,
    the run going on to the next one (which would only meet the same batch, a
    portion after another), or the run failing as if the write had."""
    left = k2_executor.BatchWaits("buyers", 77, journalled=True, waited_s=31.0)
    run = _Run(monkeypatch, answers={2: left})
    outcome = run()
    assert (outcome["status"], outcome["buyers_fetched"], outcome["buyers_written"]) == (
        "stopped", 5, 2)
    assert outcome["reason"] == ("this portion is left with the Rust worker, which has not "
                                 "answered batch 77 and writes it when it is back")
    assert set(outcome) == {"status", "reason", "buyers_fetched", "buyers_written"}
    assert len(run.worker.batches) == 2 and run.by_python == []


def test_a_batch_already_left_with_the_worker_stops_the_run_before_keycrm_is_asked(
        monkeypatch):
    """The step's own question (`k2_executor.waiting`). Kills: ~460 pages asked
    of KeyCRM for a run whose first portion cannot be handed over."""
    held = k2_executor.BatchWaits("buyers", 70, journalled=False, waited_s=900.0)
    run = _Run(monkeypatch, waiting=held)
    outcome = run()
    assert outcome == {
        "status": "stopped", "buyers_fetched": 0, "buyers_written": 0,
        "reason": "an earlier batch of buyers is left with the Rust worker, which has not "
                  "answered batch 70 and writes it when it is back"}
    assert run.requests == [] and run.worker.batches == []


def test_a_batch_found_waiting_at_the_hand_over_stops_the_run_too(monkeypatch):
    """After a restart this process has met no waiting batch, and the first
    hand-over is what finds it."""
    held = k2_executor.BatchWaits("buyers", 70, journalled=False, waited_s=900.0)
    run = _Run(monkeypatch, answers={1: held})
    outcome = run()
    assert outcome["status"] == "stopped" and outcome["buyers_written"] == 0
    assert outcome["reason"].startswith("an earlier batch of buyers")
    assert len(run.worker.batches) == 1 and run.by_python == []


def test_a_portion_the_worker_refuses_is_nobodys_write_and_fails_the_run(monkeypatch):
    """Kills: a refusal swallowed into a run that reads as done, written by
    Python in the worker's place, or followed by the portions after it."""
    refused = k2_executor.BatchRefused("buyers", 78, "the write failed")
    run = _Run(monkeypatch, answers={2: refused})
    with pytest.raises(k2_executor.BatchRefused):
        run()
    assert len(run.worker.batches) == 2 and run.by_python == []


def test_a_busy_lock_still_stops_the_run(monkeypatch):
    from web.routes.api import admin

    run = _Run(monkeypatch)
    monkeypatch.setattr(admin, "SYNC_ALL_LOCK_WAIT_S", 0.01)

    async def busy():
        async with run.lock:
            return await admin._sync_all_buyers(run.store)

    assert asyncio.run(busy()) == {
        "status": "stopped", "reason": "the heavy-job lock stayed busy",
        "buyers_fetched": 5, "buyers_written": 0}
    assert run.worker.batches == []


def test_with_the_switch_at_python_the_same_call_writes_and_journals(monkeypatch):
    """The way back is the step's too: `land_buyers` answers it. Kills: a run
    that hands over and never writes once the switch is set back."""
    run = _Run(monkeypatch, answers={1: None, 2: None, 3: None})
    assert run()["buyers_written"] == 5
    assert run.by_python == [[1, 2], [3, 4], [5]]
    assert run.journalled == [("buyers", batch) for batch in run.worker.batches]


# ─── The route: one run at a time, and how a run that fails is said ─────────


@pytest.fixture
def door(monkeypatch):
    """The route on the test's own loop, where the run it starts lives."""
    from web.main import app
    from web.routes.api import admin
    from web.routes.api._deps import limiter

    monkeypatch.setattr(admin, "_BACKGROUND_TASKS", set())
    limiter.reset()

    async def press() -> httpx.Response:
        limiter.reset()         # once an hour; here every press is asked
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                     base_url="http://test") as client:
            return await client.post(DOOR, headers={
                "cookie": session_cookie(hardcoded_admin(), "admin")})

    yield press
    limiter.reset()


async def _runs_ended(admin) -> None:
    await asyncio.gather(*list(admin._BACKGROUND_TASKS), return_exceptions=True)
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_a_second_press_while_a_run_is_in_flight_is_a_409(monkeypatch, door):
    """Two runs would hand the same buyers over twice, each behind the other's
    lock. Kills: a guard that looks for a task by another name, or that a run
    waiting on the worker slips past."""
    from web.routes.api import admin

    started, release, runs = asyncio.Event(), asyncio.Event(), []

    async def run(store):
        runs.append(store)
        started.set()
        await release.wait()
        return {"status": "done"}

    monkeypatch.setattr(admin, "_sync_all_buyers", run)
    first = await door()
    assert (first.status_code, first.json()["status"]) == (200, "started")
    await asyncio.wait_for(started.wait(), 5)
    second = await door()
    assert second.status_code == 409, second.text
    assert second.json()["detail"] == "A full buyer sync is already running"
    release.set()
    await _runs_ended(admin)
    assert len(runs) == 1
    assert (await door()).status_code == 200, "the run over, another may start"
    await _runs_ended(admin)
    assert len(runs) == 2


@pytest.mark.asyncio
async def test_a_refusal_is_said_in_the_log_by_its_class_and_batch(monkeypatch, door, caplog):
    """The route has answered by then, so the log is where the run's end is.
    Kills: a refused run logged as finished, or not at all."""
    from web.routes.api import admin

    async def run(store):
        raise k2_executor.BatchRefused("buyers", 78, "the write failed")

    monkeypatch.setattr(admin, "_sync_all_buyers", run)
    with caplog.at_level(logging.INFO, logger="web.routes.api.admin"):
        assert (await door()).json()["status"] == "started"
        await _runs_ended(admin)
    assert ("Full buyer sync failed: BatchRefused: К2 buyers: the worker refused batch 78: "
            "the write failed") in caplog.text
    assert "Full buyer sync: " not in caplog.text


# ─── No third way in ────────────────────────────────────────────────────────


def _calls(name: str) -> List[str]:
    """Every production function that calls something named `name`."""
    found = []
    for tree in ("core", "web", "bot", "scripts", "deploy"):
        for path in sorted((REPO / tree).rglob("*.py")):
            module = ast.parse(path.read_text(encoding="utf-8"))
            for function in ast.walk(module):
                if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                for node in ast.walk(function):
                    called = node.func if isinstance(node, ast.Call) else None
                    if name in (getattr(called, "attr", None), getattr(called, "id", None)):
                        found.append(f"{path.relative_to(REPO).as_posix()}:{function.name}")
    return sorted(set(found))


def test_buyers_are_written_by_one_call_with_two_callers():
    """Kills: a third path into the buyers' tables, past the worker."""
    assert _calls("land_buyers") == ["core/sync_service.py:sync_missing_buyers",
                                     "web/routes/api/admin.py:_sync_all_buyers"]
    assert _calls("upsert_buyers") == ["core/store.py:upsert_buyers",
                                       "core/sync_service.py:land_buyers"]
