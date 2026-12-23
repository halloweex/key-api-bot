"""The journal between Python's К2 steps and the Rust worker, without a
database (`core/k2_journal.py`): what a payload's text and name are, which
calls hand a batch over, and the job that keeps the bound.

The bound itself, on Postgres, is `tests/integration/test_k2_journal_trim.py`.
"""
from __future__ import annotations

import ast
import asyncio
import hashlib
import json
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from core import k2_executor, k2_journal

REPO = Path(__file__).resolve().parents[2]


# ─── A payload's text ───────────────────────────────────────────────────────

def test_each_payload_once_by_the_hash_of_its_text_in_the_batchs_order():
    """Kills: a batch that names its payloads out of order, or a payload
    stored twice."""
    first, second = {"id": 1, "name": "Товар"}, {"id": 2}
    hashes, bodies = k2_journal.encode([first, second, first])
    assert hashes[0] == hashes[2] != hashes[1]
    assert set(bodies) == {hashes[0], hashes[1]}
    assert bodies[hashes[0]] == json.dumps(first)
    assert hashes[0] == hashlib.sha256(json.dumps(first).encode("utf-8")).digest()
    assert bodies[hashes[0]].isascii(), "a lone surrogate must survive UTF-8"


def test_a_float_is_its_shortest_text_and_nan_is_written_as_nan():
    """The worker reads the shortest text to the same double (float_roundtrip);
    NaN it refuses, as its harness names."""
    _, bodies = k2_journal.encode([{"p": 2.675}, {"p": float("nan")}])
    assert set(bodies.values()) == {'{"p": 2.675}', '{"p": NaN}'}


# ─── Who hands a batch over ─────────────────────────────────────────────────

def test_every_landing_is_handed_over_at_exactly_one_call():
    """The eight landings' doors, one each, by the worker's command name.
    Kills: a second path that hands a landing over beside its door, and one
    that writes it without."""
    handed: dict = {}
    for tree in ("core", "web", "bot", "scripts", "deploy"):
        for path in sorted((REPO / tree).rglob("*.py")):
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "hand_over":
                    handed.setdefault(node.args[0].value, []).append(
                        path.relative_to(REPO).as_posix())
    assert handed == {
        "products": ["core/store.py"], "categories": ["core/store.py"],
        "managers": ["core/store.py"], "offers": ["core/repositories/inventory.py"],
        "stocks": ["core/repositories/inventory.py"],
        "expense-types": ["core/repositories/expenses.py"],
        "orders": ["core/sync_service.py"], "buyers": ["core/sync_service.py"]}
    assert set(handed) == set(k2_journal.LANDINGS)


# ─── The bound's job ────────────────────────────────────────────────────────

def test_an_orphan_is_older_than_any_hand_over():
    """An hour: past Python's longest wait on a batch and the worker's longest
    answer to a claim. Kills: an age at which the trim takes a batch from
    under the step that waits for it."""
    assert k2_journal.ORPHAN_AGE_S >= 10 * (k2_executor.WAIT_S + k2_executor.CLAIM_WAIT_S)


def _registered():
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    return scheduler


def test_the_trim_is_registered_every_night():
    """Kills: the job gone, or one that runs so seldom the watch says every
    week that the journal was not trimmed (`core/k2_watch.py`, three days)."""
    from core.k2_watch import UNTRIMMED_AFTER_S
    from core.scheduler import SCHEDULER_TIMEZONE

    scheduler = _registered()
    job = scheduler._scheduler.get_job("k2_journal_trim")
    assert job is not None
    # Read in July: a night the clocks change is not a day long.
    noon = datetime(2026, 7, 15, 12, tzinfo=SCHEDULER_TIMEZONE)
    assert scheduler._trigger_cadence_s(job.trigger, noon) == 86_400
    assert job.trigger.get_next_fire_time(None, noon).strftime("%H:%M") == "04:10"
    assert k2_journal.KEEP_ANSWERED_S + 86_400 < UNTRIMMED_AFTER_S


@pytest.mark.asyncio
async def test_the_job_returns_what_went_and_a_night_that_failed_fails():
    """Kills: a job that swallows the failure, which `/api/jobs` would show as
    a night that trimmed."""
    from core.scheduler import BackgroundScheduler

    with patch("core.k2_journal.run_trim", new=AsyncMock(return_value={"batches": 3})):
        assert await BackgroundScheduler()._run_k2_journal_trim() == {"batches": 3}
    with patch("core.k2_journal.run_trim", new=AsyncMock(side_effect=OSError("down"))), \
            pytest.raises(OSError):
        await BackgroundScheduler()._run_k2_journal_trim()
