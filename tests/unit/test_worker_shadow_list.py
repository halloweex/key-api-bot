"""`KS_WORKER_SHADOW` with `ch_sync` and `k2` in it. The server's `.env` lists
`ch_sync,k2,derive`; К2's shadow is gone (revision 0051) and so is К1's (its
last step): either name is nothing to do. Here for web; the worker's half is
tests of its own (`rust/crates/ks-worker/src/main.rs`). Each test names the
mutation it kills.
"""
from __future__ import annotations

import ast
import logging
import re
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from core import ch_rust_shadow, rust_k3_shadow

REPO = Path(__file__).resolve().parents[2]
LISTED = "ch_sync,k2,derive"
GONE = ("ch_sync", "k2")
# К2's shadow by any of its names; the hand-over's own (`rust_k2_live_*`,
# `k2_journal_trim`) are not it.
K2_NAME = re.compile(r"k2.{0,3}shadow|k2.replay|KS_WORKER_SHADOW|['\"]k2['\"]", re.I)


def test_the_shadow_left_finds_its_own_name_beside_them(monkeypatch):
    """Kills: a list refused for a name nobody knows, which would stop К3's
    judge with it."""
    monkeypatch.setenv("KS_WORKER_SHADOW", LISTED)
    assert rust_k3_shadow.configured()
    monkeypatch.setenv("KS_WORKER_SHADOW", ",".join(GONE))
    assert not rust_k3_shadow.configured()


def test_nobody_in_web_asks_the_list_for_them():
    """The variable is read by К3's judge alone, for its own name. Kills: a
    reader of `ch_sync` or `k2`, which the server's `.env` would switch on."""
    readers = {}
    for tree in ("core", "web", "bot", "scripts", "deploy"):
        for path in sorted((REPO / tree).rglob("*.py")):
            source = ast.parse(path.read_text(encoding="utf-8"))
            if any(isinstance(n, ast.Constant) and n.value == "KS_WORKER_SHADOW"
                   for n in ast.walk(source)):
                readers[path.relative_to(REPO).as_posix()] = {
                    n.value for n in ast.walk(source)
                    if isinstance(n, ast.Constant) and n.value in (*GONE, "derive")}
    assert readers == {"core/rust_k3_shadow.py": {"derive"}}


@pytest.mark.asyncio
async def test_the_scheduler_starts_without_their_jobs_and_says_nothing_of_them(
        monkeypatch, caplog):
    """Web's start as it is, its catch-ups apart. Kills: К2's judge left
    registered over tables that are gone, Python's `ch_sync` left registered
    with nothing to run, a start that fails on the list, and a warning a day
    for a name that does nothing."""
    from core.scheduler import BackgroundScheduler

    monkeypatch.setenv("KS_WORKER_SHADOW", LISTED)
    monkeypatch.delenv("KS_PG_DSN", raising=False)
    scheduler = BackgroundScheduler()
    monkeypatch.setattr(scheduler, "_schedule_catchup_runs", AsyncMock())
    with caplog.at_level(logging.DEBUG):
        await scheduler.start()
        try:
            jobs = {job["id"] for job in scheduler.get_jobs()}
        finally:
            scheduler._scheduler.shutdown(wait=False)
    # `rust_shadow_check` judges the live copy: it was never the list's to switch.
    assert {"rust_shadow_check", "rust_k3_shadow_check", "k2_journal_trim"} <= jobs
    assert not [job for job in jobs if job == "ch_sync" or K2_NAME.search(job)]
    assert not [r.getMessage() for r in caplog.records
                if r.levelno > logging.INFO and K2_NAME.search(r.getMessage())]


@pytest.mark.asyncio
@pytest.mark.parametrize("listed", [LISTED, "", "derive"])
async def test_the_digest_asks_for_clickhouses_night_whatever_is_listed(monkeypatch, listed):
    """The night's verdict on ClickHouse's copy is a watched layer, like the
    morning's; the list decides К3's alone, and К2's has no run any more and
    never will. Kills: the night asked for only where the list says so, and
    К2's layer left in the digest."""
    from core import dq_journal
    from core.data_quality import DIGEST_MAX_AGE_HOURS
    from core.scheduler import BackgroundScheduler

    asked = []

    async def digest_inputs(layers, now):
        asked.append(list(layers))
        return None, []

    monkeypatch.setattr(dq_journal, "digest_inputs", digest_inputs)
    monkeypatch.setenv("KS_WORKER_SHADOW", listed)
    await BackgroundScheduler()._run_dq_digest()
    assert asked[0].count(ch_rust_shadow.LAYER) == 1
    assert (rust_k3_shadow.LAYER in asked[0]) is ("derive" in listed)
    assert not [layer for layer in (*asked[0], *DIGEST_MAX_AGE_HOURS) if K2_NAME.search(layer)]
