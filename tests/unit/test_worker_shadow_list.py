"""`KS_WORKER_SHADOW` with a `k2` in it. The server's `.env` lists
`ch_sync,k2,derive`, and К2's shadow is gone (revision 0051): the name is
nothing to do. Here for web; the worker's half is a test of its own
(`rust/crates/ks-worker/src/main.rs`). Each test names the mutation it kills.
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
# К2's shadow by any of its names; the hand-over's own (`rust_k2_live_*`,
# `k2_journal_trim`) are not it.
ITS_NAME = re.compile(r"k2.{0,3}shadow|k2.replay|KS_WORKER_SHADOW|['\"]k2['\"]", re.I)


def test_the_two_shadows_left_find_their_own_names_beside_it(monkeypatch):
    """Kills: a list refused for a name nobody knows, which would stop К1's
    and К3's judges with it."""
    monkeypatch.setenv("KS_WORKER_SHADOW", LISTED)
    assert ch_rust_shadow.shadow_configured() and rust_k3_shadow.configured()
    monkeypatch.setenv("KS_WORKER_SHADOW", "k2")
    assert not ch_rust_shadow.shadow_configured() and not rust_k3_shadow.configured()


def test_nobody_in_web_asks_the_list_for_it():
    """The variable is read by the two judges, each for its own name. Kills: a
    reader of `k2`, which the server's `.env` would switch on."""
    readers = {}
    for tree in ("core", "web", "bot", "scripts", "deploy"):
        for path in sorted((REPO / tree).rglob("*.py")):
            source = ast.parse(path.read_text(encoding="utf-8"))
            if any(isinstance(n, ast.Constant) and n.value == "KS_WORKER_SHADOW"
                   for n in ast.walk(source)):
                readers[path.relative_to(REPO).as_posix()] = {
                    n.value for n in ast.walk(source)
                    if isinstance(n, ast.Constant) and n.value in ("ch_sync", "k2", "derive")}
    assert readers == {"core/ch_rust_shadow.py": {"ch_sync"}, "core/rust_k3_shadow.py": {"derive"}}


@pytest.mark.asyncio
async def test_the_scheduler_starts_without_its_job_and_says_nothing_of_it(monkeypatch, caplog):
    """Web's start as it is, its catch-ups apart. Kills: the judge's job left
    registered over tables that are gone, a start that fails on the list, and a
    warning a day for a name that does nothing."""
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
    assert {"rust_shadow_check", "rust_k3_shadow_check", "k2_journal_trim"} <= jobs
    assert not [job for job in jobs if ITS_NAME.search(job)]
    assert not [r.getMessage() for r in caplog.records
                if r.levelno > logging.INFO and ITS_NAME.search(r.getMessage())]


@pytest.mark.asyncio
async def test_the_digest_asks_for_no_layer_of_its(monkeypatch):
    """The layer has no run any more and never will: asked for, it is «no
    successful run» every morning. Kills: the layer left in the digest, by the
    list or without it."""
    from core import dq_journal
    from core.data_quality import DIGEST_MAX_AGE_HOURS
    from core.scheduler import BackgroundScheduler

    asked = []

    async def digest_inputs(layers, now):
        asked.append(list(layers))
        return None, []

    monkeypatch.setattr(dq_journal, "digest_inputs", digest_inputs)
    monkeypatch.setattr(ch_rust_shadow, "worker_runs_ch_sync", AsyncMock(return_value=False))
    monkeypatch.setenv("KS_WORKER_SHADOW", LISTED)
    await BackgroundScheduler()._run_dq_digest()
    assert rust_k3_shadow.LAYER in asked[0] and ch_rust_shadow.LAYER in asked[0]
    assert not [layer for layer in (*asked[0], *DIGEST_MAX_AGE_HOURS) if ITS_NAME.search(layer)]
