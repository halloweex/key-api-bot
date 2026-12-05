"""К2 step 4 on a real Postgres and the real worker (`ks-worker k2-live`).

A landing switched to Rust is written live by the worker, through Python's own
writer call, and the live tables, the writer's answer and the derivation's
signal are what Python writes itself: every batch of the expense types' and
the managers' harnesses, their skipped rows, refusals and named gaps included
— the worker refuses the last two before writing anything, for Python to
write or refuse. A worker that is down, a chain whose owner rows
are missing, a batch older than Python's wait, or a switch set back leave the
batch to Python (`core/k2_executor.py`, the worker's `k2_live`).
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from tests import migration_replay as replay
from tests.integration import test_rust_k2_expense_types as dictionary
from tests.integration import test_rust_k2_managers as staff

DSN = os.getenv("KS_PG_DSN")
pytestmark = [
    pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not os.getenv("KS_RUST_WORKER_BIN"),
        reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it",
    ),
]

WORKER = "ks_rust_worker"
LANDING = "expense-types"
LIVE = dictionary.LIVE
OWNER = dictionary.OWNER


@dataclass(frozen=True)
class Case:
    """A landing the worker writes live, and its harness."""
    landing: str
    harness: Any
    owners: Tuple[str, ...]

    async def rows(self, pool) -> Any:
        if self.harness is dictionary:
            return await dictionary._rows(pool, dictionary.LIVE)
        return (await staff._managers(pool, staff.LIVE),
                await staff._intervals(pool, staff.LIVE_CLASSIFICATIONS))

    async def stamps(self, pool) -> int:
        if self.harness is dictionary:
            return (await dictionary._touched(pool, dictionary.LIVE))[1]
        return (await staff._touched(pool, staff.LIVE, staff.LIVE_CLASSIFICATIONS))[2]


CASES = (
    Case("expense-types", dictionary, (dictionary.OWNER,)),
    Case("managers", staff, tuple(staff.OWNERS)),
)


def _grants() -> List[str]:
    """What production's revisions grant the worker's login; the harness
    makes the login after migrating, so the revisions granted nothing here."""
    shadow = replay.load(replay.VERSIONS / "0041_k2_shadow.py")
    live = replay.load(replay.VERSIONS / "0042_k2_live.py")
    return [*shadow.JOURNAL_GRANTS, *live.LIVE_GRANTS]


def _start_worker() -> subprocess.Popen:
    env = dict(os.environ)
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    return subprocess.Popen([os.environ["KS_RUST_WORKER_BIN"], "k2-live"], env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)


def _stop(worker: subprocess.Popen) -> str:
    if worker.poll() is None:
        worker.terminate()
    try:
        _, err = worker.communicate(timeout=15)
    except subprocess.TimeoutExpired:
        worker.kill()
        _, err = worker.communicate()
    return err or ""


async def _switch(pool, value: str, landing: str = LANDING) -> None:
    from core import job_lease, k2_executor

    async with pool.acquire() as conn:
        await conn.execute(job_lease.WRITE_SWITCH_SQL, k2_executor.switch_key(landing), value)


async def _seed(pool, *, owned: bool = True, case: Case = CASES[0]) -> None:
    await case.harness._seed(pool)
    if owned:
        async with pool.acquire() as conn:
            await conn.executemany(
                "INSERT INTO meta.chain_watermarks (key, value, updated_at) "
                "VALUES ($1, '2001-01-01T00:00:00+00:00', now()) ON CONFLICT (key) DO NOTHING",
                [(owner,) for owner in case.owners])


async def _signal(pool) -> Optional[int]:
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT requested FROM meta.derivation_signal WHERE layer = 'warehouse'")


async def _last_live(pool) -> Optional[Dict[str, Any]]:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, answer, claimed_at IS NOT NULL AS claimed FROM meta.k2_journal "
            "WHERE live ORDER BY id DESC LIMIT 1")
    if row is None:
        return None
    answer = row["answer"]
    return {"id": row["id"], "claimed": row["claimed"],
            "answer": json.loads(answer) if isinstance(answer, str) else answer}


_NOW = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?[+-]\d{2}(?::?\d{2})?")


def _answered(result: Dict[str, Any]) -> Dict[str, Any]:
    """The writer's result with the moment a refused row would have been
    written taken out: Postgres quotes the failing row, `now()` included,
    and the two runs are two transactions."""
    if isinstance(result.get("error"), str):
        return {**result, "error": _NOW.sub("<now>", result["error"])}
    return result


async def _forget_live(pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM meta.k2_journal WHERE live")


@pytest_asyncio.fixture
async def live(monkeypatch):
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=4)
    async with pool.acquire() as conn:
        await conn.execute(dictionary.SHADOW_DDL)
        for ddl in staff.SHADOW_DDL:
            await conn.execute(ddl)
        if await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            for grant in _grants():
                await conn.execute(grant)
    from core import k2_executor

    monkeypatch.setattr(k2_executor, "LIVE_LANDINGS", tuple(c.landing for c in CASES))
    monkeypatch.setattr(k2_executor, "_down_until", 0.0)
    await _forget_live(pool)
    worker = _start_worker()
    state = {"worker": worker}
    try:
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
                patch("core.pg.require_revision", new=AsyncMock()):
            yield pool, state
    finally:
        err = _stop(state["worker"])
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])",
                               [k2_executor.switch_key(c.landing) for c in CASES])
            await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1",
                               k2_executor.STATE)
        await _forget_live(pool)
        await dictionary._clean(pool)
        await staff._clean(pool)
        await pool.close()
        assert "panicked" not in err, err[-4000:]


BATCHES = [(case, label, text, expected)
           for case in CASES for label, text, expected in case.harness.BATCHES]


@pytest.mark.asyncio
@pytest.mark.parametrize("case, label, text, expected", BATCHES,
                         ids=[f"{b[0].landing}: {b[1]}" for b in BATCHES])
async def test_the_worker_writes_live_what_python_writes(live, tmp_path, case, label, text,
                                                         expected):
    pool, _ = live
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")

    await _seed(pool, case=case)
    await _switch(pool, "python", case.landing)
    before = await _signal(pool)
    python = await case.harness._python(path)
    by_python = await case.rows(pool)
    python_marks = (await _signal(pool) or 0) - (before or 0)
    assert await _last_live(pool) is None, f"{label}: not switched, yet handed over"

    await _seed(pool, case=case)
    await _switch(pool, "rust", case.landing)
    before = await _signal(pool)
    handed = await case.harness._python(path)
    by_rust = await case.rows(pool)
    rust_marks = (await _signal(pool) or 0) - (before or 0)
    entry = await _last_live(pool)

    assert _answered(handed) == _answered(python), (
        f"{label}: the writer answered otherwise through the worker")
    assert by_rust == by_python, f"{label}: the live tables differ"
    assert rust_marks == python_marks, f"{label}: the derivation's signal differs"
    if text == "[]":
        assert entry is None, "an empty batch is answered before any hand-over"
        return
    assert entry is not None and entry["claimed"], f"{label}: the worker never took it"
    if expected in ("writes", "skips"):
        assert "refused" not in entry["answer"], entry
        assert entry["answer"] == {case.harness.ANSWER: python["written"]}
        assert await case.stamps(pool) <= 1, "a batch is one transaction"
    else:
        # Refused by Python too, or one of the named gaps Python writes:
        # either way the worker wrote nothing and Python had the batch.
        assert entry["answer"]["reason"] == "write", entry


@pytest.mark.asyncio
async def test_a_chain_without_its_owner_rows_is_left_to_python_which_claims_them(live):
    pool, _ = live
    await _seed(pool, owned=False)
    await _switch(pool, "rust")
    from core.store import AnalyticsStore

    assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Нова"}]) == 1
    entry = await _last_live(pool)
    assert entry is not None and entry["answer"]["reason"] == "owner", entry
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT count(*) FROM meta.chain_watermarks WHERE key = $1", OWNER) == 1
        assert await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1") == "Нова"


@pytest.mark.asyncio
async def test_a_worker_that_is_down_costs_the_wait_and_python_writes(live, monkeypatch):
    pool, state = live
    from core import k2_executor
    from core.store import AnalyticsStore

    _stop(state["worker"])
    monkeypatch.setattr(k2_executor, "WAIT_S", 1.0)
    await _seed(pool)
    await _switch(pool, "rust")

    assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Нова"}]) == 1
    entry = await _last_live(pool)
    assert entry is not None and not entry["claimed"]
    assert entry["answer"].get("fallback") == "python", entry
    async with pool.acquire() as conn:
        assert await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1") == "Нова"
        failures = await conn.fetchval(
            "SELECT failures_since_ok FROM meta.mirror_state WHERE table_name = $1",
            k2_executor.STATE)
    assert failures == 1
    # Taken for down: the next batch is Python's without a wait or a row.
    assert await AnalyticsStore().upsert_expense_types([{"id": 2, "name": "Друга"}]) == 1
    assert (await _last_live(pool))["id"] == entry["id"]

    # The worker back never writes the batch Python took back.
    state["worker"] = _start_worker()
    await asyncio.sleep(6)
    after = await _last_live(pool)
    assert after["answer"] == entry["answer"] and not after["claimed"]


@pytest.mark.asyncio
async def test_a_batch_older_than_the_wait_is_never_the_workers(live):
    """Kills: a worker back from a stop writing an old batch over a newer one."""
    pool, _ = live
    await _seed(pool)
    await _switch(pool, "rust")
    async with pool.acquire() as conn:
        digest = bytes(32)
        await conn.execute("INSERT INTO meta.k2_payloads (sha256, body) VALUES ($1, $2) "
                           "ON CONFLICT DO NOTHING", digest, '{"id": 1, "name": "Стара"}')
        entry = await conn.fetchval(
            "INSERT INTO meta.k2_journal (landing, payloads, live, journalled_at) "
            "VALUES ($1, ARRAY[$2::bytea], TRUE, now() - interval '1 minute') RETURNING id",
            LANDING, digest)
        await conn.execute(f"SELECT pg_notify('k2_live', '{entry}')")
    await asyncio.sleep(6)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT replayed_at, claimed_at FROM meta.k2_journal WHERE id = $1", entry)
        name = await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1")
        await conn.execute("DELETE FROM meta.k2_journal WHERE id = $1", entry)
        await conn.execute("DELETE FROM meta.k2_payloads WHERE sha256 = $1", digest)
    assert row["replayed_at"] is None and row["claimed_at"] is None
    assert name != "Стара"


@pytest.mark.asyncio
async def test_a_switch_set_back_is_pythons_write_again(live):
    pool, _ = live
    from core.store import AnalyticsStore

    await _seed(pool)
    await _switch(pool, "rust")
    assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Нова"}]) == 1
    first = await _last_live(pool)
    assert first is not None and "refused" not in first["answer"]

    await _switch(pool, "python")
    assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Ще новіша"}]) == 1
    assert (await _last_live(pool))["id"] == first["id"], "handed over after the way back"
    async with pool.acquire() as conn:
        assert await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1") == "Ще новіша"


@pytest.mark.asyncio
async def test_the_worker_may_write_no_switch_and_only_its_two_journal_columns(live):
    pool, _ = live
    async with pool.acquire() as conn:
        if not await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            pytest.skip("no worker login here")
        may = await conn.fetchval(
            "SELECT has_table_privilege($1, 'meta.chain_watermarks', 'INSERT') "
            "OR has_table_privilege($1, 'meta.chain_watermarks', 'UPDATE')", WORKER)
        claim = await conn.fetchval(
            "SELECT has_column_privilege($1, 'meta.k2_journal', 'claimed_at', 'UPDATE')",
            WORKER)
        payloads = await conn.fetchval(
            "SELECT has_column_privilege($1, 'meta.k2_journal', 'payloads', 'UPDATE')", WORKER)
    assert not may, "the worker could write an executor: switch"
    assert claim and not payloads
