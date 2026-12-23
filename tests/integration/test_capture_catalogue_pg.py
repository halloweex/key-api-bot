"""The catalogue's history (`app.catalogue_versions`, revision 0036) as the
integrity job judges it, against a real PostgreSQL.

The Rust worker keeps the history after every products write
(`rust/crates/ks-worker/src/catalogue_versions.rs`): a version for each change
of a product's name, brand or category, behind a mass-delete guard and a
self-check that refuse a run whole. Python reads none of it. What it reads is
the worker's stamp, the row `capture.app.catalogue_versions` of
`meta.mirror_state`, four times a day (`core.analytics_captures`).

So every stamp here is one the worker makes: the statements and the sentences
of `rust/contract/products.json`, its section `capture`. What the worker
keeps, and what makes it refuse, is `tests/integration/test_rust_k2_live.py`'s.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import analytics_captures as cap

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

CAPTURE = json.loads((Path(__file__).resolve().parents[2] / "rust" / "contract"
                      / "products.json").read_text(encoding="utf-8"))["capture"]
TABLE = CAPTURE["table"]


@pytest_asyncio.fixture
async def pool(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
    monkeypatch.delenv(cap.SWITCH_ENV, raising=False)
    live = await asyncpg.create_pool(DSN, min_size=1, max_size=2)

    async def clean():
        async with live.acquire() as conn:
            await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1",
                               CAPTURE["state_row"])

    await clean()
    with patch("core.pg.get_pool", new=AsyncMock(return_value=live)):
        yield live
    await clean()
    await live.close()


async def _failed(pool, why):
    """A run the worker did not keep, stamped as it stamps one."""
    async with pool.acquire() as conn:
        await conn.execute(CAPTURE["failure_sql"], CAPTURE["state_row"], why)


async def _kept(pool, versions=0):
    async with pool.acquire() as conn:
        await conn.execute(CAPTURE["ok_sql"], CAPTURE["state_row"], versions)


async def _watch(pool):
    """What the integrity job files about the history."""
    return [i for i in cap.judge(await cap.read_facts(pool=pool)) if i.table_name == TABLE]


class TestTheWatchReadsTheWorkersStamp:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("refusal", CAPTURE["refusals"], ids=[
        "a hash edited by hand", "over 1 % of the catalogue", "over the flat 50",
        "a history that disagrees with bronze"])
    async def test_a_refused_run_is_the_self_checks_finding_until_one_is_kept(
            self, pool, refusal):
        """The guard and the self-check hold the history until somebody looks,
        and their lever is a person's, so they are never filed as a run that
        failed. Kills: the worker's mark read as another, or a stamp counted
        once however many runs are refused."""
        await _failed(pool, refusal["stamped"])
        await _failed(pool, refusal["stamped"])
        (issue,) = await _watch(pool)
        assert (issue.check_name, issue.severity.value, issue.count) == (
            cap.condition(cap.SELF_CHECK_FAILED, TABLE), "WARN", 2)
        assert refusal["stamped"][:300] in issue.description

        await _kept(pool)
        assert await _watch(pool) == []

    @pytest.mark.asyncio
    async def test_any_other_run_the_worker_did_not_keep_is_a_failure(self, pool):
        """Postgres' refusal, in sqlx's words, and a record nobody can parse."""
        for why in ("error returned from database: relation \"app.catalogue_versions\" "
                    "does not exist", "WriteRecordUnreadable: not an object"):
            await _kept(pool, 3)
            await _failed(pool, why)
            (issue,) = await _watch(pool)
            assert (issue.check_name, issue.severity.value, issue.count) == (
                cap.condition(cap.FAILED, TABLE), "WARN", 1)
            assert why in issue.description
