"""The integrity job's look at the batches handed to the Rust worker, on a real
Postgres (`core/k2_watch.py`): what it finds in `meta.k2_journal`, and what a
healthy journal does not make it say.

Every row is put at the age the watch judges it by. The journal is emptied
before and after each test. How the job files the findings, and that no page
carries them, is `tests/unit/test_k2_watch.py`.

Each test names the mutation it kills.
"""
from __future__ import annotations

import os
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import k2_journal, k2_watch
from core.data_quality import Severity
from tests.helpers.k2_journal_rows import (
    DAY, HOUR, LATE, LATE_REFUSED, MINUTE, OWED, REFUSED, WRITTEN, OnConnection, clear, put)

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")


@pytest_asyncio.fixture
async def conn():
    """`core.pg.get_pool` answers with a pool of two; one of them is held."""
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=2)
    try:
        async with pool.acquire() as held:
            await clear(held)
            with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)):
                yield held
            await clear(held)
    finally:
        await pool.close()


async def _found():
    return [(i.check_name, i.table_name, i.count) for i in await _issues()]


async def _issues():
    issues = k2_watch.judge(await k2_watch.read_facts())
    assert all(i.severity is Severity.WARN and k2_watch.is_watch_finding(i) for i in issues)
    return issues


@pytest.mark.asyncio
async def test_a_journal_that_is_well_says_nothing(conn):
    """What an ordinary journal holds the hour before its trim: a batch the
    worker is answering, one it has not for nine minutes, yesterday's refusal,
    refusals kept for reading, a late answer `categories` will collect next
    week, and what the trim missed for two nights. Kills: any of the three
    findings said before its time, and a kept refusal or a late answer
    counted as untrimmed."""
    await put(conn, "stocks", handed=5, claimed=4, answer=OWED)
    await put(conn, "orders", handed=9 * MINUTE, answer=OWED)
    await put(conn, "products", handed=25 * HOUR, answered=25 * HOUR, answer=REFUSED)
    await put(conn, "buyers", handed=40 * DAY, answered=40 * DAY, answer=REFUSED)
    await put(conn, "categories", handed=6 * DAY, answered=6 * DAY, answer=LATE)
    await put(conn, "expense-types", handed=6 * DAY, answered=6 * DAY, answer=LATE_REFUSED)
    await put(conn, "orders", handed=HOUR, answered=HOUR, answer=WRITTEN)
    await put(conn, "orders", handed=3 * DAY - MINUTE, answered=3 * DAY - MINUTE,
              answer=WRITTEN)
    assert await _found() == []


@pytest.mark.asyncio
async def test_a_batch_that_waits_is_said_landing_by_landing(conn):
    """The oldest one's id and its minutes, claimed or not. `categories` and
    `expense-types` are asked once a week, and this is who says theirs before
    that. Kills: one finding over every landing, the newest named instead of
    the oldest, and a claimed batch the worker went down on left out."""
    oldest = await put(conn, "categories", handed=3 * DAY, answer=OWED)
    await put(conn, "categories", handed=2 * DAY, answer=OWED)
    claimed = await put(conn, "expense-types", handed=11 * MINUTE, claimed=11 * MINUTE,
                        answer=OWED)
    await put(conn, "orders", handed=9 * MINUTE, answer=OWED)
    # Without the mark it is nobody's: the trim's, not the worker's.
    await put(conn, "products", handed=20 * MINUTE)
    categories, expense_types = await _issues()
    assert (categories.check_name, categories.table_name, categories.count) == (
        "rust_k2_live_waits", "categories", 2)
    assert f"the oldest (id {oldest}) for 4320 min" in categories.description
    assert (expense_types.check_name, expense_types.table_name, expense_types.count) == (
        "rust_k2_live_waits", "expense-types", 1)
    assert f"the oldest (id {claimed}) for 11 min" in expense_types.description


@pytest.mark.asyncio
async def test_a_refusal_of_the_last_day_is_said_landing_by_landing(conn):
    """The newest one's id, for whoever reads why. By when the worker refused
    it: one it met three days after the hand-over is today's news. Kills: a
    refusal judged by `journalled_at`, one older than the day repeated every
    morning, and an id nobody would look up."""
    await put(conn, "products", handed=3 * DAY, answered=3 * DAY, answer=REFUSED)
    await put(conn, "products", handed=5 * HOUR, answered=5 * HOUR, answer=REFUSED)
    newest = await put(conn, "products", handed=2 * HOUR, answered=2 * HOUR, answer=REFUSED)
    late = await put(conn, "categories", handed=3 * DAY, answered=HOUR, answer=LATE_REFUSED)
    await put(conn, "orders", handed=HOUR, answered=HOUR, answer=WRITTEN)
    categories, products = await _issues()
    assert (categories.check_name, categories.table_name, categories.count) == (
        "rust_k2_live_refused", "categories", 1)
    assert f"(id {late})" in categories.description
    assert (products.check_name, products.table_name, products.count) == (
        "rust_k2_live_refused", "products", 2)
    assert f"(id {newest})" in products.description


@pytest.mark.asyncio
async def test_a_journal_nobody_trims_is_said_and_a_trim_clears_it(conn):
    """The third day after its answer a batch should be two nights gone.
    Kills: the finding never made, and one a trim that ran does not clear."""
    for _ in range(3):
        await put(conn, "orders", handed=3 * DAY + MINUTE, answered=3 * DAY + MINUTE,
                  answer=WRITTEN)
    await put(conn, "orders", handed=2 * DAY, answered=2 * DAY, answer=WRITTEN)
    assert await _found() == [("k2_journal_untrimmed", "meta.k2_journal", 3)]
    await k2_journal.trim(conn)
    assert await _found() == []


@pytest.mark.asyncio
async def test_a_batch_that_waits_and_one_refused_in_one_landing_are_two_findings(conn):
    """Kills: one of the two hiding the other."""
    await put(conn, "orders", handed=2 * HOUR, answered=2 * HOUR, answer=REFUSED)
    await put(conn, "orders", handed=HOUR, answer=OWED)
    assert await _found() == [("rust_k2_live_waits", "orders", 1),
                              ("rust_k2_live_refused", "orders", 1)]


@pytest.mark.asyncio
async def test_a_journal_that_cannot_be_read_is_said_and_never_raised(conn):
    """The table gone, on the server, in a transaction rolled back. Kills: an
    exception out of the watch, which would cost the integrity run its other
    verdicts, and an empty answer, which reads as a journal that is well."""
    dropped = conn.transaction()
    await dropped.start()
    try:
        await conn.execute("DROP TABLE meta.k2_journal")
        with patch("core.pg.get_pool", new=AsyncMock(return_value=OnConnection(conn))):
            (said,) = await _issues()
    finally:
        await dropped.rollback()
    assert (said.check_name, said.table_name, said.count) == (
        "k2_live_unwatched", "meta.k2_journal", 1)
    assert "UndefinedTableError" in said.description and "k2_journal" in said.description
