"""The hours of `core/load_orders.py`, end to end and through the scheduler's job:
a KeyCRM over HTTP (`tests/helpers/fake_keycrm.py`), `bronze.orders`, the runs in
the DQ journal, and what is sent to the admins.

Which orders it judges, case by case, is `tests/unit/test_load_orders.py`. Each
test names the mutation it kills. Every order is invented.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio

from core import load_orders as lo, pg_dq_journal_write as journal
from core.alerting import reset_gate
from core.load_orders import NOTICED, UNWATCHED, WRONG
from core.scheduler import BackgroundScheduler
from tests.helpers.alerts_journal_pg import alert_ledger, settle
from tests.helpers.dq_journal_pg import DSN, pool  # noqa: F401
from tests.helpers.fake_keycrm import Answer, crm  # noqa: F401

pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

FIRST, SECOND, THIRD, FOURTH = range(1_900_000_001, 1_900_000_005)
# KeyCRM's own clock, and the readings of a filter nobody has ruled out.
THERE = timezone(timedelta(hours=4))
READINGS = {"utc": timezone.utc, "kyiv": ZoneInfo("Europe/Kyiv"), "its-own": THERE}
MINUTES_9_DAYS = 9 * 24 * 60


def ago(minutes: Optional[float]) -> Optional[str]:
    """That many minutes ago, as KeyCRM stamps it."""
    if minutes is None:
        return None
    return (datetime.now(THERE) - timedelta(minutes=minutes)).isoformat(timespec="seconds")


def order(one: int, touched: Optional[float] = 60, entered: Optional[float] = None,
          **fields: Any) -> Dict[str, Any]:
    """KeyCRM's order, entered and last touched so many minutes ago."""
    created = ago(touched if entered is None else entered)
    return {"id": one, "source_id": 1, "status_id": 12, "grand_total": 410.5,
            "ordered_at": created, "created_at": created, "updated_at": ago(touched),
            "products": [], "expenses": [], **fields}


async def stored(conn: Any, *orders: int, status: int = 12, total: float = 410.5) -> None:
    await conn.executemany(
        "INSERT INTO bronze.orders (id, source_id, status_id, grand_total) VALUES ($1, 1, $2, $3) "
        "ON CONFLICT (id) DO UPDATE SET status_id = $2, grand_total = $3",
        [(one, status, total) for one in orders])


@pytest_asyncio.fixture
async def conn(pool, crm, monkeypatch):  # noqa: F811
    reset_gate()
    crm.lists["order"] = []
    async with alert_ledger(monkeypatch), pool.acquire() as held:
        await held.execute("DELETE FROM bronze.orders WHERE id >= $1", FIRST)
        yield held
        await settle()
        await held.execute("DELETE FROM bronze.orders WHERE id >= $1", FIRST)
    reset_gate()


async def hour(pool: Any) -> Tuple[Dict[str, List[int]], List[str], Optional[int]]:  # noqa: F811
    """The job, once: the ids under each finding of its run, what the admins got,
    and the run's row, if it wrote one."""
    with patch("bot.main.send_admin_message", new=AsyncMock(return_value=2)) as sent:
        result = await BackgroundScheduler()._run_load_orders_check()
    found: Dict[str, List[int]] = {}
    if result["run_id"] is not None:
        async with pool.acquire() as held:
            found = {i["check_name"]: i["sample_ids"]
                     for i in await journal.run_issues(held, result["run_id"])}
    assert set(found) == set(result["findings"])
    return found, [call.args[0] for call in sent.await_args_list], result["run_id"]


# ─── Which orders it sees ───────────────────────────────────────────────────

@pytest.mark.asyncio
@pytest.mark.parametrize("reading", READINGS)
async def test_every_order_touched_is_seen_however_keycrm_reads_the_window(
        conn, pool, crm, reading):  # noqa: F811
    """One entered almost three hours ago and never touched since, one entered long
    ago and touched twenty minutes ago; the third, ten minutes ago, is the
    loader's still. Kills: either window not asked, its start or its end written
    in another zone or cut short, and an order not given its quarter of an
    hour."""
    crm.reads_in = READINGS[reading]
    crm.lists["order"] = [order(FIRST, touched=None, entered=175),
                          order(SECOND, touched=20, entered=MINUTES_9_DAYS),
                          order(THIRD, touched=10)]
    found, sent, _ = await hour(pool)
    assert (found, sent) == ({NOTICED: [FIRST, SECOND]}, [])
    assert [target.split("&filter")[0] for target in crm.asked] == [
        "/v1/order?include=products.offer%2Cmanager%2Cbuyer%2Cexpenses"] * 2
    assert [target.count("_between") for target in crm.asked] == [1, 1]


@pytest.mark.asyncio
async def test_an_order_that_is_not_ours_or_is_as_keycrm_has_it_is_not_told(
        conn, pool, crm):  # noqa: F811
    """Kills: a source nobody syncs, one without a date or one the chain refuses
    told as lost, and any difference seen where there is none."""
    crm.lists["order"] = [order(FIRST), order(SECOND, source_id=6), order(THIRD, ordered_at=None),
                          order(FOURTH, grand_total=10 ** 11)]
    await stored(conn, FIRST)
    assert (await hour(pool))[:2] == ({}, [])


@pytest.mark.asyncio
@pytest.mark.parametrize("held, why", [
    (None, "not in the table"), ({"status": 8}, "another status"),
    ({"total": 410.49}, "another total")], ids=["missing", "status", "total"])
async def test_an_order_lost_is_remembered_then_paged_and_then_taken_back(
        conn, pool, crm, held, why):  # noqa: F811
    """Kills: a page at first sight, none at the second, one about another order's
    first sight beside it, and a page never taken back."""
    crm.lists["order"] = [order(FIRST), order(SECOND)]
    await stored(conn, SECOND)
    if held:
        await stored(conn, FIRST, **held)
    assert (await hour(pool))[:2] == ({NOTICED: [FIRST]}, [])

    found, [page], run = await hour(pool)
    assert found == {WRONG: [FIRST]}
    assert "orders missing or not as KeyCRM has them, two hours running" in page
    assert "→ POST /api/sync/resync?days=2 loads them again" in page
    async with pool.acquire() as free:
        assert (await journal.run_by_id(free, run))["status"] == "CRITICAL"
        [said] = await journal.run_issues(free, run)
    assert said["description"].endswith(f"{why}: 1 (ids {FIRST})")

    # Another order's first sight beside it is not a second page.
    await conn.execute("DELETE FROM bronze.orders WHERE id = $1", SECOND)
    assert (await hour(pool))[:2] == ({WRONG: [FIRST], NOTICED: [SECOND]}, [])

    await stored(conn, FIRST, SECOND)
    found, [resolved], _ = await hour(pool)
    assert found == {} and "Resolved" in resolved


@pytest.mark.asyncio
async def test_an_order_remembered_is_asked_for_by_its_id_once_out_of_the_window(
        conn, pool, crm):  # noqa: F811
    """Touched almost three hours ago at the first look, it is in no window at the
    second. Kills: an order that only had to wait to be forgotten, and one deleted
    in KeyCRM told as lost, or failing the look."""
    crm.lists["order"] = [order(FIRST), order(SECOND)]
    assert (await hour(pool))[0] == {NOTICED: [FIRST, SECOND]}
    crm.lists["order"] = [order(FIRST, touched=9 * 60)]
    found, sent, _ = await hour(pool)
    assert found == {WRONG: [FIRST]} and len(sent) == 1
    include = "include=products.offer%2Cmanager%2Cbuyer%2Cexpenses"
    assert crm.asked[-2:] == [f"/v1/order/{FIRST}?{include}", f"/v1/order/{SECOND}?{include}"]


@pytest.mark.asyncio
async def test_a_look_that_failed_forgets_nothing_and_settles_nothing(
        conn, pool, crm):  # noqa: F811
    """KeyCRM refuses, then the table cannot be read. Kills: what the last good
    look remembered lost, a page taken back by a look that saw nothing, a failed
    look passed for a quiet one, and KeyCRM's own words in the journal."""
    crm.lists["order"] = [order(FIRST)]

    async def fails(**change: Any) -> None:
        crm.on("", lambda _: Answer(b"+380500000001", 422))
        found, sent, run = await hour(pool)
        assert (found, sent) == ({UNWATCHED: []}, [])
        async with pool.acquire() as free:
            failed = await journal.run_by_id(free, run)
            [said] = await journal.run_issues(free, run)
        assert failed["status"] == "FAILED"
        assert failed["error_message"].startswith("judged nothing: KeyCRMAPIError in look:")
        assert said["severity"] == "WARN" and "380500000001" not in str((failed, said))

    assert (await hour(pool))[0] == {NOTICED: [FIRST]}
    await fails()
    found, sent, _ = await hour(pool)
    assert found == {WRONG: [FIRST]} and len(sent) == 1
    await fails()
    await stored(conn, FIRST)
    found, [resolved], _ = await hour(pool)
    assert found == {} and "Resolved" in resolved


@pytest.mark.asyncio
async def test_an_order_touched_again_is_neither_told_nor_taken_back(
        conn, pool, crm):  # noqa: F811
    """The loader has not come to its last change yet. Kills: a page taken back, or
    the order forgotten, because somebody opened it a minute ago."""
    crm.lists["order"] = [order(FIRST)]
    await hour(pool)
    assert len((await hour(pool))[1]) == 1
    crm.lists["order"] = [order(FIRST, touched=5)]
    assert (await hour(pool))[:2] == ({NOTICED: [FIRST]}, [])
    crm.lists["order"] = [order(FIRST, touched=20)]
    assert (await hour(pool))[0] == {WRONG: [FIRST]}


@pytest.mark.asyncio
async def test_hours_with_nothing_to_say_write_a_row_every_six(conn, pool, crm):  # noqa: F811
    """Nothing deletes from the journal. Kills: a row an hour, a finding the next
    look does not close, and a layer that looks dead."""
    crm.lists["order"] = [order(FIRST)]
    await stored(conn, FIRST)
    wrote = [(await hour(pool))[2] is not None for _ in range(3)]
    assert wrote == [True, False, False]
    await conn.execute("UPDATE app.data_quality_runs SET started_at = started_at - $1::interval "
                       "WHERE layer = $2", timedelta(hours=6), lo.LAYER)
    assert (await hour(pool))[2] is not None
    await stored(conn, FIRST, status=8)
    assert (await hour(pool))[0] == {NOTICED: [FIRST]}
    await stored(conn, FIRST)
    wrote = [(await hour(pool))[2] is not None for _ in range(2)]
    assert wrote == [True, False]
