"""Categories and expense types, loaded once a day beside the managers
(`SyncService._dictionaries_step`): only the Sunday full sync did until К5, and on
the other days the journal held no list of either to compare with KeyCRM. The
store and KeyCRM stood in for. Each test names the mutation it kills.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, List
from unittest.mock import AsyncMock, call, patch

import pytest

from core import k2_executor, sync_service as ss
from core.exceptions import KeyCRMConnectionError
from core.sync_service import SyncService

DAY = timedelta(days=1)
ASKED = {"categories": "products/categories", "expense_types": "order/expense-type"}


class KeyCRM:
    """Two pages of each list; `fails` by endpoint."""

    def __init__(self, **fails: Exception) -> None:
        self.fails = {ASKED[name]: error for name, error in fails.items()}
        self.asked: List[str] = []

    async def paginate(self, endpoint: str, params: Any = None, page_size: int = 50):
        self.asked.append(endpoint)
        if endpoint in self.fails:
            raise self.fails[endpoint]
        yield [{"id": 1}, {"id": 2}]
        yield [{"id": 3}]


def service(age: timedelta = 2 * DAY, **writes: Any) -> SyncService:
    """A sync whose two watermarks are `age` old."""
    then = datetime.now(timezone.utc) - age
    store = SimpleNamespace(**{
        "get_last_sync_time": AsyncMock(return_value=then), "set_last_sync_time": AsyncMock(),
        "upsert_categories": AsyncMock(return_value=3),
        "upsert_expense_types": AsyncMock(return_value=3), **writes})
    return SyncService(store=store)  # type: ignore[arg-type]


@pytest.fixture(autouse=True)
def stamped(monkeypatch):
    monkeypatch.setattr(k2_executor, "waiting", AsyncMock(return_value=None))
    with patch("core.pg_landing._record_failure", new=AsyncMock()) as stamp:
        yield stamp


@pytest.mark.asyncio
async def test_both_are_loaded_whole_and_then_not_for_a_day(stamped):
    """Kills: a list handed over page by page or cut to its first, a watermark that
    does not move, and either asked for on every tick."""
    svc, crm = service(), KeyCRM()
    stats: Dict[str, Any] = {}
    await svc._dictionaries_step(crm, stats)
    whole = [{"id": 1}, {"id": 2}, {"id": 3}]
    svc.store.upsert_categories.assert_awaited_once_with(whole)
    svc.store.upsert_expense_types.assert_awaited_once_with(whole)
    assert svc.store.set_last_sync_time.await_args_list == [call("categories"), call("expense_types")]
    assert (crm.asked, stats) == (list(ASKED.values()), {"categories": 3, "expense_types": 3})

    svc, crm = service(age=DAY - timedelta(minutes=5)), KeyCRM()
    await svc._dictionaries_step(crm, {})
    assert crm.asked == []
    stamped.assert_not_awaited()


@pytest.mark.asyncio
async def test_one_that_fails_costs_the_other_nothing_and_waits_ten_minutes(stamped):
    """Kills: a raise into the tick, KeyCRM's failure filed as the table's, a
    request a minute while KeyCRM is down, and a list given up on till tomorrow."""
    svc, crm = service(), KeyCRM(categories=KeyCRMConnectionError("no answer"))
    for _ in range(2):
        await svc._dictionaries_step(crm, {})
    assert crm.asked == [ASKED["categories"], ASKED["expense_types"], ASKED["expense_types"]]
    assert call("categories") not in svc.store.set_last_sync_time.await_args_list
    stamped.assert_not_awaited()

    crm.fails.clear()
    with patch.object(ss.time, "monotonic",
                      return_value=ss.time.monotonic() + ss.MANAGERS_RETRY_AFTER_S + 1):
        await svc._dictionaries_step(crm, {})
    assert call("categories") in svc.store.set_last_sync_time.await_args_list


@pytest.mark.asyncio
async def test_a_write_that_fails_is_the_tables(stamped):
    """Kills: a refused write nobody hears of, or one that moves the watermark."""
    svc = service(upsert_expense_types=AsyncMock(
        side_effect=k2_executor.BatchRefused("expense-types", 7, "the write failed")))
    await svc._dictionaries_step(KeyCRM(), {})
    assert svc.store.set_last_sync_time.await_args_list == [call("categories")]
    [(table, _why)] = [one.args for one in stamped.await_args_list]
    assert table == "bronze.expense_types"


@pytest.mark.asyncio
@pytest.mark.parametrize("met", ["before", "at-the-hand-over"])
async def test_a_batch_the_worker_has_not_answered_holds_its_own_list(monkeypatch, stamped, met):
    """Step 5b's rule. Kills: KeyCRM asked while a batch waits, and the wait taken for
    a failure, for a success, or for the other list's."""
    waits = k2_executor.BatchWaits("categories", 7, journalled=False, waited_s=40.0)
    if met == "before":
        async def waiting(landing: str) -> Any:
            return waits if landing == "categories" else None

        monkeypatch.setattr(k2_executor, "waiting", waiting)
        svc = service()
    else:
        svc = service(upsert_categories=AsyncMock(side_effect=waits))
    crm = KeyCRM()
    await svc._dictionaries_step(crm, {})
    assert (ASKED["categories"] in crm.asked) == (met != "before")
    assert svc.store.set_last_sync_time.await_args_list == [call("expense_types")]
    assert svc._dictionary_retry_at == {}
    stamped.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_watermark_nobody_can_read_holds_neither_the_tick_nor_the_other():
    """Kills: Postgres's error raised out of the step, or taken for "never loaded",
    which would ask KeyCRM for the list every minute."""
    async def last(entity: str) -> datetime:
        if entity == "categories":
            raise OSError("connection refused")
        return datetime.now(timezone.utc) - 2 * DAY

    svc, crm = service(get_last_sync_time=last), KeyCRM()
    await svc._dictionaries_step(crm, {})
    assert crm.asked == [ASKED["expense_types"]]
