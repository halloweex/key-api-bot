"""The KeyCRM load, put right before it is ported (К5, step 1).

К5 moves this load to Rust and the port repeats what Python does, so what
Python did wrong had to go first:

1. a KeyCRM error in the `updated_between` half of the order window was a
   WARNING, and `last_sync_orders` moved past the changes nobody had seen;
2. a KeyCRM error in the order step left no trace in its state, so the canary
   paged "no success for 15 min (no error recorded)";
3. the window went out in Kyiv time; read as UTC, which KeyCRM documents, it
   starts 2-3 hours later than meant;
4. each chunk of the full sync began the day after the last one's end date,
   which is in no chunk if KeyCRM reads a bare end date as its midnight;
5. an answer with nothing newer than the watermark moved it to now + 5 min;
6. the 05:15 refresh swallowed every KeyCRM error but a lost connection:
   `tests/unit/test_status_refresh_keycrm_down.py`.

KeyCRM is faked at its HTTP transport, under the real client; the Rust worker
at the hand-over. Orders are invented.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock
from zoneinfo import ZoneInfo

import httpx
import pytest

import core.sync_service as ss
from bot.canary import check_orders_sync_chain
from core import k2_executor, keycrm, pg_chain_watermarks
from core.exceptions import KeyCRMAPIError, KeyCRMTruncated
from core.store import AnalyticsStore
from tests.helpers.orders_sync import answered, keycrm_serving_orders

UTC = timezone.utc
KYIV = ZoneInfo("Europe/Kyiv")
WINTER = datetime(2026, 1, 20, 10, 0, tzinfo=UTC)
SUMMER = datetime(2026, 7, 20, 10, 0, tzinfo=UTC)

FAILURES = [
    pytest.param(lambda: answered(503), "KeyCRMConnectionError", id="down-503"),
    pytest.param(lambda: answered(422), "KeyCRMAPIError", id="refused-422"),
    pytest.param(lambda: httpx.Response(200, text="<html>maintenance</html>"),
                 "KeyCRMDataError", id="html-200"),
]


def _order(oid: int, created: datetime, updated: "datetime | str | None" = None) -> dict:
    touched = created if updated is None else updated
    return {"id": oid, "source_id": 1, "created_at": created.isoformat(),
            "updated_at": touched if isinstance(touched, str) else touched.isoformat()}


@pytest.fixture(autouse=True)
def _no_wait_for_room(monkeypatch):
    """A window past the page cap is over a hundred requests, which the client
    spreads over minutes: `tests/unit/test_keycrm_meter.py`."""
    monkeypatch.setattr(keycrm, "MAX_REQUESTS_60S", 10 ** 6)


class FakeKeyCRM:
    """KeyCRM's order listing, newest first, with what its documentation
    leaves open as parameters: the zone it reads a filter's bounds in, and
    whether a bare end date is that day's midnight or its last second.
    `refuse(field, first)` may answer instead for a window from `first`."""

    def __init__(self, orders=(), *, zone=KYIV, end_date_is_midnight=True, refuse=None):
        self.orders = list(orders)
        self.zone = zone
        self.end_date_is_midnight = end_date_is_midnight
        self.refuse = refuse or (lambda field, first: None)
        self.windows: list = []         # (field, first, last), as written
        self._listed: dict = {}

    def _instant(self, text: str, *, end: bool) -> datetime:
        if len(text) == 10:
            text += " 23:59:59" if end and not self.end_date_is_midnight else " 00:00:00"
        return datetime.strptime(text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=self.zone)

    def _list(self, field: str, first: str, last: str) -> list:
        lo, hi = self._instant(first, end=False), self._instant(last, end=True)
        return [o for o in reversed(self.orders) if o[field][0].isdigit()
                and lo <= datetime.fromisoformat(o[field]) <= hi]

    def __call__(self, request: httpx.Request):
        params = request.url.params
        for field in ("created_at", "updated_at"):
            asked = params.get(f"filter[{field.removesuffix('_at')}_between]")
            if asked:
                break
        else:
            return None                 # not an order listing
        first, last = (part.strip() for part in asked.split(","))
        window = (field, first, last)
        if window not in self.windows:
            self.windows.append(window)
        assert len(self.windows) < 100, "the windows never end"
        instead = self.refuse(field, first)
        if instead is not None:
            return instead
        if window not in self._listed:
            self._listed[window] = self._list(*window)
        page, limit = int(params["page"]), int(params["limit"])
        return httpx.Response(200, json={
            "data": self._listed[window][(page - 1) * limit:page * limit]})


@pytest.fixture
def handed(monkeypatch) -> list:
    """The ids of each batch handed to the worker, which writes them all."""
    batches: list = []

    async def hand_over(landing, payloads, *, force_update=False, skip_products=False):
        assert landing == "orders"
        ids = [p["id"] for p in payloads]
        batches.append(sorted(ids))
        return {"orders": len(ids), "changed_ids": ids, "skipped_unchanged": 0, "failed": 0,
                "deferred_to_full_sync": 0, "refused_orders": [], "unparseable": 0,
                "expenses_deleted": 0, "expenses": 0}

    monkeypatch.setattr(k2_executor, "hand_over", hand_over)
    return batches


def _clock_at(monkeypatch, now: datetime) -> None:
    class Fixed(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    monkeypatch.setattr(ss, "datetime", Fixed)


def _store(watermark: datetime) -> MagicMock:
    store = MagicMock()
    store.get_last_sync_time = AsyncMock(return_value=watermark)
    for name in ("set_last_sync_time", "upsert_categories", "upsert_expense_types",
                 "upsert_products", "refresh_sku_inventory_status",
                 "record_sku_inventory_snapshot", "get_latest_order_time"):
        setattr(store, name, AsyncMock(return_value=0))
    return store


def _stamps(store) -> list:
    """What `last_sync_orders` was set to, in order."""
    return [call.args[1] for call in store.set_last_sync_time.await_args_list
            if call.args[0] == "orders"]


class Tick:
    """`incremental_sync`, with every step after the orders' stubbed."""

    AFTER = ("_catalogue_step_postgres", "_managers_step_postgres", "_inventory_step_postgres")

    def __init__(self, monkeypatch, store):
        self.said = {name: AsyncMock() for name in
                     ("emit_sync_started", "emit_sync_completed", "emit_sync_failed")}
        for name, mock in self.said.items():
            monkeypatch.setattr(ss, name, mock)
        self.events = AsyncMock()
        monkeypatch.setattr(ss.events, "emit", self.events)
        self.service = service = ss.SyncService(store)
        self.after = {name: AsyncMock(return_value=0) for name in self.AFTER}
        for name, mock in self.after.items():
            monkeypatch.setattr(service, name, mock)
        monkeypatch.setattr(service, "_buyers_retry_in", lambda: 60)
        monkeypatch.setattr(service, "_should_skip_sync", lambda: (False, ""))
        self.recorded = AsyncMock()
        monkeypatch.setattr(service, "_record_orders_failure", self.recorded)
        monkeypatch.setattr(service, "_clear_orders_failure", AsyncMock())

    async def run(self) -> dict:
        return await self.service.incremental_sync()

    @property
    def state(self) -> dict:
        return self.service.orders_step.published()

    def page(self) -> list:
        return check_orders_sync_chain(
            {"write_chains": {"pg_orders_write": {"sync_step": self.state}}})

    def ending(self) -> dict:
        """How the tick ended, for whoever watches it."""
        return {
            "failed": [call.args for call in self.said["emit_sync_failed"].await_args_list],
            "completed": self.said["emit_sync_completed"].await_count,
            "steps_after": [name for name, mock in self.after.items() if mock.await_count],
            "ever_ok": self.state["ever_ok"], "error": self.state["last_error_class"],
            "filed_as_postgres_s": self.recorded.await_count,
        }


def _refusing(answer, listing: str):
    return lambda field, first: answer() if field == listing else None


class TestTheUpdatedHalfFails:
    """Defect 1."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("answer, error", FAILURES)
    async def test_the_created_half_is_written_and_the_watermark_stays(
            self, monkeypatch, handed, answer, error):
        """It was a successful tick, and it moved the watermark."""
        now = datetime.now(UTC)
        store = _store(now - timedelta(minutes=5))
        keycrm_serving_orders(monkeypatch, [], answer=FakeKeyCRM(
            [_order(1, now - timedelta(minutes=3)), _order(2, now - timedelta(minutes=2))],
            refuse=_refusing(answer, "updated_at")))
        tick = Tick(monkeypatch, store)

        stats = await tick.run()

        assert handed == [[1, 2]] and stats["orders"] == 2
        assert _stamps(store) == []
        ending = tick.ending()
        assert len(ending.pop("failed")) == 1
        assert ending == {"completed": 0, "steps_after": [], "ever_ok": False,
                          "error": error, "filed_as_postgres_s": 0}
        # The pages are still told of the orders that landed.
        assert [call.args[1]["count"] for call in tick.events.await_args_list] == [2]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("answer, error", FAILURES)
    async def test_the_tick_ends_as_it_does_when_the_first_listing_fails(
            self, monkeypatch, handed, answer, error):
        endings = []
        for listing in ("created_at", "updated_at"):
            with monkeypatch.context() as patch:
                keycrm_serving_orders(patch, [], answer=FakeKeyCRM(
                    refuse=_refusing(answer, listing)))
                tick = Tick(patch, _store(datetime.now(UTC) - timedelta(minutes=5)))
                await tick.run()
                endings.append(tick.ending())
        assert endings[1] == endings[0]
        assert len(endings[0]["failed"]) == 1 and endings[0]["error"] == error

    @pytest.mark.asyncio
    async def test_the_full_sync_writes_every_chunk_and_raises_at_its_end(
            self, monkeypatch, handed):
        """Two of three chunks lose their updated half. It was a successful
        run, and it moved the watermark to the newest order held."""
        _clock_at(monkeypatch, WINTER)

        def day(ago: int) -> datetime:
            return WINTER - timedelta(days=ago)

        failing = {f"{day(65):%Y-%m-%d}": 422, f"{day(5):%Y-%m-%d}": 503}
        store = _store(day(1))
        keycrm_serving_orders(monkeypatch, [], answer=FakeKeyCRM(
            [_order(1, day(50)), _order(2, day(20)), _order(3, day(90), day(20)),
             _order(4, day(2))],
            refuse=lambda field, first: answered(failing[first])
            if field == "updated_at" and first in failing else None))
        service = ss.SyncService(store)
        for step in ("sync_managers", "sync_offers", "sync_stocks"):
            monkeypatch.setattr(service, step, AsyncMock(return_value=0))

        with pytest.raises(KeyCRMAPIError) as err:
            await service.full_sync(days_back=65)

        assert err.value.status_code == 422                 # the first of the two
        assert handed == [[1], [2, 3], [4]]
        assert _stamps(store) == []
        store.record_sku_inventory_snapshot.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_caller_that_collects_nothing_is_told(self, monkeypatch):
        """Half a window is never handed over as a whole one."""
        keycrm_serving_orders(monkeypatch, [], answer=FakeKeyCRM(
            [_order(1, WINTER)], refuse=_refusing(lambda: answered(422), "updated_at")))
        with pytest.raises(KeyCRMAPIError):
            await ss.SyncService(MagicMock())._fetch_orders_with_date_filter(
                await ss.get_async_client(), "2026-01-20", "2026-01-21")

    @pytest.mark.asyncio
    async def test_a_listing_cut_at_its_cap_fails_before_the_write_as_it_did(
            self, monkeypatch, handed):
        now = datetime.now(UTC)
        store = _store(now - timedelta(minutes=5))
        # One instant, so no split can divide them.
        many = [_order(i, now - timedelta(days=9), now - timedelta(minutes=10))
                for i in range(1, 5051)]
        keycrm_serving_orders(monkeypatch, [], answer=FakeKeyCRM(
            [*many, _order(9000, now - timedelta(minutes=2))]))
        tick = Tick(monkeypatch, store)
        with pytest.raises(KeyCRMTruncated):
            await tick.service._orders_step(await ss.get_async_client(), {})
        assert handed == [] and _stamps(store) == []


class TestKeyCRMDownIsNamedAndNotCounted:
    """Defect 2."""

    @pytest.mark.asyncio
    async def test_three_ticks_do_not_page_and_fifteen_minutes_name_the_reason(
            self, monkeypatch, handed):
        """The page said "no error recorded". Mutation: count KeyCRM's error,
        and three minutes of KeyCRM down page."""
        now = datetime.now(UTC)
        down = True
        keycrm_serving_orders(monkeypatch, [], answer=FakeKeyCRM(
            [_order(1, now)], refuse=lambda *_: answered(503) if down else None))
        tick = Tick(monkeypatch, _store(now - timedelta(minutes=5)))
        for _ in range(3):
            await tick.run()
        assert tick.state["last_error_class"] == "KeyCRMConnectionError"
        assert tick.state["consecutive_failures"] == 0 and tick.page() == []

        tick.service.orders_step.started_at -= timedelta(minutes=16)
        ((key, text),) = tick.page()
        assert key == "orders_sync_failing"
        assert "no success for 16 min (KeyCRMConnectionError)" in text

        down = False
        await tick.run()
        assert tick.state["last_error_class"] is None and tick.page() == []

    def test_it_neither_adds_to_another_failure_s_streak_nor_ends_it(self):
        step = ss.OrdersStepState()
        counts = []
        for exc in (RuntimeError(), KeyCRMAPIError("faked"), RuntimeError()):
            step.failed(exc)
            counts.append(step.consecutive_failures)
        assert counts == [1, 1, 2]


@pytest.mark.parametrize("now", [WINTER, SUMMER], ids=["winter", "summer"])
@pytest.mark.parametrize("zone", [UTC, KYIV], ids=["read-as-utc", "read-as-kyiv"])
class TestTheWindowInWhateverZoneItIsRead:
    """Defect 3. "read-as-utc" lost the window's first 2-3 hours. Mutation:
    write both bounds in UTC, and "read-as-kyiv" loses its last 2-3."""

    @pytest.mark.asyncio
    async def test_neither_edge_is_lost(self, monkeypatch, handed, now, zone):
        _clock_at(monkeypatch, now)
        watermark = now - timedelta(minutes=30)
        first_minute = watermark - timedelta(hours=24) + timedelta(minutes=1)
        keycrm_serving_orders(monkeypatch, [], answer=FakeKeyCRM(
            [_order(1, now - timedelta(days=9), first_minute),
             _order(2, now - timedelta(minutes=1))], zone=zone))
        await Tick(monkeypatch, _store(watermark)).run()
        assert handed == [[1, 2]]

    @pytest.mark.asyncio
    async def test_nor_when_the_window_is_split_in_halves(self, monkeypatch, handed, now, zone):
        """5 050 changes from the window's first second to now: past the cap,
        so `_fetch_order_window` splits it."""
        _clock_at(monkeypatch, now)
        watermark = now - timedelta(minutes=30)
        start = watermark - timedelta(hours=24)
        step = (now - start) / 5049
        fake = FakeKeyCRM([_order(i + 1, now - timedelta(days=9), start + step * i)
                           for i in range(5050)], zone=zone)
        keycrm_serving_orders(monkeypatch, [], answer=fake)
        await Tick(monkeypatch, _store(watermark)).run()
        assert len(set(range(1, 5051)).difference(*handed)) == 0
        assert len([w for w in fake.windows if w[0] == "updated_at"]) == 3   # it, and its halves


class TestNoDayFallsBetweenTwoChunks:
    """Defect 4."""

    @staticmethod
    async def _full_sync(monkeypatch, fake, now, days_back):
        _clock_at(monkeypatch, now)
        keycrm_serving_orders(monkeypatch, [], answer=fake)
        service = ss.SyncService(_store(now - timedelta(days=1)))
        for step in ("sync_managers", "sync_offers", "sync_stocks"):
            monkeypatch.setattr(service, step, AsyncMock(return_value=0))
        await service.full_sync(days_back=days_back)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("days_back", [1, 29, 30, 59, 60, 365, 730])
    async def test_a_chunk_starts_on_the_date_the_last_one_ended(
            self, monkeypatch, handed, days_back):
        """And the last one ends tomorrow; the fake refuses a hundredth window."""
        fake = FakeKeyCRM()
        await self._full_sync(monkeypatch, fake, WINTER, days_back)
        chunks = [(date.fromisoformat(first), date.fromisoformat(last))
                  for field, first, last in fake.windows if field == "created_at"]
        assert chunks[0][0] == WINTER.date() - timedelta(days=days_back)
        assert [start for start, _ in chunks[1:]] == [end for _, end in chunks[:-1]]
        assert chunks[-1][1] == WINTER.date() + timedelta(days=1)
        assert all(start < end for start, end in chunks)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("midnight", [True, False], ids=["midnight", "whole-day"])
    async def test_every_day_is_asked_for_whatever_an_end_date_means(
            self, monkeypatch, handed, midnight):
        """An order at noon of every day. "midnight" lost each chunk's last."""
        noon = SUMMER.astimezone(KYIV).replace(hour=12)
        await self._full_sync(monkeypatch, FakeKeyCRM(
            [_order(ago + 1, noon - timedelta(days=ago)) for ago in range(66)],
            end_date_is_midnight=midnight), SUMMER, 65)
        assert set(range(1, 67)).difference(*handed) == set()


class _WatermarkTable:
    """`meta.chain_watermarks` behind the pool `core.pg_chain_watermarks` asks
    for: what `last_sync_orders` holds and how many times it was written."""

    def __init__(self, value: str):
        self.value, self.writes = value, 0

    def acquire(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def fetchval(self, sql, key):
        assert key == "last_sync_orders"
        return self.value

    async def execute(self, sql, key, value):
        assert key == "last_sync_orders"
        self.value, self.writes = value, self.writes + 1


class TestAnAnswerWithNothingNewer:
    """Defect 5, through the real store's getter and setter."""

    @staticmethod
    async def _ticks(monkeypatch, value: str, orders: list, count: int) -> _WatermarkTable:
        _clock_at(monkeypatch, WINTER)
        table = _WatermarkTable(value)
        monkeypatch.setattr(pg_chain_watermarks, "_pool", AsyncMock(return_value=table))
        keycrm_serving_orders(monkeypatch, [], answer=FakeKeyCRM(orders))
        tick = Tick(monkeypatch, AnalyticsStore())
        for _ in range(count):
            await tick.run()
        assert tick.state["ever_ok"] and tick.state["last_error_class"] is None
        return table

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", [
        "2026-01-20T09:41:07+00:00", "2026-01-20T09:41:07.250000+00:00",
        "2026-01-20T11:41:07.250001+02:00"])
    @pytest.mark.parametrize("updated", [WINTER - timedelta(hours=3), "yesterday"],
                             ids=["older", "unreadable"])
    async def test_the_watermark_stays_and_is_written_again(
            self, monkeypatch, handed, value, updated):
        """To the character, and on every tick: the freshness check judges
        when the row was last written. The first tick set it to now + 5 min."""
        table = await self._ticks(
            monkeypatch, value, [_order(1, WINTER - timedelta(hours=3), updated)], 3)
        assert handed == [[1]] * 3
        assert (table.value, table.writes) == (value, 3)

    @pytest.mark.asyncio
    async def test_a_newer_one_moves_it_to_keycrm_s_newest_as_it_did(self, monkeypatch, handed):
        newest = WINTER - timedelta(minutes=4)
        table = await self._ticks(
            monkeypatch, "2026-01-20T09:41:07+00:00",
            [_order(1, newest), _order(2, newest - timedelta(hours=1))], 1)
        assert (table.value, table.writes) == (newest.isoformat(), 1)
