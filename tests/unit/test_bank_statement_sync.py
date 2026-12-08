"""The bank statement import's logic (`core/bank_statement.py`, revision
0046), over a fake KeyCRM (`tests/helpers/bank_statement_fakes.py`) and an
in-memory table. The SQL itself is `tests/integration/test_bank_statement_pg.py`'s.

Each test names the mutation it kills.
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pytest
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from core import bank_statement as bs
from tests.helpers.bank_statement_fakes import (
    FakeKeyCRM, month_of_operations, operation,
)

NOW = datetime(2024, 3, 20, 12, 0, tzinfo=timezone.utc)


# ─── Parsing what KeyCRM serves ──────────────────────────────────────────────

class TestParse:
    def test_a_served_row_is_kept_as_served(self):
        op = bs.parse_row(operation(7, datetime(2026, 12, 8, 8, 31, 13, tzinfo=timezone.utc),
                                    amount=-12345.5))
        assert op.id == 7 and op.gateway_id == 3 and op.currency == "UAH"
        assert op.created_at == datetime(2026, 12, 8, 8, 31, 13, tzinfo=timezone.utc)
        assert op.transaction_date == datetime(2026, 12, 8, 8, 26, 13, tzinfo=timezone.utc)
        assert op.payments_data == '{"amount": -12345.5}' and op.payload == "[]"
        assert op.is_archived is False and op.updated_at == op.created_at

    @pytest.mark.parametrize("served, kept", [
        (-12345.5, Decimal("-12345.5")), (1500, Decimal("1500")), (0.1, Decimal("0.1")),
        (-2.675, Decimal("-2.675")), ("12.30", Decimal("12.30"))])
    def test_an_amount_never_passes_through_a_binary_float(self, served, kept):
        """`Decimal(0.1)` is 0.1000000000000000055…; the writer must get what
        KeyCRM wrote. Kills: `Decimal(value)` on the float."""
        op = bs.parse_row(operation(1, NOW, amount=served))
        assert op.amount == kept and str(op.amount) == str(kept)

    def test_the_documented_naive_time_is_utc(self):
        op = bs.parse_row(operation(1, NOW, created_at="2020-05-16 17:00:07",
                                    transaction_date="2020-05-16 16:00:00"))
        assert op.created_at == datetime(2020, 5, 16, 17, 0, 7, tzinfo=timezone.utc)

    @pytest.mark.parametrize("field, value", [
        ("id", None), ("id", 0), ("id", "12"), ("id", True),
        ("gateway_id", None), ("amount", None), ("amount", "abc"), ("amount", float("inf")),
        ("amount", True), ("currency", "uah"), ("currency", None),
        ("transaction_date", None), ("created_at", ""), ("created_at", "yesterday"),
        ("is_archived", "no"), ("description", {"x": 1})])
    def test_a_row_that_cannot_be_kept_is_refused_by_name(self, field, value):
        """Kills: a row with no id or a mangled amount written, or a refusal
        that does not say which operation and field."""
        with pytest.raises(bs.StatementRefused) as caught:
            bs.parse_row(operation(42, NOW, **{field: value}))
        assert caught.value.field == field
        assert caught.value.transaction_id == (42 if field != "id" else value)

    def test_a_nul_in_the_description_is_dropped(self):
        """Postgres TEXT cannot hold U+0000. Kills: one such operation
        failing every run."""
        assert bs.parse_row(operation(1, NOW, description="a\x00b")).description == "ab"

    def test_absent_optional_fields_are_kept_absent(self):
        op = bs.parse_row(operation(1, NOW, description=None, uuid=None, source_uuid=None,
                                    payments_data=None, payload=None, updated_at=None,
                                    is_archived=None))
        assert (op.description, op.uuid, op.payments_data, op.payload, op.updated_at) == (
            None, None, None, None, None)
        assert op.is_archived is False


# ─── Months and windows ──────────────────────────────────────────────────────

class TestMonths:
    def test_months_run_from_the_first_to_the_last_inclusive(self):
        assert bs.months(date(2023, 12, 1), date(2024, 2, 29)) == [
            date(2023, 12, 1), date(2024, 1, 1), date(2024, 2, 1)]

    def test_a_month_window_is_keycrm_s_inclusive_utc_filter(self):
        """Leap February ends on the 29th, at the last whole second. Kills:
        a window that drops the month's last day or reaches the next."""
        assert bs.month_filter(date(2024, 2, 1)) == "2024-02-01 00:00:00, 2024-02-29 23:59:59"
        first, after = bs.month_window(date(2023, 12, 1))
        assert (first, after) == (datetime(2023, 12, 1, tzinfo=timezone.utc),
                                  datetime(2024, 1, 1, tzinfo=timezone.utc))

    def test_months_not_held_come_first_then_the_rest_newest_first(self):
        """Kills: a backfill that spends its budget recounting the months
        it already holds."""
        all_months = bs.months(date(2023, 12, 1), date(2024, 3, 1))
        held = {date(2024, 3, 1): 5, date(2024, 1, 1): 9}
        assert bs.month_order(all_months, held) == [
            date(2024, 2, 1), date(2023, 12, 1), date(2024, 3, 1), date(2024, 1, 1)]

    def test_between_is_written_in_utc(self):
        kyiv = timezone(timedelta(hours=2))
        assert bs.between(datetime(2024, 3, 1, 2, 0, tzinfo=kyiv),
                          datetime(2024, 3, 2, 1, 59, 59, tzinfo=kyiv)) == (
            "2024-03-01 00:00:00, 2024-03-01 23:59:59")


# ─── The in-memory table ─────────────────────────────────────────────────────

class _Table:
    """`write_page`, `held_counts`, `_pool` and `stamp`, in memory."""

    def __init__(self) -> None:
        self.rows: Dict[int, bs.Operation] = {}
        self.stamps: List[Tuple[Optional[str], int]] = []
        self.writes = 0

    def install(self, monkeypatch) -> "_Table":
        async def write_page(_pool, operations: Sequence[bs.Operation], *, prune=None):
            self.writes += 1
            for op in operations:
                self.rows[op.id] = op
            if prune is not None:
                first, after, ids = prune
                keep = set(ids)
                for op_id, op in list(self.rows.items()):
                    if first <= op.created_at < after and op_id not in keep:
                        del self.rows[op_id]
            return len({op.id for op in operations})

        async def held_counts(_pool):
            by_month: Dict[date, int] = {}
            for op in self.rows.values():
                month = op.created_at.date().replace(day=1)
                by_month[month] = by_month.get(month, 0) + 1
            return len(self.rows), by_month

        async def pool():
            return object()

        async def stamp(_pool, failure, rows):
            self.stamps.append((bs.describe(failure) if failure else None, rows))

        monkeypatch.setattr(bs, "write_page", write_page)
        monkeypatch.setattr(bs, "held_counts", held_counts)
        monkeypatch.setattr(bs, "_pool", pool)
        monkeypatch.setattr(bs, "stamp", stamp)
        monkeypatch.setenv("KS_PG_DSN", "postgresql://fake")
        monkeypatch.setenv("KEYCRM_API_KEY", "test-key")
        return self


class _Sleeps:
    def __init__(self) -> None:
        self.waits: List[float] = []

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)


def _history() -> List[Dict[str, Any]]:
    """Four months of invented operations, 60 to 70 a month, and three in
    the last week."""
    rows = (month_of_operations(2023, 12, 60, 1) + month_of_operations(2024, 1, 70, 100)
            + month_of_operations(2024, 2, 65, 200) + month_of_operations(2024, 3, 61, 300, day=2))
    rows += [operation(400 + i, NOW - timedelta(days=2, minutes=i)) for i in range(3)]
    return rows


def _run(api, sleeps=None, **kw):
    return asyncio.run(bs.run_sync(api=api, now=NOW, sleep=sleeps or _Sleeps(), **kw))


class TestTheRun:
    def test_a_first_run_with_enough_budget_lands_the_whole_history(self, monkeypatch):
        table = _Table().install(monkeypatch)
        api = FakeKeyCRM(_history())
        result = _run(api, pages=60)
        assert len(table.rows) == len(api.rows) == 259
        assert result["keycrm_total"] == 259 and result["complete"] is False
        assert result["months_read"] == 4 and "error" not in result
        assert table.stamps == [(None, 259)]

    def test_a_second_run_costs_two_requests_and_writes_nothing_new(self, monkeypatch):
        """The steady state: the recent window and the total. Kills: a run
        that re-reads months that add up."""
        table = _Table().install(monkeypatch)
        api = FakeKeyCRM(_history())
        _run(api)
        api.calls.clear()
        result = _run(api)
        assert len(api.calls) == 2 and result["complete"] is True
        assert result["months_checked"] == 0 and len(table.rows) == 259

    def test_requests_are_six_seconds_apart_and_the_first_waits_for_nothing(self, monkeypatch):
        """KeyCRM's 20 a minute are shared with the order sync. Kills: a
        burst, or a pause dropped."""
        _Table().install(monkeypatch)
        sleeps = _Sleeps()
        api = FakeKeyCRM(_history())
        _run(api, sleeps)
        assert len(sleeps.waits) == len(api.calls) - 1
        assert set(sleeps.waits) == {bs.PAGE_PAUSE_S} and bs.PAGE_PAUSE_S >= 6

    def test_the_budget_caps_a_run_and_later_runs_finish_the_backfill(self, monkeypatch):
        """A run starts a month only with `MONTH_PAGES` pages left; each run
        reads the months it does not hold first. Kills: a run past its
        budget, or a backfill that never converges."""
        monkeypatch.setattr(bs, "MONTH_PAGES", 3)
        table = _Table().install(monkeypatch)
        api = FakeKeyCRM(_history())
        seen: List[int] = []
        result: Dict[str, Any] = {}
        for _ in range(10):
            api.calls.clear()
            result = _run(api, pages=6)
            assert len(api.calls) <= 6
            seen.append(len(table.rows))
            if result.get("complete"):
                break
        assert len(table.rows) == 259 and result["complete"] is True
        assert seen == sorted(seen) and len(seen) > 2

    def test_unread_months_are_read_before_held_ones_are_recounted(self, monkeypatch):
        monkeypatch.setattr(bs, "MONTH_PAGES", 3)
        _Table().install(monkeypatch)
        api = FakeKeyCRM(_history())
        _run(api, pages=6)
        month_asks = [c[bs.CREATED_FILTER][:7] for c in api.calls[2:]
                      if c.get("page") == 1 and bs.CREATED_FILTER in c]
        # March is held after the recent window, so February is asked first.
        assert month_asks[0] == "2024-02"

    def test_an_operation_keycrm_no_longer_lists_is_deleted_from_its_month(self, monkeypatch):
        table = _Table().install(monkeypatch)
        rows = _history()
        api = FakeKeyCRM(rows)
        _run(api)
        api.rows = [r for r in rows if r["id"] != 105]
        result = _run(api)
        assert 105 not in table.rows and len(table.rows) == 258
        assert [m["month"] for m in result["months"]] == ["2024-01"]

    def test_a_month_that_does_not_add_up_deletes_nothing(self, monkeypatch):
        """KeyCRM says the month holds more than it listed. Kills: a prune on
        a short answer, which would delete what was merely not served."""
        table = _Table().install(monkeypatch)
        rows = _history()
        api = FakeKeyCRM(rows)
        _run(api)
        real = api.get_external_transactions

        async def short(params=None):
            answer = await real(params)
            if (params or {}).get(bs.CREATED_FILTER, "").startswith("2024-01"):
                answer = {**answer, "total": answer["total"] + 1}
            return answer

        api.get_external_transactions = short  # type: ignore[method-assign]
        api.rows = [r for r in rows if r["id"] != 105]
        _run(api)
        assert 105 in table.rows

    def test_an_empty_month_deletes_nothing(self, monkeypatch):
        """KeyCRM answering a month with nothing is as likely a glitch as a
        month emptied. Kills: a prune on an empty answer."""
        table = _Table().install(monkeypatch)
        rows = _history()
        api = FakeKeyCRM(rows)
        _run(api)
        api.rows = [r for r in rows if not r["created_at"].startswith("2023-12")]
        _run(api)
        assert sum(op.created_at.year == 2023 for op in table.rows.values()) == 60

    def test_a_refused_row_fails_the_run_by_name_and_is_stamped(self, monkeypatch):
        """Kills: a contract change written half-way, raised out of the job,
        or stamped as a success."""
        table = _Table().install(monkeypatch)
        rows = _history()
        rows[-1] = {**rows[-1], "currency": "грн"}
        result = _run(FakeKeyCRM(rows))
        assert result["error"].startswith("StatementRefused: bank operation 402: currency")
        assert table.stamps[-1][0] is not None and table.stamps[-1][0].startswith("StatementRefused")

    def test_keycrm_down_is_a_stamped_failure_not_an_exception(self, monkeypatch):
        table = _Table().install(monkeypatch)
        result = _run(FakeKeyCRM(_history(), fail_on=1))
        assert result["error"] == "RuntimeError: KeyCRM is down" and result["requests"] == 1
        assert table.stamps == [("RuntimeError: KeyCRM is down", 0)]

    def test_it_asks_only_the_one_date_filter_keycrm_takes(self, monkeypatch):
        """`filter[updated_between]` is a 400 from KeyCRM. Kills: any other
        filter."""
        _Table().install(monkeypatch)
        api = FakeKeyCRM(_history())
        _run(api)
        keys = {k for call in api.calls for k in call if k.startswith("filter[")}
        assert keys == {bs.CREATED_FILTER}

    def test_the_recent_window_is_the_last_week_to_tomorrow(self, monkeypatch):
        _Table().install(monkeypatch)
        api = FakeKeyCRM(_history())
        _run(api)
        assert api.calls[0][bs.CREATED_FILTER] == "2024-03-13 12:00:00, 2024-03-21 12:00:00"

    @pytest.mark.parametrize("unset", ["KS_PG_DSN", "KEYCRM_API_KEY"])
    def test_it_stands_down_without_postgres_or_keycrm(self, monkeypatch, unset):
        monkeypatch.setenv("KS_PG_DSN", "postgresql://fake")
        monkeypatch.setenv("KEYCRM_API_KEY", "k")
        monkeypatch.delenv(unset)
        result = asyncio.run(bs.run_sync(now=NOW))
        assert "skipped" in result
        assert bs.configured() is False

    def test_the_error_class_is_read_back_from_a_stamp(self):
        assert bs.error_class("StatementRefused: bank operation 1: amount") == "StatementRefused"
        assert bs.error_class(None) is None and bs.error_class("no class") is None


class TestThePager:
    def test_it_refuses_past_its_budget(self):
        pager = bs.Pager(FakeKeyCRM([]), 1, sleep=_Sleeps())
        asyncio.run(pager.ask({"limit": 1}))
        with pytest.raises(RuntimeError, match="budget"):
            asyncio.run(pager.ask({"limit": 1}))

    def test_a_page_that_is_not_a_page_is_refused(self):
        class Odd:
            async def get_external_transactions(self, params=None):
                return {"status": "success"}

        with pytest.raises(bs.StatementRefused):
            asyncio.run(bs.Pager(Odd(), 2, sleep=_Sleeps()).ask({}))


# ─── When it fires ───────────────────────────────────────────────────────────

def _registered():
    from core.scheduler import BackgroundScheduler, SCHEDULER_TIMEZONE

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    return scheduler


class TestTheSchedule:
    def test_the_registered_job_runs_the_import(self, monkeypatch):
        """Kills: the job left unregistered, or wired to another body."""
        async def fake(**_kwargs):
            return {"rows": 3}

        monkeypatch.setattr(bs, "run_sync", fake)
        job = _registered()._scheduler.get_job(bs.JOB_ID)
        assert job is not None
        assert job.func.__wrapped__.__name__ == "_run_bank_statement_sync"
        assert asyncio.run(job.func()) == {"rows": 3}

    def test_it_fires_hourly_and_never_in_the_05_hour(self):
        """05:15 and 05:30 are KeyCRM's heaviest users. Kills: the skip
        dropped, or a firing a minute other than :23."""
        from core.scheduler import SCHEDULER_TIMEZONE

        job = _registered()._scheduler.get_job(bs.JOB_ID)
        fields = {f.name: str(f) for f in job.trigger.fields}
        trigger = CronTrigger(hour=fields["hour"], minute=fields["minute"],
                              timezone=SCHEDULER_TIMEZONE)
        at = datetime(2026, 3, 1, tzinfo=SCHEDULER_TIMEZONE)
        hours = set()
        for _ in range(23 * 3):
            at = trigger.get_next_fire_time(None, at + timedelta(seconds=1))
            local = at.astimezone(SCHEDULER_TIMEZONE)
            assert local.minute == bs.RUN_MINUTE and local.hour not in bs.SKIPPED_HOURS
            hours.add(local.hour)
        assert hours == set(range(24)) - set(bs.SKIPPED_HOURS)
