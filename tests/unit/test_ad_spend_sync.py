"""The daily import of Meta ad spend (`core/ad_spend.py`, job `meta_ads_sync`).

Which days a run pulls, how a long range is cut, standing down without
configuration, what a run stamps, and when the job fires. Meta and the NBU
are `tests/helpers/meta_ads_fakes`; Postgres is replaced by recorders here,
and `tests/integration/test_ad_spend_pg.py` runs the same run on a server.
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import List, Optional, Tuple

import httpx
import pytest
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from core import ad_spend as s
from core import meta_ads as m
from tests.helpers.meta_ads_fakes import (
    ACCOUNT, TOKEN, FakeMeta, FakeNbu, Sleeps, meta_error, transport,
)

TODAY = date(2026, 12, 2)


# ─── Which days ──────────────────────────────────────────────────────────────

class TestTheWindow:
    def test_a_first_run_backfills_from_december_2023_to_yesterday(self):
        assert s.plan(None, TODAY) == (date(2023, 12, 1), date(2026, 12, 1))

    def test_every_later_run_pulls_the_last_seven_days_again(self):
        """Meta revises recent spend. Kills: only the new day pulled, or the
        window counted from today rather than yesterday."""
        assert s.plan(date(2026, 11, 30), TODAY) == (date(2026, 11, 25), date(2026, 12, 1))
        first, last = s.plan(date(2026, 12, 1), TODAY) or (None, None)
        assert (first, last) == (TODAY - timedelta(days=7), TODAY - timedelta(days=1))
        assert (last - first).days + 1 == s.REPULL_DAYS

    def test_after_an_outage_it_starts_where_the_last_pull_stopped(self):
        """Ten days down: no day is skipped. Kills: a fixed 7-day window."""
        assert s.plan(date(2026, 11, 20), TODAY) == (date(2026, 11, 21), date(2026, 12, 1))

    def test_today_is_never_pulled(self):
        window = s.plan(TODAY, TODAY)
        assert window is not None and window[1] == TODAY - timedelta(days=1)

    def test_the_backfill_starts_inside_meta_s_37_months(self):
        """From 2027-03-15 the 37 months reach back to 2024-02-15; the margin
        keeps two more days clear. Kills: asking for what error 3018 refuses."""
        today = date(2027, 3, 15)
        assert s.retention_floor(today) == date(2024, 2, 17)
        assert s.plan(None, today) == (date(2024, 2, 17), date(2027, 3, 14))

    def test_the_floor_clamps_a_short_month(self):
        assert s.retention_floor(date(2027, 3, 31)) == date(2024, 2, 29) + timedelta(days=2)
        assert s.retention_floor(date(2026, 12, 31)) == date(2023, 11, 30) + timedelta(days=2)

    def test_the_range_is_cut_at_calendar_months(self):
        """Kills: a chunk across a month end, or a day lost at a cut."""
        chunks = s.months(date(2024, 1, 15), date(2024, 3, 2))
        assert chunks == [(date(2024, 1, 15), date(2024, 1, 31)),
                          (date(2024, 2, 1), date(2024, 2, 29)),
                          (date(2024, 3, 1), date(2024, 3, 2))]
        window = s.plan(None, TODAY)
        assert window is not None
        backfill = s.months(*window)
        assert len(backfill) == 37
        days = sum((b - a).days + 1 for a, b in backfill)
        assert days == (date(2026, 12, 1) - date(2023, 12, 1)).days + 1

    def test_the_accounts_own_day(self):
        moment = datetime(2026, 12, 2, 4, 30, tzinfo=s.KYIV)  # 02:30 UTC
        assert s.account_today("Europe/Kiev", moment) == date(2026, 12, 2)
        assert s.account_today("America/Los_Angeles", moment) == date(2026, 12, 1)
        assert s.account_today("Not/AZone", moment) == date(2026, 12, 2)


# ─── Standing down ───────────────────────────────────────────────────────────

def _nobody(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"asked {request.url} while standing down")


class TestStandingDown:
    @pytest.mark.parametrize("token, accounts", [("", ACCOUNT), (TOKEN, ""), (TOKEN, "act_x")])
    @pytest.mark.asyncio
    async def test_without_a_token_or_an_account_nothing_is_asked(self, monkeypatch, token,
                                                                  accounts):
        """Kills: a run that asks Meta, opens Postgres or stamps a failure
        while the import is not configured."""
        monkeypatch.setenv(m.TOKEN_ENV, token)
        monkeypatch.setenv(m.ACCOUNTS_ENV, accounts)

        async def no_pool():
            raise AssertionError("opened Postgres while standing down")
        monkeypatch.setattr(s, "_pool", no_pool)
        async with httpx.AsyncClient(transport=httpx.MockTransport(_nobody)) as http:
            result = await s.run_sync(http=http, today=TODAY)
        assert "skipped" in result and "not configured" in result["skipped"]

    @pytest.mark.asyncio
    async def test_without_postgres(self, monkeypatch):
        monkeypatch.setenv(m.TOKEN_ENV, TOKEN)
        monkeypatch.setenv(m.ACCOUNTS_ENV, ACCOUNT)
        monkeypatch.delenv("KS_PG_DSN", raising=False)
        async with httpx.AsyncClient(transport=httpx.MockTransport(_nobody)) as http:
            assert "skipped" in await s.run_sync(http=http, today=TODAY)


# ─── A run, with Postgres recorded ───────────────────────────────────────────

class _Store:
    """`core.ad_spend`'s four Postgres doors, recorded."""

    def __init__(self, synced_through: Optional[date] = None) -> None:
        self.progress = s.Progress(None if synced_through is None else date(2023, 12, 1),
                                   synced_through, None)
        self.months: List[Tuple[str, date, date, int, date, bool]] = []
        self.stamps: List[Tuple[Optional[str], int]] = []
        self.accounts: List[m.AdAccount] = []

    def install(self, monkeypatch) -> None:
        async def pool():
            return object()

        async def record_account(_pool, account):
            self.accounts.append(account)
            return self.progress

        async def write_month(_pool, account_id, since, until, rows, *, prune_from, backfilled):
            self.months.append((account_id, since, until, len(rows), prune_from, backfilled))
            return len(rows)

        async def stamp(_pool, failure, rows, secrets=()):
            self.stamps.append((None if failure is None else s.describe(failure, secrets), rows))

        async def no_rates(*_a, **_k):
            return {"needed": 0}

        monkeypatch.setattr(s, "_pool", pool)
        monkeypatch.setattr(s, "record_account", record_account)
        monkeypatch.setattr(s, "write_month", write_month)
        monkeypatch.setattr(s, "stamp", stamp)
        monkeypatch.setattr(s.nbu_rates, "ensure_rates", no_rates)


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.setenv(m.TOKEN_ENV, TOKEN)
    monkeypatch.setenv(m.ACCOUNTS_ENV, f"act_{ACCOUNT}")
    monkeypatch.setenv("KS_PG_DSN", "postgresql://nobody@127.0.0.1:1/none")
    monkeypatch.delenv(m.APP_SECRET_ENV, raising=False)
    monkeypatch.delenv(m.VERSION_ENV, raising=False)


async def _run(meta: FakeMeta, nbu: Optional[FakeNbu] = None, today: date = TODAY):
    async with httpx.AsyncClient(transport=transport(meta, nbu or FakeNbu())) as http:
        return await s.run_sync(http=http, today=today, sleep=Sleeps())


class TestARun:
    @pytest.mark.asyncio
    async def test_a_first_run_backfills_a_month_at_a_time_oldest_first(self, configured,
                                                                        monkeypatch):
        """Kills: the backfill asked in one range, newest first, or not
        marking its end."""
        store = _Store()
        store.install(monkeypatch)
        meta = FakeMeta(totals={date(2024, 5, 3): ("10.00", 1, 1)})
        result = await _run(meta)
        assert "error" not in result
        assert meta.ranges("account") == meta.ranges("campaign") == [
            (a, b) for _, a, b, _, _, _ in store.months]
        assert store.months[0][1:3] == (date(2023, 12, 1), date(2023, 12, 31))
        assert store.months[-1][1:3] == (date(2026, 12, 1), date(2026, 12, 1))
        assert [backfilled for *_, backfilled in store.months] == [False] * 36 + [True]
        assert store.stamps == [(None, 1)]
        assert result["accounts"][ACCOUNT]["months"] == 37

    @pytest.mark.asyncio
    async def test_a_daily_run_pulls_seven_days_and_prunes_only_inside_them(self, configured,
                                                                           monkeypatch):
        store = _Store(synced_through=date(2026, 12, 1))
        store.install(monkeypatch)
        meta = FakeMeta()
        await _run(meta, today=date(2026, 12, 3))
        assert meta.ranges("account") == [(date(2026, 11, 26), date(2026, 11, 30)),
                                          (date(2026, 12, 1), date(2026, 12, 2))]
        assert {prune for *_, prune, _ in store.months} == {date(2026, 11, 26)}
        assert [backfilled for *_, backfilled in store.months] == [False, False]

    @pytest.mark.asyncio
    async def test_a_failure_is_stamped_redacted_and_never_raised(self, configured,
                                                                 monkeypatch, caplog):
        """An expired token. Kills: the job raising into the scheduler, the
        stamp left green, or the token in the stamp or the log."""
        store = _Store()
        store.install(monkeypatch)
        meta = FakeMeta(queued=[meta_error(
            190, 463, message=f"Session has expired; token {TOKEN}")])
        result = await _run(meta)
        assert result["error"].startswith("MetaAuthError:")
        ((stamped, rows),) = store.stamps
        assert stamped is not None and stamped.startswith("MetaAuthError:") and rows == 0
        assert TOKEN not in str(result) + stamped + caplog.text

    @pytest.mark.asyncio
    async def test_one_account_failing_does_not_stop_the_next(self, configured, monkeypatch):
        monkeypatch.setenv(m.ACCOUNTS_ENV, f"999,{ACCOUNT}")
        store = _Store(synced_through=date(2026, 11, 30))
        store.install(monkeypatch)
        result = await _run(FakeMeta())
        assert result["accounts"]["999"]["error"].startswith("MetaAccountNotFound:")
        assert result["accounts"][ACCOUNT]["months"] == 2
        assert store.stamps[0][0] is not None  # the run as a whole failed

    @pytest.mark.asyncio
    async def test_the_oldest_month_past_meta_s_edge_is_skipped_once(self, configured,
                                                                     monkeypatch):
        """Error 3018 on the first month of a first backfill: the coverage
        starts with the next. Kills: a backfill that can never start."""
        store = _Store()
        store.install(monkeypatch)
        meta = FakeMeta(queued=[httpx.Response(200, json={"name": "KS", "currency": "UAH",
                                                          "timezone_name": "Europe/Kiev",
                                                          "account_status": 1}),
                                meta_error(3018)])
        result = await _run(meta)
        assert result["accounts"][ACCOUNT]["skipped_months"] == 1
        assert store.months[0][1] == date(2024, 1, 1)
        assert store.stamps == [(None, 0)]

    @pytest.mark.asyncio
    async def test_3018_in_the_middle_is_a_failure(self, configured, monkeypatch):
        store = _Store(synced_through=date(2026, 11, 30))
        store.install(monkeypatch)
        meta = FakeMeta(queued=[httpx.Response(200, json={"name": "KS", "currency": "UAH",
                                                          "timezone_name": "Europe/Kiev",
                                                          "account_status": 1}),
                                meta_error(3018)])
        result = await _run(meta)
        assert result["error"].startswith("MetaRangeTooOld:")

    @pytest.mark.asyncio
    async def test_the_rates_failing_keeps_the_spend_and_fails_the_run(self, configured,
                                                                      monkeypatch):
        store = _Store(synced_through=date(2026, 11, 30))
        store.install(monkeypatch)

        async def nbu_down(*_a, **_k):
            raise s.nbu_rates.NbuUnavailable("the NBU is unreachable: ConnectError")
        monkeypatch.setattr(s.nbu_rates, "ensure_rates", nbu_down)
        result = await _run(FakeMeta(totals={date(2026, 12, 1): ("5.00", 1, 1)}))
        assert result["rows"] == 1 and len(store.months) == 2
        assert store.stamps[0][0] is not None and store.stamps[0][0].startswith("NbuUnavailable:")

    def test_the_error_class_is_read_back_from_a_stamp(self):
        assert s.error_class("MetaAuthError: HTTP 400, code 190") == "MetaAuthError"
        assert s.error_class(None) is None and s.error_class("no class here") is None


# ─── When it fires ───────────────────────────────────────────────────────────

#: Minutes of the Kyiv day the job must not start in: 05:00-05:50, 07:20-07:45,
#: 08:55-09:55, ten minutes either side of the 01/07/13/19 checks, 02:30-02:50
#: (the GA4 capture), the 03:00-04:59 hours a clock change can skip or repeat,
#: and 06:30 (the goal freeze).
BUSY = [(300, 350), (440, 465), (535, 595), (150, 170), (180, 299), (385, 395)] + [
    (h * 60 - 10, h * 60 + 10) for h in (1, 7, 13, 19)]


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

        monkeypatch.setattr(s, "run_sync", fake)
        job = _registered()._scheduler.get_job("meta_ads_sync")
        assert job is not None
        assert job.func.__wrapped__.__name__ == "_run_meta_ads_sync"
        assert asyncio.run(job.func()) == {"rows": 3}

    def test_a_year_of_firings_misses_every_busy_window(self):
        from core.scheduler import SCHEDULER_TIMEZONE

        job = _registered()._scheduler.get_job("meta_ads_sync")
        fields = {f.name: str(f) for f in job.trigger.fields}
        trigger = CronTrigger(hour=fields["hour"], minute=fields["minute"],
                              timezone=SCHEDULER_TIMEZONE)
        at = datetime(2026, 1, 1, tzinfo=SCHEDULER_TIMEZONE)
        fired = 0
        while at < datetime(2027, 1, 1, tzinfo=SCHEDULER_TIMEZONE):
            at = trigger.get_next_fire_time(None, at + timedelta(seconds=1))
            local = at.astimezone(SCHEDULER_TIMEZONE)
            minute = local.hour * 60 + local.minute
            assert not any(a <= minute <= b for a, b in BUSY), local
            fired += 1
        assert fired >= 365

    def test_the_run_at_is_what_the_trigger_fires_at(self):
        job = _registered()._scheduler.get_job("meta_ads_sync")
        fields = {f.name: str(f) for f in job.trigger.fields}
        assert (fields["hour"], fields["minute"]) == (str(s.RUN_AT.hour), str(s.RUN_AT.minute))


def test_decimal_spend_survives_to_the_writer():
    """The rows the client hands the writer keep Meta's cents as Decimal."""
    row = m.parse_insights([{"spend": "1234.56", "date_start": "2026-11-01",
                             "date_stop": "2026-11-01", "account_currency": "USD"}],
                           level="account", since=date(2026, 11, 1), until=date(2026, 11, 1),
                           currency="USD")[0]
    assert row.spend == Decimal("1234.56") and isinstance(row.spend, Decimal)
