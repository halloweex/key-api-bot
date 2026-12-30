"""A job that was due while the process was down is not late — it is absent.

`CronTrigger` computes its next fire from the moment of registration. A
scheduler that comes up at 02:00:51 for a job due at 02:00:00 sets the next run
a full day out, and `misfire_grace_time` has nothing to forgive: there was no
live scheduler to dispatch it late.

Measured 2026-08-09: the host cron `0 2 * * 0 weekly_compact.sh` stopped both
containers at 02:00:07 UTC, swapped the DB, started them at 02:00:38, and the
scheduler logged "Background scheduler started" at 02:00:51 — while
`dq_reconciliation` was due at 02:00:00 UTC (05:00 Kyiv). No row for that date.
Every Sunday, and any deploy that lands on a cron instant.
"""
from datetime import datetime, timedelta, timezone

import pytest

from core.scheduler import (
    CATCHUP_CHECKS,
    INVENTORY_CATCHUP_DELAY_S,
    BackgroundScheduler,
)
from tests.helpers.fake_scheduler import _FakeScheduler, _scheduler_with
from tests.integration.pg_tab_seed import needs_postgres


class _ReconcilingScheduler:
    """The scheduler the reconcile lever reaches: no leases, and a
    reconciliation that records the window it was asked for instead of
    calling KeyCRM."""

    def __init__(self, ran):
        self.ran = ran

    async def claim_job_run(self, job_id):
        from core import job_lease

        return job_lease.unguarded(job_id)

    async def _run_dq_reconciliation(self, window_days=90):
        self.ran.append(window_days)
        return {"run_id": 1, "discrepancies_count": 0}


def _ages(recon_s, integrity_s):
    """The reconciliation's age on both its DuckDB arm — stood down since
    S14-00, so never the one that decides — and its Postgres arm."""
    def entry(age):
        return {"last_success_at": None if age is None else "2026-08-08T05:00:00+03:00",
                "age_seconds": age}
    return {"reconciliation": entry(recon_s), "reconciliation_pg": entry(recon_s),
            "integrity": entry(integrity_s)}


class TestCatchUp:
    @pytest.mark.asyncio
    async def test_a_missed_reconciliation_is_queued(self, monkeypatch):
        scheduler = _scheduler_with(monkeypatch, _ages(30 * 3600, 3600))

        await scheduler._schedule_catchup_runs()

        assert "dq_reconciliation_catchup" in scheduler._scheduler.added
        assert "dq_integrity_check_catchup" not in scheduler._scheduler.added

    @pytest.mark.asyncio
    async def test_a_fresh_verdict_queues_nothing(self, monkeypatch):
        scheduler = _scheduler_with(monkeypatch, _ages(3 * 3600, 3600))

        await scheduler._schedule_catchup_runs()

        assert scheduler._scheduler.added == {}

    @pytest.mark.asyncio
    async def test_never_succeeded_counts_as_overdue(self, monkeypatch):
        """A null age is the case most worth catching up, not an unknown."""
        scheduler = _scheduler_with(monkeypatch, _ages(None, None))

        await scheduler._schedule_catchup_runs()

        assert set(scheduler._scheduler.added) == {
            "dq_reconciliation_catchup", "dq_integrity_check_catchup",
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("layer, job", [("rust_shadow", "rust_shadow_check"),
                                            ("landing_values", "landing_values_check"),
                                            ("load_completeness", "load_completeness_check")])
    @pytest.mark.parametrize("hours, queued", [(27, True), (None, True), (20, False)])
    async def test_a_night_nobody_judged_is_queued(self, monkeypatch, layer, job, hours, queued):
        """ClickHouse's copy is judged between 01:05 and 04:55, the landings'
        values at 03:40, the loads at 06:40 and 08:40, and a web that was down
        then judges them when it is back."""
        ages = _ages(3600, 3600)
        ages[layer] = {"last_success_at": None, "age_seconds": hours and hours * 3600}
        scheduler = _scheduler_with(monkeypatch, ages, known=(job,))

        await scheduler._schedule_catchup_runs()

        assert set(scheduler._scheduler.added) == ({f"{job}_catchup"} if queued else set())

    @pytest.mark.asyncio
    async def test_the_run_is_delayed_out_of_the_startup_rush(self, monkeypatch):
        scheduler = _scheduler_with(monkeypatch, _ages(30 * 3600, 30 * 3600))
        before = datetime.now(timezone.utc)

        await scheduler._schedule_catchup_runs()

        recon = scheduler._scheduler.added["dq_reconciliation_catchup"]
        integrity = scheduler._scheduler.added["dq_integrity_check_catchup"]
        recon_at = recon["trigger"].run_date
        integrity_at = integrity["trigger"].run_date

        assert recon_at > before + timedelta(seconds=240)
        assert integrity_at < recon_at, "the heavy one should not go first"

    @pytest.mark.asyncio
    async def test_an_unregistered_job_is_skipped(self, monkeypatch):
        scheduler = _scheduler_with(monkeypatch, _ages(30 * 3600, 30 * 3600), known=())

        await scheduler._schedule_catchup_runs()

        assert scheduler._scheduler.added == {}


class TestReconciliationIsOffTheCompactWindow:
    """05:00 Kyiv is 02:00 UTC, which is when the host cron stops the containers."""

    def test_every_catchup_entry_names_a_registered_job(self):
        added = {}

        class FakeScheduler:
            def add_job(self, func, **kwargs):
                added[kwargs.get("id")] = kwargs

            def get_job(self, job_id):
                return None

        scheduler = BackgroundScheduler()
        scheduler._scheduler = FakeScheduler()
        import asyncio
        asyncio.run(scheduler._register_jobs())

        assert set(CATCHUP_CHECKS) <= set(added)


class TestReconciliationWindowIsAParameter:
    """The daily job covers 90 days; months older than that are checked by
    nobody, and the months this job spent dying on 429s were never checked at
    all. `POST /api/reconcile?days=N` is how you go back and look."""

    def test_the_default_is_still_ninety_days(self):
        import inspect
        from core.scheduler import BackgroundScheduler

        sig = inspect.signature(BackgroundScheduler._run_dq_reconciliation)
        assert sig.parameters["window_days"].default == 90

    @needs_postgres
    @pytest.mark.asyncio
    @pytest.mark.parametrize("role, status, windows", [
        ("viewer", 403, []), ("editor", 403, []), ("admin", 200, [7]),
    ])
    async def test_only_an_admin_starts_it(self, monkeypatch, role, status, windows):
        """About one KeyCRM call per twenty orders, for minutes: the lever is
        an admin's. Anyone else is refused before the reconciliation runs."""
        from tests.helpers.app_client import signed_in

        ran = []
        monkeypatch.setattr("core.scheduler.get_scheduler",
                            lambda: _ReconcilingScheduler(ran))

        async with signed_in(role) as visitor:
            res = await visitor.post("/api/reconcile",
                                     params={"days": 7, "background": "false"})

        assert res.status_code == status, res.text
        assert ran == windows


class TestReconcileEndpointDoesNotHoldTheRequestOpen:
    """Run inline, a 365-day window 504s after two minutes while the work
    carries on for another eight — harmless, but it reads like a failure."""

    def _client(self, monkeypatch, recorder):
        import time as _time
        from fastapi.testclient import TestClient
        from web.main import app
        from web.routes.auth import SESSION_COOKIE, create_session_data, session_serializer
        from core.permissions import ADMIN_USER_IDS
        from web.routes.api._deps import limiter

        limiter.reset()
        admin_id = sorted(ADMIN_USER_IDS)[0]

        class _FakeScheduler:
            async def claim_job_run(self, job_id):
                """No leases: every job runs here (`core/job_lease.py`)."""
                from core import job_lease

                return job_lease.unguarded(job_id)

            async def _run_dq_reconciliation(self, window_days=90):
                recorder.append(window_days)
                return {"run_id": 1, "discrepancies_count": 0}

        monkeypatch.setattr("core.scheduler.get_scheduler", lambda: _FakeScheduler())

        async def _resolve(session):
            return {"user_id": admin_id, "role": "admin"}

        monkeypatch.setattr("web.routes.auth._resolve_session", _resolve)
        client = TestClient(app)
        client.cookies.set(SESSION_COOKIE, session_serializer.dumps(create_session_data(
            {"id": str(admin_id), "first_name": "T", "last_name": "U",
             "username": "t", "auth_date": str(int(_time.time()))}, role="admin",
        )))
        return client

    def test_it_returns_at_once_and_says_where_the_result_lands(self, monkeypatch):
        seen = []
        res = self._client(monkeypatch, seen).post("/api/reconcile?days=365")

        assert res.status_code == 200
        body = res.json()
        assert body["status"] == "started"
        assert body["window_days"] == 365
        assert "/api/health/data-quality" in body["note"]

    def test_inline_is_still_available_for_a_short_window(self, monkeypatch):
        seen = []
        res = self._client(monkeypatch, seen).post("/api/reconcile?days=7&background=false")

        assert res.status_code == 200
        assert res.json()["discrepancies_count"] == 0
        assert seen == [7], "the window must reach the job"


class TestInventorySnapshotCatchUp:
    """The snapshot is the one missed run that cannot be repaid.

    It photographs current per-SKU stock and KeyCRM serves current stock only,
    so a day the job did not run is gone with the day. Twenty-five are already
    missing from 2026, twenty-one of them consecutive, and nothing said so.

    The catch-up cannot recover a past day — nothing can. It turns "the
    container was down at 01:00, so today is lost too" into "today was recorded
    late", which is the only part still available to fix.
    """

    @pytest.mark.asyncio
    async def test_no_snapshot_today_queues_a_catchup(self, monkeypatch):
        scheduler = _scheduler_with(
            monkeypatch, _ages(3600, 3600),
            known=("dq_reconciliation", "dq_integrity_check", "inventory_snapshot"),
            inventory_today=False,
        )

        await scheduler._schedule_catchup_runs()

        assert "inventory_snapshot_catchup" in scheduler._scheduler.added

    @pytest.mark.asyncio
    async def test_a_snapshot_already_taken_queues_nothing(self, monkeypatch):
        scheduler = _scheduler_with(
            monkeypatch, _ages(3600, 3600),
            known=("dq_reconciliation", "dq_integrity_check", "inventory_snapshot"),
            inventory_today=True,
        )

        await scheduler._schedule_catchup_runs()

        assert scheduler._scheduler.added == {}

    @pytest.mark.asyncio
    async def test_the_run_is_staggered_after_the_dq_catchups(self, monkeypatch):
        """Startup already carries the initial sync, model training and the
        first warehouse refresh. This waits its turn."""
        scheduler = _scheduler_with(
            monkeypatch, _ages(3600, 3600),
            known=("dq_reconciliation", "dq_integrity_check", "inventory_snapshot"),
            inventory_today=False,
        )
        before = datetime.now(timezone.utc)

        await scheduler._schedule_catchup_runs()

        run_at = scheduler._scheduler.added["inventory_snapshot_catchup"]["trigger"].run_date
        delay = (run_at - before).total_seconds()
        assert delay > max(d for _, _, d in CATCHUP_CHECKS.values())
        assert delay <= INVENTORY_CATCHUP_DELAY_S + 5

    @pytest.mark.asyncio
    async def test_a_schema_without_the_table_does_not_break_the_others(self, monkeypatch):
        """The probe is nested inside its own try for this reason: an older
        schema must not cost us the data-quality catch-ups."""
        scheduler = _scheduler_with(
            monkeypatch, _ages(30 * 3600, 30 * 3600),
            known=("dq_reconciliation", "dq_integrity_check", "inventory_snapshot"),
        )  # inventory probe raises

        await scheduler._schedule_catchup_runs()

        assert set(scheduler._scheduler.added) == {
            "dq_reconciliation_catchup", "dq_integrity_check_catchup",
        }

    @pytest.mark.asyncio
    async def test_an_unregistered_snapshot_job_is_skipped(self, monkeypatch):
        scheduler = _scheduler_with(
            monkeypatch, _ages(3600, 3600), inventory_today=False,
        )  # inventory_snapshot not in known jobs

        await scheduler._schedule_catchup_runs()

        assert scheduler._scheduler.added == {}


class TestUnderDuckdbOffPostgresIsAskedFirst:
    """Stage 5, PR-7: under `KS_DUCKDB=off` the catch-up's two facts — the
    layer ages and today's snapshot — come out of Postgres, and the DuckDB
    block that read them first and then replaced them is not opened. Since
    step 14's S14-11 there is no such block, and since S14-18 no switch:
    the store is a trap here, so a read of it fails the test."""

    @staticmethod
    def _postgres(monkeypatch, ages, snapshot_taken):
        from unittest.mock import AsyncMock

        import core.scheduler as scheduler_module

        monkeypatch.setattr(scheduler_module.dq_journal, "last_success_ages_pg",
                            AsyncMock(return_value=ages))
        monkeypatch.setattr(scheduler_module, "_inventory_snapshot_taken_today_pg",
                            AsyncMock(return_value=(1,) if snapshot_taken else None))

        async def _no_store():
            raise AssertionError("the catch-up asked for the DuckDB store under off")

        monkeypatch.setattr("core.store.get_store", _no_store)

    @pytest.mark.asyncio
    async def test_a_postgres_that_cannot_answer_skips_rather_than_reads_duckdb(
            self, monkeypatch):
        from unittest.mock import AsyncMock

        import core.scheduler as scheduler_module
        from core.scheduler import BackgroundScheduler

        self._postgres(monkeypatch, {}, snapshot_taken=True)
        monkeypatch.setattr(scheduler_module.dq_journal, "last_success_ages_pg",
                            AsyncMock(side_effect=ConnectionRefusedError("down")))
        scheduler = BackgroundScheduler()
        scheduler._scheduler = _FakeScheduler(("dq_reconciliation",))

        await scheduler._schedule_catchup_runs()  # must not raise

        assert scheduler._scheduler.added == {}
