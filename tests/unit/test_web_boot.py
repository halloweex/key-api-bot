"""web's start and its boot sync, when what they depend on is down.

web is the only process that syncs orders, so its start must not end on a
boot sync that failed: a KeyCRM or a Postgres down at boot is a crash loop
otherwise, and the scheduler — which retries the order step — never starts.
And the boot sync must pull the whole history into a store that holds none.

Both were held by the KS_DUCKDB switch's tests (`test_duckdb_switch.py`'s
`TestTheStartup`, `TestTheBootSync`) and the off sweep's boot case until step
14's S14-18 deleted them with the switch; nothing about them needed DuckDB.
Each guard names the mutation it catches.
"""
from __future__ import annotations

import asyncio
import contextlib
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest
import yaml

from tests.helpers.access_api_startup import BOOT_SYNC, SCHEDULER, run_startup
from tests.integration.pg_sms_seed import needs_postgres

pytestmark = pytest.mark.usefixtures("the_worker_stands_in")


class TestTheStartup:
    @pytest.mark.parametrize("failure", [None, OSError("KeyCRM is down"),
                                         RuntimeError("Postgres is down")],
                             ids=["succeeded", "keycrm", "postgres"])
    def test_the_start_ends_with_the_scheduler_running(self, monkeypatch, tmp_path, failure):
        """Whatever the boot sync did, the start completes and starts the
        scheduler, which retries the order step. Mutation: let the boot
        sync's `except` raise, or skip the rest of the start after it."""
        started = run_startup(monkeypatch, tmp_path, boot_sync_fails_with=failure)
        assert started == [BOOT_SYNC, SCHEDULER]


@pytest.mark.parametrize("held", [0, 5], ids=["no-history", "history-held"])
class TestTheBootSyncAndTheHeavyLock:
    """The boot writes orders before the scheduler runs, so what holds the
    heavy-job lock then is another process: the Rust worker, deriving Silver
    and Gold from those orders (К3 step 4). No database here: the lock is the
    scheduler's own, and the sync a stand-in that notes whether it was held.
    Beside a run of the worker's: tests/integration/test_rust_k3_live.py."""

    @pytest.fixture
    def boot(self, monkeypatch, held):
        from core import sync_service as mod
        from tests.helpers.ci_bot_sched_heavy_lock import fresh_scheduler

        lock = fresh_scheduler(monkeypatch)._heavy_job_lock
        synced = []

        def sync(name):
            async def stand_in(**given):
                synced.append((name, given, lock.locked()))
            return stand_in

        store = SimpleNamespace(orders_held=AsyncMock(return_value=held),
                                refresh_sku_inventory_status=AsyncMock(return_value=0))
        service = SimpleNamespace(full_sync=sync("full"), incremental_sync=sync("incremental"))
        monkeypatch.setattr(mod, "get_store", AsyncMock(return_value=store))
        monkeypatch.setattr(mod, "get_sync_service", AsyncMock(return_value=service))
        monkeypatch.setattr(mod, "init_meilisearch", AsyncMock(return_value=False))
        return SimpleNamespace(run=mod.init_and_sync, lock=lock, synced=synced, store=store,
                               service=service, module=mod)

    @pytest.mark.asyncio
    async def test_no_order_is_written_until_the_lock_is_the_boots(self, boot, held):
        """Mutation: sync without the lock, or let it go before the sync ends."""
        from tests.helpers.ci_bot_sched_heavy_lock import parked_behind

        await boot.lock.acquire()
        booting = asyncio.ensure_future(boot.run(full_sync_days=730))
        await parked_behind(boot.lock, booting)
        assert boot.synced == [] and not booting.done()
        boot.lock.release()
        await asyncio.wait_for(booting, 5)
        assert boot.synced == [("incremental", {}, True) if held
                               else ("full", {"days_back": 730}, True)]
        assert not boot.lock.locked()

    @pytest.mark.asyncio
    async def test_a_lock_nobody_lets_go_does_not_keep_the_site_down(
            self, boot, held, monkeypatch, caplog):
        """The scheduler's tick waits for the lock without a limit; a boot that
        did would be a dead site behind a worker that hangs. Mutation: wait
        for it as the tick does, end the start there, or leave the wait to
        take the lock later with nobody to release it."""
        monkeypatch.setattr(boot.module, "BOOT_LOCK_WAIT_S", 0.05)
        await boot.lock.acquire()
        await asyncio.wait_for(boot.run(), 5)
        assert boot.synced == []
        boot.store.refresh_sku_inventory_status.assert_awaited_once()   # the rest went on
        [said] = [r.getMessage() for r in caplog.records if "Boot sync skipped" in r.getMessage()]
        assert ("restart web" in said) is (held == 0), said
        boot.lock.release()
        await asyncio.sleep(0.05)
        assert not boot.lock.locked()

    @pytest.mark.asyncio
    async def test_a_sync_that_fails_gives_the_lock_back(self, boot, held):
        """Mutation: release only after a sync that succeeded, which would
        leave every heavy job of the scheduler's waiting for good."""
        failing = AsyncMock(side_effect=OSError("KeyCRM is down"))
        boot.service.full_sync = boot.service.incremental_sync = failing
        with pytest.raises(OSError):
            await boot.run()
        assert not boot.lock.locked()


def test_the_boots_wait_for_the_lock_ends_before_the_health_check_counts():
    """Nothing is served until the boot returns, and a failed check counts
    from the end of the start period."""
    from core.sync_service import BOOT_LOCK_WAIT_S

    compose = yaml.safe_load(
        (Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text())
    start_period = compose["services"]["web"]["healthcheck"]["start_period"]
    assert 0 < BOOT_LOCK_WAIT_S <= int(start_period.removesuffix("s")) / 2


KYIV = ZoneInfo("Europe/Kyiv")


@asynccontextmanager
async def _keycrm(monkeypatch):
    """KeyCRM faked at the HTTP transport under the real client: every list
    is empty, and orders are refused, which ends the sync once it has asked
    for them. Yields (path, query) of every request, in order."""
    import httpx

    from core import keycrm
    from core.resilience import CircuitBreaker

    asked = []

    def handler(request):
        asked.append((request.url.path, dict(request.url.params)))
        if request.url.path.rstrip("/").endswith("/order"):
            return httpx.Response(400, json={"message": "the test stops here"})
        return httpx.Response(200, json={"data": []})

    client = keycrm.KeyCRMClient(api_key="test-only")
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(keycrm, "_client_instance", client)
    monkeypatch.setattr(keycrm, "_circuit_breaker",
                        CircuitBreaker(config=keycrm.CIRCUIT_BREAKER_CONFIG))
    try:
        yield asked
    finally:
        await client._client.aclose()


@asynccontextmanager
async def _orders_held(monkeypatch, watermark):
    """The test Postgres holding no orders (`watermark` None), or one order
    and the order watermark at `watermark`. The watermarks the sync stamps
    are put back as they were afterwards."""
    from tests.integration.pg_sms_seed import on_postgres

    async with on_postgres(monkeypatch, ("bronze.orders",), what="the boot sync") as pool:
        async with pool.acquire() as conn:
            kept = [tuple(r) for r in await conn.fetch(
                "SELECT key, value, updated_at FROM meta.chain_watermarks")]
            if watermark is not None:
                await conn.execute(
                    "INSERT INTO bronze.orders (id, source_id, status_id, grand_total, "
                    "ordered_at, created_at, updated_at) VALUES (1, 4, 1, 100, $1, $1, $1)",
                    watermark)
                await conn.execute(
                    "INSERT INTO meta.chain_watermarks (key, value) "
                    "VALUES ('last_sync_orders', $1) "
                    "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                    watermark.isoformat())
        try:
            yield
        finally:
            async with pool.acquire() as conn:
                await conn.execute("DELETE FROM meta.chain_watermarks")
                await conn.executemany(
                    "INSERT INTO meta.chain_watermarks (key, value, updated_at) "
                    "VALUES ($1, $2, $3)", kept)


def _first_order_window(asked):
    """The (from, to) of the first order request."""
    for path, query in asked:
        if path.rstrip("/").endswith("/order"):
            start, end = query["filter[created_between]"].split(", ")
            return start, end
    raise AssertionError(f"no order was asked for: {[path for path, _ in asked]}")


@needs_postgres
class TestTheBootSync:
    """A store that holds no orders is filled with the whole history: the
    boot asks KeyCRM for orders from `full_sync_days` back. A store that
    holds some asks only from its order watermark on.

    Over the test Postgres, with KeyCRM faked at its HTTP transport; what is
    asserted is the window the first order request asked for. The search
    index, the one other service the boot reaches, answers "not available"."""

    @pytest.fixture(autouse=True)
    def _no_search_index(self, monkeypatch):
        monkeypatch.setattr("core.sync_service.init_meilisearch",
                            AsyncMock(return_value=False))

    @pytest.mark.asyncio
    async def test_no_history_is_a_full_sync(self, monkeypatch):
        """Mutation: never take the full-sync branch, or not with the days given."""
        from core.exceptions import KeyCRMError
        from core.sync_service import init_and_sync

        async with _orders_held(monkeypatch, None), _keycrm(monkeypatch) as asked:
            days_back = {(datetime.now(KYIV) - timedelta(days=730)).date().isoformat()}
            with contextlib.suppress(KeyCRMError):
                await init_and_sync(full_sync_days=730)
            days_back.add((datetime.now(KYIV) - timedelta(days=730)).date().isoformat())

        start, _ = _first_order_window(asked)
        assert start in days_back

    @pytest.mark.asyncio
    async def test_history_held_is_an_incremental_sync(self, monkeypatch):
        """Mutation: always take the full-sync branch."""
        from core.exceptions import KeyCRMError
        from core.sync_service import init_and_sync

        watermark = (datetime.now(timezone.utc) - timedelta(days=2)).replace(microsecond=0)
        async with _orders_held(monkeypatch, watermark), _keycrm(monkeypatch) as asked:
            with contextlib.suppress(KeyCRMError):
                await init_and_sync(full_sync_days=730)

        start, _ = _first_order_window(asked)
        start = datetime.strptime(start, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KYIV)
        assert watermark - timedelta(days=2) <= start <= watermark
