"""An order sync started by hand that meets a batch the Rust worker has not
answered: `POST /api/sync/resync` and `/api/sync/refresh-statuses`.

The batch is the worker's to write when it is back (К2 step 5b), so the route
says that the run stopped and why, in the words of the buyers' two routes, and
that it has to be run again: unlike the buyers' step, nothing repeats a window
somebody chose. It answered 500 until then. A batch the worker refuses is a
failure, and is named.
"""
from __future__ import annotations

import asyncio
import logging
import time

import httpx
import pytest

from core.k2_executor import BatchRefused, BatchWaits

WAITS = BatchWaits("orders", 71, journalled=True, waited_s=30.0)
REFUSED = BatchRefused("orders", 72, "owner rows missing")
REASON = ("this portion is left with the Rust worker, which has not answered batch 71 and "
          "writes it when it is back")


@pytest.fixture
def ends(monkeypatch):
    """Both syncs end as `ends.with_` says; the scheduler's lock is a stand-in."""
    from core import scheduler as scheduler_module
    from core import sync_service as sync_module
    from web.routes.api._deps import limiter

    class _Ends:
        with_: Exception = WAITS

        async def refresh_order_statuses(self, days_back):
            raise self.with_

    class _Scheduler:
        _heavy_job_lock = asyncio.Lock()

    service = _Ends()

    async def get_sync_service():
        return service

    async def force_resync(days_back):
        raise service.with_

    monkeypatch.setattr(sync_module, "get_sync_service", get_sync_service)
    monkeypatch.setattr(sync_module, "force_resync", force_resync)
    monkeypatch.setattr(scheduler_module, "get_scheduler", lambda: _Scheduler())
    limiter.reset()
    yield service
    limiter.reset()


async def _post(path: str, **params) -> httpx.Response:
    from core.permissions import ADMIN_USER_IDS
    from web.main import app
    from web.routes.auth import SESSION_COOKIE, create_session_data, session_serializer

    cookie = session_serializer.dumps(create_session_data({
        "id": str(sorted(ADMIN_USER_IDS)[0]), "first_name": "T", "last_name": "U",
        "username": "t", "auth_date": str(int(time.time()))}, role="admin"))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test",
                                 cookies={SESSION_COOKIE: cookie}) as client:
        return await client.post(path, params=params)


DOORS = [("/api/sync/resync", {"days": 1}),
         ("/api/sync/refresh-statuses", {"days": 1, "background": "false"})]


@pytest.mark.asyncio
@pytest.mark.parametrize("path, params", DOORS, ids=["resync", "refresh"])
async def test_a_batch_that_waits_stops_the_run_and_is_no_failure(ends, path, params):
    """Kills: a 500 for a batch that will be written, and an answer that does
    not say the run has to be made again."""
    r = await _post(path, **params)
    assert r.status_code == 200, r.text
    answer = r.json()
    assert (answer["status"], answer["reason"]) == ("stopped", REASON)
    assert "again once the batch is written" in answer["message"]


@pytest.mark.asyncio
@pytest.mark.parametrize("path, params", DOORS, ids=["resync", "refresh"])
async def test_a_refusal_is_an_error_that_names_the_batch(ends, path, params):
    """Kills: a refused batch, which nobody writes, answered as one that waits."""
    ends.with_ = REFUSED
    r = await _post(path, **params)
    assert r.status_code == 500
    assert "refused batch 72" in r.json()["detail"]


@pytest.mark.asyncio
async def test_a_refresh_in_the_background_says_it_stopped_and_logs_no_error(ends, caplog):
    """The route has answered by then: the log is all there is. Kills: an ERROR
    with a traceback, and a second one from the task's callback, for a wait."""
    from web.routes.api import admin

    with caplog.at_level(logging.INFO, logger=admin.logger.name):
        r = await _post("/api/sync/refresh-statuses", days=1)
        assert r.json()["status"] == "started"
        for _ in range(20):
            await asyncio.sleep(0)
    said = [(rec.levelname, rec.getMessage()) for rec in caplog.records
            if rec.name == admin.logger.name]
    assert said == [("WARNING", f"Status refresh stopped: {REASON}")]
