"""`/api/stocks/warehouses` is the `inventory` tab's, and its health entry
appears once the breakdown has been written or has failed."""
import pytest
from fastapi.testclient import TestClient

from core.permissions import invalidate_permissions_cache
from core.warehouse_stocks import MAX_AGE_S, STOCKS_TABLE
from tests.integration.test_restock_permissions import _login
from web.main import app

PATH = "/api/stocks/warehouses"


@pytest.fixture(autouse=True)
def _fresh_permissions():
    invalidate_permissions_cache()


@pytest.mark.parametrize("tab,status", [("inventory", 200), ("dashboard", 403)])
def test_the_tab_opens_it(monkeypatch, tab, status):
    store, headers = _login(monkeypatch, "viewer", [tab])

    async def get_warehouse_stocks():
        return {"asOf": None}

    store.get_warehouse_stocks = get_warehouse_stocks
    assert TestClient(app).get(PATH, headers=headers).status_code == status


def test_no_session_is_401():
    assert TestClient(app).get(PATH).status_code == 401


@pytest.mark.asyncio
@pytest.mark.parametrize("failures", [None, 0, 2])
async def test_health_publishes_it_once_there_is_something_to_judge(monkeypatch, failures):
    """Kills: the canary paging in the hour between the migration and the
    first sync, or a breakdown that fails from the start staying unseen."""
    from web.routes.api import health

    async def freshness(pool, tables):
        return {t: {"failures_since_ok": failures} for t in tables}

    async def no_pool():
        return None

    monkeypatch.setattr("core.pg.get_pool", no_pool)
    monkeypatch.setattr("core.mirror_reconciliation.fetch_mirror_freshness", freshness)
    monkeypatch.setitem(health._mirror_cache, "data", None)
    monkeypatch.setitem(health._mirror_cache, "expires_at", 0)
    block = await health._mirror_freshness()
    if failures is None:
        assert STOCKS_TABLE not in block
    else:
        assert block[STOCKS_TABLE]["max_age_s"] == MAX_AGE_S
