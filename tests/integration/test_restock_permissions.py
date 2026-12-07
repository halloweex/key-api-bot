"""Who reads `/api/stocks/restock`, and who sees its profit.

The section is the `inventory` tab's, so the tab opens it; the profit is the
admin role's only, like `/api/stock-margin`'s purchase prices (beside the
price it gives them away). A `margin` tab ticked for somebody who is not an
admin must not hand it over.

Sessions are forged as in `test_stock_margin_permissions.py`, the TestClient
is built without its context manager so no startup job runs, and the store is
a fake that records what the route asked of it.
"""
import time
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from core.permissions import ADMIN_USER_IDS, TAB_FEATURES, invalidate_permissions_cache
from core.purchase_stops import Stop, Stops
from web.main import app
from web.routes.auth import SESSION_COOKIE, create_session_data, session_serializer

PATH = "/api/stocks/restock"
ADMIN_ID = sorted(ADMIN_USER_IDS)[0]


def _cookie(user_id: int, role: str) -> dict:
    data = create_session_data(
        {"id": str(user_id), "first_name": "Test", "last_name": "User",
         "username": "tester", "auth_date": str(int(time.time()))},
        role=role,
    )
    return {"Cookie": f"{SESSION_COOKIE}={session_serializer.dumps(data)}"}


class _FakeStore:
    def __init__(self, role: str, allowed_features=None):
        self._role = role
        self._features = allowed_features
        self.calls = []

    async def get_user(self, uid):
        return {"status": "approved", "role": self._role, "allowed_features": self._features}

    async def get_restock(self, lead_time, *, shows_profit, stop_of=None):
        self.calls.append((lead_time, shows_profit))
        self.stop_of = stop_of
        return {"leadTime": lead_time, "showsProfit": shows_profit, "items": []}


@pytest.fixture
def client():
    return TestClient(app)


@pytest.fixture(autouse=True)
def _fresh_permissions():
    invalidate_permissions_cache()


def _login(monkeypatch, role: str, allowed_features=None, user_id: int = 555_000_445, marks=()):
    store = _FakeStore(role, allowed_features)

    async def _fake_get_store():
        return store

    async def _standing():
        return Stops(tuple(marks))

    monkeypatch.setattr("core.store.get_store", _fake_get_store)
    monkeypatch.setattr("web.routes.api.inventory.get_store", _fake_get_store)
    monkeypatch.setattr("core.purchase_stops.standing", _standing)
    return store, _cookie(user_id, role)


class TestTheTabOpensIt:
    def test_a_viewer_with_the_tab_reads_it_without_the_profit(self, client, monkeypatch):
        store, headers = _login(monkeypatch, "viewer", ["inventory"])
        response = client.get(PATH, headers=headers)
        assert response.status_code == 200
        assert store.calls == [(14, False)]

    def test_without_the_tab_it_is_refused(self, client, monkeypatch):
        store, headers = _login(monkeypatch, "viewer", ["dashboard"])
        assert client.get(PATH, headers=headers).status_code == 403
        assert store.calls == []

    def test_no_session_is_401(self, client):
        assert client.get(PATH).status_code == 401


class TestOnlyTheAdminRoleSeesTheProfit:
    def test_an_admin_by_role(self, client, monkeypatch):
        store, headers = _login(monkeypatch, "admin")
        assert client.get(PATH, headers=headers).status_code == 200
        assert store.calls == [(14, True)]

    def test_a_hardcoded_admin(self, client, monkeypatch):
        store, headers = _login(monkeypatch, "admin", user_id=ADMIN_ID)
        assert client.get(PATH, headers=headers).status_code == 200
        assert store.calls == [(14, True)]

    @pytest.mark.parametrize("role", ["viewer", "editor"])
    def test_every_tab_ticked_is_still_no_profit(self, client, monkeypatch, role):
        store, headers = _login(monkeypatch, role, [f.value for f in TAB_FEATURES])
        assert client.get(PATH, headers=headers).status_code == 200
        assert store.calls == [(14, False)]


class TestTheLeadTime:
    def test_it_is_passed_on(self, client, monkeypatch):
        store, headers = _login(monkeypatch, "admin")
        assert client.get(PATH, params={"lead_time": 30}, headers=headers).status_code == 200
        assert store.calls == [(30, True)]

    @pytest.mark.parametrize("value", [0, 121, -1])
    def test_out_of_bounds_is_refused_before_the_store(self, client, monkeypatch, value):
        store, headers = _login(monkeypatch, "admin")
        response = client.get(PATH, params={"lead_time": value}, headers=headers)
        assert 400 <= response.status_code < 500
        assert store.calls == []


class TestTheMarks:
    """«Больше не закупаем»: the standing marks are read with the list, and
    without them there is no list — a stopped product would read as one to
    order."""

    def test_the_marks_reach_the_answer(self, client, monkeypatch):
        mark = Stop(id=9, product_id=None, brand="Brand Gone", note=None, stopped_by=None,
                    stopped_at=datetime(2031, 3, 7, 22, 30, tzinfo=timezone.utc))
        store, headers = _login(monkeypatch, "viewer", ["inventory"], marks=[mark])
        assert client.get(PATH, headers=headers).status_code == 200
        assert store.stop_of(1, "brand gone") == {"id": 9, "brand": "Brand Gone", "since": "2031-03-08"}
        assert store.stop_of(1, "Other") is None

    def test_marks_that_cannot_be_read_refuse_the_answer(self, client, monkeypatch):
        store, headers = _login(monkeypatch, "admin")

        async def _broken():
            raise ConnectionError("the database is away")

        monkeypatch.setattr("core.purchase_stops.standing", _broken)
        response = client.get(PATH, headers=headers)
        assert response.status_code == 503
        assert response.json()["surface"] == "inventory"
        assert store.calls == []
