"""The goods no longer bought: revision 0045, `core/purchase_stops.py` and its
routes, on invented values — the repository is public.

The revision is read by replaying it against a recorder
(`tests/migration_replay.py`), so what is asserted is the SQL Alembic would
hand the server. The server's half — the indexes holding one standing mark,
two presses at once, the history kept — is
`tests/integration/test_purchase_stops_pg.py`. The routes run with the
module's reads and writes replaced, so nothing here needs a database; the
refusal of a failed read is the route sweep's (`test_read_fallback_http.py`).
"""
from __future__ import annotations

import re
import time
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from core import purchase_stops as ps
from core.exceptions import ValidationError
from tests import migration_replay as replay

REV_ID = "0045_purchase_stops"
BEFORE = "0044_k2_catalogue_live"
AT = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)


def _module():
    return replay.load(replay.VERSIONS / f"{REV_ID}.py")


def _up():
    return replay.statements(_module(), "upgrade")


def _sql() -> str:
    return re.sub(r"--[^\n]*", "", "\n".join(_up()))


# ─── the revision ────────────────────────────────────────────────────────────

class TestTheRevision:
    def test_it_follows_0044_and_is_in_the_lineage_the_code_requires(self):
        """Kills: 0045 hung off anything but 0044, or left out of the
        lineage. It was the head until 0046, the bank statement, which
        follows it (`tests/unit/test_bank_statement_revision.py`)."""
        from core import pg

        rev = _module()
        assert rev.revision == REV_ID and rev.down_revision == BEFORE
        lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
        assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]

    def test_it_creates_the_one_table_idempotently(self):
        sql = _sql()
        created = re.findall(r"CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?([\w.]+)", sql, re.I)
        assert created == [("IF NOT EXISTS ", "app.purchase_stops")]
        assert _module().TABLES == ("app.purchase_stops",)
        state = replay.apply({}, _up())
        assert set(state) == {"app.purchase_stops"}
        assert "core.purchase_stops" in (state["app.purchase_stops"] or "")

    def test_a_mark_is_a_product_or_a_brand_and_one_stands_for_each(self):
        """Kills: a mark that is both or neither, a brand with no key, or a
        second standing mark for one product or one brand."""
        sql = " ".join(_sql().split())
        assert "CHECK ((product_id IS NULL) <> (brand IS NULL))" in sql
        assert "CHECK ((brand IS NULL) = (brand_key IS NULL))" in sql
        assert ("CREATE UNIQUE INDEX IF NOT EXISTS purchase_stops_product_standing "
                "ON app.purchase_stops (product_id) "
                "WHERE restored_at IS NULL AND product_id IS NOT NULL") in sql
        assert ("CREATE UNIQUE INDEX IF NOT EXISTS purchase_stops_brand_standing "
                "ON app.purchase_stops (brand_key) "
                "WHERE restored_at IS NULL AND brand_key IS NOT NULL") in sql

    def test_its_first_rows_are_the_owner_s_decisions_into_an_empty_table_only(self):
        """Kills: a decision left out, the brand keyed otherwise than the
        module keys it, or the insert run again into a table where somebody
        has since restored one of them."""
        rev = _module()
        assert rev.HEMP_SEED_LINE == (449, 450, 451, 452, 437, 439, 442, 444, 744)
        assert rev.BAKUCHINOL_EYE_CREAM_20_20 == 447
        assert rev.ORGAHUE == "Orgahue"
        (insert,) = [s for s in _up() if "INSERT" in s.upper()]
        for product in (*rev.HEMP_SEED_LINE, rev.BAKUCHINOL_EYE_CREAM_20_20):
            assert re.search(rf"\({product}, NULL", insert), product
        assert f"'Orgahue', '{ps.brand_key('Orgahue')}'" in insert
        assert insert.rstrip().endswith("WHERE NOT EXISTS (SELECT 1 FROM app.purchase_stops)")
        assert "1079" not in insert        # the EMS Lift Pro stays

    def test_it_writes_nothing_else(self):
        sql = re.sub(r"'(?:[^']|'')*'", "''", _sql()).upper()
        for word in ("CREATE SCHEMA", "GRANT", "REVOKE", "UPDATE", "DELETE",
                     "ALTER", "DROP", "TRUNCATE"):
            assert not re.search(rf"\b{word}\b", sql), word

    def test_the_bound_is_stated(self):
        doc = _module().__doc__ or ""
        assert "BOUND" in doc and "dozens a year" in doc

    def test_the_downgrade_keeps_the_table(self):
        """The marks are people's decisions. Kills: any statement in the
        downgrade, a DROP above all."""
        assert replay.statements(_module(), "downgrade") == []


# ─── one writer ──────────────────────────────────────────────────────────────

def test_the_table_has_one_writer():
    """Read off the walk over every tree a container runs. Kills: a route, a
    script or the bot writing a mark of its own."""
    from tests.helpers.write_walk import _CAPTURE_WALKED, _Walk

    writers = {key for key, targets in _Walk(_CAPTURE_WALKED).writers().items()
               if "app.purchase_stops" in targets}
    assert writers == {("core/purchase_stops.py", "stop"),
                       ("core/purchase_stops.py", "restore")}


# ─── the body ────────────────────────────────────────────────────────────────

class TestTheBody:
    def test_a_product(self):
        assert ps.parse({"productId": 447}) == ps.StopIn(447, None, None)

    def test_a_brand_and_a_note_trimmed(self):
        assert ps.parse({"brand": "  Orgahue ", "note": "  gone  "}) == \
            ps.StopIn(None, "Orgahue", "gone")

    def test_an_empty_note_is_none(self):
        assert ps.parse({"productId": 1, "note": "   "}).note is None

    @pytest.mark.parametrize("payload,field", [
        ([447], "body"),
        (None, "body"),
        ({}, "productId"),
        ({"productId": 1, "brand": "A"}, "productId"),
        ({"productId": True}, "productId"),
        ({"productId": 0}, "productId"),
        ({"productId": "447"}, "productId"),
        ({"productId": 2 ** 31}, "productId"),
        ({"brand": "   "}, "brand"),
        ({"brand": 5}, "brand"),
        ({"brand": "x" * 201}, "brand"),
        ({"brand": "a\x00b"}, "brand"),
        ({"productId": 1, "note": "x" * 501}, "note"),
        ({"productId": 1, "note": 3}, "note"),
        ({"productId": 1, "note": "a\x00"}, "note"),
        ({"productId": 1, "why": "x"}, "why"),
    ])
    def test_what_is_refused_names_its_field(self, payload, field):
        with pytest.raises(ValidationError) as refused:
            ps.parse(payload)
        assert refused.value.field == field


# ─── which mark stops a good ─────────────────────────────────────────────────

def mark(id_, *, product=None, brand=None, by=None):
    return ps.Stop(id=id_, product_id=product, brand=brand, note=None,
                   stopped_by=by, stopped_at=AT)


class TestWhichMarkStopsAGood:
    STOPS = ps.Stops((mark(1, brand="Orgahue"), mark(2, product=447), mark(3, product=853)))

    def test_a_product_s_own_mark_comes_before_its_brand_s(self):
        assert self.STOPS.of(853, "Orgahue").id == 3

    def test_a_brand_is_the_same_casefolded_and_stripped(self):
        assert self.STOPS.of(846, "  ORGAHUE ").id == 1
        assert ps.brand_key(" СОНЦЕ ") == "сонце"     # Cyrillic folds too, in Python

    def test_neither_is_none(self):
        assert self.STOPS.of(1079, "LALARECIPE") is None
        assert self.STOPS.of(None, None) is None
        assert not self.STOPS.stopped(1, "")

    def test_the_rows_as_the_driver_returns_them(self):
        stops = ps.from_rows([(7, None, "Orgahue", "gone", 42, AT, None),
                              (8, 447, None, None, None, AT, "Eye Cream")])
        assert stops.marks == (
            ps.Stop(7, None, "Orgahue", "gone", 42, AT),
            ps.Stop(8, 447, None, None, None, AT, "Eye Cream"))

    def test_who_marked_it_is_only_ever_you_or_not(self):
        m = mark(5, product=447, by=42)
        assert m.to_json(42) == {"id": 5, "productId": 447, "name": None, "brand": None,
                                 "note": None, "stoppedAt": AT.isoformat(), "stoppedByMe": True}
        assert m.to_json(43)["stoppedByMe"] is False
        assert m.to_json(None)["stoppedByMe"] is False
        assert mark(6, product=1).to_json(None)["stoppedByMe"] is False
        assert "stoppedBy" not in m.to_json(42)


# ─── the routes ──────────────────────────────────────────────────────────────

PATH = "/api/assortment/stops"
VIEWER_ID = 555_000_455


class _Users:
    def __init__(self, role, allowed_features):
        self._row = {"status": "approved", "role": role, "allowed_features": allowed_features}

    async def get_user(self, uid):
        return self._row


@pytest.fixture
def routes(monkeypatch):
    """A client, and what the routes asked of the module, which keeps two
    standing marks and touches no database."""
    from core.permissions import invalidate_permissions_cache
    from web.main import app
    from web.ratelimit import limiter

    calls = []

    async def standing():
        calls.append(("standing",))
        return ps.Stops((mark(5, product=447, by=VIEWER_ID), mark(6, brand="Orgahue")))

    async def stop(data, *, by):
        calls.append(("stop", data, by))
        return mark(9, product=data.product_id, brand=data.brand, by=by), True

    async def restore(stop_id, *, by):
        calls.append(("restore", stop_id, by))
        if stop_id != 5:
            raise ps.StopNotFound(stop_id)

    monkeypatch.setattr(ps, "standing", standing)
    monkeypatch.setattr(ps, "stop", stop)
    monkeypatch.setattr(ps, "restore", restore)
    invalidate_permissions_cache()
    limiter.reset()
    yield TestClient(app), calls
    limiter.reset()
    invalidate_permissions_cache()


def _signed_in(monkeypatch, role, allowed_features=None, user_id=VIEWER_ID) -> dict:
    from web.routes.auth import SESSION_COOKIE, create_session_data, session_serializer

    users = _Users(role, allowed_features)

    async def get_store():
        return users

    monkeypatch.setattr("core.store.get_store", get_store)
    data = create_session_data(
        {"id": str(user_id), "first_name": "Test", "last_name": "User",
         "username": "tester", "auth_date": str(int(time.time()))},
        role=role)
    return {"Cookie": f"{SESSION_COOKIE}={session_serializer.dumps(data)}"}


class TestTheRoutes:
    def test_the_tab_lists_the_marks_and_says_which_are_yours(self, routes, monkeypatch):
        client, _ = routes
        response = client.get(PATH, headers=_signed_in(monkeypatch, "viewer", ["inventory"]))
        assert response.status_code == 200
        assert [(s["id"], s["stoppedByMe"]) for s in response.json()["stops"]] == [(5, True), (6, False)]

    def test_without_the_tab_nothing(self, routes, monkeypatch):
        client, calls = routes
        assert client.get(PATH, headers=_signed_in(monkeypatch, "viewer", ["dashboard"])).status_code == 403
        assert calls == []

    def test_a_viewer_may_not_mark_nor_bring_back(self, routes, monkeypatch):
        client, calls = routes
        headers = _signed_in(monkeypatch, "viewer", ["inventory"])
        assert client.post(PATH, json={"productId": 447}, headers=headers).status_code == 403
        assert client.delete(f"{PATH}/5", headers=headers).status_code == 403
        assert calls == []

    def test_an_editor_with_the_tab_marks_a_brand(self, routes, monkeypatch):
        client, calls = routes
        headers = _signed_in(monkeypatch, "editor", ["inventory"])
        response = client.post(PATH, json={"brand": " Orgahue ", "note": "gone"}, headers=headers)
        assert response.status_code == 200
        assert response.json()["created"] is True
        assert response.json()["stop"]["brand"] == "Orgahue"
        assert response.json()["stop"]["stoppedByMe"] is True
        assert calls == [("stop", ps.StopIn(None, "Orgahue", "gone"), VIEWER_ID)]

    def test_an_admin_brings_a_good_back(self, routes, monkeypatch):
        client, calls = routes
        response = client.delete(f"{PATH}/5", headers=_signed_in(monkeypatch, "admin"))
        assert response.status_code == 200
        assert response.json() == {"restored": True, "id": 5}
        assert calls == [("restore", 5, VIEWER_ID)]

    def test_bringing_back_what_does_not_stand_is_404(self, routes, monkeypatch):
        client, _ = routes
        assert client.delete(f"{PATH}/6", headers=_signed_in(monkeypatch, "admin")).status_code == 404

    @pytest.mark.parametrize("body,field", [
        (b"not json", "body"),
        (b'{"productId": 1, "brand": "A"}', "productId"),
        (b'{"brand": "A", "colour": "red"}', "colour"),
    ])
    def test_a_bad_body_is_400_naming_its_field(self, routes, monkeypatch, body, field):
        client, calls = routes
        response = client.post(PATH, content=body, headers={
            **_signed_in(monkeypatch, "admin"), "Content-Type": "application/json"})
        assert response.status_code == 400
        assert response.json()["detail"].startswith(f"{field}: ")
        assert calls == []

    def test_an_id_past_its_column_is_400(self, routes, monkeypatch):
        client, calls = routes
        response = client.delete(f"{PATH}/{2 ** 63}", headers=_signed_in(monkeypatch, "admin"))
        assert response.status_code == 400
        assert response.json()["detail"].startswith("stop_id: ")
        assert calls == []
