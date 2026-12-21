"""`GET /api/financial/overview`: the admin role and nobody else, the answer's
shape, its bounds, and a refused read.

The page names the business's pay, so it is gated on the admin role at its
include, as `/api/stock-margin` is — never on a tab a person who is not an
admin can be given. Sessions are forged as in
`tests/integration/test_stock_margin_permissions.py`; the reads are stubbed
with invented figures, so a 200 proves the route, the service and
`core.financial.assemble` answered in the contract's shape, and the reads
themselves are `tests/integration/test_financial_pg.py`'s.
"""
from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from core import financial as F
from core.repositories.financial import FinancialMixin
from tests.helpers.route_sweep import stores  # noqa: F401
from tests.helpers.tab_permissions import PLAIN_ID, _FakeStore, _cookie, _install_store
from web.main import app
from web.routes.auth import require_admin

PATH = "/api/financial/overview"
TODAY = date(2026, 3, 21)
STAMP = datetime(2026, 3, 21, 0, 26, tzinfo=timezone.utc)
D = Decimal

ANSWER_KEYS = {"as_of", "months", "partial_month", "groups", "freshness", "imports",
               "mapping", "by_month"}
MONTH_KEYS = {"month", "partial", "complete", "incomplete_reason", "revenue", "cogs",
              "expenses", "groups", "remainder", "taxes", "investments", "after_taxes",
              "types", "stock", "bank"}
ROW_KEYS = {"key", "type_id", "name", "group", "amount", "prev_amount", "hidden",
            "missing", "last_month", "last_amount"}
STOCK_KEYS = {"arrived", "arrived_estimated_share", "sold", "written_off", "on_hand_end",
              "on_hand_change", "paid_to_suppliers"}
BANK_KEYS = {"inflow", "outflow", "net", "outflow_linked", "outflow_unlinked",
             "eur_inflow", "eur_outflow"}
# Taken before any fixture replaces it.
REAL_BANK_READ = FinancialMixin.get_financial_bank


@pytest.fixture
def invented_reads(monkeypatch):
    """The ten reads, answering a quarter of invented figures."""
    monkeypatch.setattr(F, "kyiv_today", lambda now=None: TODAY)
    reads = {
        "get_financial_imports": {
            F.JOURNAL_TABLE: F.ImportState(STAMP, 0), F.STOCK_TABLE: F.ImportState(STAMP, 0),
            F.BANK_TABLE: F.ImportState(STAMP, 1),
            F.ORDER_EXPENSES_TABLE: F.ImportState(STAMP, 0, STAMP)},
        "get_financial_revenue": ({"2026-01": D("50000"), "2026-02": D("60000.50"),
                                   "2026-03": D("20000")}, date(2026, 3, 21)),
        "get_financial_cogs": {"2026-01": (D("20000"), D("1000")),
                               "2026-02": (D("25000"), D("500"))},
        "get_financial_order_expenses": {"2026-01": D("1500"), "2026-02": D("1700")},
        "get_financial_journal": ({
            "2025-12": {9: F.TypeMonth(D("20000"), 5)},
            "2026-01": {9: F.TypeMonth(D("21000"), 5), 18: F.TypeMonth(D("3000"), 4),
                        12: F.TypeMonth(D("900"), 1)},
            "2026-02": {9: F.TypeMonth(D("20500"), 5), 25: F.TypeMonth(D("700"), 1)},
        }, date(2026, 3, 18)),
        "get_financial_expense_types": {9: "Pay", 18: "Ads", 12: "Tax", 25: "Design"},
        "get_financial_receipts": ({"2026-02": F.Receipts(D("4000"), D("1000"))},
                                   date(2026, 3, 20)),
        "get_financial_edit_lines": [
            F.EditLine(1, 7, -2, D("100"), datetime(2026, 2, 3, 9, tzinfo=timezone.utc),
                       "2026-02")],
        "get_financial_stock_value": {"2026-01": D("90000"), "2026-02": D("91000")},
        "get_financial_bank": ({"2026-02": {"UAH": F.BankMonth(D("40000"), D("38000"),
                                                               D("9000"))}},
                               date(2026, 3, 21)),
    }
    mocks = {}
    for name, value in reads.items():
        mocks[name] = AsyncMock(return_value=value)
        monkeypatch.setattr(FinancialMixin, name, mocks[name])
    return mocks


# ─── Who may read it ─────────────────────────────────────────────────────────


@pytest.fixture
def client():
    return TestClient(app)


def _login(monkeypatch, role: str, allowed_features=None) -> dict:
    _install_store(monkeypatch, _FakeStore(role, allowed_features))
    return _cookie(PLAIN_ID, role)


class TestOnlyTheAdminRoleMayRead:
    @pytest.mark.parametrize("role", ["viewer", "editor"])
    def test_a_role_below_admin_is_refused(self, client, monkeypatch, invented_reads, role):
        assert client.get(PATH, headers=_login(monkeypatch, role)).status_code == 403
        assert not invented_reads["get_financial_imports"].await_count

    def test_every_tab_ticked_still_does_not_open_it(self, client, monkeypatch, invented_reads):
        from core.permissions import TAB_FEATURES

        headers = _login(monkeypatch, "editor", allowed_features=list(TAB_FEATURES))
        assert client.get(PATH, headers=headers).status_code == 403

    def test_no_session_is_401(self, client):
        assert client.get(PATH).status_code == 401

    def test_the_gate_is_the_role_and_no_tab(self):
        from tests.routes_helper import route_dependencies

        dependencies = set(route_dependencies(app, PATH, "GET"))
        assert require_admin in dependencies
        names = {getattr(dep, "__name__", "") for dep in dependencies}
        assert not names & {"check_permission", "check_any"}


# ─── What an admin gets ──────────────────────────────────────────────────────


class TestTheAnswer:
    def test_an_admin_gets_the_contract_s_shape(self, admin_client, invented_reads):
        response = admin_client.get(PATH, params={"months": 3})
        assert response.status_code == 200, response.text
        body = response.json()
        assert set(body) == ANSWER_KEYS
        assert body["as_of"] == "2026-03-21"
        assert body["months"] == ["2026-01", "2026-02", "2026-03"]
        assert body["partial_month"] == "2026-03"
        assert body["groups"] == ["internal", "delivery", "team", "ads", "store", "other",
                                  "writeoffs"]
        assert body["freshness"] == {"revenue": "2026-03-21", "journal": "2026-03-18",
                                     "stock": "2026-03-20", "bank": "2026-03-21"}
        assert body["imports"] == {
            "journal": {"last_ok_at": "2026-03-21T00:26:00Z", "failing": False},
            "stock": {"last_ok_at": "2026-03-21T00:26:00Z", "failing": False},
            "bank": {"last_ok_at": "2026-03-21T00:26:00Z", "failing": True},
        }
        assert all(set(m) == {"type_id", "name", "group"} for m in body["mapping"])
        for month in body["by_month"]:
            assert set(month) == MONTH_KEYS
            assert set(month["groups"]) == set(body["groups"])
            assert set(month["stock"]) == STOCK_KEYS
            assert set(month["bank"]) == BANK_KEYS
            assert month["types"] and all(set(r) == ROW_KEYS for r in month["types"])
            money = [month[k] for k in ("revenue", "cogs", "expenses", "remainder", "taxes",
                                        "investments", "after_taxes")]
            money += list(month["groups"].values()) + list(month["bank"].values())
            assert all(v is None or type(v) is int for v in money)

        january, february, march = body["by_month"]
        # 50 000 − 19 000 of goods − (1 000 internal + 1 500 delivery + 21 000 team + 3 000 ads)
        assert (january["complete"], january["remainder"]) == (True, 4500)
        assert january["after_taxes"] == january["remainder"] - 900
        assert (february["complete"], march["incomplete_reason"]) == (True, "partial")
        assert february["stock"]["arrived_estimated_share"] == 0.2
        assert {r["key"]: r["amount"] for r in february["types"]}["t25"] is None

    def test_the_window_reaches_each_read(self, admin_client, invented_reads):
        assert admin_client.get(PATH, params={"months": 3}).status_code == 200
        start, end = date(2026, 1, 1), date(2026, 3, 31)
        invented_reads["get_financial_revenue"].assert_awaited_once()
        assert invented_reads["get_financial_revenue"].await_args.args == (start, end)
        assert invented_reads["get_financial_cogs"].await_args.args == (start, end)
        # The month before the window: a first month's previous amounts and stock.
        assert invented_reads["get_financial_order_expenses"].await_args.args == (
            date(2025, 12, 1), end)
        assert invented_reads["get_financial_stock_value"].await_args.args == (
            date(2025, 12, 1), end)
        # Six months more of the journal, for the first months' completeness.
        lower, upper, tomorrow = invented_reads["get_financial_journal"].await_args.args
        assert lower == F.kyiv_midnight(date(2025, 7, 1))
        assert upper == F.kyiv_midnight(date(2026, 4, 1))
        assert tomorrow == F.kyiv_midnight(date(2026, 3, 22))
        lower, upper = invented_reads["get_financial_edit_lines"].await_args.args
        assert lower == F.kyiv_midnight(date(2025, 12, 29))

    def test_thirteen_months_by_default(self, admin_client, invented_reads):
        body = admin_client.get(PATH).json()
        assert len(body["months"]) == 13 and body["months"][0] == "2025-03"

    @pytest.mark.parametrize("months,status", [(1, 422), (26, 422), (2, 200), (25, 200)])
    def test_months_is_bounded(self, admin_client, invented_reads, months, status):
        assert admin_client.get(PATH, params={"months": months}).status_code == status


# ─── A read the database refuses ─────────────────────────────────────────────


class TestARefusedRead:
    def test_a_failed_engine_is_a_503_naming_financial(self, admin_client, stores, caplog):
        with caplog.at_level(logging.ERROR, logger="core.read_fallback"):
            response = admin_client.get(PATH)
        assert response.status_code == 503, response.text
        body = response.json()
        assert body["surface"] == "financial"
        assert body["error"] == "Service Unavailable"
        assert "connection refused" not in response.text
        assert stores.refusals()["financial"]["count"] == 1
        assert "read refused" in caplog.text

    def test_any_one_read_failing_is_the_same_refusal(
            self, admin_client, invented_reads, stores, monkeypatch):
        """The bank, read last, fails behind nine reads that answered: the
        whole answer is refused, never served without its bank block."""
        from core import pg_financial_read

        monkeypatch.setattr(FinancialMixin, "get_financial_bank", REAL_BANK_READ)
        monkeypatch.setattr(pg_financial_read, "fetch",
                            AsyncMock(side_effect=OSError("connection refused")))
        response = admin_client.get(PATH)
        assert response.status_code == 503
        assert response.json()["surface"] == "financial"
        assert invented_reads["get_financial_stock_value"].await_count == 1
