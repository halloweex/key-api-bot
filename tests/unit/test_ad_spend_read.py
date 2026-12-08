"""`GET /api/marketing/ad-spend` and the answer it builds (`core/ad_spend_read.py`).

The answer is built from `Readings` by a pure function, so the arithmetic is
pinned here on literals: the conversion day by day, a missing rate, a carried
one, the cost of a new customer, the campaigns and what they leave out. The
route is called through the app with the read faked: its 400s, its 503s, its
refusal and its gate. `tests/integration/test_ad_spend_pg.py` reads a real
Postgres.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Optional

import pytest
from fastapi.testclient import TestClient

from core import ad_spend_read as r
from core import meta_ads, read_fallback

D1, D2, D3 = date(2026, 10, 30), date(2026, 10, 31), date(2026, 11, 1)


def _account(account_id="1", currency="USD", synced_from=date(2023, 12, 1),
             synced_through: Optional[date] = D3):
    return r.Account("meta", account_id, "KS", currency, "Europe/Kiev", 1, synced_from,
                     synced_through, datetime(2026, 11, 2, 4, 10, tzinfo=timezone.utc))


def _line(day, spend, rate="41.5", rate_date=None, campaign=None, name=None, account_id="1",
          currency="USD"):
    return r.Line("meta", account_id, campaign, name, day, currency, Decimal(spend), 10, 1,
                  None if rate is None else Decimal(rate), rate_date or (day if rate else None))


def _readings(lines, people=None, accounts=None, first=D1, last=D3):
    return r.Readings(tuple(accounts or [_account()]), first, last, tuple(lines),
                      people or {})


def _answer(readings, granularity="daily", campaigns=False):
    return r.answer(readings, start=D1, end=D3, granularity=granularity,
                    campaigns=campaigns, configured=True)


class TestTheWindow:
    def test_it_is_cut_to_what_every_active_account_covers(self):
        """Kills: a day past an account's last pull answered as zero spend."""
        accounts = [_account("1", synced_through=D3), _account("2", synced_through=D2)]
        assert r.served_window(accounts, D1, date(2026, 11, 30), ["1", "2"]) == (D1, D2)
        assert r.served_window(accounts, D1, date(2026, 11, 30), ["1"]) == (D1, D3)

    def test_without_configuration_every_stored_account_counts(self):
        accounts = [_account("1", synced_through=D3), _account("2", synced_through=D2)]
        assert r.served_window(accounts, D1, D3, []) == (D1, D2)

    def test_nothing_covered_is_no_window(self):
        assert r.served_window([_account(synced_from=None, synced_through=None)],
                               D1, D3, ["1"]) == (None, None)
        assert r.served_window([_account()], date(2027, 1, 1), date(2027, 1, 31),
                               ["1"]) == (None, None)

    def test_monthly_buckets_are_cut_to_the_window(self):
        assert r.buckets(date(2026, 10, 15), date(2026, 12, 2), "monthly") == [
            ("2026-10", date(2026, 10, 15), date(2026, 10, 31)),
            ("2026-11", date(2026, 11, 1), date(2026, 11, 30)),
            ("2026-12", date(2026, 12, 1), date(2026, 12, 2))]
        assert [b[0] for b in r.buckets(D1, D3, "daily")] == [
            "2026-10-30", "2026-10-31", "2026-11-01"]


class TestTheAnswer:
    def test_each_day_is_converted_at_its_own_rate(self):
        """$10 at 41.5 and $20 at 42: ₴415 + ₴840. Kills: one rate for the
        period, or the dollars summed and converted once."""
        out = _answer(_readings([_line(D1, "10", "41.5"), _line(D2, "20", "42")]),
                      granularity="monthly")
        (october,) = [p for p in out["points"] if p["period"] == "2026-10"]
        assert october["spend_uah"] == 1255.0
        assert october["accounts"] == [{"platform": "meta", "account_id": "1",
                                        "currency": "USD", "spend": 30.0,
                                        "spend_uah": 1255.0}]

    def test_a_uah_account_needs_no_rate(self):
        out = _answer(_readings([_line(D1, "100.25", "1", currency="UAH")],
                                accounts=[_account(currency="UAH")]))
        assert out["points"][0]["spend_uah"] == 100.25

    def test_the_cost_of_a_new_customer(self):
        """₴1 255 over 5 people. Kills: the ratio over orders, or over
        another period's people."""
        out = _answer(_readings([_line(D1, "10", "41.5"), _line(D2, "20", "42")],
                                people={D1: 2, D2: 3, D3: 4}), granularity="monthly")
        october, november = out["points"]
        assert (october["new_customers"], october["cost_per_new_customer"]) == (5, 251.0)
        assert (november["new_customers"], november["spend_uah"],
                november["cost_per_new_customer"]) == (4, 0.0, 0.0)
        assert out["totals"]["new_customers"] == 9
        assert out["totals"]["cost_per_new_customer"] == round(1255 / 9, 2)

    def test_no_new_customers_is_no_cost(self):
        out = _answer(_readings([_line(D1, "10")]))
        assert out["points"][0]["cost_per_new_customer"] is None

    def test_a_missing_rate_is_unknown_never_zero(self):
        """Kills: a day with no NBU rate counted as ₴0."""
        out = _answer(_readings([_line(D1, "10", rate=None), _line(D2, "20", "42")],
                                people={D1: 1}), granularity="monthly")
        october = out["points"][0]
        assert october["spend_uah"] is None and october["cost_per_new_customer"] is None
        assert october["accounts"][0]["spend"] == 30.0
        assert out["rates"]["missing"] == [{"currency": "USD", "date": "2026-10-30"}]
        assert out["rates"]["missing_count"] == 1
        assert out["totals"]["spend_uah"] is None

    def test_a_carried_rate_is_named(self):
        out = _answer(_readings([_line(D2, "20", "42", rate_date=D1)]))
        assert out["rates"]["carried_forward"] == [
            {"currency": "USD", "date": "2026-10-31", "rate_date": "2026-10-30"}]
        assert out["points"][1]["spend_uah"] == 840.0

    def test_the_total_is_the_accounts_own_row_not_the_campaigns_sum(self):
        """₴415 total, campaigns listing $6 of the $10: the account is $10,
        and $4 is unlisted (an archived or deleted campaign). Kills: the
        campaigns summed into the total, or both grains added together."""
        lines = [_line(D1, "10"), _line(D1, "4", campaign="11", name="A"),
                 _line(D1, "2", campaign="22", name="B")]
        out = _answer(_readings(lines), campaigns=True)
        point = out["points"][0]
        assert point["spend_uah"] == 415.0
        assert [(c["campaign_id"], c["spend"]) for c in point["campaigns"]] == [
            ("11", 4.0), ("22", 2.0), (None, 4.0)]
        assert point["campaigns"][-1]["unlisted"] is True
        assert point["campaigns"][-1]["spend_uah"] == 166.0
        assert point["campaigns"][0]["spend_uah"] == 166.0

    def test_the_unlisted_part_is_counted_day_by_day(self):
        """A day whose campaigns are all listed leaves nothing; one with no
        campaign rows leaves its whole total, at its own rate. Kills: the
        remainder taken over the period at one rate."""
        lines = [_line(D1, "10", "40"), _line(D1, "10", "40", campaign="11"),
                 _line(D2, "5", "42")]
        out = _answer(_readings(lines), granularity="monthly", campaigns=True)
        (unlisted,) = [c for c in out["points"][0]["campaigns"] if c.get("unlisted")]
        assert (unlisted["spend"], unlisted["spend_uah"]) == (5.0, 210.0)

    def test_campaigns_only_when_asked(self):
        assert "campaigns" not in _answer(_readings([_line(D1, "10")]))["points"][0]

    def test_an_empty_window_answers_no_points(self):
        out = r.answer(r.Readings((_account(),), None, None, (), {}), start=D1, end=D3,
                       granularity="daily", campaigns=False, configured=False)
        assert out["points"] == [] and out["spend_through"] is None
        assert out["configured"] is False and len(out["accounts"]) == 1


# ─── The route ───────────────────────────────────────────────────────────────

def _fake_read(readings):
    async def read(start, end, *, campaigns, active_ids):
        return readings
    return read


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.setenv(meta_ads.TOKEN_ENV, "EAAtesttokenvalue1234567890abcdef")
    monkeypatch.setenv(meta_ads.ACCOUNTS_ENV, "act_1")


class TestTheRoute:
    def test_it_answers_the_period_asked(self, admin_client, monkeypatch, configured):
        monkeypatch.setattr(r, "read", _fake_read(_readings([_line(D1, "10")], people={D1: 2})))
        response = admin_client.get("/api/marketing/ad-spend", params={
            "start_date": D1.isoformat(), "end_date": D3.isoformat(), "granularity": "monthly"})
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["configured"] is True
        assert [p["period"] for p in body["points"]] == ["2026-10", "2026-11"]
        assert body["points"][0]["cost_per_new_customer"] == 207.5

    @pytest.mark.parametrize("params, field", [
        ({"granularity": "weekly"}, "granularity"),
        ({"start_date": "2026-02-30", "end_date": "2026-03-01"}, "start_date"),
        ({"period": "fortnight"}, "period"),
    ])
    def test_bad_input_is_a_400_naming_it(self, admin_client, monkeypatch, params, field):
        monkeypatch.setattr(r, "read", _fake_read(_readings([])))
        response = admin_client.get("/api/marketing/ad-spend", params=params)
        assert response.status_code == 400
        assert response.json()["detail"].startswith(f"{field}:")

    def test_nothing_imported_without_a_token_is_not_configured(self, admin_client,
                                                                 monkeypatch):
        monkeypatch.delenv(meta_ads.TOKEN_ENV, raising=False)
        monkeypatch.setattr(r, "read", _fake_read(r.Readings((), None, None, (), {})))
        response = admin_client.get("/api/marketing/ad-spend")
        assert response.status_code == 503
        assert response.json()["detail"] == "Meta ad spend is not configured"

    def test_nothing_imported_with_a_token_is_not_imported_yet(self, admin_client,
                                                                monkeypatch, configured):
        monkeypatch.setattr(r, "read", _fake_read(r.Readings((), None, None, (), {})))
        response = admin_client.get("/api/marketing/ad-spend")
        assert response.status_code == 503
        assert response.json()["detail"] == "Meta ad spend is not imported yet"

    def test_stored_spend_is_served_without_a_token(self, admin_client, monkeypatch):
        """The history is ours: a token removed does not hide it."""
        monkeypatch.delenv(meta_ads.TOKEN_ENV, raising=False)
        monkeypatch.setattr(r, "read", _fake_read(_readings([_line(D1, "10")])))
        response = admin_client.get("/api/marketing/ad-spend", params={
            "start_date": D1.isoformat(), "end_date": D3.isoformat()})
        assert response.status_code == 200 and response.json()["configured"] is False

    def test_a_failed_read_is_refused_naming_ad_spend(self, admin_client, monkeypatch,
                                                       fresh_read_fallback):
        async def down(*_a, **_k):
            raise OSError("connection refused")
        monkeypatch.setattr(r, "read", down)
        response = admin_client.get("/api/marketing/ad-spend")
        assert response.status_code == 503
        assert response.json()["surface"] == "ad_spend"
        assert "connection refused" not in response.text
        assert read_fallback.refusals()["ad_spend"]["count"] == 1


class TestTheGate:
    def test_a_viewer_without_marketing_is_refused(self, monkeypatch):
        from tests.helpers.tab_permissions import PLAIN_ID, _FakeStore, _cookie, _install_store
        from web.main import app

        _install_store(monkeypatch, _FakeStore("viewer", ["traffic"]))
        monkeypatch.setattr(r, "read", _fake_read(_readings([])))
        response = TestClient(app).get("/api/marketing/ad-spend",
                                       headers=_cookie(PLAIN_ID, "viewer"))
        assert response.status_code == 403

    def test_a_viewer_with_marketing_reads_it(self, monkeypatch):
        from tests.helpers.tab_permissions import PLAIN_ID, _FakeStore, _cookie, _install_store
        from web.main import app

        _install_store(monkeypatch, _FakeStore("viewer", ["marketing"]))
        monkeypatch.setattr(r, "read", _fake_read(_readings([_line(D1, "1")])))
        response = TestClient(app).get(
            "/api/marketing/ad-spend", headers=_cookie(PLAIN_ID, "viewer"),
            params={"start_date": D1.isoformat(), "end_date": (D1 + timedelta(days=1)).isoformat()})
        assert response.status_code == 200, response.text
