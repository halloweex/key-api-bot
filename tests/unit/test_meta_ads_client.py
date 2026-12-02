"""The Graph API client for the ad spend import (`core/meta_ads.py`).

Against `tests/helpers/meta_ads_fakes.FakeMeta` over `httpx.MockTransport`:
nothing leaves the process, and `sleep` is a recorder, so no test waits.
Each test names the mutation it kills.
"""
from __future__ import annotations

import json
import logging
from datetime import date, timedelta
from decimal import Decimal

import httpx
import pytest

from core import meta_ads as m
from tests.helpers.meta_ads_fakes import (
    ACCOUNT, APP_SECRET, PROOF, TOKEN, FakeMeta, Sleeps, buc_usage, meta_error,
)

DAY = date(2026, 11, 3)


def _client(meta, *, secret: str = "", sleeps=None, budget: float = m.WAIT_BUDGET_S):
    http = httpx.AsyncClient(transport=httpx.MockTransport(meta))
    api = m.MetaAdsClient(http, TOKEN, secret=secret, version="v27.0",
                          sleep=sleeps or Sleeps(), wait_budget_s=budget)
    return http, api


def _days(first: date, count: int):
    return [first + timedelta(days=i) for i in range(count)]


# ─── The token ───────────────────────────────────────────────────────────────

class TestTheToken:
    @pytest.mark.asyncio
    async def test_it_goes_in_the_bearer_header_and_never_in_the_url(self):
        """Kills: the token sent as `access_token=` in the query string."""
        meta = FakeMeta()
        http, api = _client(meta)
        async with http:
            await api.account(ACCOUNT)
        (request,) = meta.requests
        assert request.headers["authorization"] == f"Bearer {TOKEN}"
        assert TOKEN not in str(request.url)
        assert "access_token" not in dict(request.url.params)

    @pytest.mark.asyncio
    async def test_a_next_link_carrying_a_token_is_followed_without_it(self):
        """Meta writes the token into `paging.next` when it came as a
        parameter. Kills: following `next` as Meta wrote it."""
        meta = FakeMeta(page_size=2, totals={d: ("1.00", 10, 1) for d in _days(DAY, 5)})
        http, api = _client(meta)
        async with http:
            rows = await api.insights(ACCOUNT, DAY, DAY + timedelta(days=4), level="account",
                                      currency="USD")
        assert len(rows) == 5
        assert len(meta.requests) == 3
        for request in meta.requests:
            assert TOKEN not in str(request.url)
            assert request.headers["authorization"] == f"Bearer {TOKEN}"

    @pytest.mark.asyncio
    async def test_it_is_in_no_log_line_and_no_exception(self, caplog):
        """Meta quotes a malformed token back in its message, and httpx logs
        every request at INFO. Kills: a message taken from Meta unredacted, a
        token in a URL httpx logs, a client whose repr carries it."""
        meta = FakeMeta(queued=[meta_error(
            190, 463, message=f"Error validating access token: Malformed access token {TOKEN}")])
        http, api = _client(meta, secret=APP_SECRET)
        with caplog.at_level(logging.DEBUG):
            async with http:
                with pytest.raises(m.MetaAuthError) as raised:
                    await api.account(ACCOUNT)
        text = caplog.text + str(raised.value) + repr(raised.value) + repr(api)
        assert TOKEN not in text
        assert APP_SECRET not in text
        assert "[redacted]" in str(raised.value)
        assert raised.value.__cause__ is None and raised.value.__suppress_context__

    def test_redact_takes_out_every_shape(self):
        """Kills: one of the four shapes left in."""
        text = (f"token {TOKEN} url ?access_token=abc123&x=1 proof appsecret_proof=f00 "
                f"header Bearer xyz.789 other EAAZZZZZZZZZZZZZZZZZZZZ")
        out = m.redact(text, (TOKEN,))
        for secret in (TOKEN, "abc123", "f00", "xyz.789", "EAAZZZZZZZZZZZZZZZZZZZZ"):
            assert secret not in out
        assert out.count("[redacted]") == 5


class TestTheAppSecretProof:
    def test_it_is_hmac_sha256_of_the_token_keyed_by_the_secret(self):
        """The literal is OpenSSL's, not this code's. Kills: key and message
        swapped, another digest, base64 rather than hex."""
        assert m.appsecret_proof(TOKEN, APP_SECRET) == PROOF

    @pytest.mark.asyncio
    async def test_every_request_carries_it_when_the_secret_is_set(self):
        meta = FakeMeta(page_size=1, totals={d: ("1.00", 1, 1) for d in _days(DAY, 2)})
        http, api = _client(meta, secret=APP_SECRET)
        async with http:
            await api.account(ACCOUNT)
            await api.insights(ACCOUNT, DAY, DAY + timedelta(days=1), level="account",
                               currency="USD")
        assert len(meta.requests) == 3
        assert all(dict(r.url.params)["appsecret_proof"] == PROOF for r in meta.requests)

    @pytest.mark.asyncio
    async def test_no_secret_no_proof(self):
        meta = FakeMeta()
        http, api = _client(meta)
        async with http:
            await api.account(ACCOUNT)
        assert "appsecret_proof" not in dict(meta.requests[0].url.params)


# ─── The request and its pages ───────────────────────────────────────────────

class TestTheInsightsRequest:
    @pytest.mark.asyncio
    async def test_it_asks_one_day_a_row_over_the_range(self):
        """Kills: a level, the daily increment, the range or a field dropped."""
        meta = FakeMeta(campaigns={("111", DAY): ("Spring", "12.50", 100, 3)})
        http, api = _client(meta)
        async with http:
            rows = await api.insights(ACCOUNT, DAY, DAY + timedelta(days=6), level="campaign",
                                      currency="USD")
        params = dict(meta.requests[0].url.params)
        assert meta.requests[0].url.path == f"/v27.0/act_{ACCOUNT}/insights"
        assert params["level"] == "campaign"
        assert params["time_increment"] == "1"
        assert json.loads(params["time_range"]) == {"since": "2026-11-03", "until": "2026-11-09"}
        assert set(params["fields"].split(",")) == {
            "campaign_id", "campaign_name", "spend", "impressions", "clicks",
            "account_currency", "date_start", "date_stop"}
        assert rows == [m.SpendRow("111", "Spring", DAY, "USD", Decimal("12.50"), 100, 3)]

    @pytest.mark.asyncio
    async def test_pagination_reads_every_page_in_order(self):
        """Kills: the first page only, or a page read twice."""
        days = _days(DAY, 7)
        meta = FakeMeta(page_size=3, totals={d: (f"{i}.00", i, 0) for i, d in enumerate(days)})
        http, api = _client(meta)
        async with http:
            rows = await api.insights(ACCOUNT, days[0], days[-1], level="account", currency="USD")
        assert [r.date for r in rows] == days
        assert [dict(r.url.params).get("after") for r in meta.requests] == [None, "3", "6"]

    @pytest.mark.asyncio
    async def test_a_next_link_off_the_graph_host_is_refused(self):
        """Kills: the token sent wherever a payload points."""
        def redirecting(request: httpx.Request) -> httpx.Response:
            if request.url.host != "graph.facebook.com":
                raise AssertionError("the client followed a link off Meta")
            return httpx.Response(200, json={"data": [], "paging": {
                "next": "https://evil.example/v27.0/act_1/insights?after=1"}})
        http = httpx.AsyncClient(transport=httpx.MockTransport(redirecting))
        api = m.MetaAdsClient(http, TOKEN, sleep=Sleeps())
        async with http:
            with pytest.raises(m.MetaBadPayload):
                await api.insights(ACCOUNT, DAY, DAY, level="account", currency="USD")

    @pytest.mark.asyncio
    async def test_the_account_facts(self):
        meta = FakeMeta(currency="UAH", timezone="Europe/Kiev", name="KS")
        http, api = _client(meta)
        async with http:
            account = await api.account(ACCOUNT)
        assert dict(meta.requests[0].url.params)["fields"] == \
            "name,currency,timezone_name,account_status"
        assert account == m.AdAccount(ACCOUNT, "KS", "UAH", "Europe/Kiev", 1)
        assert account.status_label == "active"


# ─── Throttling ──────────────────────────────────────────────────────────────

class TestThrottling:
    @pytest.mark.asyncio
    async def test_backoff_doubles_and_then_answers(self):
        """Code 17, twice, then an answer. Kills: no retry, or a fixed delay."""
        meta = FakeMeta(queued=[meta_error(17, 2446079), meta_error(17, 2446079)])
        sleeps = Sleeps()
        http, api = _client(meta, sleeps=sleeps)
        async with http:
            await api.account(ACCOUNT)
        assert sleeps.calls == [m.BASE_DELAY_S, m.BASE_DELAY_S * 2]
        assert api.requests == 3

    @pytest.mark.asyncio
    async def test_meta_s_own_estimate_is_the_wait(self):
        """80000 (ads_insights' business use case) with
        `estimated_time_to_regain_access` of 2 minutes. Kills: the header
        ignored."""
        meta = FakeMeta(queued=[meta_error(80000, 2446079, headers=buc_usage(pct=100, regain_min=2))])
        sleeps = Sleeps()
        http, api = _client(meta, sleeps=sleeps)
        async with http:
            await api.account(ACCOUNT)
        # Meta's two minutes, and no pace on top of them.
        assert sleeps.calls == [120.0]

    @pytest.mark.asyncio
    async def test_a_throttled_answers_usage_does_not_pace_what_follows(self):
        """The answer that got in carries no usage header. Kills: the 100 %
        of the refused answer pacing every later request until the budget
        runs out."""
        meta = FakeMeta(queued=[meta_error(17, headers=buc_usage(pct=100))])
        sleeps = Sleeps()
        http, api = _client(meta, sleeps=sleeps)
        async with http:
            for _ in range(5):
                await api.account(ACCOUNT)
        assert sleeps.calls == [m.BASE_DELAY_S]

    @pytest.mark.asyncio
    async def test_a_wait_longer_than_allowed_gives_up_at_once(self):
        """Kills: a job holding the scheduler for an hour on Meta's word."""
        meta = FakeMeta(queued=[meta_error(613, 1487742, headers=buc_usage(pct=100, regain_min=45))])
        sleeps = Sleeps()
        http, api = _client(meta, sleeps=sleeps)
        async with http:
            with pytest.raises(m.MetaThrottled):
                await api.account(ACCOUNT)
        assert sleeps.calls == []

    @pytest.mark.asyncio
    async def test_attempts_are_bounded(self):
        """Kills: retrying for ever."""
        meta = FakeMeta(queued=[meta_error(4, 1504022) for _ in range(10)])
        sleeps = Sleeps()
        http, api = _client(meta, sleeps=sleeps)
        async with http:
            with pytest.raises(m.MetaThrottled):
                await api.account(ACCOUNT)
        assert api.requests == m.THROTTLE_ATTEMPTS
        assert len(sleeps.calls) == m.THROTTLE_ATTEMPTS - 1
        assert all(s <= m.MAX_DELAY_S for s in sleeps.calls)

    @pytest.mark.asyncio
    async def test_the_waits_have_a_budget(self):
        """Kills: unbounded total waiting across many throttled calls."""
        meta = FakeMeta(queued=[meta_error(17) for _ in range(10)])
        http, api = _client(meta, budget=12.0)
        async with http:
            with pytest.raises(m.MetaThrottled, match="budget"):
                await api.account(ACCOUNT)
        assert api.waited_s <= 12.0

    @pytest.mark.asyncio
    async def test_high_usage_slows_the_next_request(self):
        """Usage at 80 % on one answer: the next request waits first. Kills:
        the usage headers read and ignored."""
        meta = FakeMeta(headers=buc_usage(pct=80))
        sleeps = Sleeps()
        http, api = _client(meta, sleeps=sleeps)
        async with http:
            await api.account(ACCOUNT)
            assert sleeps.calls == []
            await api.account(ACCOUNT)
        assert sleeps.calls == [m.PACE_DELAY_S]

    def test_usage_is_read_from_every_header_meta_sends(self):
        headers = {
            **buc_usage(pct=12, regain_min=3),
            "x-fb-ads-insights-throttle": json.dumps({"app_id_util_pct": 40, "acc_id_util_pct": 91}),
            "x-ad-account-usage": json.dumps({"acc_id_util_pct": 9.5}),
        }
        assert m.read_usage(headers) == m.Usage(pct=91.0, regain_s=180.0)
        assert m.read_usage({}) is None
        assert m.read_usage({"x-business-use-case-usage": "not json"}) is None


# ─── The refusals ────────────────────────────────────────────────────────────

class TestTheRefusals:
    @pytest.mark.parametrize("status, code, subcode, expected", [
        (400, 190, 463, m.MetaAuthError),       # expired
        (400, 190, 467, m.MetaAuthError),       # invalid
        (400, 102, None, m.MetaAuthError),
        (401, None, None, m.MetaAuthError),
        (403, 200, None, m.MetaPermissionError),  # no ads_read
        (400, 10, None, m.MetaPermissionError),
        (400, 100, 33, m.MetaAccountNotFound),   # no such account, or not visible
        (404, 803, None, m.MetaAccountNotFound),
        (400, 2635, None, m.MetaVersionDeprecated),
        (400, 3018, None, m.MetaRangeTooOld),
        (400, 100, 1487534, m.MetaTooMuchData),
        (400, 100, None, m.MetaRequestError),     # a bad parameter
    ])
    @pytest.mark.asyncio
    async def test_each_is_its_own_class_and_none_is_retried(self, status, code, subcode, expected):
        """Kills: every refusal one class, or a refusal retried."""
        response = (meta_error(code, subcode, status=status) if code is not None
                    else httpx.Response(status, text="denied"))
        meta = FakeMeta(queued=[response])
        sleeps = Sleeps()
        http, api = _client(meta, sleeps=sleeps)
        async with http:
            with pytest.raises(m.MetaError) as raised:
                await api.account(ACCOUNT)
        assert type(raised.value) is expected
        assert raised.value.code == code and raised.value.subcode == subcode
        assert sleeps.calls == [] and api.requests == 1

    def test_the_classes_are_distinct(self):
        classes = {m.MetaAuthError, m.MetaPermissionError, m.MetaAccountNotFound,
                   m.MetaVersionDeprecated, m.MetaRangeTooOld, m.MetaTooMuchData,
                   m.MetaThrottled, m.MetaUnavailable, m.MetaRequestError, m.MetaBadPayload}
        assert len(classes) == 10
        assert all(issubclass(c, m.MetaError) for c in classes)

    @pytest.mark.asyncio
    async def test_code_1_asking_for_less_data_is_too_much_data(self):
        """Meta's "Please reduce the amount of data you're asking for" comes as
        code 1. Kills: it retried as a transient fault instead of split."""
        meta = FakeMeta(queued=[meta_error(
            1, 99, status=500, message="Please reduce the amount of data you're asking for, "
                                       "then retry your request")])
        sleeps = Sleeps()
        http, api = _client(meta, sleeps=sleeps)
        async with http:
            with pytest.raises(m.MetaTooMuchData):
                await api.account(ACCOUNT)
        assert sleeps.calls == [] and api.requests == 1

    @pytest.mark.asyncio
    async def test_a_server_error_is_retried_then_unavailable(self):
        meta = FakeMeta(queued=[httpx.Response(502, text="<html>bad gateway</html>")
                                for _ in range(5)])
        sleeps = Sleeps()
        http, api = _client(meta, sleeps=sleeps)
        async with http:
            with pytest.raises(m.MetaUnavailable):
                await api.account(ACCOUNT)
        assert api.requests == m.TRANSIENT_ATTEMPTS

    @pytest.mark.asyncio
    async def test_a_network_error_is_retried_then_answers(self):
        calls = []

        def flaky(request: httpx.Request) -> httpx.Response:
            calls.append(request)
            if len(calls) < 3:
                raise httpx.ConnectError("refused", request=request)
            return FakeMeta()(request)
        sleeps = Sleeps()
        http = httpx.AsyncClient(transport=httpx.MockTransport(flaky))
        api = m.MetaAdsClient(http, TOKEN, sleep=sleeps)
        async with http:
            account = await api.account(ACCOUNT)
        assert account.currency == "USD"
        assert sleeps.calls == [m.BASE_DELAY_S, m.BASE_DELAY_S * 2]

    @pytest.mark.asyncio
    async def test_a_timeout_is_too_much_data(self):
        def slow(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("slow", request=request)
        http = httpx.AsyncClient(transport=httpx.MockTransport(slow))
        api = m.MetaAdsClient(http, TOKEN, sleep=Sleeps())
        async with http:
            with pytest.raises(m.MetaTooMuchData):
                await api.account(ACCOUNT)


# ─── Too much at once: the range is halved ───────────────────────────────────

class TestSplitting:
    @pytest.mark.asyncio
    async def test_a_range_meta_refuses_is_asked_in_halves(self):
        """A 9-day range where Meta takes at most 3 days at once: every day
        comes back once, and no range asked is longer than one Meta took.
        Kills: no split, or a day lost or doubled at a split."""
        days = _days(DAY, 9)
        meta = FakeMeta(too_much_over=3,
                        totals={d: ("2.00", 1, 0) for d in days},
                        campaigns={("7", d): ("C", "1.00", 1, 0) for d in days})
        http, api = _client(meta)
        async with http:
            rows = await api.daily_spend(ACCOUNT, days[0], days[-1], currency="USD")
        assert sorted(r.date for r in rows if r.campaign_id is None) == days
        assert sorted(r.date for r in rows if r.campaign_id == "7") == days
        answered = [r for r in meta.ranges("account") if (r[1] - r[0]).days + 1 <= 3]
        covered = sorted(d for first, last in answered
                         for d in _days(first, (last - first).days + 1))
        assert covered == days

    @pytest.mark.asyncio
    async def test_one_day_still_too_much_is_raised(self):
        meta = FakeMeta(too_much_over=0)
        http, api = _client(meta)
        async with http:
            with pytest.raises(m.MetaTooMuchData):
                await api.daily_spend(ACCOUNT, DAY, DAY + timedelta(days=1), currency="USD")


# ─── What an answer may hold ─────────────────────────────────────────────────

class TestTheRows:
    def _row(self, **over):
        row = {"account_currency": "USD", "spend": "3.10", "impressions": "50",
               "clicks": "2", "date_start": "2026-11-03", "date_stop": "2026-11-03"}
        row.update(over)
        return row

    def _parse(self, *rows, level="account"):
        return m.parse_insights(list(rows), level=level, since=DAY, until=DAY + timedelta(days=1),
                                currency="UAH")

    def test_a_row_is_one_day_inside_the_range(self):
        with pytest.raises(m.MetaBadPayload):
            self._parse(self._row(date_stop="2026-11-04"))
        with pytest.raises(m.MetaBadPayload):
            self._parse(self._row(date_start="2026-11-09", date_stop="2026-11-09"))

    @pytest.mark.parametrize("spend", ["-1", "abc", "1e40", "NaN"])
    def test_money_out_of_range_is_refused(self, spend):
        with pytest.raises(m.MetaBadPayload):
            self._parse(self._row(spend=spend))

    def test_more_than_two_places_is_kept_to_the_cent(self):
        (row,) = self._parse(self._row(spend="1.005"))
        assert row.spend == Decimal("1.00")

    def test_a_missing_currency_is_the_accounts(self):
        (row,) = self._parse(self._row(account_currency=None))
        assert row.currency == "UAH"

    def test_two_different_rows_for_one_day_are_refused(self):
        with pytest.raises(m.MetaBadPayload):
            self._parse(self._row(), self._row(spend="9.99"))
        assert len(self._parse(self._row(), self._row())) == 1

    def test_a_campaign_row_names_its_campaign(self):
        with pytest.raises(m.MetaBadPayload):
            self._parse(self._row(campaign_id="abc"), level="campaign")
        (row,) = self._parse(self._row(campaign_id="120200000000001", campaign_name="BF"),
                             level="campaign")
        assert (row.campaign_id, row.campaign_name) == ("120200000000001", "BF")


# ─── Configuration ───────────────────────────────────────────────────────────

class TestConfiguration:
    def test_account_ids_are_parsed_and_a_bad_one_dropped(self, caplog):
        with caplog.at_level(logging.WARNING, logger="core.meta_ads"):
            ids = m.parse_account_ids(" act_123, 456 ,,abc, 123, act_7x ")
        assert ids == ("123", "456")
        assert "abc" in caplog.text

    def test_configured_needs_a_token_and_an_account(self, monkeypatch):
        monkeypatch.setenv(m.TOKEN_ENV, TOKEN)
        monkeypatch.setenv(m.ACCOUNTS_ENV, "")
        assert not m.configured()
        monkeypatch.setenv(m.ACCOUNTS_ENV, "act_1")
        assert m.configured()
        monkeypatch.setenv(m.TOKEN_ENV, " ")
        assert not m.configured()

    def test_the_version_defaults_to_the_newest_and_refuses_a_typo(self, monkeypatch):
        monkeypatch.delenv(m.VERSION_ENV, raising=False)
        assert m.api_version() == "v27.0" == m.DEFAULT_API_VERSION
        monkeypatch.setenv(m.VERSION_ENV, "v26.0")
        assert m.api_version() == "v26.0"
        monkeypatch.setenv(m.VERSION_ENV, "27")
        assert m.api_version() == "v27.0"

    def test_the_client_refuses_to_start_without_a_token(self):
        with pytest.raises(ValueError):
            m.MetaAdsClient(httpx.AsyncClient(), "")
