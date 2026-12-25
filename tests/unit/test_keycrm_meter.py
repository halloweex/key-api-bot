"""The meter of KeyCRM requests (`core/keycrm_meter.py`; К5, step 1).

Nobody knew how many requests we send KeyCRM, how often it refuses one, or
whether a listing brings every row it says it has. The meter runs here on a
fake clock, under the real client with KeyCRM faked at its HTTP transport,
and through `/api/health`. Every figure is invented.
"""
from __future__ import annotations

import asyncio
import random
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from core import keycrm, keycrm_meter
from core.exceptions import KeyCRMConnectionError, KeyCRMError, KeyCRMTruncated
from core.keycrm_meter import KeyCRMMeter
from core.resilience import CircuitOpenError
from tests.helpers.orders_sync import answered, keycrm_serving_orders

MINUTE, HOUR, DAY = 60, 3600, 86400


class Clock:
    def __init__(self) -> None:
        self.at = 5_000.5

    def __call__(self) -> float:
        return self.at


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def meter(monkeypatch, clock) -> KeyCRMMeter:
    """A new meter in the process's place."""
    meter = KeyCRMMeter(clock)
    monkeypatch.setattr(keycrm_meter, "METER", meter)
    return meter


def _figures(meter, *names) -> tuple:
    published = meter.published()
    return tuple(published[name] for name in names)


class TestTheWindows:
    def test_a_request_is_in_the_minute_for_60_s_and_in_the_hour_for_3600(self, meter, clock):
        start = clock.at
        for _ in range(3):
            meter.sent()
        seen = {}
        for passed in (0, 59, 60, 3599, 3600):
            clock.at = start + passed
            seen[passed] = _figures(meter, "requests_60s", "requests_1h")
        assert seen == {0: (3, 3), 59: (3, 3), 60: (0, 3), 3599: (0, 3), 3600: (0, 0)}

    def test_the_largest_minute_and_hour_and_the_refusals_are_a_day_s(self, meter, clock):
        start = clock.at
        for burst, wait in ((77, 5 * MINUTE), (10, 3 * HOUR), (7, 0)):
            for _ in range(burst):
                meter.sent()
            clock.at += wait
        meter.answered(429, {})
        largest = ("max_60s_24h", "max_1h_24h", "refused_429_24h")
        assert _figures(meter, *largest) == (77, 87, 1)
        clock.at = start + DAY - 2 * MINUTE
        assert _figures(meter, *largest) == (77, 87, 1)
        clock.at = start + DAY + HOUR
        assert _figures(meter, *largest) == (7, 7, 1)
        clock.at += 3 * HOUR
        assert _figures(meter, *largest) == (0, 0, 0)

    def test_a_maximum_is_the_fullest_window_not_the_minute_s_last(self, meter, clock):
        """45 and 75 s after the burst are one minute; so are 3590 and 3605."""
        start = clock.at
        for passed in (*[0] * 10, 45, 75, 3590, 3605):
            clock.at = start + passed
            meter.sent()
        assert _figures(meter, "max_60s_24h", "max_1h_24h") == (11, 13)

    def test_every_figure_is_what_a_list_of_every_request_gives(self, meter, clock):
        """Some thirty hours of bursts and silences."""
        rng = random.Random(5)
        sent: list = []
        windows: list = []          # (minute, 60 s up to it, the hour up to it)
        refused: list = []

        def after(second: int) -> int:
            return sum(1 for at in sent if at > second)

        for step in range(1, 1501):
            clock.at += rng.choice((0, 0, 0.3, 1, 2, 20, 59, 60, 61, 700))
            now = int(clock.at)
            sent.append(now)
            meter.sent()
            windows.append((now // 60, after(now - 60), after(now - 3600)))
            if rng.random() < 0.1:
                refused.append(now // 60)
                meter.answered(429, {})
            if step % 30:
                continue
            clock.at += rng.choice((0, 30, 90, 2000))
            now = int(clock.at)
            day = [w for w in windows if w[0] > now // 60 - 1440]
            assert _figures(meter, "requests_60s", "requests_1h", "max_60s_24h",
                            "max_1h_24h", "refused_429_24h") == (
                after(now - 60), after(now - 3600), max(w[1] for w in day),
                max(w[2] for w in day), sum(1 for at in refused if at > now // 60 - 1440))
        assert clock.at > 1.2 * DAY

    def test_what_it_holds_is_bounded(self, meter, clock):
        """A request a second for two hours, then one a minute for two days."""
        for _ in range(2 * HOUR):
            clock.at += 1
            meter.sent()
        assert meter.published()["requests_1h"] == len(meter._seconds) == 3600
        for _ in range(2 * DAY // MINUTE):
            clock.at += MINUTE
            meter.sent()
        assert meter.published()["requests_1h"] == len(meter._seconds) == 60
        assert len(meter._minutes) == 1440
        assert (meter._seconds.maxlen, meter._minutes.maxlen) == (3600, 1440)


async def _client(monkeypatch, answer) -> keycrm.KeyCRMClient:
    keycrm_serving_orders(monkeypatch, [], answer=answer)
    return await keycrm.get_async_client()


class TestTheClientFeedsIt:
    @pytest.mark.asyncio
    async def test_every_attempt_counts_and_a_429_is_a_refusal(self, monkeypatch, meter):
        """Mutation: count in `_request` — three attempts read as one."""
        answers = [answered(429), answered(503), httpx.Response(200, json={"data": []})]
        client = await _client(monkeypatch, lambda request: answers.pop(0))
        await client.get_orders()
        assert _figures(meter, "requests_60s", "refused_429_24h") == (3, 1)

    @pytest.mark.asyncio
    async def test_no_answer_is_a_request_and_an_open_breaker_is_none(self, monkeypatch, meter):
        def unreachable(request):
            raise httpx.ConnectError("faked")

        client = await _client(monkeypatch, unreachable)
        for _ in range(5):                      # three attempts each, and the breaker opens
            with pytest.raises(KeyCRMConnectionError):
                await client.get_orders()
        with pytest.raises(CircuitOpenError):
            await client.get_orders()
        assert _figures(meter, "requests_60s", "refused_429_24h") == (15, 0)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("headers, read", [
        ({"X-RateLimit-Limit": "60", "X-RateLimit-Remaining": "41"}, (60, 41)),
        ({"x-ratelimit-limit": "60", "X-RATELIMIT-REMAINING": "0"}, (60, 0)),
        ({"X-RateLimit-Limit": "60, 60;w=60"}, (60, None)),
        ({"X-RateLimit-Limit": "unlimited", "X-RateLimit-Remaining": ""}, (None, None)),
        ({}, (None, None)),
    ], ids=["both", "any-case", "limit-alone", "no-number", "absent"])
    async def test_keycrm_s_own_limit_is_read_where_it_says_one(
            self, monkeypatch, meter, headers, read):
        client = await _client(
            monkeypatch, lambda request: httpx.Response(200, headers=headers, json={"data": []}))
        await client.get_orders()
        assert _figures(meter, "rate_limit", "rate_limit_remaining") == read

    @pytest.mark.asyncio
    async def test_the_latest_answer_that_says_one_stands(self, monkeypatch, meter):
        """An error's headers count too: a refusal is where they matter most."""
        def said(status, limit, remaining):
            return httpx.Response(status, json={"data": []}, headers={
                "X-RateLimit-Limit": limit, "X-RateLimit-Remaining": remaining})

        answers = [said(200, "60", "5"), httpx.Response(200, json={"data": []}),
                   said(404, "20", "0")]
        client = await _client(monkeypatch, lambda request: answers.pop(0))
        for expected in ((60, 5), (60, 5)):
            await client.get_orders()
            assert _figures(meter, "rate_limit", "rate_limit_remaining") == expected
        with pytest.raises(KeyCRMError):
            await client.get_orders()
        assert _figures(meter, "rate_limit", "rate_limit_remaining") == (20, 0)

    @pytest.mark.asyncio
    async def test_a_broken_meter_never_reaches_the_request(self, monkeypatch):
        """Mutation: drop `_never_raises` from any of the four feeds, or the
        `try` of `sent_60s`."""
        def no_clock():
            raise RuntimeError("faked")

        broken = KeyCRMMeter(no_clock)
        monkeypatch.setattr(broken, "compared", None)
        monkeypatch.setattr(keycrm_meter, "METER", broken)
        rows = [{"id": 1}, {"id": 2}]
        refusals = [answered(429)]
        client = await _client(monkeypatch, lambda request: refusals.pop() if refusals
                               else httpx.Response(200, json={"data": rows, "total": 2}))
        assert await client.fetch_all("offers") == rows
        # Rows the meter cannot read are the caller's to judge.
        rows[:] = ["not", "rows"]
        assert await client.fetch_all("offers") == rows


class TestTheClientHoldsItselfBack:
    """No more than `MAX_REQUESTS_60S` in any 60 seconds."""

    @pytest.fixture
    def slept(self, monkeypatch, clock) -> list:
        """Every wait. One moves the clock and lets the other tasks run."""
        real, waits = asyncio.sleep, []

        async def sleep(seconds: float) -> None:
            waits.append(seconds)
            clock.at += seconds
            await real(0)

        monkeypatch.setattr(asyncio, "sleep", sleep)
        return waits

    @pytest.mark.asyncio
    async def test_a_request_waits_until_the_minute_has_room(
            self, monkeypatch, meter, clock, slept):
        """Mutation: `<=` for `<` — the ninety-first goes at once."""
        client = await _client(monkeypatch, lambda request: None)
        await client.get_orders()
        clock.at += 25
        for _ in range(keycrm.MAX_REQUESTS_60S - 1):
            await client.get_orders()
        assert slept == []
        await client.get_orders()
        assert slept == [1] * 35                # the first is then a minute old

    @pytest.mark.asyncio
    async def test_requests_that_wait_together_pass_one_by_one(
            self, monkeypatch, meter, slept):
        """Ten at once, as new buyers are asked. Mutations: no wait at all; an
        `await` between the look at the meter and the count."""
        asked = []
        client = await _client(monkeypatch, asked.append)

        async def one_after_another() -> None:
            for _ in range(25):
                await client.get_orders()

        await asyncio.gather(*(one_after_another() for _ in range(10)))
        assert len(asked) == 250
        assert _figures(meter, "max_60s_24h") == (keycrm.MAX_REQUESTS_60S,)

    @pytest.mark.asyncio
    async def test_a_meter_that_counts_wrong_costs_a_minute_and_not_the_request(
            self, monkeypatch, meter, slept):
        monkeypatch.setattr(meter, "sent_60s", lambda: 10 ** 6)
        client = await _client(monkeypatch, lambda request: None)
        await client.get_orders()
        assert slept == [1] * 60


async def _paginated(client, **kwargs) -> list:
    return [row async for batch in client.paginate("offers", page_size=2, **kwargs)
            for row in batch]


async def _fetched(client, **kwargs) -> list:
    return await client.fetch_all("offers", page_size=2, **kwargs)


both_ways = pytest.mark.parametrize("read", [_paginated, _fetched],
                                    ids=["paginate", "fetch_all"])


def _pages(*pages):
    """KeyCRM answering page n with the nth `(total, ids)`, and past the last
    with an empty page. A None is left out of the answer."""
    def answer(request):
        page = int(request.url.params["page"])
        total, ids = pages[page - 1] if page <= len(pages) else (pages[-1][0], [])
        body: dict = {"data": [{} if i is None else {"id": i} for i in ids]}
        if total is not None:
            body["total"] = total
        return httpx.Response(200, json=body)
    return answer


@both_ways
class TestAListingAgainstItsTotal:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("pages, missing", [
        pytest.param([(5, [1, 2]), (5, [3, 4]), (5, [5])], 0, id="whole"),
        pytest.param([(4, [1, 2]), (4, [3, 4])], 0, id="whole-to-a-full-page"),
        pytest.param([(0, [])], 0, id="empty"),
        pytest.param([(3, [])], 3, id="empty-and-says-it-is-not"),
        pytest.param([(7, [1, 2]), (7, [3])], 4, id="a-short-page-in-the-middle"),
        pytest.param([(5, [1, 2]), (5, [2, 3]), (5, [4])], 1, id="a-row-twice"),
        pytest.param([(4, [1, 2]), (4, [3, 4]), (4, [5])], -1, id="more-than-it-says"),
        # The listing changed between the first page and the second.
        pytest.param([(4, [1, 2]), (5, [2, 3]), (5, [4])], 0, id="one-came"),
        pytest.param([(5, [1, 2]), (4, [4, 5])], 0, id="one-left-and-hid-row-3"),
        pytest.param([(6, [1, 2]), (7, [2, 3]), (7, [4])], 2, id="one-came-and-two-are-missing"),
        pytest.param([(3, [1, 2]), (4, [3, 4]), (4, [5])], -1, id="one-came-and-one-too-many"),
    ])
    async def test_what_is_missing(self, monkeypatch, meter, read, pages, missing):
        await read(await _client(monkeypatch, _pages(*pages)))
        listings = meter.published()["listings"]
        assert (listings["compared"], listings["differed"]) == (1, int(missing != 0))
        last = listings["last_difference"]
        assert (last["missing"] if last else 0) == missing

    @pytest.mark.asyncio
    @pytest.mark.parametrize("pages", [
        pytest.param([(None, [1, 2]), (None, [3])], id="no-total"),
        pytest.param([(3, [1, 2]), (None, [3])], id="a-total-on-one-page"),
        pytest.param([("3", [1, 2]), ("3", [3])], id="a-total-in-text"),
        pytest.param([(3, [1, None]), (3, [3])], id="a-row-without-an-id"),
        pytest.param([(3, [1, [2]]), (3, [3])], id="an-id-that-is-no-id"),
    ])
    async def test_what_cannot_be_compared_is_not(self, monkeypatch, meter, read, pages):
        rows = await read(await _client(monkeypatch, _pages(*pages)))
        assert len(rows) == 3
        assert meter.published()["listings"] == {
            "compared": 0, "differed": 0, "last_difference": None}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("second_page, error", [
        pytest.param(lambda: None, KeyCRMTruncated, id="cut-at-its-cap"),
        pytest.param(lambda: answered(422), KeyCRMError, id="a-page-failed")])
    async def test_nor_is_a_listing_that_was_not_read_to_its_end(
            self, monkeypatch, meter, read, second_page, error):
        full = _pages((9, [1, 2]), (9, [3, 4]))

        def answer(request):
            instead = second_page() if request.url.params["page"] == "2" else None
            return instead or full(request)

        client = await _client(monkeypatch, answer)
        with pytest.raises(error):
            await read(client, max_pages=2)
        assert meter.published()["listings"]["compared"] == 0


class TestTheLastDifference:
    @pytest.mark.asyncio
    async def test_it_names_the_listing_and_the_time(self, monkeypatch, meter):
        def answer(request):
            total = {"offers": 3, "stocks": 5, "products": 2}[request.url.path.split("/")[-1]]
            return httpx.Response(200, json={"data": [{"id": 1}, {"id": 2}], "total": total})

        client = await _client(monkeypatch, answer)
        for endpoint in ("offers", "offers/stocks", "products"):
            await client.fetch_all(endpoint)
        listings = meter.published()["listings"]
        at = datetime.fromisoformat(listings["last_difference"].pop("at"))
        assert listings == {"compared": 3, "differed": 2, "last_difference": {
            "endpoint": "offers/stocks", "missing": 3}}
        assert abs(datetime.now(timezone.utc) - at) < timedelta(minutes=1)

    @pytest.mark.asyncio
    async def test_a_listing_its_reader_left_is_not_compared(self, monkeypatch, meter):
        client = await _client(monkeypatch, _pages((9, [1, 2]), (9, [3])))
        listing = client.paginate("offers", page_size=2)
        async for _ in listing:
            break
        await listing.aclose()
        assert meter.published()["listings"]["compared"] == 0


def _health() -> dict:
    from fastapi.testclient import TestClient

    from core import store as core_store
    from web.main import app
    from web.ratelimit import limiter

    limiter.reset()
    try:
        response = TestClient(app).get("/api/health")
    finally:
        limiter.reset()
        asyncio.run(core_store.close_store())
    assert response.status_code == 200
    return response.json()


class TestHealthPublishesIt:
    def test_these_figures_and_no_others(self, meter):
        """The endpoint is public: a count of orders, of rows, or of requests
        to one endpoint (one a buyer: the day's new customers) has no place in
        it. Mutation: leave `keycrm` out of `HealthResponse` — it is dropped."""
        meter.sent()
        meter.sent()
        meter.answered(429, {"X-RateLimit-Limit": "60"})
        meter.compared("offers", 1)
        block = _health()["keycrm"]
        since = datetime.fromisoformat(block.pop("since"))
        assert since.tzinfo and abs(datetime.now(timezone.utc) - since) < timedelta(minutes=5)
        assert datetime.fromisoformat(block["listings"]["last_difference"].pop("at")).tzinfo
        assert block == {
            "requests_60s": 2, "requests_1h": 2, "max_60s_24h": 2, "max_1h_24h": 2,
            "refused_429_24h": 1, "rate_limit": 60, "rate_limit_remaining": None,
            "listings": {"compared": 1, "differed": 1,
                         "last_difference": {"endpoint": "offers", "missing": 1}}}

    def test_a_broken_meter_is_null_and_the_probe_answers(self, monkeypatch, meter):
        monkeypatch.setattr(meter, "published", None)
        body = _health()
        assert body["keycrm"] is None and body["version"]
