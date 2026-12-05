"""The NBU's official rate for the ad spend (`core/nbu_rates.py`).

Against `tests/helpers/meta_ads_fakes.FakeNbu`, which answers the way the
NBU's `statdirectory/exchange` answered when measured on 2026-12-02. The
store is a recorder: what the writer hands Postgres is asserted, and
`tests/integration/test_ad_spend_pg.py` runs the same statements on a server.
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Dict, List, Tuple

import httpx
import pytest

from core import nbu_rates as n
from tests.helpers.meta_ads_fakes import FakeNbu, Sleeps

FRI = date(2025, 1, 3)


class TestTheAnswer:
    def test_a_rate_and_the_day_it_was_published_for(self):
        text = ('[\n{ \n"r030":840,"txt":"Долар США","rate":41.8447,"cc":"USD",'
                '"exchangedate":"27.12.2024","special":null\n }\n]')
        assert n.parse_answer(text, "USD") == (Decimal("41.8447"), date(2024, 12, 27))

    def test_an_empty_list_is_no_rate(self):
        assert n.parse_answer("[\n]", "USD") is None

    @pytest.mark.parametrize("text", [
        '[\n{ \nWrong date format\n }\n]',          # what a malformed date gets
        '{"rate": 1}',
        '[{"cc":"USD","rate":-1,"exchangedate":"01.01.2025"}]',
        '[{"cc":"USD","rate":41.1,"exchangedate":"2025-01-01"}]',
        '[{"cc":"EUR","rate":43.1,"exchangedate":"01.01.2025"}]',
    ])
    def test_anything_else_is_the_nbu_unavailable(self, text):
        with pytest.raises(n.NbuUnavailable):
            n.parse_answer(text, "USD")


class TestTheRequest:
    @pytest.mark.asyncio
    async def test_it_is_the_documented_url(self):
        nbu = FakeNbu(rates={("USD", FRI): Decimal("42.0")})
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            assert await n.fetch_rate(http, "USD", FRI) == (Decimal("42.0"), FRI)
        (request,) = nbu.requests
        assert str(request.url).startswith(
            "https://bank.gov.ua/NBUStatService/v1/statdirectory/exchange?")
        assert dict(request.url.params) == {"valcode": "USD", "date": "20250103", "json": ""}

    @pytest.mark.asyncio
    async def test_a_server_error_is_retried(self):
        nbu = FakeNbu(rates={("USD", FRI): Decimal("42.0")},
                      queued=[httpx.Response(503), httpx.Response(502)])
        sleeps = Sleeps()
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            assert await n.fetch_rate(http, "USD", FRI, sleep=sleeps) == (Decimal("42.0"), FRI)
        assert len(sleeps.calls) == 2

    @pytest.mark.asyncio
    async def test_it_gives_up_after_its_attempts(self):
        nbu = FakeNbu(queued=[httpx.Response(503) for _ in range(5)])
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            with pytest.raises(n.NbuUnavailable):
                await n.fetch_rate(http, "USD", FRI, sleep=Sleeps())
        assert len(nbu.requests) == n.ATTEMPTS

    @pytest.mark.asyncio
    async def test_a_client_error_is_not_retried(self):
        nbu = FakeNbu(queued=[httpx.Response(403)])
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            with pytest.raises(n.NbuUnavailable):
                await n.fetch_rate(http, "USD", FRI, sleep=Sleeps())
        assert len(nbu.requests) == 1


class TestADayWithNoRate:
    @pytest.mark.asyncio
    async def test_the_last_published_rate_is_carried_and_says_so(self):
        """7 January, Orthodox Christmas, published nothing in this fake: the
        6th's rate stands, and the row names the 6th. Kills: a missing day
        converted at zero, at a later rate, or carried without saying so."""
        holiday = date(2025, 1, 7)
        nbu = FakeNbu(rates={("USD", holiday - timedelta(days=1)): Decimal("42.1")})
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            asker = n._Asker(http, Sleeps(), 100)
            rate = await n.rate_for(asker, "USD", holiday, {})
        assert rate == n.Rate("USD", holiday, Decimal("42.1"), holiday - timedelta(days=1))
        assert rate is not None and rate.carried
        assert nbu.asked() == [("USD", "20250107"), ("USD", "20250106")]

    @pytest.mark.asyncio
    async def test_a_rate_already_kept_is_not_asked_again(self):
        holiday = date(2025, 1, 7)
        nbu = FakeNbu()
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            asker = n._Asker(http, Sleeps(), 100)
            rate = await n.rate_for(asker, "USD", holiday,
                                    {("USD", date(2025, 1, 5)): Decimal("41.9")})
        assert rate == n.Rate("USD", holiday, Decimal("41.9"), date(2025, 1, 5))
        assert nbu.asked() == [("USD", "20250107"), ("USD", "20250106")]

    @pytest.mark.asyncio
    async def test_nothing_within_a_week_is_missing(self):
        nbu = FakeNbu(rates={("USD", FRI - timedelta(days=n.CARRY_DAYS + 1)): Decimal("40")})
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            rate = await n.rate_for(n._Asker(http, Sleeps(), 100), "USD", FRI, {})
        assert rate is None
        assert len(nbu.requests) == n.CARRY_DAYS + 1


class _Conn:
    def __init__(self, store: "_Pool") -> None:
        self.store = store

    async def fetch(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
        if "FROM app.ad_spend_daily" in sql:
            return [{"currency": c, "date": d} for c, d in self.store.needed]
        return [{"currency": c, "date": d, "rate": r} for (c, d), r in self.store.kept.items()]

    async def execute(self, sql: str, *args: Any) -> str:
        self.store.executed.append((sql, args))
        return "OK"

    def transaction(self):
        return _Ctx(self)


class _Ctx:
    def __init__(self, value: Any) -> None:
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, *exc: Any) -> bool:
        return False


class _Pool:
    def __init__(self, needed: List[Tuple[str, date]],
                 kept: Dict[Tuple[str, date], Decimal]) -> None:
        self.needed, self.kept = needed, kept
        self.executed: List[Tuple[str, Tuple[Any, ...]]] = []

    def acquire(self, **_: Any) -> _Ctx:
        return _Ctx(_Conn(self))

    def stored(self) -> List[Tuple[str, date, Decimal, date]]:
        rows = []
        for sql, args in self.executed:
            if "INSERT INTO bronze.nbu_rates" in sql:
                rows += list(zip(*args))
        return rows


class TestTheRun:
    @pytest.mark.asyncio
    async def test_every_needed_day_is_kept_with_where_its_rate_came_from(self):
        days = [date(2025, 1, 6), date(2025, 1, 7), date(2025, 1, 8)]
        pool = _Pool([("USD", d) for d in days], {})
        nbu = FakeNbu(rates={("USD", days[0]): Decimal("42.0"), ("USD", days[2]): Decimal("42.2")})
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            result = await n.ensure_rates(pool, http, today=date(2025, 1, 10), sleep=Sleeps())
        assert sorted(pool.stored()) == [
            ("USD", days[0], Decimal("42.0"), days[0]),
            ("USD", days[1], Decimal("42.0"), days[0]),   # carried from the 6th
            ("USD", days[2], Decimal("42.2"), days[2]),
        ]
        assert result == {"needed": 3, "asked": 3, "stored": 3, "carried": 1, "missing": 0}

    @pytest.mark.asyncio
    async def test_what_was_answered_is_kept_when_the_nbu_fails_halfway(self):
        days = [date(2025, 1, 6), date(2025, 1, 7)]
        pool = _Pool([("USD", d) for d in days], {})
        nbu = FakeNbu(rates={("USD", days[0]): Decimal("42.0")},
                      queued=[httpx.Response(200, text='[{"cc":"USD","rate":42.0,'
                                                       '"exchangedate":"06.01.2025"}]')]
                      + [httpx.Response(503) for _ in range(5)])
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            with pytest.raises(n.NbuUnavailable):
                await n.ensure_rates(pool, http, today=date(2025, 1, 10), sleep=Sleeps())
        assert pool.stored() == [("USD", days[0], Decimal("42.0"), days[0])]

    @pytest.mark.asyncio
    async def test_the_requests_are_bounded_per_run(self):
        days = [date(2025, 1, 1) + timedelta(days=i) for i in range(10)]
        pool = _Pool([("USD", d) for d in days], {})
        nbu = FakeNbu(rates={("USD", d): Decimal("41") for d in days})
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            result = await n.ensure_rates(pool, http, today=date(2025, 1, 20), sleep=Sleeps(),
                                          limit=4)
        assert result["asked"] == 4 and len(nbu.requests) == 4

    @pytest.mark.asyncio
    async def test_nothing_needed_asks_nothing(self):
        pool = _Pool([], {})
        nbu = FakeNbu()
        async with httpx.AsyncClient(transport=httpx.MockTransport(nbu)) as http:
            result = await n.ensure_rates(pool, http, today=date(2025, 1, 20))
        assert result["asked"] == 0 and nbu.requests == [] and pool.stored() == []
