"""The Rust pilot answers `GET /api/revenue/trend` the way the Python app does.

One Postgres, two services. Python is the real application — `web.main.app`
with its middleware, its exception handlers and its rate limit, called
in-process — and Rust is `rust/crates/ks-api` at `KS_RUST_PILOT_URL`. Every
request below goes to both, with the same signed admin session, and with an
`X-Real-IP` of its own, so both check the route's 30-a-minute limit and
neither trips it: who may ask is `test_rust_pilot_access.py`'s matter. The answers must have the same status, the
same content type and the same JSON once keys are sorted: `json.loads` then
`json.dumps`, so `0` and `0.0` stay different numbers and a float must agree
to the last bit. That compares what a client parses, not what it means.

WHAT IS ASKED

Every `period` with every spelling of every `sales_type`, every source Gold
has a channel for and every `compare_type`; explicit ranges across both
clock changes, a leap day, month ends, a year end, before and after the
history, reversed; dates `strptime` forgives and dates it refuses; the
validators' 400s and FastAPI's 422s; and the period shortcuts at instants one
second either side of the Kyiv midnights that matter — `X-Pilot-Now` on the
Rust side, `core.filters.datetime` pinned on the Python side. `all_time`
and `granularity=monthly` among them.

The forecast overlay, over a stored forecast seeded beside the orders
(`app.revenue_predictions`): this month and this week at instants either
side of the midnights that matter, ranges into the future and past the
60-day horizon, a day the forecast skips, a day stored without one, metrics
absent or zero, trainings stamped either side of a Kyiv midnight — with
`core.prediction_service.datetime` pinned as well. And what the page itself
sends (`tests/frontend_contract.py`).

The header's filters, over the seed's invented catalogue, lines and
promocodes: categories at every depth of the tree, a root with no goods, an
orphan and ids the table does not hold; brands in either case and three
scripts, the bucket of goods with no brand however it is spelled, brands the
validator refuses; promocodes in any case and with spaces; source 3; and
pairs of them. nginx still sends `X-Pilot-Filters: serve` with every request,
the switch an older image needs; the service answers the same with it, with
another value and without it.

WHEN A READ FAILS

Nobody stands behind the service, so a table it cannot read is its own 503,
and the same as Python's: each table the trend reads is taken away in turn
and the same requests asked of both. A statement the service's own role stops
(`deploy/rust/ks_rust_api.sql`), which Python's never is, is that 503 too.

Python reads Postgres alone since step 14 took DuckDB out of the code; the
test asks the read-fallback counters afterwards that nothing was refused.

Skipped without the pilot or without a Postgres; the pilot's own workflow
(`.github/workflows/rust-pilot.yml`) runs it with both. With
`KS_RUST_PILOT_REPORT` set, the counts are written there.
"""
from __future__ import annotations

import asyncio
import json
import os
import secrets
from collections import Counter
from itertools import count
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio

asyncpg = pytest.importorskip("asyncpg")
httpx = pytest.importorskip("httpx")

PILOT = os.getenv("KS_RUST_PILOT_URL", "").rstrip("/")
DSN = os.getenv("KS_PG_DSN")
REPORT = os.getenv("KS_RUST_PILOT_REPORT")

pytestmark = [
    pytest.mark.skipif(not (PILOT or os.getenv("KS_TREND_GOLDEN")), reason=(
        "needs the Rust pilot service at KS_RUST_PILOT_URL (or KS_TREND_GOLDEN, for "
        "the drift sensor alone)")),
    pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN"),
]

KYIV = ZoneInfo("Europe/Kyiv")
ROUTE = "/api/revenue/trend"
# A Wednesday inside the seeded history: the matrix does not move with the
# day it runs on.
NOW = "2026-10-21T09:00:00+00:00"

PERIODS = (None, "today", "yesterday", "week", "last_week", "month", "last_month",
           "last_7_days", "last_28_days", "all_time")
SALES_TYPES = (None, "retail", "b2b", "internal", "exhibition", "offline", "all", " B2B ", "",
               "ALL", " Offline ")
SOURCES = (None, "1", "2", "4", "7")
COMPARES = (None, "previous_period", "year_ago", "month_ago", "bogus", "YEAR_AGO")
VALID_COMPARES = ("previous_period", "year_ago", "month_ago")

RANGES = (
    ("2026-10-21", "2026-10-21"),            # one day
    ("2026-03-01", "2026-03-31"),            # the spring clock change inside
    ("2025-10-01", "2025-10-31"),            # the autumn one
    ("2026-03-29", "2026-03-29"),            # the 23-hour day
    ("2025-10-26", "2025-10-26"),            # the 25-hour day
    ("2026-10-24", "2026-10-26"),            # the boundary orders around it
    ("2024-02-29", "2024-02-29"),            # leap day: a year ago is 28 February
    ("2024-02-28", "2024-03-01"),
    ("2026-03-31", "2026-03-31"),            # a month ago clamps to 28 February
    ("2025-12-25", "2026-01-07"),            # across a year end
    ("2026-12-31", "2027-01-01"),            # the last midnight's orders
    ("2023-11-01", "2023-11-30"),            # before the history: every day int 0
    ("2030-01-01", "2030-01-31"),            # after it
    ("2026-01-10", "2026-01-05"),            # reversed: no days, a forward window
    ("2025-01-01", "2025-12-31"),            # a year
    ("2023-12-01", "2027-01-31"),            # everything
    ("2016-01-01", "2026-01-07"),            # 3 660 days, the longest range allowed
    ("2000-01-01", "2000-01-31"), ("2099-12-01", "2099-12-31"),   # the window's ends
    ("2028-02-29", "2028-02-29"),            # a leap day ahead answers (#314)
    ("2026-1-5", "2026-01- 9"),              # padding strptime forgives
    ("２０２６-01-01", "2026-01-1٥"),           # Unicode digits where `\\d` reads them
)
# 400s since #308 and #314 — a date that does not parse, one outside
# 2000-01-01..2099-12-31, a range over 3 660 days; the first two were 500s
# before — and the fallbacks to "today" for a missing date.
UNPARSEABLE = (
    ("2026-02-30", "2026-03-01"), ("2026-13-01", "2026-12-01"), ("26-01-01", "2026-01-02"),
    ("2026-01-01T00:00", "2026-01-02"), ("٢٠٢٦-٠١-٠٥", "2026-01-06"),
    ("0001-01-01", "0001-01-05"),            # year 1: outside the window
    ("9999-12-30", "9999-12-31"),            # year 9999: outside it too
    ("9999-12-31", "bogus"),                 # the start is named first
    ("1999-12-31", "2000-01-01"), ("2099-12-31", "2100-01-01"),   # one day out
    ("1999-1-5", "2000-01-01"),              # a forgiven form, named as written
    ("2016-01-01", "2026-01-08"),            # 3 661 days, one over the cap
    ("2026-01-01", ""), ("", "2026-01-01"),
)
RAW = (
    "period=TODAY", "period=Week&start_date=2026-01-01&end_date=2026-01-03", "period=%20month%20",
    "period=thisweek", "period=xyz", "period=it's", "period=a%22b%27c",
    "period=%D0%94%D0%95%D0%9D%D0%AC", "period=x%09y%5Cz", "period=%C2%A0bad",
    "period=%1Ftoday%1C", "period=today&period=nope", "period=nope&period=today",
    "sales_type=wholesale", "sales_type=%D1%80%D0%BE%D0%B7%D0%BD%D0%B8%D1%86%D0%B0",
    "sales_type=%E2%80%A8", "source_id=5", "source_id=0", "source_id=-1", "source_id=abc",
    "source_id=", "source_id=%201", "source_id=1_0", "source_id=4.000", "source_id=1.",
    "source_id=99999999999999999999", "source_id=%2B2", "source_id=02",
    "source_id=" + "9" * 4301,
    "category_id=0", "category_id=-5", "category_id=x", "brand=%20%20", "brand=" + "x" * 300,
    # Past `bronze.categories.id`'s int32, and past 64 bits: the validator's
    # 400 (#335); a NUL anywhere in the query: the middleware's 400.
    "category_id=2147483648", "category_id=99999999999999999999",
    "category_id=-99999999999999999999", "period=%00", "brand=a%00b", "x=%00&period=week",
    "brand=bad%3Cchar", "promocode=" + "y" * 101, "promocode=%20%20&period=week",
    "include_forecast=maybe", "include_forecast=%20true", "include_forecast=false&period=month",
    "include_forecast=0&period=week", "include_forecast=true&period=last_month",
    "include_forecast=1&source_id=1&period=month",
    "include_forecast=yes&start_date=2025-01-01&end_date=2025-01-31",
    "source_id=x&category_id=y&include_forecast=maybe", "unknown=1&period=week",
    "start_date=2026-10-01&end_date=2026-10-31&compare_type=",
    # `granularity`, checked right after the period and before the rest.
    "granularity=monthly", "granularity=weekly", "granularity=MONTHLY", "granularity=",
    "granularity=%20monthly", "period=xyz&granularity=weekly", "granularity=weekly&source_id=7",
    "granularity=monthly&period=month&include_forecast=true", "granularity=daily&period=all_time",
    "granularity=monthly&period=all_time&compare_type=year_ago",
)
# One of each kind of filter the header offers, and none.
FILTERED = (
    "source_id=3&period=month", "brand=BrandA&period=month", "category_id=1&period=month",
    "promocode=SALE&period=month", "promocode=SALE&source_id=3&period=week",
    "brand=Unknown&promocode=SALE&source_id=3",
    "category_id=99&granularity=monthly&period=all_time",
    "period=month", "source_id=7&period=week", "promocode=%20%20&period=week",
)
# What nginx sends with every request for the trend, and values it never does.
SWITCH_SAID = (None, "serve", "SERVE", "1", "", "off")

# The header's filters over the seed's catalogue (tests/rust_pilot_fixture.py):
# a root three deep, its child, a leaf, a root with no goods, an orphan, the
# orphan's parent the table does not hold, the widest id there is.
CATEGORY_FILTERS = ("1", "11", "111", "2", "4", "31", "99", "2147483647")
# A brand in either case and spaced, two more scripts, the validator's allowed
# punctuation, the bucket of goods with no brand however it is spelled (the
# Kelvin sign casefolds to `k`), a brand nothing carries, and two the
# validator refuses: a circled letter and a combining mark, `\w` to Rust's
# `is_alphanumeric` and not to Python.
BRAND_FILTERS = ("BrandA", "BRANDA", " brandb ", "Бренд Ц", "한국브랜드", "O'Brand & Co.",
                 "Unknown", " unKnown ", "UnKnown", "NoSuchBrand", "Ⓐbc", "á")
# Promocodes in any case, one stored with spaces round it, one nobody used.
PROMO_FILTERS = ("SALE", "sale10", " ЗНИЖКА ", "vip", "NOPE")
FILTER_PERIODS = ("today", "week", "month", "last_month", "all_time")
FILTER_RANGES = (("2026-03-01", "2026-03-31"), ("2025-10-24", "2025-10-27"),
                 ("2026-01-10", "2026-01-05"), ("2023-12-01", "2027-01-31"))
FILTER_PAIRS = (
    {"category_id": "1", "brand": "BrandA"}, {"category_id": "11", "brand": "Unknown"},
    {"brand": "branda", "promocode": "sale"}, {"category_id": "2", "promocode": "SALE"},
    {"category_id": "1", "brand": "BrandB", "promocode": "Sale10", "source_id": "4"},
    {"brand": "BrandA", "source_id": "3"}, {"promocode": "SALE", "source_id": "3"},
)
# The forecast's instants: Wednesday 21 October (NOW), into and out of the
# 25-hour day (a day the forecast skips), a Monday, the first of November,
# December and January (whose month holds a day stored without a forecast),
# a week across the year end, the first predictions.
FORECAST_INSTANTS = (
    NOW, "2026-10-24T20:59:59+00:00", "2026-10-24T21:00:00+00:00",
    "2026-10-18T21:00:00+00:00", "2026-10-31T22:00:00+00:00", "2026-11-30T22:00:00+00:00",
    "2026-12-31T22:00:00+00:00", "2026-12-27T22:00:00+00:00", "2026-09-30T21:00:00+00:00",
)
# Ranges asked at NOW, today being 21 October and the horizon 20 December.
FORECAST_RANGES = (
    ("2026-10-15", "2026-11-30"),            # behind and ahead: stacked on the actuals
    ("2026-10-21", "2026-10-21"),            # today alone: nothing ahead, no overlay
    ("2026-10-22", "2026-12-31"),            # all ahead, cut at the horizon
    ("2027-01-01", "2027-01-31"),            # past the horizon: nothing read
    ("2026-10-01", "2027-03-31"),
    ("2026-12-10", "2026-11-20"),            # reversed, ahead
    ("2025-10-01", "2025-10-31"),            # all behind
)
# One second either side of the midnights a shortcut's answer turns on.
INSTANTS = (
    "2026-03-28T21:59:59+00:00", "2026-03-28T22:00:00+00:00",   # into the 23-hour day
    "2026-03-29T20:59:59+00:00", "2026-03-29T21:00:00+00:00",   # out of it
    "2026-10-24T20:59:59+00:00", "2026-10-24T21:00:00+00:00",   # into the 25-hour day
    "2026-10-25T21:59:59+00:00", "2026-10-25T22:00:00+00:00",   # out of it
    "2026-10-20T21:30:00+00:00",                                 # UTC's Tuesday, Kyiv's Wednesday
    "2026-10-18T20:59:59+00:00", "2026-10-18T21:00:00+00:00",   # Sunday into Monday
    "2026-10-31T21:59:59+00:00", "2026-10-31T22:00:00+00:00",   # a month turns
    "2026-12-31T21:59:59+00:00", "2026-12-31T22:00:00+00:00",   # a year turns
    "2024-02-29T10:00:00+00:00", "2026-03-31T10:00:00+00:00",   # leap day; the 31st
)


def _q(**params: Optional[str]) -> str:
    return urlencode({k: v for k, v in params.items() if v is not None})


def _cases() -> List[Tuple[str, str]]:
    """(query string, the instant both services take for now)."""
    cases = []
    for period in PERIODS:
        for sales_type in SALES_TYPES:
            for source in SOURCES:
                for compare in COMPARES:
                    cases.append((_q(period=period, sales_type=sales_type, source_id=source,
                                     compare_type=compare), NOW))
    for start, end in RANGES:
        for sales_type in (None, "all", "b2b"):
            for source in (None, "4"):
                for compare in VALID_COMPARES:
                    cases.append((_q(start_date=start, end_date=end, sales_type=sales_type,
                                     source_id=source, compare_type=compare), NOW))
    for start, end in UNPARSEABLE:
        for compare in VALID_COMPARES:
            cases.append((_q(start_date=start, end_date=end, compare_type=compare), NOW))
    cases += [(raw, NOW) for raw in RAW]
    for instant in INSTANTS:
        for period in PERIODS:
            for compare in VALID_COMPARES:
                for sales_type in (None, "all"):
                    cases.append((_q(period=period, compare_type=compare,
                                     sales_type=sales_type), instant))
    for period in PERIODS:
        for sales_type in (None, "all"):
            for compare in (None, "year_ago"):
                cases.append((_q(period=period, sales_type=sales_type, compare_type=compare,
                                 granularity="monthly"), NOW))
    for start, end in RANGES:
        cases.append((_q(start_date=start, end_date=end, sales_type="all",
                         granularity="monthly"), NOW))
    for instant in FORECAST_INSTANTS:
        for period in ("month", "week"):
            for sales_type in (None, "b2b", "all"):
                for compare in VALID_COMPARES:
                    cases.append((_q(period=period, sales_type=sales_type, compare_type=compare,
                                     include_forecast="true"), instant))
    for start, end in FORECAST_RANGES:
        for sales_type in (None, "all"):
            for compare in VALID_COMPARES:
                cases.append((_q(start_date=start, end_date=end, sales_type=sales_type,
                                 compare_type=compare, include_forecast="true"), NOW))
    # The header's filters, last: the requests above keep their places in the
    # drift sensor's record.
    filters = ([{"category_id": c} for c in CATEGORY_FILTERS]
               + [{"brand": b} for b in BRAND_FILTERS]
               + [{"promocode": p} for p in PROMO_FILTERS] + list(FILTER_PAIRS))
    for chosen in filters:
        for period in FILTER_PERIODS:
            for sales_type in (None, "all", "b2b"):
                cases.append((_q(period=period, sales_type=sales_type, granularity=(
                    "monthly" if period == "all_time" else None), **chosen), NOW))
        for compare in ("year_ago", "month_ago", "bogus"):
            cases.append((_q(period="month", compare_type=compare, **chosen), NOW))
        for start, end in FILTER_RANGES:
            cases.append((_q(start_date=start, end_date=end, sales_type="all", **chosen), NOW))
        # The forecast flag, which no filter of any kind lets the route use.
        cases.append((_q(period="month", include_forecast="true", **chosen), NOW))
        cases.append((_q(period="month", granularity="monthly", **chosen), NOW))
        if "source_id" not in chosen:
            for source in ("1", "3", "4", "7"):
                cases.append((_q(period="month", source_id=source, **chosen), NOW))
    # Source 3 alone, which only Silver's order grain answers.
    for period in PERIODS:
        for sales_type in (None, "all", "b2b", "internal"):
            for compare in (None, "year_ago"):
                cases.append((_q(period=period, sales_type=sales_type, source_id="3",
                                 compare_type=compare, granularity=(
                                     "monthly" if period == "all_time" else None)), NOW))
    # A filter either side of the midnights a shortcut turns on.
    for instant in INSTANTS:
        for chosen in ({"category_id": "1"}, {"brand": "BrandA"}, {"promocode": "SALE"}):
            for period in ("month", "week", "today"):
                cases.append((_q(period=period, **chosen), instant))
    return cases


# The stored forecast: retail every day from 25 September to the end of
# January but two, b2b for the last days of October.
PREDICTIONS = (date(2026, 9, 25), date(2027, 1, 31))
SKIPPED = {date(2026, 10, 25), date(2026, 11, 3)}
NO_FORECAST = date(2027, 1, 20)          # `float(None)` takes the overlay away
UNSTAMPED = (date(2027, 1, 1), date(2027, 1, 5))
# 21:30 UTC on 19 October is the 20th in Kyiv: `last_trained` is Kyiv's day.
TRAININGS = (datetime(2026, 10, 19, 21, 30, tzinfo=timezone.utc),
             datetime(2026, 10, 22, 8, 0, tzinfo=timezone.utc))
METRICS = {
    date(2026, 10, 21): (None, None, None),                      # NOW's first day
    date(2026, 11, 1): (Decimal("0.00"),) * 3,                   # November's first day
    date(2026, 12, 28): (Decimal("99.10"), None, Decimal("5.00")),
}


def _prediction_rows() -> List[tuple]:
    rows = []
    day = PREDICTIONS[0]
    while day <= PREDICTIONS[1]:
        if day not in SKIPPED:
            value = (None if day == NO_FORECAST else Decimal("0.00") if day == date(2026, 11, 5)
                     else Decimal((day.toordinal() * 7919) % 20_000_000) / 100)
            metrics = METRICS.get(day, (Decimal("1234.56"), Decimal("12.34"), Decimal("27.66")))
            stamp = (None if UNSTAMPED[0] <= day <= UNSTAMPED[1]
                     else TRAININGS[0] if day <= date(2026, 11, 15) else TRAININGS[1])
            rows.append((day, "retail", value, *metrics, stamp))
        day += timedelta(days=1)
    rows += [(date(2026, 10, d), "b2b", Decimal("777.77"), None, None, None,
              datetime(2026, 10, 20, 10, tzinfo=timezone.utc)) for d in range(20, 32)]
    return rows


async def _seed_predictions(pool) -> int:
    rows = _prediction_rows()
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM app.revenue_predictions")
        await conn.executemany(
            "INSERT INTO app.revenue_predictions (prediction_date, sales_type, predicted_revenue,"
            " model_mae, model_mape, model_wape, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
            rows)
    return len(rows)


class _Clock(datetime):
    """`datetime` with `now()` pinned: what `core.filters` and the route call."""

    pinned: Optional[datetime] = None

    @classmethod
    def now(cls, tz=None):
        if cls.pinned is None:
            return datetime.now(tz)
        return cls.pinned.astimezone(tz) if tz is not None else cls.pinned


_REPORT: Dict[str, object] = {}


@pytest.fixture(scope="module")
def seeded():
    """Forty thousand orders through production's derivations, once."""
    from tests.rust_pilot_fixture import boundary_days, clear, seed

    async def _seed():
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=2)
        try:
            summary = await seed(pool)
            summary["predictions"] = await _seed_predictions(pool)
            return summary, await boundary_days(pool)
        finally:
            await pool.close()

    async def _clear():
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=1)
        try:
            await clear(pool)
            await pool.execute("DELETE FROM app.revenue_predictions")
        finally:
            await pool.close()

    summary, days = asyncio.run(_seed())
    _REPORT["seed"] = {"orders": summary["orders"], "gold_rows": summary["gold"]["rows"],
                       "predictions": summary["predictions"]}
    yield days
    asyncio.run(_clear())
    if REPORT:
        with open(REPORT, "w", encoding="utf-8") as out:
            json.dump(_REPORT, out, indent=2, ensure_ascii=False, default=str)


@pytest_asyncio.fixture
async def python_app(seeded, monkeypatch):
    """The Python app in-process, as a hardcoded admin, on the seed; and the
    session cookie, which the pilot's client sends too. The drift sensor
    (below) asks it alone."""
    from core import read_fallback
    from core.permissions import ADMIN_USER_IDS
    from web.main import app
    from web.ratelimit import limiter
    from web.routes.auth import SESSION_COOKIE, session_serializer

    monkeypatch.setenv("KS_PG_DSN", DSN)
    monkeypatch.setenv("KS_READ_GOLD", "postgres")
    monkeypatch.setattr(limiter, "enabled", True)
    limiter.reset()
    monkeypatch.setattr("core.filters.datetime", _Clock)
    monkeypatch.setattr("web.routes.api.analytics._datetime", _Clock)
    monkeypatch.setattr("core.prediction_service.datetime", _Clock)
    read_fallback.reset_counts()
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=5)
    # A hardcoded admin: `_resolve_session` answers from the signature alone,
    # so the session reads no user list — and `internal` is allowed.
    cookie = session_serializer.dumps({"user_id": min(ADMIN_USER_IDS), "role": "admin"})
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    try:
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)):
            async with httpx.AsyncClient(transport=transport, base_url="http://python",
                                         cookies={SESSION_COOKIE: cookie}) as python:
                yield python, cookie
    finally:
        _Clock.pinned = None
        await pool.close()


@pytest_asyncio.fixture
async def services(python_app):
    from web.routes.auth import SESSION_COOKIE

    if not PILOT:
        pytest.skip("needs the Rust pilot service at KS_RUST_PILOT_URL")
    python, cookie = python_app
    async with httpx.AsyncClient(base_url=PILOT, timeout=60,
                                 cookies={SESSION_COOKIE: cookie}) as rust:
        yield python, rust


# A client key per request, and per run: the pilot's limiter outlives a test
# process, so a rerun within the minute must not reuse a key.
_RUN = secrets.token_hex(3)
_CLIENTS = count(1)


async def _ask(python, rust, query: str, now: Optional[str], switch: Optional[str] = None):
    """Python's answer and Rust's; `switch` is the `X-Pilot-Filters` Rust is
    asked with."""
    _Clock.pinned = datetime.fromisoformat(now) if now else None
    client = {"X-Real-IP": f"trend-{_RUN}-{next(_CLIENTS)}"}
    py = await python.get(f"{ROUTE}?{query}", headers=client)
    rs = await rust.get(f"{ROUTE}?{query}",
                        headers={**client, **({"X-Pilot-Now": now} if now else {}),
                                 **({} if switch is None else {"X-Pilot-Filters": switch})})
    return py, rs


# The status, the content type, `Vary`, and the JSON once keys are sorted.
from tests.helpers.trend_golden import differs as _differs  # noqa: E402


def test_the_seed_puts_each_midnight_order_on_its_kyiv_day(seeded):
    """The harness exercises the boundaries only if production's Silver put
    the orders where they belong: otherwise both services would agree about
    a day that holds the wrong orders."""
    from tests.rust_pilot_fixture import BOUNDARY_ID_BASE, BOUNDARY_ORDERS

    expected = {BOUNDARY_ID_BASE + i: day for i, (_, day) in enumerate(BOUNDARY_ORDERS)}
    assert seeded == expected


@pytest.mark.asyncio
async def test_a_nul_is_refused_before_routing_byte_for_byte(services):
    """`RejectNulMiddleware`: any `/api/` path, served or not, with a NUL in
    the path or the query string, is the same 400 before any route runs."""
    python, rust = services
    for url in ("/api/revenue%00/trend", "/api/nowhere%00", "/api/revenue/trend?period=%00",
                "/api/nowhere?x=1&y=%00", "/%61pi/revenue/trend%00"):
        py, rs = await python.get(url), await rust.get(url)
        assert py.status_code == 400, (url, py.status_code)
        assert _differs(py, rs) is None, (url, _differs(py, rs))
        assert py.content == rs.content, (url, py.content, rs.content)


@pytest.mark.asyncio
async def test_every_answer_is_the_same(services):
    from core import read_fallback

    python, rust = services
    cases = _cases()
    statuses: Counter = Counter()
    mismatches, byte_identical, nonzero, forecasts = [], 0, 0, 0
    measures: Counter = Counter()
    for query, now in cases:
        py, rs = await _ask(python, rust, query, now)
        statuses[py.status_code] += 1
        found = _differs(py, rs)
        if found:
            mismatches.append({"query": query, "now": now, "difference": found})
            continue
        byte_identical += py.content == rs.content
        if py.status_code == 200:
            body = json.loads(py.content)
            nonzero += any(body["revenue"])
            forecasts += "forecast" in body
            if any(body["revenue"]):
                measures[body["measure"]] += 1

    _REPORT["matrix"] = {
        "requests": len(cases), "identical": len(cases) - len(mismatches),
        "byte_identical": byte_identical, "statuses": dict(sorted(statuses.items())),
        "with_revenue": nonzero, "with_forecast": forecasts,
        "with_revenue_by_measure": dict(sorted(measures.items())),
        "mismatches": mismatches[:50],
    }
    assert not mismatches, (
        f"{len(mismatches)} of {len(cases)} requests answered differently; first: "
        + json.dumps(mismatches[:5], ensure_ascii=False, indent=1))
    # The matrix reached every kind of answer it claims to, and real numbers.
    # No 500 is required any more: since #308 and #314 every date the matrix
    # once broke the route with is a 400.
    assert {200, 400, 422} <= set(statuses), statuses
    assert nonzero > 1000, nonzero
    # The overlay was drawn, not only asked for.
    assert forecasts > 30, forecasts
    # The filters read goods that were sold, not empty Silver.
    assert measures["goods_value"] > 300, measures
    # And Python's every read answered: nothing refused, nothing fell back.
    assert read_fallback.refusals() == {}


@pytest.mark.asyncio
async def test_the_filters_switch_changes_nothing(services):
    """nginx sends `X-Pilot-Filters: serve` for the image before this one
    (nginx/rust/server.conf); this one answers a filter whatever it says."""
    python, rust = services
    for query in FILTERED:
        for switch in SWITCH_SAID:
            py, rs = await _ask(python, rust, query, NOW, switch=switch)
            assert py.status_code == 200, (query, py.text[:200])
            assert _differs(py, rs) is None, (query, switch, _differs(py, rs))


# Each table the trend reads, and what a request that needs it gets once it is
# gone: the surface the 503 names, or `forecast` for the overlay, which the
# chart is served without.
UNREADABLE = {
    "gold.daily_revenue": "dashboard",
    "silver.orders": "dashboard",
    "silver.order_lines": "dashboard",
    "bronze.categories": "lookups",
    "app.revenue_predictions": "forecast",
}
NEEDS = {
    "gold.daily_revenue": ("period=month", "source_id=7&period=week&compare_type=year_ago"),
    "silver.orders": ("source_id=3&period=month", "promocode=SALE&period=month"),
    "silver.order_lines": ("brand=BrandA&period=month", "category_id=1&period=month",
                           "brand=Unknown&promocode=SALE&source_id=3"),
    "bronze.categories": ("category_id=1&period=month", "category_id=11&brand=BrandA&period=week"),
    "app.revenue_predictions": ("period=month&include_forecast=true",
                                "period=week&include_forecast=true"),
}


async def _alter(pool, table: str, name: str) -> None:
    kind = "VIEW" if table.startswith("silver.order_lines") else "TABLE"
    async with pool.acquire() as conn:
        await conn.execute(f"ALTER {kind} {table} RENAME TO {name}")


@pytest.mark.asyncio
@pytest.mark.parametrize("table", UNREADABLE)
async def test_a_read_that_fails_is_the_apps_own_answer(services, table):
    """One table taken away: every kind of request asked of both, the ones
    that need it refused alike to the byte, the others answered alike. The
    service counts exactly its refusals, by the reason a statement on the
    trend's data gives."""
    python, rust = services
    schema, name = table.split(".")
    what = UNREADABLE[table]
    before = (await rust.get("/stats")).json()["since_start"]
    refused = 0
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=1)
    try:
        await _alter(pool, table, f"{name}_pilot_aside")
        try:
            for query in dict.fromkeys((*NEEDS[table], *FILTERED)):
                py, rs = await _ask(python, rust, query, NOW)
                assert _differs(py, rs) is None, (query, _differs(py, rs))
                if py.status_code == 503:
                    refused += 1
                    assert py.content == rs.content, (query, py.content, rs.content)
                if query in NEEDS[table]:
                    if what == "forecast":
                        assert py.status_code == 200 and "forecast" not in py.json(), query
                    else:
                        assert (py.status_code, py.json()["surface"]) == (503, what), query
        finally:
            await _alter(pool, f"{schema}.{name}_pilot_aside", name)
    finally:
        await pool.close()
    after = (await rust.get("/stats")).json()["since_start"]
    grew = {why: n - before["failed"].get(why, 0) for why, n in after["failed"].items()
            if n != before["failed"].get(why, 0)}
    assert grew == ({"read": refused} if refused else {}), grew
    assert bool(refused) == (what != "forecast"), refused
    for query in NEEDS[table]:
        py, rs = await _ask(python, rust, query, NOW)
        assert py.status_code == 200 and _differs(py, rs) is None, (query, _differs(py, rs))
        if what == "forecast":
            assert "forecast" in py.json(), query


@pytest.mark.asyncio
async def test_a_statement_the_role_stops_is_a_503_of_its_own(services):
    """A lock the role will not wait for (`lock_timeout` 1 s), as behind a
    migration's DDL. Python's role has no such limit and would wait, so only
    Rust is asked: refused as any read that failed, counted as what it was,
    and answered again once the lock is gone."""
    from core.read_fallback import ReadUnavailable
    from web.main import app

    python, rust = services
    said = await app.exception_handlers[ReadUnavailable](None, ReadUnavailable("dashboard"))
    before = (await rust.get("/stats")).json()["since_start"]["failed"].get("timeout", 0)
    conn = await asyncpg.connect(DSN)
    try:
        locked = conn.transaction()
        await locked.start()
        await conn.execute("LOCK TABLE gold.daily_revenue IN ACCESS EXCLUSIVE MODE")
        try:
            rs = await rust.get(f"{ROUTE}?period=month",
                                headers={"X-Real-IP": f"trend-{_RUN}-{next(_CLIENTS)}"})
        finally:
            await locked.rollback()
    finally:
        await conn.close()
    assert (rs.status_code, rs.content) == (503, said.body), rs.text[:200]
    after = (await rust.get("/stats")).json()["since_start"]["failed"].get("timeout", 0)
    assert after == before + 1
    py, rs = await _ask(python, rust, "period=month", NOW)
    assert py.status_code == 200 and _differs(py, rs) is None, _differs(py, rs)


@pytest.mark.asyncio
async def test_today_on_the_real_clock(services):
    """Nothing pinned: each service reads its own clock. Asked again if a
    Kyiv midnight fell between the two requests."""
    python, rust = services
    for _ in range(3):
        before = datetime.now(KYIV).date()
        py, rs = await _ask(python, rust, "period=today&sales_type=all", None)
        if datetime.now(KYIV).date() == before:
            break
    assert _differs(py, rs) is None, _differs(py, rs)
    assert py.status_code == 200


@pytest.mark.asyncio
async def test_the_daily_shadow_finds_nothing_on_the_seed(services):
    """What the shadow asks on production every evening (core/rust_trend_shadow.py),
    asked here on the seed at the real clock through the shadow's own
    comparison: Python, Rust, Python for each request. Rust must answer
    every request itself, and every answer must be Python's; a request that
    failed here would be a finding on every evening of the seven."""
    from core import rust_trend_shadow as shadow

    python, rust = services
    _Clock.pinned = None
    now = datetime.now(timezone.utc)
    today, today_utc = now.astimezone(KYIV).date(), now.date()
    run = f"{_RUN}-shadow"
    # The header's lists as the shadow reads them on production: from web.
    values = await shadow.filter_values(python, run)
    filtered = shadow.filtered_cases(today, today_utc, values)
    tally = await shadow.compare_day(python, rust, today, today_utc, run=run)
    _REPORT["shadow"] = {**tally.summary(), "filtered": len(filtered)}
    # The header offers the roots and their children; the brand bucket of
    # goods with none, since the seed has such goods.
    from tests.rust_pilot_fixture import CATEGORIES

    roots = [c[0] for c in CATEGORIES if c[2] is None]
    assert sorted(values.categories) == sorted(
        roots + [c[0] for c in CATEGORIES if c[2] in roots])
    assert "Unknown" in values.brands and values.promocodes
    assert tally.asked == 1170 + len(filtered) and len(filtered) > 200
    assert tally.complete, tally.summary()
    assert not tally.handed, tally.summary()
    assert not tally.different, tally.summary()
    assert tally.agreed == tally.asked


# The page phase: an ordinary Wednesday, and the first of a month at its Kyiv
# midnight; two custom ranges, one reaching ahead.
PAGE_INSTANTS = (NOW, "2026-10-31T22:00:00+00:00")
PAGE_RANGES = (("2026-10-01", "2026-10-15"), ("2026-10-15", "2026-11-30"))
# One of each of the header's other filters, from the seed's catalogue.
PAGE_FILTERS = (("category_id", 1), ("brand", "BrandA"), ("promocode", "SALE"))


def _page_cases() -> List[Tuple[str, str]]:
    """Every query `useRevenueTrend` builds on `/`, from the page's own code,
    its filters among them, at each of the page's instants."""
    from tests import frontend_contract as fc

    fc.check_shapes()
    views = ([{"period": p} for p in fc.periods()]
             + [{"period": "custom", "start_date": s, "end_date": e} for s, e in PAGE_RANGES])
    filters = ([{}] + [{"source_id": s} for s in fc.sources()]
               + [{name: value} for name, value in PAGE_FILTERS])
    cases = []
    for now in PAGE_INSTANTS:
        # The hook asks for a custom range's forecast by the browser's UTC day.
        today_utc = datetime.fromisoformat(now).astimezone(timezone.utc).date()
        for view in views:
            for sales_type in fc.sales_types():
                for compare in fc.compare_types():
                    for chosen in filters:
                        cases.append((fc.trend_query(today_utc=today_utc, sales_type=sales_type,
                                                     compare_type=compare, **view, **chosen), now))
    assert len(cases) == (len(PAGE_INSTANTS) * len(views) * len(fc.sales_types())
                          * len(fc.compare_types()) * len(filters)), len(cases)
    return cases


@pytest.mark.asyncio
async def test_what_the_page_sends(services):
    """The page's own requests, compared like the matrix."""
    python, rust = services
    cases, mismatches = _page_cases(), []
    for query, now in cases:
        py, rs = await _ask(python, rust, query, now)
        found = _differs(py, rs)
        if found:
            mismatches.append({"query": query, "now": now, "difference": found})
    _REPORT["page"] = {"requests": len(cases), "mismatches": mismatches[:50]}
    assert not mismatches, (
        f"{len(mismatches)} of {len(cases)} page requests answered differently; first: "
        + json.dumps(mismatches[:5], ensure_ascii=False, indent=1))


# ─── The recording ────────────────────────────────────────────────────────────
#
# The Python app's answers to everything above, in full, kept before its copy
# of the route goes (tests/helpers/trend_golden.py). This holds the app to the
# recording while it still has the route; what follows it holds the Rust
# service to the same file. It is how the file was made, too:
#
#     KS_TREND_GOLDEN=write KS_PG_DSN=postgresql://... TZ=UTC pytest \\
#         tests/integration/test_rust_pilot_trend.py::test_python_answers_the_trend_as_recorded
#
# on a Postgres nothing else seeded: Silver's sales types read the managers
# table, where the main suite's tests may leave rows that would move an answer
# for no reason of the trend's.

GOLDEN_MODE = os.getenv("KS_TREND_GOLDEN", "")

SOURCE = (
    "The Python app's answers to GET /api/revenue/trend: every request of "
    "tests/integration/test_rust_pilot_trend.py, on the seed of tests/rust_pilot_fixture.py, "
    "recorded at the commit before the app's copy of the route was deleted, by the app as it "
    "was on main at f97469eb. Read by tests/helpers/trend_golden.py. Not to be edited by hand, "
    "and not to be recorded again from the service that is held to it.")


def _requests() -> List[Tuple[str, str]]:
    """Every request the recording answers, each once: (query, instant)."""
    named = [*FILTERED, *(q for queries in NEEDS.values() for q in queries)]
    return list(dict.fromkeys([*_cases(), *_page_cases(), *((q, NOW) for q in named)]))


def _write(requests: List[Tuple[str, str]], answers: List[object]) -> None:
    import lzma

    from tests.helpers import trend_golden

    bodies: Dict[tuple, int] = {}
    kept: Dict[str, Dict[str, int]] = {}
    for (query, now), answer in zip(requests, answers):
        body = (answer.status_code, answer.headers.get("content-type"),
                answer.headers.get("vary"), answer.content.decode())
        kept.setdefault(now, {})[query] = bodies.setdefault(body, len(bodies))
    text = json.dumps({"source": SOURCE, "answers": kept, "bodies": list(bodies)},
                      ensure_ascii=False, separators=(",", ":"))
    trend_golden.PATH.write_bytes(
        lzma.compress(text.encode(), preset=9 | lzma.PRESET_EXTREME))


@pytest.mark.asyncio
@pytest.mark.skipif(GOLDEN_MODE not in ("check", "write"), reason=(
    "the recording is held with KS_TREND_GOLDEN=check (the drift and harness "
    "jobs of .github/workflows/rust-pilot.yml)"))
async def test_python_answers_the_trend_as_recorded(python_app):
    from tests.helpers import trend_golden

    python, _cookie = python_app
    requests, answers = _requests(), []
    for query, now in requests:
        _Clock.pinned = datetime.fromisoformat(now)
        answers.append(await python.get(
            f"{ROUTE}?{query}", headers={"X-Real-IP": f"drift-{_RUN}-{next(_CLIENTS)}"}))
    if GOLDEN_MODE == "write":
        _write(requests, answers)
        return

    recorded = trend_golden.answers()
    assert set(recorded) == set(requests), "the harness asks something the recording does not hold"
    moved = [{"query": query, "now": now, "recorded": old.text[:200], "now_answers": new.text[:200]}
             for (query, now), new in zip(requests, answers)
             if (old := recorded[query, now]).content != new.content or _differs(old, new)]
    assert not moved, (
        f"Python's trend answers {len(moved)} of {len(requests)} requests differently from the "
        "recording. First: " + json.dumps(moved[:5], ensure_ascii=False, indent=1))


@pytest.mark.asyncio
async def test_rust_answers_the_trend_as_recorded(services):
    """The service against the recording, with no Python in between."""
    from tests.helpers import trend_golden

    _python, rust = services
    recorded = trend_golden.answers()
    byte_identical, mismatches = 0, []
    for (query, now), said in recorded.items():
        rs = await rust.get(f"{ROUTE}?{query}", headers={
            "X-Real-IP": f"golden-{_RUN}-{next(_CLIENTS)}", "X-Pilot-Now": now})
        byte_identical += said.content == rs.content
        found = _differs(said, rs)
        if found:
            mismatches.append({"query": query, "now": now, "difference": found})
    _REPORT["recorded"] = {"requests": len(recorded), "byte_identical": byte_identical,
                           "mismatches": mismatches[:50]}
    assert not mismatches, (
        f"{len(mismatches)} of {len(recorded)} answers differ from the recording; first: "
        + json.dumps(mismatches[:5], ensure_ascii=False, indent=1))
