"""What the Rust service answers to `GET /api/revenue/trend`.

The service (`rust/crates/ks-api`, at `KS_RUST_PILOT_URL`) and the Python app
over one Postgres, seeded by `tests/rust_pilot_fixture.py`. The app answered
this route itself until December 2026. It has no copy of it now, so the
service is held to two things.

WHAT THE APP ANSWERED

`tests/integration/golden/rust_trend.json.xz`: the app's answers on this seed,
recorded before its copy went (`tests/helpers/trend_golden.py`). The service
must give the same status, content type, `Vary` and JSON once keys are sorted:
`json.loads` then `json.dumps`, so `0` and `0.0` stay different numbers and a
float must agree to the last bit.

What was asked: every `period` with every spelling of every `sales_type`,
every source the header offers and every `compare_type`; explicit ranges
across both clock changes, a leap day, month ends, a year end, before and
after the history, reversed; dates `strptime` forgives and dates it refuses;
the validators' 400s and FastAPI's 422s; the period shortcuts one second
either side of the Kyiv midnights that matter; `granularity=monthly`. The
forecast, over the one seeded below: this month and this week either side of
those midnights, ranges ahead and past the 60-day horizon, a day it skips, a
day stored without a value, metrics absent or zero, trainings stamped either
side of a Kyiv midnight. The header's filters over the seed's invented
catalogue: categories at every depth and one the table does not hold, brands
in either case and three scripts and the bucket of goods with none,
promocodes in any case, source 3, and pairs of them.

WHAT THE APP SAYS BESIDE IT

A recording cannot see the app move. The cards over the chart
(`/api/summary`), the chart's own split into returning and new customers
(`/api/revenue/customer-split`) and the forecast of the month's goal
(`/api/revenue/forecast`) are still the app's, and read the same rows. So for
every request the page sends (`tests/frontend_contract.py`) the chart's bars
must add up to the cards, each bar and each point of the line under it to the
split's two parts, and the forecast bars must be the stored forecast. A
measure, a filter or a comparison window changed on one side alone fails here.

WHEN A READ FAILS

Nobody stands behind the service, so a table it cannot read is its own 503 in
the app's words. Each table it reads is taken away in turn: the requests that
need it are refused, naming the surface, and the others answered as recorded.
A statement the service's own role stops (`deploy/rust/ks_rust_api.sql`) is
that 503 too.

Skipped without the service or without a Postgres; the pilot's own workflow
(`.github/workflows/rust-pilot.yml`) runs it with both. With
`KS_RUST_PILOT_REPORT` set, the counts are written there.
"""
from __future__ import annotations

import asyncio
import json
import os
from calendar import monthrange
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qsl
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio

from tests.helpers import trend_golden
from tests.helpers.rust_service import a_new_client, needs_rust, service
from tests.helpers.trend_golden import differs

asyncpg = pytest.importorskip("asyncpg")
httpx = pytest.importorskip("httpx")

DSN = os.getenv("KS_PG_DSN")
REPORT = os.getenv("KS_RUST_PILOT_REPORT")

pytestmark = [
    needs_rust,
    pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN"),
]

KYIV = ZoneInfo("Europe/Kyiv")
# A Wednesday inside the seeded history.
NOW = "2026-10-21T09:00:00+00:00"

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
async def rust(seeded):
    async with service() as asked:
        yield asked


@pytest_asyncio.fixture
async def python_app(seeded, monkeypatch):
    """The Python app in-process on the seed, signed in as the same admin,
    its clock `_Clock`."""
    from core import read_fallback
    from tests.sessions import hardcoded_admin, session_cookie
    from web.main import app
    from web.ratelimit import limiter

    monkeypatch.setenv("KS_PG_DSN", DSN)
    limiter.reset()
    for clock in ("core.filters.datetime", "web.routes.api.analytics._datetime",
                  "core.prediction_service.datetime"):
        monkeypatch.setattr(clock, _Clock)
    read_fallback.reset_counts()
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=5)
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    try:
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)):
            async with httpx.AsyncClient(
                    transport=transport, base_url="http://python",
                    headers={"Cookie": session_cookie(hardcoded_admin(), "admin")}) as python:
                yield python
    finally:
        _Clock.pinned = None
        await pool.close()


def test_the_seed_puts_each_midnight_order_on_its_kyiv_day(seeded):
    """The harness exercises the boundaries only if production's Silver put
    the orders where they belong: otherwise both services would agree about
    a day that holds the wrong orders."""
    from tests.rust_pilot_fixture import BOUNDARY_ID_BASE, BOUNDARY_ORDERS

    expected = {BOUNDARY_ID_BASE + i: day for i, (_, day) in enumerate(BOUNDARY_ORDERS)}
    assert seeded == expected


# ─── What the app answered ───────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_every_answer_is_the_recorded_one(rust):
    recorded = trend_golden.answers()
    statuses: Counter = Counter()
    measures: Counter = Counter()
    forecasts, byte_identical, wrong = 0, 0, []
    for (query, now), expected in recorded.items():
        got = await rust.trend(query, now)
        found = differs(expected, got)
        if found:
            wrong.append({"query": query, "now": now, "difference": found})
            continue
        byte_identical += expected.content == got.content
        statuses[got.status_code] += 1
        if got.status_code == 200:
            body = got.json()
            measures[body["measure"]] += any(body["revenue"])
            forecasts += "forecast" in body
    _REPORT["recorded"] = {
        "requests": len(recorded), "byte_identical": byte_identical,
        "statuses": dict(sorted(statuses.items())), "with_forecast": forecasts,
        "with_revenue_by_measure": dict(sorted(measures.items())), "different": wrong[:50]}
    assert not wrong, (
        f"{len(wrong)} of {len(recorded)} answers differ from the recording; first: "
        + json.dumps(wrong[:5], ensure_ascii=False, indent=1))
    # The recording reached every kind of answer it claims to, on real numbers.
    assert {200, 400, 422} <= set(statuses), statuses
    assert measures["revenue"] > 1000 and measures["goods_value"] > 300, measures
    assert forecasts > 30, forecasts


@pytest.mark.asyncio
async def test_a_nul_is_refused_before_routing_byte_for_byte(python_app, rust):
    """`RejectNulMiddleware`: any `/api/` path, served or not, with a NUL in
    the path or the query string, is the same 400 before any route runs."""
    for url in ("/api/revenue%00/trend", "/api/nowhere%00", "/api/revenue/trend?period=%00",
                "/api/nowhere?x=1&y=%00", "/%61pi/revenue/trend%00"):
        expected, got = await python_app.get(url), await rust.get(url)
        assert expected.status_code == 400, (url, expected.status_code)
        assert differs(expected, got) is None, (url, differs(expected, got))
        assert expected.content == got.content, (url, expected.content, got.content)


# ─── What the app says beside it ─────────────────────────────────────────────
#
# An ordinary Wednesday, and the first of a month at its Kyiv midnight; two
# custom ranges, one reaching ahead; no filter, and one of each the header has.
PAGE_INSTANTS = (NOW, "2026-10-31T22:00:00+00:00")
PAGE_RANGES = (("2026-10-01", "2026-10-15"), ("2026-10-15", "2026-11-30"))
PAGE_FILTERS = ({"category_id": 1}, {"brand": "BrandA"}, {"promocode": "SALE"})


def _page_queries(today_utc: date, filters: List[Dict[str, Any]]) -> List[str]:
    """Every query `useRevenueTrend` builds on `/`, from the page's own code.
    The hook asks for a custom range's forecast by the browser's UTC day."""
    from tests import frontend_contract as page

    page.check_shapes()
    views: List[Dict[str, str]] = [{"period": period} for period in page.periods()]
    views += [{"period": "custom", "start_date": s, "end_date": e} for s, e in PAGE_RANGES]
    return [page.trend_query(today_utc=today_utc, sales_type=sales_type, compare_type=compare,
                             **view, **chosen)
            for view in views for sales_type in page.sales_types()
            for compare in page.compare_types() for chosen in filters]


class _Beside:
    """The app's other answers about the same orders, each question once:
    the page asks the cards one thing whatever the chart is compared with."""

    def __init__(self, python: Any):
        self._python = python
        self._said: Dict[tuple, Any] = {}

    async def ask(self, path: str, **params: str) -> Any:
        key = (path, _Clock.pinned, *sorted(params.items()))
        if key not in self._said:
            said = await self._python.get(path, params=params, headers=a_new_client())
            assert said.status_code == 200, (path, params, said.text[:200])
            self._said[key] = said.json()
        return self._said[key]


def _days(first: date, last: date) -> List[date]:
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def _drawn_to(period: Optional[str], first: date, last: date) -> date:
    """A running month or week ends today and is drawn to its last day."""
    if period == "month":
        return first.replace(day=monthrange(first.year, first.month)[1])
    return first + timedelta(days=6) if period == "week" else last


async def _contradiction(beside: _Beside, query: str, chart: Dict[str, Any]) -> Optional[str]:
    """What in the chart the app's other answers contradict, or None."""
    from core.filters import parse_period
    from core.repositories.revenue import RevenueMixin

    which = dict(parse_qsl(query))       # what is left is the sales type and a filter
    compare = which.pop("compare_type", "previous_period")
    wants_forecast = which.pop("include_forecast", None) == "true"
    monthly = which.pop("granularity", None) == "monthly"
    when = {k: which.pop(k) for k in ("period", "start_date", "end_date") if k in which}
    dates = parse_period(**when)
    first, last, today = dates.start, dates.end, _Clock.now(KYIV).date()

    async def split(**window: str) -> Dict[str, float]:
        said = await beside.ask("/api/revenue/customer-split", **window, **which)
        assert said["measure"] == chart["measure"], (query, said["measure"], chart["measure"])
        return {p["date"]: total for p in said["points"]
                if (total := round(p["returning"] + p["new"], 2))}

    # The cards: the period's money and its orders.
    cards = await beside.ask("/api/summary", **when, **which)
    total = round(sum(chart["revenue"]), 2), sum(chart["orders"])
    if total != (cards["totalRevenue"], cards["totalOrders"]):
        return f"the bars add up to {total}, the cards say {cards}"

    if monthly:
        months = list(dict.fromkeys(d.strftime("%m.%Y") for d in _days(first, last)))
        bars = {m: v for m, v in zip(chart["labels"], chart["revenue"]) if v}
        parts = await split(**when, granularity="monthly")
        if chart["labels"] != months or bars != parts:
            return f"the months are {bars}, the split says {parts}"
        extra = {"comparison", "forecast"} & set(chart)
        return f"{extra} on months" if extra else None

    # Each bar that has happened, day by day.
    end = _drawn_to(when.get("period"), first, last)
    by_label = {d.strftime("%d.%m"): d for d in _days(first, end)}
    days = [by_label[label] for label in chart["labels"]]
    bars = dict(zip(days, chart["revenue"]))
    behind = _days(first, min(last, today))
    if days[:len(behind)] != behind:
        return f"the days drawn are {chart['labels']}"
    sold = {d.isoformat(): bars[d] for d in behind if bars[d]}
    parts = await split(**when)
    if sold != parts:
        return f"the days sold {sold}, the split says {parts}"

    # The line under them: the same position of the window before the whole
    # period, and the badge, the days that have happened on both sides.
    line = chart["comparison"]
    start, stop = RevenueMixin._comparison_window(first, end, compare)
    if line["period"] != {"start": start.isoformat(), "end": stop.isoformat(), "type": compare}:
        return f"compared with {line['period']}, not {start}..{stop}"
    before = await split(start_date=start.isoformat(), end_date=stop.isoformat())
    for day, value in zip(days, line["revenue"], strict=True):
        there = start + (day - first)
        if there > today:
            continue                     # the split reads nothing that is ahead
        if value != (before.get(there.isoformat(), 0) if there <= stop else 0):
            return f"beside {day} stands {value}, {there} sold {before.get(there.isoformat())}"
    now, then = (sum(series[:len(behind)]) for series in (chart["revenue"], line["revenue"]))
    growth = round((now - then) / then * 100, 1) if then else 0
    if line["totals"] != {"current": round(now, 2), "previous": round(then, 2),
                          "growth_percent": growth}:
        return f"the growth badge says {line['totals']}, the days {now} and {then}"

    # The forecast bars: the stored forecast's days of the period, a day at
    # the larger of its actual and its forecast.
    forecast = chart.get("forecast")
    stored = []
    if wants_forecast:
        said = await beside.ask("/api/revenue/forecast", sales_type=which["sales_type"])
        stored = [p for p in said.get("daily_predictions", ())
                  if first <= date.fromisoformat(p["date"]) <= end]
    ahead = [d for d in (date.fromisoformat(p["date"]) for p in stored) if d > last]
    if days[len(_days(first, last)):] != ahead:
        return f"drawn ahead {chart['labels']}, stored {ahead}"
    if not stored:
        return f"a forecast nobody stored: {forecast}" if forecast else None
    if not forecast or forecast["daily_predictions"] != stored:
        return f"the forecast is {forecast}, stored {stored}"
    so_far = round(total[0], 2)
    to_come = round(sum(max(0.0, p["predicted_revenue"] - bars[date.fromisoformat(p["date"])])
                        for p in stored), 2)
    badge = {"actual_to_date": so_far, "predicted_remaining": to_come,
             "predicted_total": round(so_far + to_come, 2)}
    if badge != {k: forecast[k] for k in badge}:
        return f"the forecast badge should say {badge}: {forecast}"
    return None


async def _beside_the_app(python: Any, rust: Any, now: Optional[str],
                          queries: List[str]) -> Tuple[Counter, List[dict]]:
    """Requests at one instant: how many there were and what they drew, and
    those the app contradicts."""
    _Clock.pinned = datetime.fromisoformat(now) if now else None
    beside, drew, wrong = _Beside(python), Counter(), []
    for query in queries:
        got = await rust.trend(query, now)
        assert got.status_code == 200, (query, got.text[:200])
        chart = got.json()
        drew.update(requests=1, bars=any(chart["revenue"]), forecast="forecast" in chart,
                    comparison=any(chart.get("comparison", {}).get("revenue", ())))
        found = await _contradiction(beside, query, chart)
        if found:
            wrong.append({"query": query, "now": now, "contradiction": found[:600]})
    return drew, wrong


@pytest.mark.asyncio
async def test_the_chart_agrees_with_what_stands_beside_it(python_app, rust):
    from core import read_fallback
    from tests import frontend_contract as page

    filters: List[Dict[str, Any]] = [
        {}, *({"source_id": source} for source in page.sources()), *PAGE_FILTERS]
    drew, wrong = Counter(), []
    for now in PAGE_INSTANTS:
        today_utc = datetime.fromisoformat(now).astimezone(timezone.utc).date()
        more, found = await _beside_the_app(
            python_app, rust, now, _page_queries(today_utc, filters))
        drew += more
        wrong += found
    _REPORT["beside_the_app"] = {**drew, "contradicted": wrong[:50]}
    assert not wrong, (f"{len(wrong)} of {drew['requests']} page requests contradicted; first: "
                       + json.dumps(wrong[:5], ensure_ascii=False, indent=1))
    # Real numbers were compared, on every part of the answer.
    assert drew["bars"] > 1000 and drew["comparison"] > 1000 and drew["forecast"] > 20, drew
    # And the app's every read answered.
    assert read_fallback.refusals() == {}


@pytest.mark.asyncio
async def test_and_on_the_real_clock(python_app, rust):
    """Nothing pinned: each side reads its own clock. Asked again if a Kyiv
    midnight fell in between. Without the forecast: the app's own reads sixty
    days ahead, and the seed holds a day without a value (`NO_FORECAST`)."""
    queries = [query.replace("&include_forecast=true", "")
               for query in _page_queries(datetime.now(timezone.utc).date(), [{}])]
    for _ in range(3):
        day = datetime.now(KYIV).date()
        drew, wrong = await _beside_the_app(python_app, rust, None, queries)
        if datetime.now(KYIV).date() == day:
            break
    _REPORT["real_clock"] = {**drew, "contradicted": wrong[:50]}
    assert drew["requests"] and not wrong, wrong[:5]


# ─── When a read fails ───────────────────────────────────────────────────────
#
# Each table the trend reads, the surface its 503 names, and the requests that
# need it: the whole list, so that a request refused for a table it does not
# read fails here as well. Without the forecast's table the chart is served
# without its forecast.
NEEDS: Dict[str, Tuple[Optional[str], Tuple[str, ...]]] = {
    "gold.daily_revenue": ("dashboard", (
        "period=month", "source_id=7&period=week",
        "source_id=7&period=week&compare_type=year_ago", "promocode=%20%20&period=week",
        "period=month&include_forecast=true", "period=week&include_forecast=true")),
    "silver.orders": ("dashboard", (
        "source_id=3&period=month", "promocode=SALE&period=month",
        "promocode=SALE&source_id=3&period=week")),
    "silver.order_lines": ("dashboard", (
        "brand=BrandA&period=month", "category_id=1&period=month",
        "category_id=11&brand=BrandA&period=week", "brand=Unknown&promocode=SALE&source_id=3",
        "category_id=99&granularity=monthly&period=all_time")),
    "bronze.categories": ("lookups", (
        "category_id=1&period=month", "category_id=11&brand=BrandA&period=week",
        "category_id=99&granularity=monthly&period=all_time")),
    "app.revenue_predictions": (None, (
        "period=month&include_forecast=true", "period=week&include_forecast=true")),
}


async def _refusal(surface: str) -> trend_golden.Answer:
    """The app's own 503 for a read of `surface` that failed."""
    from core.read_fallback import ReadUnavailable
    from web.main import app

    said = await app.exception_handlers[ReadUnavailable](None, ReadUnavailable(surface))
    return trend_golden.Answer(said.status_code, {
        "content-type": said.headers["content-type"], "vary": "Accept-Encoding"}, said.body)


async def _rename(pool: Any, table: str, name: str) -> None:
    kind = "VIEW" if table.startswith("silver.order_lines") else "TABLE"
    await pool.execute(f"ALTER {kind} {table} RENAME TO {name}")


@pytest.mark.asyncio
@pytest.mark.parametrize("table", NEEDS)
async def test_a_table_it_cannot_read_is_the_apps_503(rust, table):
    """Asked with the table gone: the requests that need it are refused, the
    others answered as recorded, and the service counts exactly its refusals.
    Once it is back, every one is answered."""
    recorded = trend_golden.answers()
    surface, needing = NEEDS[table]
    asked = dict.fromkeys(query for _surface, queries in NEEDS.values() for query in queries)
    expected = {query: recorded[query, NOW] for query in asked}
    without = dict(expected)
    for query in needing:
        without[query] = (await _refusal(surface) if surface else
                          recorded[query.replace("&include_forecast=true", ""), NOW])

    async def wrong(said: Dict[str, trend_golden.Answer]) -> Dict[str, str]:
        return {q: found for q in asked if (found := differs(said[q], await rust.trend(q, NOW)))}

    schema, name = table.split(".")
    before = await rust.failed()
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=1)
    try:
        await _rename(pool, table, f"{name}_pilot_aside")
        try:
            assert await wrong(without) == {}
        finally:
            await _rename(pool, f"{schema}.{name}_pilot_aside", name)
    finally:
        await pool.close()
    after = await rust.failed()
    grew = {why: n - before.get(why, 0) for why, n in after.items() if n != before.get(why, 0)}
    assert grew == ({"read": len(needing)} if surface else {})
    assert await wrong(expected) == {}


@pytest.mark.asyncio
async def test_a_statement_the_role_stops_is_a_503_of_its_own(rust):
    """A lock the role will not wait for (`lock_timeout` 1 s), as behind a
    migration's DDL: refused as any read that failed, counted as what it was,
    and answered again once the lock is gone."""
    before = (await rust.failed()).get("timeout", 0)
    conn = await asyncpg.connect(DSN)
    try:
        locked = conn.transaction()
        await locked.start()
        await conn.execute("LOCK TABLE gold.daily_revenue IN ACCESS EXCLUSIVE MODE")
        try:
            got = await rust.trend("period=month", NOW)
        finally:
            await locked.rollback()
    finally:
        await conn.close()
    assert differs(await _refusal("dashboard"), got) is None, got.text[:200]
    assert (await rust.failed()).get("timeout", 0) == before + 1
    again = await rust.trend("period=month", NOW)
    assert differs(trend_golden.answers()["period=month", NOW], again) is None
