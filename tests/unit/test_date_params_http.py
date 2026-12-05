"""Every dashboard route answers a malformed date, a date outside the window,
or a range over the cap, 400 — in the shape its other validators answer.

The routes are read off the app: every GET under /api/ that takes
`start_date` and `end_date`, 36 on 2026-10-21, so one added later is covered
without being listed. Each must answer

- a malformed `start_date` or `end_date` with 400 `{"detail": "<field>: ..."}`.
  It answered 500 `{"error": "Internal Server Error", ...}`: 32 of the 36
  called `parse_period` after their `try`, and its ValueError reached the
  catch-all in web/main.py.
- a well-formed date outside 2000-01-01..2099-12-31 the same way. Eight
  routes answered the calendar's own edges 500, from an OverflowError or a
  ValueError in their date arithmetic (measured 2026-10-22), and every route
  answered a date beyond the window with zeros.
- a range over MAX_RANGE_DAYS with 400 `{"detail": "date_range: ..."}`.

`{"detail": ...}` is what every validator on these routes answers, through
the route's own `except ValidationError`, so the parse moved inside it. The
app-wide ValidationError handler would have answered 400 as well, but with
`"error"` beside the detail — a second shape on the same routes, and the four
/api/reports routes that already wrapped the parse would have kept the first.

Valid input answers as it did: a form `strptime` forgives gives the body its
ISO spelling gives, a range of exactly the cap is answered, and so are the
window's own edges, under every comparison. So is 29 February, which the
marketing report and its CSV answered 500 until its year ago became the
trend's. `parse_period` itself is tests/unit/test_filters_parse_period.py.
"""
import os
from datetime import date, timedelta

import pytest

from core.filters import MAX_RANGE_DAYS
from tests.routes_helper import iter_endpoints
from tests.helpers.route_sweep import _request_for
from web.main import app

# The routers step 14's S14-05 to S14-07 left on Postgres alone, by the
# module each reads through, and the routes they answer. Those routes are
# answered by a real Postgres here; without one they refuse, and say so as a
# skip. (A fixture kept chain 7a's goal table on DuckDB here until S14-07,
# whose `_goals_run` reads Postgres whatever the chain says; no dated route
# reads it.)
POSTGRES_ONLY = ("pg_traffic_read", "pg_margin_read", "pg_products_intel_read",
                 "pg_reports_read", "pg_marketing_read", "pg_lookups_read",
                 "pg_dashboard_read", "pg_silver_read",
                 # `/expenses`, S14-07.
                 "pg_expenses_read")
POSTGRES_ONLY_ROUTES = ("/api/traffic/", "/api/margin/", "/api/products/intel/",
                        "/api/reports/", "/api/promocodes/analytics",
                        # The dashboard's, S14-06.
                        "/api/summary", "/api/revenue/trend",
                        "/api/revenue/customer-split", "/api/sales/by-source",
                        "/api/products/top", "/api/returns",
                        "/api/products/performance", "/api/brands/analytics",
                        "/api/categories/breakdown", "/api/customers/insights",
                        # `/expenses`, S14-07.
                        "/api/expenses/")
DSN = os.getenv("KS_PG_DSN")


class _OneConnectionPool:
    """What `core.pg_gold_read`'s two readers ask `get_pool` for, one
    connection per `acquire()` on the caller's loop."""

    def acquire(self):
        return _OneConnection()


class _OneConnection:
    async def __aenter__(self):
        import asyncpg

        self.conn = await asyncpg.connect(DSN)
        return self.conn

    async def __aexit__(self, *exc):
        await self.conn.close()


@pytest.fixture(autouse=True)
def _postgres_only_routers_on_their_own_connections(monkeypatch):
    """The routers with no DuckDB tail read a live Postgres, one connection
    per statement on the request's own loop: the client runs every request
    on a loop of its own, and a pool would outlive the loop it was made on.
    What is read is whatever the database holds — the question is the
    status, not the numbers. The dashboard's Gold readers take the pool
    from `core.pg.get_pool` themselves, so they are handed one that opens a
    connection per `acquire()`."""
    if not DSN:
        return
    from unittest.mock import AsyncMock, patch

    from core import pg_gold_read

    async def fetch(sql, params=()):
        import asyncpg

        from core.sql_dialect import numbered

        conn = await asyncpg.connect(DSN)
        try:
            rows = await conn.fetch(numbered(sql), *params)
        finally:
            await conn.close()
        return [tuple(r) for r in rows]

    for module in POSTGRES_ONLY:
        monkeypatch.setattr(f"core.{module}.fetch", fetch)
    # The expenses' history gate reads `meta.mirror_state` through the pool;
    # the question here is the dates, so the history is across.
    from core import pg_expenses_read

    monkeypatch.setattr(pg_expenses_read, "backfilled", AsyncMock(return_value=True))

    def on_one_connection(reader):
        async def read(*args, **kwargs):
            with patch("core.pg.get_pool",
                       new=AsyncMock(return_value=_OneConnectionPool())):
                return await reader(*args, **kwargs)
        return read

    for name in ("fetch_summary", "fetch_series"):
        monkeypatch.setattr(pg_gold_read, name,
                            on_one_connection(getattr(pg_gold_read, name)))


def _needs_postgres(path: str) -> None:
    if not DSN and path.startswith(POSTGRES_ONLY_ROUTES):
        pytest.skip("needs a live PostgreSQL at KS_PG_DSN")


# The routes that answer from Google Analytics, not a store. They are
# configured with the funnel tests' key and answered by their fake Google, so
# nothing leaves the suite. Today no date sent here falls inside the 14 months
# GA4 holds, and the service asks nothing for a window with none of those
# days. The fake is there for the day one does.
GA4_ROUTES = ("/api/traffic/funnel",)


@pytest.fixture
def ga4_faked(monkeypatch, tmp_path):
    import json

    import httpx

    from core import ga4
    from tests.helpers.ga4_funnel_fakes import INFO, _Google
    from web.services import ga4_funnel_service

    key = tmp_path / "ga4-reader.json"
    key.write_text(json.dumps(INFO))
    monkeypatch.setenv("KS_GA4_KEY_FILE", str(key))
    monkeypatch.setenv("KS_GA4_PROPERTY_ID", "123")
    ga4_funnel_service._reset_cache()
    ga4._reset_token()
    real = ga4_funnel_service.get_funnel

    async def get_funnel(start, end, **kwargs):
        async with httpx.AsyncClient(transport=httpx.MockTransport(_Google())) as client:
            return await real(start, end, client=client, **kwargs)

    monkeypatch.setattr(ga4_funnel_service, "get_funnel", get_funnel)
    yield
    ga4_funnel_service._reset_cache()
    ga4._reset_token()


# The route that answers from the ad spend Meta's import keeps (revision
# 0043). Nothing imported is its 503 "not configured", so it is answered by
# one account imported through yesterday and no spend: the question here is
# the dates.
AD_SPEND_ROUTES = ("/api/marketing/ad-spend",)


@pytest.fixture
def ad_spend_imported(monkeypatch):
    from datetime import date as _date

    from core import ad_spend_read

    account = ad_spend_read.Account("meta", "1", "KS", "UAH", "Europe/Kiev", 1,
                                    _date(2023, 12, 1), _date.today() - timedelta(days=1), None)

    async def read(start, end, *, campaigns, active_ids):
        first, last = ad_spend_read.served_window([account], start, end, active_ids)
        return ad_spend_read.Readings((account,), first, last, (), {})

    monkeypatch.setattr(ad_spend_read, "read", read)


DATED = sorted(
    (e for e in iter_endpoints(app)
     if "GET" in e.methods and e.path.startswith("/api/")
     and {"start_date", "end_date"} <= {q.name for q in e.route.dependant.query_params}),
    key=lambda e: e.path,
)


def _get(client, endpoint, **dates):
    path, params = _request_for(endpoint)
    return client.get(path, params={**params, **dates})


def _refused_naming(response, field: str) -> None:
    """A 400 in the one shape these routes' validators answer,
    `{"detail": "<field>: ..."}`, naming the parameter refused."""
    assert response.status_code == 400, response.text
    body = response.json()
    assert set(body) == {"detail"}, body
    assert body["detail"].startswith(f"{field}:"), body


def test_the_walk_finds_the_routes():
    """A walk that found nothing would pass every test below."""
    paths = {e.path for e in DATED}
    assert len(paths) >= 36
    assert {"/api/revenue/trend", "/api/expenses/summary", "/api/expenses/profit",
            "/api/customers/insights", "/api/reports/summary",
            "/api/traffic/transactions", "/api/margin/overview"} <= paths


@pytest.mark.parametrize("field", ["start_date", "end_date"])
@pytest.mark.parametrize("endpoint", DATED, ids=lambda e: e.path)
def test_a_malformed_date_is_a_400_naming_it(admin_client, endpoint, field):
    dates = {"start_date": "2026-01-01", "end_date": "2026-01-31", field: "2026-02-30"}
    _refused_naming(_get(admin_client, endpoint, **dates), field)


@pytest.mark.parametrize("endpoint", DATED, ids=lambda e: e.path)
def test_a_range_over_the_cap_is_a_400(admin_client, endpoint):
    start = date(2000, 1, 1)
    end = start + timedelta(days=MAX_RANGE_DAYS)
    r = _get(admin_client, endpoint, start_date=start.isoformat(), end_date=end.isoformat())
    _refused_naming(r, "date_range")


@pytest.mark.parametrize("raw", ["2026-02-30", "2026-13-01", "26-01-01", "2026-01-01T00:00"])
def test_the_pilots_four_on_the_trend(admin_client, raw):
    """The four the Rust pilot reported, each a 500 on 3.14 before."""
    r = admin_client.get("/api/revenue/trend",
                         params={"start_date": raw, "end_date": "2026-03-31"})
    _refused_naming(r, "start_date")


def test_the_pilots_range_on_the_trend(admin_client):
    """0002-01-01 to 9999-12-30 with a year-ago comparison: 6.8 s of web's
    event loop and 95 MB of JSON, measured, before the cap. Its start is
    outside the window, which refuses it before its days are counted."""
    r = admin_client.get("/api/revenue/trend", params={
        "start_date": "0002-01-01", "end_date": "9999-12-30", "compare_type": "year_ago"})
    _refused_naming(r, "start_date")


# A day either side of the window, which every route answered with zeros, and
# the calendar's last day as the end alone, named before the range is
# counted. Then the three that answered 500 on eight routes between them: the
# calendar's last day under a per-day loop, year 1 under a comparison, and a
# backwards range whose previous period lands past 9999-12-31. Each starts
# outside the window as well, and the start is the date named.
OUTSIDE = [
    ("start_date", "1999-12-31", "2000-01-31"),
    ("end_date", "2099-12-01", "2100-01-01"),
    ("end_date", "2099-12-31", "9999-12-31"),
    ("start_date", "9999-12-01", "9999-12-31"),
    ("start_date", "0001-01-01", "0001-01-31"),
    ("start_date", "9999-12-31", "0001-01-01"),
]
COMPARISONS = ["previous_period", "year_ago", "month_ago"]


@pytest.mark.parametrize("field, start, end", OUTSIDE)
@pytest.mark.parametrize("endpoint", DATED, ids=lambda e: e.path)
def test_a_date_outside_the_window_is_a_400_naming_it(admin_client, endpoint, field, start, end):
    _refused_naming(_get(admin_client, endpoint, start_date=start, end_date=end), field)


@pytest.mark.parametrize("compare_type", COMPARISONS)
@pytest.mark.parametrize("field, start, end", OUTSIDE[3:])
def test_the_trend_refuses_them_under_every_comparison(admin_client, compare_type, field, start, end):
    """All three answered 500 under every comparison, year 1 stepping off
    the calendar its own way under each: a year, a month or a period back."""
    r = admin_client.get("/api/revenue/trend", params={
        "start_date": start, "end_date": end, "compare_type": compare_type})
    _refused_naming(r, field)


# The window's own edges, and a backwards range across all of it: every
# comparison and per-day loop they start stays on the calendar. Then 29
# February at either end of a range and alone, which the marketing report and
# its CSV answered 500: their year ago was `date.replace(year=...)`.
INSIDE = [
    ("2000-01-01", "2000-01-01"),
    ("2099-12-31", "2099-12-31"),
    ("2099-12-31", "2000-01-01"),
    ("2024-02-29", "2024-03-31"),
    ("2024-02-01", "2024-02-29"),
    ("2028-02-29", "2028-02-29"),
]


@pytest.mark.parametrize("start, end", INSIDE)
@pytest.mark.parametrize("endpoint", DATED, ids=lambda e: e.path)
def test_dates_inside_the_window_are_answered(admin_client, endpoint, start, end, request):
    if endpoint.path in GA4_ROUTES:
        request.getfixturevalue("ga4_faked")
    elif endpoint.path in AD_SPEND_ROUTES:
        request.getfixturevalue("ad_spend_imported")
    else:
        _needs_postgres(endpoint.path)
    r = _get(admin_client, endpoint, start_date=start, end_date=end)
    assert r.status_code == 200, r.text


@pytest.mark.parametrize("compare_type", COMPARISONS)
@pytest.mark.parametrize("start, end", INSIDE)
def test_the_trend_answers_them_under_every_comparison(admin_client, compare_type, start, end):
    _needs_postgres("/api/revenue/trend")
    r = admin_client.get("/api/revenue/trend", params={
        "start_date": start, "end_date": end, "compare_type": compare_type})
    assert r.status_code == 200, r.text


FEBRUARY_2024 = {"start_date": "2024-02-01", "end_date": "2024-02-29"}


def test_the_marketing_report_takes_29_february_a_year_back_to_the_28th(admin_client):
    """The same dates a year back, as the trend's year ago has always taken
    them; the previous period is the 29 days before, as it was."""
    _needs_postgres("/api/reports/marketing-summary")
    r = admin_client.get("/api/reports/marketing-summary", params=FEBRUARY_2024)
    assert r.status_code == 200, r.text
    body = r.json()
    assert (body["yoy_start_date"], body["yoy_end_date"]) == ("2023-02-01", "2023-02-28")
    assert (body["prev_start_date"], body["prev_end_date"]) == ("2024-01-03", "2024-01-31")


def test_the_marketing_csv_labels_29_february_a_year_back_as_the_28th(admin_client):
    _needs_postgres("/api/reports/marketing-summary/export/csv")
    r = admin_client.get("/api/reports/marketing-summary/export/csv", params=FEBRUARY_2024)
    assert r.status_code == 200, r.text
    assert "2023-02-01 — 2023-02-28" in r.content.decode("utf-8-sig")


@pytest.fixture
def gold_cell():
    """One retail roll-up cell in Postgres's Gold, where the trend reads it
    since step 14's S14-06, taken out again afterwards."""
    import asyncio

    import asyncpg

    _needs_postgres("/api/revenue/trend")
    day = date(2026, 1, 7)

    async def run(*statements):
        conn = await asyncpg.connect(DSN)
        try:
            for sql, args in statements:
                await conn.execute(sql, *args)
        finally:
            await conn.close()

    clear = ("DELETE FROM gold.daily_revenue WHERE date = $1", (day,))
    asyncio.run(run(clear, (
        "INSERT INTO gold.daily_revenue (date, sales_type, source_id, revenue,"
        " orders_count, unique_customers, new_customers, returning_customers,"
        " returns_count, returns_revenue, avg_order_value)"
        " VALUES ($1, 'retail', NULL, 1234.5, 3, 3, 1, 2, 0, 0, 411.5)", (day,))))
    yield
    asyncio.run(run(clear))


class TestValidInputAnswersAsBefore:
    def test_a_forgiven_form_answers_as_its_iso_spelling(self, admin_client, gold_cell):
        forgiven = admin_client.get("/api/revenue/trend", params={
            "start_date": "2026-1-5", "end_date": "2026-01- 9"})
        iso = admin_client.get("/api/revenue/trend", params={
            "start_date": "2026-01-05", "end_date": "2026-01-09"})
        assert forgiven.status_code == iso.status_code == 200
        assert forgiven.json() == iso.json()
        assert forgiven.json()["labels"] == ["05.01", "06.01", "07.01", "08.01", "09.01"]
        assert forgiven.json()["revenue"][2] == 1234.5

    def test_a_range_of_exactly_the_cap_is_answered(self, admin_client):
        _needs_postgres("/api/revenue/trend")
        start = date(2016, 1, 1)
        end = start + timedelta(days=MAX_RANGE_DAYS - 1)
        r = admin_client.get("/api/revenue/trend", params={
            "start_date": start.isoformat(), "end_date": end.isoformat()})
        assert r.status_code == 200
        assert len(r.json()["labels"]) == MAX_RANGE_DAYS

    @pytest.mark.parametrize("path", ["/api/traffic/transactions",
                                      "/api/traffic/utm-campaigns"])
    def test_traffic_refuses_a_platform_it_does_not_know(self, admin_client, path):
        """The two traffic routes that filter by `platform` refuse a value no
        classifier writes, 400 with one `detail`, rather than answer an empty
        page for it; a platform the tab offers is answered."""
        _needs_postgres(path)
        dates = {"start_date": "2026-02-01", "end_date": "2026-02-28"}
        unknown = admin_client.get(path, params={**dates, "platform": "myspace"})
        known = admin_client.get(path, params={**dates, "platform": "facebook"})
        assert unknown.status_code == 400, unknown.text
        assert set(unknown.json()) == {"detail"}, unknown.json()
        assert known.status_code == 200, known.text
