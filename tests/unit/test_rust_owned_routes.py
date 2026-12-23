"""A route the Rust service answers: gone from the app, and declared as it was.

`tests/rust_owned_routes.py` declares what the app no longer holds. Four
things keep that declaration true: the app has no copy of the route, the
chart opens to whoever its split opens to, the declaration refuses what the
app refused and in the same words (`tests/helpers/trend_golden.py`, recorded
before the app's copy went), and it lets through everything the page sends
(`tests/frontend_contract.py`).

A validator or a period rule changed in `core/` fails the third. The Rust
service has its own copy of each (`rust/crates/ks-api/src/validate.rs`,
`params.rs`, `period.rs`), so move that one too, and say in the harness what
the request answers now.
"""
from __future__ import annotations

from datetime import date
from itertools import product
from types import SimpleNamespace
from typing import Dict, Iterable, List
from urllib.parse import parse_qsl

import pytest

from tests import frontend_contract as page
from tests.helpers import trend_golden
from tests.routes_helper import iter_endpoints, query_param_names


@pytest.fixture
def app():
    from web.main import app
    return app


@pytest.fixture
def ask(app, admin_client, monkeypatch):
    """Asks the declared route under the app's middleware, as an admin."""
    from tests.rust_owned_routes import mounted
    from web.ratelimit import limiter

    monkeypatch.setattr(limiter, "enabled", False)
    with mounted(app):
        yield lambda query: admin_client.get(f"/api/revenue/trend?{query}")


def _recorded(status: Iterable[int]) -> Dict[str, trend_golden.Answer]:
    return {query: answer for (query, _now), answer in trend_golden.answers().items()
            if answer.status_code in status}


# ─── The app has no copy ────────────────────────────────────────────────────

def test_the_app_has_none_of_them(app):
    from tests.rust_owned_routes import ROUTES

    declared = {(route.path, method) for route in ROUTES for method in route.methods}
    served = {(e.path, method) for e in iter_endpoints(app) for method in e.methods or ()}
    assert declared and served
    assert not declared & served, "two copies answer one route, and nobody holds them equal"


def test_asked_of_the_app_it_is_a_404_in_json(app):
    """What a request that misses nginx's `routes.conf` is told: never the
    page's shell with a 200, which a script reads as success."""
    from fastapi.testclient import TestClient

    from tests.rust_owned_routes import ROUTES

    for route in ROUTES:
        response = TestClient(app).get(route.path, follow_redirects=False)
        assert (response.status_code, response.json()) == (404, {"detail": "Not Found"})


# ─── Who may ask ────────────────────────────────────────────────────────────

def test_the_trend_opens_to_whoever_its_split_opens_to():
    """The page asks the chart's split («Постоянные и новые») of the app, for
    the same days: the same gates in the same order, and the same number of
    asks a minute. So a dashboard gate that moves in the app moves here."""
    from tests.rust_access_contract import build

    routes = {route["path"]: route for route in build()["routes"] if route["kind"] == "api"}
    trend, split = (routes[path] for path in ("/api/revenue/trend",
                                              "/api/revenue/customer-split"))
    assert trend["dependencies"] == split["dependencies"] != []
    assert [limit["limit"] for limit in trend["rate_limits"]] == [
        limit["limit"] for limit in split["rate_limits"]] != []


# ─── What it refuses, and what it lets through ──────────────────────────────

def test_the_trend_refuses_what_the_app_refused_in_the_same_words(ask):
    refusals = _recorded((400, 422))
    assert len(refusals) > 100
    wrong = {}
    for query, expected in refusals.items():
        got = ask(query)
        if trend_golden.differs(expected, got) or got.content != expected.content:
            wrong[query] = (expected.status_code, expected.text, got.status_code, got.text)
    assert not wrong


def _cover(queries: Iterable[str]) -> List[str]:
    """As few as hold every value of every parameter asked for, and every
    pair of dates."""
    seen, kept = set(), []
    for query in queries:
        pairs = parse_qsl(query, keep_blank_values=True)
        named = dict(pairs)
        holds = {*pairs, ("start_date", "end_date",
                          named.get("start_date"), named.get("end_date"))}
        if holds - seen:
            seen |= holds
            kept.append(query)
    return kept


def test_the_trend_lets_through_what_the_app_answered(ask):
    from tests.rust_owned_routes import PASSED

    queries = _cover(_recorded((200,)))
    assert len(queries) > 100
    assert {q: r.text for q in queries if (r := ask(q)).status_code != PASSED} == {}


def test_the_trend_lets_through_everything_the_page_sends(ask):
    """Its names as well: FastAPI, and the service after it, drop a parameter
    they do not know without a word."""
    from tests.rust_owned_routes import PASSED, ROUTES

    ranges = [{"period": period} for period in page.periods()]
    ranges.append({"period": "custom", "start_date": "2026-11-01", "end_date": "2026-11-30"})
    filters = [{}, {"category_id": 7}, {"brand": "Brand & Co"}, {"promocode": "SAVE10"}]
    filters += [{"source_id": source} for source in page.sources()]
    queries = {
        page.trend_query(today_utc=date(2026, 11, 12), sales_type=sales_type,
                         compare_type=compare_type, **when, **narrowed)
        for when, sales_type, compare_type, narrowed in product(
            ranges, page.sales_types(), page.compare_types(), filters)}
    [trend] = iter_endpoints(SimpleNamespace(routes=ROUTES))
    assert {name for query in queries for name, _ in parse_qsl(query)} <= query_param_names(trend)
    assert {q: r.text for q in sorted(queries) if (r := ask(q)).status_code != PASSED} == {}
