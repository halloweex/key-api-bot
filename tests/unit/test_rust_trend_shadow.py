"""The Rust trend in shadow (core/rust_trend_shadow.py), without services.

What is asked is held to the page's own code. How two answers are compared,
when a request is asked again and what a hand-over is are held with answers
made here; when a day is journalled, with the journal replaced. The harness
(tests/integration/test_rust_pilot_trend.py) runs the same comparison
against the Python app and the pilot over one Postgres.
"""
from __future__ import annotations

import asyncio
import json
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import parse_qsl

import httpx
import pytest

from core import rust_trend_shadow as shadow
from core.data_quality import Severity

REPO = Path(__file__).resolve().parents[2]
# 20:40 in Kyiv on a winter evening: the first attempt.
EVENING = datetime(2026, 11, 29, 18, 40, tzinfo=timezone.utc)


def _answer(body: Any, status: int = 200, *, vary: Optional[str] = "Accept-Encoding",
            content_type: str = "application/json") -> httpx.Response:
    headers = {"content-type": content_type}
    if vary is not None:
        headers["vary"] = vary
    return httpx.Response(status, headers=headers, content=json.dumps(body).encode())


A = _answer({"labels": ["29.11"], "revenue": [100.5]})
B = _answer({"labels": ["29.11"], "revenue": [101.5]})


# ─── What is asked is what the page sends ───────────────────────────────────

def test_the_inputs_are_the_pages():
    from tests import frontend_contract as fc

    fc.check_shapes()
    assert shadow.PERIODS == fc.periods()
    assert shadow.SALES_TYPES == fc.sales_types()
    assert shadow.COMPARES == fc.compare_types()
    assert shadow.SOURCES == (None, *fc.sources())
    assert shadow.DEFAULT_COMPARE == fc.DEFAULT_COMPARE


@pytest.mark.parametrize("today, today_utc", [
    (date(2026, 11, 29), date(2026, 11, 29)),
    # Kyiv's first minutes of a month are the last day of the previous one in
    # UTC, the day by which the hook asks a custom range for its forecast.
    (date(2026, 12, 1), date(2026, 11, 30)),
    (date(2027, 1, 3), date(2027, 1, 3)),
])
def test_every_request_is_the_one_the_page_builds(today, today_utc):
    from tests import frontend_contract as fc

    expected = [fc.trend_query(today_utc=today_utc, sales_type=sales_type,
                               compare_type=compare, source_id=source, **view)
                for view in shadow.views(today) for sales_type in fc.sales_types()
                for compare in fc.compare_types() for source in (None, *fc.sources())]
    assert shadow.cases(today, today_utc) == expected
    assert len(expected) == len(set(expected)) == 1170


def test_the_ranges_reach_the_past_today_and_the_forecast():
    today = date(2026, 11, 29)
    ends = sorted(date.fromisoformat(v["end_date"])
                  for v in shadow.views(today) if v["period"] == "custom")
    assert ends[0] < today and today in ends and ends[-1] > today
    queries = shadow.cases(today, today)
    future = [q for q in queries if f"end_date={ends[-1].isoformat()}" in q]
    assert future and all("include_forecast=true" in q for q in future
                          if "source_id" not in q)
    assert not any("category_id" in q or "brand" in q or "promocode" in q for q in queries)


# The header's lists, invented: eight categories, five brands and the bucket
# of goods with none, four promocodes.
LISTS = shadow.FilterValues(
    categories=(1, 2, 3, 11, 12, 21, 22, 31),
    brands=("Brand A", "BrandB", "Unknown", "Бренд", "O'Brand & Co.", "brand c"),
    promocodes=("SALE", "Sale10", "ЗНИЖКА", "vip"),
)


@pytest.mark.parametrize("today, today_utc", [
    (date(2026, 11, 29), date(2026, 11, 29)),
    (date(2026, 12, 1), date(2026, 11, 30)),
])
def test_every_filtered_request_is_the_one_the_page_builds(today, today_utc):
    """Under a filter the page sends no forecast, and the brand and the
    promocode go as `URLSearchParams` writes them."""
    from tests import frontend_contract as fc

    queries = shadow.filtered_cases(today, today_utc, LISTS)
    assert queries and len(queries) == len(set(queries))
    for query in queries:
        sent = dict(parse_qsl(query, keep_blank_values=True))
        view = ({"period": sent["period"]} if "period" in sent else
                {"period": "custom", "start_date": sent["start_date"],
                 "end_date": sent["end_date"]})
        rebuilt = fc.trend_query(
            today_utc=today_utc, sales_type=sent["sales_type"],
            compare_type=sent.get("compare_type", fc.DEFAULT_COMPARE),
            source_id=int(sent["source_id"]) if "source_id" in sent else None,
            category_id=int(sent["category_id"]) if "category_id" in sent else None,
            brand=sent.get("brand"), promocode=sent.get("promocode"), **view)
        assert rebuilt == query
        assert sent.get("brand") in (None, *LISTS.brands)
        assert sent.get("promocode") in (None, *LISTS.promocodes)
        assert int(sent.get("category_id", LISTS.categories[0])) in LISTS.categories
    assert not any("include_forecast" in q for q in queries)
    assert all("category_id=" in q or "brand=" in q or "promocode=" in q for q in queries)
    week = [q for d in range(7) for q in shadow.filtered_cases(
        today + timedelta(days=d), today_utc, LISTS)]
    assert any("brand=Brand+A" in q for q in week)


def test_each_value_is_asked_over_every_view_and_the_month_every_way():
    today = date(2026, 11, 29)
    queries = shadow.filtered_cases(today, today, LISTS)
    one = shadow.pick(LISTS.promocodes, today)[0]
    mine = [q for q in queries if f"promocode={one}" in q and "brand=" not in q]
    # 13 views at retail; the month under the other five sales types, the
    # two other comparisons and the four sources.
    assert len(mine) == 13 + 5 + 2 + 4
    assert sum(1 for q in queries if "brand=Unknown" in q) == 24
    # Three of each a day, the unknown bucket, and two pairs.
    assert len(queries) == 24 * (3 + 3 + 1 + 3 + 2)


def test_the_values_rotate_day_by_day():
    week = [shadow.pick(LISTS.categories, date(2026, 11, 29 - d)) for d in range(3)]
    assert all(len(set(day)) == 3 for day in week)
    assert len({c for day in week for c in day}) == len(LISTS.categories)
    assert shadow.pick(("only",), date(2026, 11, 29)) == ["only"]
    assert shadow.pick((), date(2026, 11, 29)) == []
    assert shadow.filtered_cases(date(2026, 11, 29), date(2026, 11, 29),
                                 shadow.FilterValues()) == []


# ─── How two answers are compared ───────────────────────────────────────────

def test_the_same_answer_does_not_differ_whatever_the_key_order():
    one = _answer({"a": 1, "b": [1.5, None]})
    other = httpx.Response(200, headers={"content-type": "application/json",
                                         "vary": "Accept-Encoding"},
                           content=b'{"b":[1.5,null],"a":1}')
    assert shadow.differs(one, other) is None


@pytest.mark.parametrize("theirs, word", [
    (_answer({"labels": ["29.11"], "revenue": [100.5]}, 503), "status 200 against 503"),
    (_answer({"labels": ["29.11"], "revenue": [100.5]}, content_type="text/plain"),
     "content-type"),
    (_answer({"labels": ["29.11"], "revenue": [100.5]}, vary=None), "vary"),
    (B, "$.revenue[0]: 100.5 against 101.5"),
])
def test_what_differs_is_named(theirs, word):
    assert word in (shadow.differs(A, theirs) or "")


def test_zero_is_not_zero_point_zero():
    assert shadow.differs(_answer({"x": 0}), _answer({"x": 0.0})) == "$.x: 0 against 0.0"


@pytest.mark.parametrize("answer, reason", [
    (_answer({"branch": "line_level_filter"}, 501), "line_level_filter"),
    (_answer(["not", "an", "object"], 501), "unnamed"),
    (httpx.Response(501, content=b"not json"), "unnamed"),
    (A, None),
])
def test_a_501_is_a_hand_over_by_its_branch(answer, reason):
    assert shadow.handover(answer) == reason


# ─── Python, Rust, Python ───────────────────────────────────────────────────

class _Client:
    """Answers each GET from a list, in order, and records what it was asked."""

    def __init__(self, *answers: Any) -> None:
        self.answers = list(answers)
        self.asked: List[tuple] = []
        self.headers: List[Dict[str, str]] = []

    async def get(self, url: str, headers: Optional[Dict[str, str]] = None) -> Any:
        self.asked.append((url, (headers or {}).get("X-Real-IP")))
        self.headers.append(dict(headers or {}))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def _one(python: _Client, rust: _Client) -> tuple:
    return asyncio.run(shadow.compare_one(python, rust, "period=today&sales_type=retail", "k"))


def test_rust_held_to_two_python_answers_that_agree():
    python, rust = _Client(A, A), _Client(A)
    assert _one(python, rust) == (shadow.AGREED, None)
    assert [u for u, _ in python.asked] == ["/api/revenue/trend?period=today&sales_type=retail"] * 2
    assert {k for _, k in python.asked + rust.asked} == {"k"}


def test_rust_alone_is_asked_as_nginx_asks_it_once_the_filters_are_switched():
    python, rust = _Client(A, A), _Client(A)
    _one(python, rust)
    assert [h.get("X-Pilot-Filters") for h in rust.headers] == ["serve"]
    assert all("X-Pilot-Filters" not in h for h in python.headers)


def test_a_rust_answer_that_differs_is_a_difference():
    outcome, found = _one(_Client(A, A), _Client(B))
    assert outcome == shadow.DIFFERENT and "100.5 against 101.5" in found


def test_data_that_moved_is_asked_again():
    """An order landed between the two Python answers: asked again, and the
    second round settles."""
    python, rust = _Client(A, B, B, B), _Client(B, B)
    assert _one(python, rust) == (shadow.AGREED, None)
    assert len(python.asked) == 4 and len(rust.asked) == 2


def test_data_that_never_settles_is_unsettled():
    python = _Client(*[A, B] * shadow.ATTEMPTS)
    rust = _Client(*[A] * shadow.ATTEMPTS)
    outcome, why = _one(python, rust)
    assert outcome == shadow.UNSETTLED and "moved" in why


def test_a_hand_over_is_counted_without_asking_python_again():
    python, rust = _Client(A), _Client(_answer({"branch": "pool"}, 501))
    assert _one(python, rust) == (shadow.HANDED, "pool")
    assert len(python.asked) == 1


def test_a_slow_answer_is_asked_again():
    python = _Client(httpx.ReadTimeout("timed out"), A, A)
    rust = _Client(A)
    assert _one(python, rust) == (shadow.AGREED, None)


def test_a_side_that_refuses_the_connection_stops_the_attempt():
    python = _Client(A, A, A, A)
    rust = _Client(A, httpx.ConnectError("refused"))
    tally = asyncio.run(shadow.compare_all(python, rust, ["q1", "q2", "q3"], run="r"))
    assert tally.agreed == 1 and tally.done == 1 and not tally.complete
    assert "ks-rust-api did not answer" in tally.stopped and "after 1 of 3" in tally.stopped


def test_each_request_has_a_client_key_of_its_own():
    python, rust = _Client(A, A, A, A), _Client(A, A)
    tally = asyncio.run(shadow.compare_all(python, rust, ["q1", "q2"], run="r"))
    assert tally.complete and tally.agreed == 2
    assert [k for _, k in python.asked] == ["rust-trend-shadow-r-1"] * 2 + ["rust-trend-shadow-r-2"] * 2
    assert [k for _, k in rust.asked] == ["rust-trend-shadow-r-1", "rust-trend-shadow-r-2"]


# ─── The findings ───────────────────────────────────────────────────────────

def test_a_clean_day_files_nothing():
    assert shadow.judge(shadow.Tally(asked=3, agreed=3)) == []


def test_each_kind_of_finding_is_a_warn_naming_its_requests():
    tally = shadow.Tally(asked=5, agreed=1, different=[("q1", "$.x: 1 against 2")],
                         unsettled=[("q5", "moved")])
    tally.handed.update({"pool": 1, "timeout": 1})
    tally.handed_samples += [("q2", "pool"), ("q3", "timeout")]
    issues = {i.check_name: i for i in shadow.judge(tally)}
    assert set(issues) == set(shadow.CONDITIONS)
    assert {i.severity for i in issues.values()} == {Severity.WARN}
    assert {i.table_name for i in issues.values()} == {shadow.ROUTE}
    assert issues[shadow.DIFFERS].count == 1 and "q1: $.x: 1 against 2" in issues[shadow.DIFFERS].description
    assert issues[shadow.HANDED_OVER].count == 2
    assert "pool 1, timeout 1" in issues[shadow.HANDED_OVER].description
    assert "does not count towards the seven" in issues[shadow.UNWATCHED].description


# ─── The day ────────────────────────────────────────────────────────────────

class _Fixed:
    """Answers every GET with what `respond` makes of its URL."""

    def __init__(self, respond: Callable[[str], Any]) -> None:
        self.respond = respond
        self.count = 0

    async def get(self, url: str, headers: Optional[Dict[str, str]] = None) -> Any:
        self.count += 1
        answer = self.respond(url)
        if isinstance(answer, Exception):
            raise answer
        return answer


@pytest.fixture
def journal(monkeypatch) -> List[Dict[str, Any]]:
    from core import dq_journal

    runs: List[Dict[str, Any]] = []

    async def journal_run(**kwargs: Any) -> int:
        runs.append(kwargs)
        return len(runs)

    async def judged_since(at: datetime) -> bool:
        return False

    monkeypatch.setenv(shadow.URL_ENV, "http://ks-rust-api:8090")
    monkeypatch.setattr(dq_journal, "journal_run", journal_run)
    monkeypatch.setattr(shadow, "judged_since", judged_since)
    return runs


def _day(python: Any, rust: Any, **kw: Any) -> Dict[str, Any]:
    kw.setdefault("filters", shadow.FilterValues())
    return asyncio.run(shadow.run_daily(now=EVENING, clients=(python, rust), **kw))


def test_a_clean_day_is_journalled_once_with_nothing(journal):
    result = _day(_Fixed(lambda u: A), _Fixed(lambda u: A))
    assert result["agreed"] == 1170 and result["findings"] == []
    (run,) = journal
    assert run["layer"] == shadow.LAYER and run["issues"] == [] and run["error_message"] is None
    assert run["window_start"] == run["window_end"] == date(2026, 11, 29)


def _lists(url: str) -> Any:
    """Web's lookups, as the header reads them, and A for the trend."""
    path = url.split("?")[0]
    if path == "/api/categories":
        return _answer([{"id": 1, "name": "Face"}, {"id": 2, "name": "Hair"}])
    if path.startswith("/api/categories/"):
        return _answer([{"id": int(path.split("/")[3]) * 10, "name": "Child"}])
    if path == "/api/brands":
        return _answer([{"name": "BrandA"}, {"name": "Unknown"}])
    if path == "/api/promocodes":
        return _answer([{"name": "SALE"}])
    return A


def test_the_filters_are_read_from_webs_lookups_and_asked(journal):
    python, rust = _Fixed(_lists), _Fixed(lambda u: A)
    result = _day(python, rust, filters=None)
    values = shadow.FilterValues(categories=(1, 2, 10, 20), brands=("BrandA", "Unknown"),
                                 promocodes=("SALE",))
    filtered = shadow.filtered_cases(date(2026, 11, 29), date(2026, 11, 29), values)
    assert filtered and result["agreed"] == 1170 + len(filtered)
    assert result["findings"] == [] and result["lists_unread"] is None
    # Rust was asked every request once; web twice, and its lists.
    assert rust.count == 1170 + len(filtered)
    assert python.count == 2 * (1170 + len(filtered)) + 1 + 2 + 2


def test_a_day_whose_lists_cannot_be_read_compares_the_rest_and_says_so(journal):
    refused = _answer({"detail": "The data behind 'lookups' cannot be read"}, 503)
    python = _Fixed(lambda u: refused if u.startswith("/api/categories") else A)
    result = _day(python, _Fixed(lambda u: A), filters=None, final=True)
    assert result["agreed"] == 1170 and result["findings"] == [shadow.UNWATCHED]
    assert result["lists_unread"] == "/api/categories answered 503"
    (run,) = journal
    (issue,) = run["issues"]
    assert "no filter was asked: /api/categories answered 503" in issue.description
    assert run["error_message"] is None


def test_a_difference_is_journalled_at_once(journal):
    one = "/api/revenue/trend?period=today&sales_type=retail"
    result = _day(_Fixed(lambda u: A), _Fixed(lambda u: B if u == one else A))
    assert result["differs"] == 1 and result["findings"] == [shadow.DIFFERS]
    assert result["samples"] == [{"query": "period=today&sales_type=retail",
                                  "difference": "$.revenue[0]: 100.5 against 101.5"}]
    assert len(journal) == 1


def test_a_pilot_that_does_not_answer_waits_then_fails_the_last_attempt(journal):
    refused = _Fixed(lambda u: httpx.ConnectError("refused"))
    assert _day(_Fixed(lambda u: A), refused)["pending"] is True
    assert journal == []
    result = _day(_Fixed(lambda u: A), refused, final=True)
    assert result["findings"] == [shadow.UNWATCHED]
    (run,) = journal
    assert run["error_message"].startswith("compared nothing: ks-rust-api did not answer")


def test_it_stands_down_without_the_pilot(monkeypatch):
    monkeypatch.delenv(shadow.URL_ENV, raising=False)
    assert "skipped" in asyncio.run(shadow.run_daily(now=EVENING))


def test_once_a_day(journal, monkeypatch):
    async def judged_since(at: datetime) -> bool:
        assert at == datetime(2026, 11, 28, 22, 0, tzinfo=timezone.utc)  # Kyiv midnight
        return True

    monkeypatch.setattr(shadow, "judged_since", judged_since)
    assert _day(_Fixed(lambda u: A), _Fixed(lambda u: A)) == {
        "skipped": "today's comparison is journalled"}
    assert journal == []


def test_it_never_raises(journal, monkeypatch):
    async def judged_since(at: datetime) -> bool:
        raise RuntimeError("Postgres is down")

    monkeypatch.setattr(shadow, "judged_since", judged_since)
    assert _day(_Fixed(lambda u: A), _Fixed(lambda u: A)) == {
        "error": "RuntimeError: Postgres is down"}


def test_the_last_hour_is_final():
    assert shadow.FINAL_HOUR == int(shadow.ATTEMPT_HOURS.split("-")[1])


# ─── As whom, and where ─────────────────────────────────────────────────────

def test_the_cookie_is_a_session_web_accepts_for_a_hardcoded_admin():
    from core.permissions import ADMIN_USER_IDS
    from web.routes.auth import SESSION_COOKIE, SESSION_MAX_AGE, session_serializer

    cookie = shadow.session_cookie()
    assert cookie is not None and shadow.SESSION_COOKIE == SESSION_COOKIE
    assert session_serializer.loads(cookie, max_age=SESSION_MAX_AGE) == {
        "user_id": min(ADMIN_USER_IDS), "role": "admin"}


def test_python_is_asked_where_uvicorn_listens():
    cmd = re.search(r"^CMD (\[.*\])$", (REPO / "Dockerfile.web").read_text(), re.M)
    args = json.loads(cmd.group(1))
    assert args[:2] == ["uvicorn", "web.main:app"]
    assert shadow.PYTHON_URL == f"http://127.0.0.1:{args[args.index('--port') + 1]}"


def test_the_pilot_is_where_the_watch_asks_it():
    from core import rust_api_watch

    assert shadow.URL_ENV == rust_api_watch.URL_ENV


# ─── The schedule, the digest and the names ─────────────────────────────────

def test_the_job_is_registered_in_the_evening():
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.cron import CronTrigger

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    job = scheduler._scheduler.get_job("rust_trend_shadow_check")
    assert job is not None and isinstance(job.trigger, CronTrigger)
    fields = {f.name: str(f) for f in job.trigger.fields}
    assert (fields["hour"], fields["minute"]) == (shadow.ATTEMPT_HOURS, str(shadow.ATTEMPT_MINUTE))


@pytest.mark.asyncio
@pytest.mark.parametrize("value, included", [("http://ks-rust-api:8090", True), ("", False)])
async def test_the_digest_asks_for_the_layer_only_with_a_pilot(monkeypatch, value, included):
    from core import dq_journal
    from core.scheduler import BackgroundScheduler

    monkeypatch.setenv(shadow.URL_ENV, value)
    asked: List[List[str]] = []

    async def digest_inputs(layers, now):
        asked.append(list(layers))
        return None, []

    monkeypatch.setattr(dq_journal, "digest_inputs", digest_inputs)
    await BackgroundScheduler()._run_dq_digest()
    assert (shadow.LAYER in asked[0]) is included


def test_the_digest_gives_the_layer_a_day_and_grace():
    from core.data_quality import DIGEST_MAX_AGE_HOURS

    assert DIGEST_MAX_AGE_HOURS[shadow.LAYER] == 30


def test_every_finding_is_registered_named_and_has_its_lever():
    from core.alerting import REGISTRY
    from core.data_quality import HUMAN_CHECK_NAMES, remediation_for

    for name in shadow.CONDITIONS:
        assert name in REGISTRY, name
        assert HUMAN_CHECK_NAMES[name] == shadow.HUMAN_NAMES[name]
        (lever,) = remediation_for([name])
        assert "rust" in lever, (name, lever)
