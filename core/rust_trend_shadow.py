"""The Rust trend in shadow (the Rust plan, revision 3, step 4): once a Kyiv
day, the requests the dashboard sends to `GET /api/revenue/trend`, asked of
the Python app and of the Rust pilot on production's own data, and compared
byte for byte.

This switches nothing, and Rust answers nobody: `nginx/rust/routes.conf` is
empty until the owner's yes. Seven days in a row with nothing found is the
condition for that yes (step 5: the route's line in `routes.conf`). It is
also the run on production's data that step 4 asked for before the seven
days: every day of the shadow is one.

WHAT IS ASKED

What `useRevenueTrend` builds on `/`: every period the page offers and four
custom ranges around today (two in the past, one ending today, one reaching
into the forecast), with every sales type, every comparison, and no source
or each source the page offers. That is `PERIODS`, `RANGES`, `SALES_TYPES`,
`COMPARES` and `SOURCES`, 1 170 requests, built by `page_query` and held to
the page's own code through `tests/frontend_contract.py` by
tests/unit/test_rust_trend_shadow.py. The line-level filters (category,
brand, promocode) are not asked: the pilot hands those to Python by design,
and its harness proves that on every pull request.

HOW TWO ANSWERS ARE COMPARED

As the harness compares them (`differs`, which
tests/integration/test_rust_pilot_trend.py imports from here): the status,
the content type, `Vary`, and the JSON once keys are sorted, so `0` and
`0.0` stay different numbers and a float must agree to the last bit.

Production's data moves while it is asked, so each request is asked three
times: Python, Rust, Python. When the two Python answers agree, that is the
answer at that moment, and Rust's is held to it. When they disagree, an
order or a rebuild landed in between, and the request is asked again, up to
`ATTEMPTS` times.

A 501 from Rust is a hand-over: nginx would ask Python, and the person would
read Python's answer. Revision 3 counts its zero on views without a
line-level filter, so every hand-over here is a finding, by the reason its
`branch` names. That includes the pilot's own reasons (a revision, the pool,
a statement its role stopped); `core/rust_api_watch.py` judges their share.

WHO ASKS, AND AS WHOM

Web's own scheduler asks two places. The Python answer comes from
`PYTHON_URL`, web's own uvicorn, which is the stack nginx reaches: GZip, the
timeout and the rate limit. The Rust answer comes from `KS_RUST_API_URL`,
the pilot on the compose network. Both are asked as a hardcoded admin, the
way the harness asks: the session is checked from the signature alone, no
user list is read, and `internal` is allowed. The cookie is signed here, in
memory and for this attempt only, as web/routes/auth.py signs one; it is
never logged or stored. Each request carries an `X-Real-IP` of its own, so
neither side's 30-a-minute limit trips; both key the limit on that header.
These requests do not pass nginx, so the /api request log does not count
them. Web's own `/api/metrics` and the pilot's `/stats` do count them.

WHEN, AND WHAT IS JOURNALLED

Once a Kyiv day, in the evening, when today holds most of its orders: at
20:40, 21:40 and 22:40. An attempt journals the day as layer
`rust_trend_shadow`, and the rest of the day stands down, when it either
asked every request or found something. An attempt that could not ask
everything and found nothing waits for the next one. The last attempt
journals what it has, with `rust_trend_unwatched` naming what it could not
compare. A day that compared nothing is a failed run and moves no age.

Every finding is WARN. The 09:00 digest is where it is read, and nothing
here pages: that is the owner's decision of 2026-11-25 for the trend's watch.
"""
from __future__ import annotations

import json
import logging
import os
import secrets
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, AsyncIterator, Dict, List, Optional, Sequence, Tuple
from urllib.parse import quote_plus
from zoneinfo import ZoneInfo

# core/data_quality.py imports this module for its names, so its own types
# are imported where a finding is made, as core/rust_api_watch.py does.
from core.rust_api_watch import URL_ENV

logger = logging.getLogger(__name__)

LAYER = "rust_trend_shadow"
ROUTE = "/api/revenue/trend"
# Web's own uvicorn: Dockerfile.web's CMD, held there by the unit test.
PYTHON_URL = "http://127.0.0.1:8080"
# web/routes/auth.py's, held to it by the unit test.
SESSION_COOKIE = "dashboard_session"

KYIV = ZoneInfo("Europe/Kyiv")
# The job's hours (Kyiv) and minute. The last hour journals whatever it has.
ATTEMPT_HOURS = "20-22"
ATTEMPT_MINUTE = 40
FINAL_HOUR = 22
# How often one request is asked again while Python's two answers disagree.
ATTEMPTS = 3
# The pilot answers its own 504 at 30 s, as web does; nothing is cut off first.
TIMEOUT_S = 40.0
# An attempt that runs longer stops where it is and says so.
BUDGET = timedelta(minutes=20)
MAX_SAMPLES = 10

# What the page sends, read from its code by tests/frontend_contract.py.
PERIODS = ("today", "yesterday", "week", "last_week", "month", "last_month",
           "last_7_days", "last_28_days", "all_time")
SALES_TYPES = ("retail", "offline", "b2b", "exhibition", "internal", "all")
COMPARES = ("previous_period", "year_ago", "month_ago")
SOURCES: Tuple[Optional[int], ...] = (None, 1, 2, 4, 7)
# The hook's default comparison, which the page leaves out of the query.
DEFAULT_COMPARE = "previous_period"
# Custom ranges, in days from today (Kyiv): two past, one ending today, one
# reaching into the forecast.
RANGES = ((-45, -31), (-400, -300), (-13, 0), (-6, 10))

DIFFERS = "rust_trend_differs"
HANDED_OVER = "rust_trend_handed_over"
UNWATCHED = "rust_trend_unwatched"
CONDITIONS = (DIFFERS, HANDED_OVER, UNWATCHED)

# What clears each, for core/alerting.py's REGISTRY.
CLEARS: Dict[str, str] = {
    DIFFERS: "a day's comparison finds every answer of the trend equal",
    HANDED_OVER: "a day's comparison has Rust answer every trend request itself",
    UNWATCHED: "a day's comparison asks every trend request",
}

# The words the digest prints beside each name (data_quality.HUMAN_CHECK_NAMES).
HUMAN_NAMES: Dict[str, str] = {
    DIFFERS: "the Rust trend answered differently",
    HANDED_OVER: "the Rust trend handed requests to Python",
    UNWATCHED: "the Rust trend not compared today",
}

AGREED, DIFFERENT, HANDED, UNSETTLED = "agreed", "differs", "handed", "unsettled"


# ─── What is asked ──────────────────────────────────────────────────────────

def configured() -> bool:
    """`KS_RUST_API_URL` says where the pilot is, as the watch reads it."""
    return bool(os.environ.get(URL_ENV, "").strip())


def _form(value: str) -> str:
    """`URLSearchParams`' serializer, as tests/frontend_contract.py has it."""
    return quote_plus(value, safe="*").replace("~", "%7E")


def page_query(*, period: str, sales_type: str, compare_type: str, today_utc: date,
               source_id: Optional[int] = None, start_date: Optional[str] = None,
               end_date: Optional[str] = None) -> str:
    """The query `useRevenueTrend(compare_type)` sends from `/`, as
    `tests/frontend_contract.trend_query` reads it from the page: no
    line-level filter. `today_utc` is the browser's UTC day, by which the
    hook asks a custom range for its forecast."""
    pairs: List[Tuple[str, str]] = []
    if period != "custom":
        pairs.append(("period", period))
    elif start_date and end_date:
        pairs += [("start_date", start_date), ("end_date", end_date)]
    pairs.append(("sales_type", sales_type))
    if source_id:
        pairs.append(("source_id", str(source_id)))
    query = "&".join(f"{_form(k)}={_form(v)}" for k, v in pairs)
    full = f"{query}&compare_type={compare_type}" if compare_type != DEFAULT_COMPARE else query
    future = period == "custom" and bool(end_date) and str(end_date) > today_utc.isoformat()
    if (period in ("month", "week") or future) and not source_id:
        full += "&include_forecast=true"
    if period == "all_time":
        full += "&granularity=monthly"
    return full


def views(today: date) -> List[Dict[str, str]]:
    """Every period, and the custom ranges around `today`."""
    return ([{"period": p} for p in PERIODS]
            + [{"period": "custom", "start_date": (today + timedelta(days=a)).isoformat(),
                "end_date": (today + timedelta(days=b)).isoformat()} for a, b in RANGES])


def cases(today: date, today_utc: date) -> List[str]:
    """The day's requests, as query strings."""
    return [page_query(today_utc=today_utc, sales_type=sales_type, compare_type=compare,
                       source_id=source, **view)
            for view in views(today) for sales_type in SALES_TYPES
            for compare in COMPARES for source in SOURCES]


# ─── How two answers are compared ───────────────────────────────────────────

def first_difference(a: Any, b: Any, path: str = "$") -> Optional[str]:
    """Where two parsed bodies part, typed: `0` is not `0.0`, nor `-0.0`."""
    if type(a) is not type(b):
        return f"{path}: {a!r} against {b!r}"
    if isinstance(a, dict):
        for key in sorted(set(a) | set(b)):
            if key not in a or key not in b:
                return f"{path}.{key}: only on one side"
            found = first_difference(a[key], b[key], f"{path}.{key}")
            if found:
                return found
        return None
    if isinstance(a, list):
        if len(a) != len(b):
            return f"{path}: {len(a)} items against {len(b)}"
        for i, (x, y) in enumerate(zip(a, b)):
            found = first_difference(x, y, f"{path}[{i}]")
            if found:
                return found
        return None
    return None if repr(a) == repr(b) else f"{path}: {a!r} against {b!r}"


def differs(py: Any, rs: Any) -> Optional[str]:
    """How the second answer differs from the first, or None: the status,
    the content type, `Vary`, and the JSON once keys are sorted."""
    if py.status_code != rs.status_code:
        return f"status {py.status_code} against {rs.status_code}: {rs.text[:200]}"
    if py.headers.get("content-type") != rs.headers.get("content-type"):
        return f"content-type {py.headers.get('content-type')} against {rs.headers.get('content-type')}"
    # GZipMiddleware's `Vary: Accept-Encoding`, which the app's stack puts on
    # every answer with a body and the pilot sets without compressing (`vary`
    # in its http.rs).
    if py.headers.get("vary") != rs.headers.get("vary"):
        return f"vary {py.headers.get('vary')!r} against {rs.headers.get('vary')!r}"
    try:
        a, b = json.loads(py.content), json.loads(rs.content)
    except ValueError:
        return "a body that is not JSON"
    canonical = [json.dumps(x, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
                 for x in (a, b)]
    if canonical[0] == canonical[1]:
        return None
    return first_difference(a, b) or "the same values, differently serialised"


def handover(rs: Any) -> Optional[str]:
    """The reason Rust handed the request to Python, which is the `branch`
    its 501 names, or None when Rust answered the request itself."""
    if rs.status_code != 501:
        return None
    try:
        body = rs.json()
    except ValueError:
        body = None
    reason = body.get("branch") if isinstance(body, dict) else None
    return str(reason) if reason else "unnamed"


class Unreachable(Exception):
    """A side did not answer at all, so the rest of the attempt would not
    get an answer either."""


@dataclass
class Tally:
    """One attempt over the day's requests."""
    asked: int = 0
    agreed: int = 0
    different: List[Tuple[str, str]] = field(default_factory=list)
    handed: Counter = field(default_factory=Counter)
    handed_samples: List[Tuple[str, str]] = field(default_factory=list)
    unsettled: List[Tuple[str, str]] = field(default_factory=list)
    stopped: Optional[str] = None

    @property
    def done(self) -> int:
        return self.agreed + len(self.different) + sum(self.handed.values())

    @property
    def complete(self) -> bool:
        """Every request asked, and each settled."""
        return self.stopped is None and not self.unsettled and self.done == self.asked

    @property
    def found(self) -> bool:
        return bool(self.different or self.handed)

    def summary(self) -> Dict[str, Any]:
        return {
            "asked": self.asked, "agreed": self.agreed, "differs": len(self.different),
            "handed_over": dict(sorted(self.handed.items())),
            "unsettled": len(self.unsettled), "stopped": self.stopped,
            "samples": [{"query": q, "difference": d}
                        for q, d in self.different[:MAX_SAMPLES]],
        }


async def compare_one(python: Any, rust: Any, query: str, key: str) -> Tuple[str, Optional[str]]:
    """One request: (`agreed` | `differs` | `handed` | `unsettled`, what was
    found). Raises `Unreachable` when a side refuses the connection."""
    import httpx

    url = f"{ROUTE}?{query}"
    headers = {"X-Real-IP": key}

    async def ask(client: Any, side: str) -> Any:
        try:
            return await client.get(url, headers=headers)
        except httpx.ConnectError as e:
            raise Unreachable(f"{side} did not answer: {type(e).__name__}: {e}") from e

    why = f"Python's answer moved on each of {ATTEMPTS} asks"
    for _ in range(ATTEMPTS):
        try:
            first = await ask(python, "web")
            theirs = await ask(rust, "ks-rust-api")
            reason = handover(theirs)
            if reason is not None:
                return HANDED, reason
            second = await ask(python, "web")
        except httpx.HTTPError as e:
            why = f"{type(e).__name__}: {e}"
            continue
        if differs(first, second) is not None:
            continue
        found = differs(first, theirs)
        return (DIFFERENT, found) if found else (AGREED, None)
    return UNSETTLED, why


async def compare_all(python: Any, rust: Any, queries: Sequence[str], *, run: str,
                      deadline: Optional[datetime] = None) -> Tally:
    """Every request, one at a time, each under a client key of its own."""
    tally = Tally(asked=len(queries))
    for n, query in enumerate(queries, 1):
        if deadline is not None and datetime.now(timezone.utc) > deadline:
            tally.stopped = (f"stopped after {n - 1} of {len(queries)} requests: "
                             f"the attempt ran past {BUDGET}")
            break
        try:
            outcome, detail = await compare_one(python, rust, query,
                                                f"rust-trend-shadow-{run}-{n}")
        except Unreachable as e:
            tally.stopped = f"{e} (after {n - 1} of {len(queries)} requests)"
            break
        if outcome == AGREED:
            tally.agreed += 1
        elif outcome == DIFFERENT:
            tally.different.append((query, detail or ""))
        elif outcome == HANDED:
            tally.handed[detail or "unnamed"] += 1
            tally.handed_samples.append((query, detail or "unnamed"))
        else:
            tally.unsettled.append((query, detail or ""))
    return tally


# ─── The findings ───────────────────────────────────────────────────────────

def _issue(name: str, count: int, description: str) -> Any:
    from core.data_quality import IntegrityIssue, Severity

    return IntegrityIssue(check_name=name, table_name=ROUTE, severity=Severity.WARN,
                          count=max(int(count), 1), description=description)


def judge(tally: Tally) -> List[Any]:
    """WARN findings for the digest, or none."""
    issues: List[Any] = []
    if tally.different:
        first = "; ".join(f"{q}: {d}" for q, d in tally.different[:3])
        issues.append(_issue(DIFFERS, len(tally.different), (
            f"Rust answered {len(tally.different)} of the page's {tally.asked} trend "
            f"requests differently from Python; first: {first}")))
    if tally.handed:
        total = sum(tally.handed.values())
        reasons = ", ".join(f"{r} {n}" for r, n in sorted(tally.handed.items()))
        issues.append(_issue(HANDED_OVER, total, (
            f"Rust handed {total} of the page's {tally.asked} trend requests to Python "
            f"({reasons}); first: {tally.handed_samples[0][0]}")))
    if not tally.complete:
        reasons = []
        if tally.stopped:
            reasons.append(tally.stopped)
        if tally.unsettled:
            reasons.append(f"{len(tally.unsettled)} requests never settled, first "
                           f"{tally.unsettled[0][0]}: {tally.unsettled[0][1]}")
        issues.append(_issue(UNWATCHED, len(tally.unsettled) or 1, (
            f"today's comparison asked {tally.done} of {tally.asked} trend requests: "
            + "; ".join(reasons) + ". The day does not count towards the seven")))
    return issues


# ─── The day ────────────────────────────────────────────────────────────────

def session_cookie() -> Optional[str]:
    """A hardcoded admin's session, signed as web/routes/auth.py signs one,
    with the key it signs with; None without a key or an admin to ask as."""
    from itsdangerous import URLSafeTimedSerializer

    from core.config import config
    from core.permissions import ADMIN_USER_IDS

    key = config.web.secret_key or config.bot.token
    if not key or not ADMIN_USER_IDS:
        return None
    return URLSafeTimedSerializer(key).dumps({"user_id": min(ADMIN_USER_IDS), "role": "admin"})


@asynccontextmanager
async def _clients(cookie: str) -> AsyncIterator[Tuple[Any, Any]]:
    import httpx

    cookies = {SESSION_COOKIE: cookie}
    rust_url = os.environ.get(URL_ENV, "").strip().rstrip("/")
    async with httpx.AsyncClient(base_url=PYTHON_URL, cookies=cookies,
                                 timeout=TIMEOUT_S) as python, \
            httpx.AsyncClient(base_url=rust_url, cookies=cookies, timeout=TIMEOUT_S) as rust:
        yield python, rust


def kyiv_midnight(now: datetime) -> datetime:
    local = now.astimezone(KYIV)
    return datetime(local.year, local.month, local.day, tzinfo=KYIV).astimezone(timezone.utc)


async def judged_since(at: datetime) -> bool:
    """Whether a run of the layer was journalled since `at`."""
    from core.pg import get_pool

    pool = await get_pool()
    async with pool.acquire() as conn:
        last = await conn.fetchval(
            "SELECT max(started_at) FROM app.data_quality_runs WHERE layer = $1", LAYER)
    return last is not None and last >= at


async def run_daily(*, now: Optional[datetime] = None, final: Optional[bool] = None,
                    clients: Optional[Tuple[Any, Any]] = None) -> Dict[str, Any]:
    """The job: compare the day's trend requests and journal the day once.
    Never raises. `clients` (Python's, Rust's) stand in for the two HTTP
    clients in a test."""
    from core import dq_journal

    if not configured():
        return {"skipped": f"{URL_ENV} is not set"}
    started = now or datetime.now(timezone.utc)
    if final is None:
        final = started.astimezone(KYIV).hour >= FINAL_HOUR
    try:
        if await judged_since(kyiv_midnight(started)):
            return {"skipped": "today's comparison is journalled"}
        today = started.astimezone(KYIV).date()
        queries = cases(today, started.astimezone(timezone.utc).date())
        run = secrets.token_hex(3)
        # The budget is wall time, whatever `now` the day is judged as.
        deadline = datetime.now(timezone.utc) + BUDGET
        if clients is not None:
            tally = await compare_all(*clients, queries, run=run, deadline=deadline)
        else:
            cookie = session_cookie()
            if cookie is None:
                return {"skipped": "no signing key or hardcoded admin to ask as"}
            async with _clients(cookie) as (python, rust):
                tally = await compare_all(python, rust, queries, run=run, deadline=deadline)
        result: Dict[str, Any] = tally.summary()
        if not (final or tally.complete or tally.found):
            logger.info("Rust trend shadow: not compared yet: %s", result)
            return {"pending": True, **result}
        issues = judge(tally)
        error = None if tally.done else "compared nothing: " + (
            tally.stopped or "every request unsettled")
        ended = datetime.now(timezone.utc)
        run_id = await dq_journal.journal_run(
            started_at=started, ended_at=ended, as_of=ended, window_start=today,
            window_end=today, layer=LAYER, issues=issues, discrepancies=[],
            error_message=error)
        result.update(run_id=run_id, findings=[i.check_name for i in issues])
        logger.info("Rust trend shadow judged: %s", result)
        return result
    except Exception as e:  # noqa: BLE001 — an optional comparison never fails the scheduler
        logger.exception("Rust trend shadow check failed")
        return {"error": f"{type(e).__name__}: {e}"}
