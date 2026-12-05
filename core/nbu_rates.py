"""The National Bank of Ukraine's official rate, kept per day for the ad spend.

An ad account that bills in dollars reports dollars, and the cost of a new
customer is wanted in hryvnias. So each day a non-UAH account spent is
converted at the NBU's official rate of that day. The rates are kept in
`bronze.nbu_rates` (revision 0043), and the spend itself is never rewritten:
`app.ad_spend_daily` keeps the account's own currency and amount, and the
reader (`core/ad_spend_read.py`) multiplies at read time. A UAH account needs
no rate and asks the NBU nothing.

THE REQUEST

`GET https://bank.gov.ua/NBUStatService/v1/statdirectory/exchange
?valcode=USD&date=YYYYMMDD&json` answers a list with one object,
`{"r030": 840, "txt": "Долар США", "rate": 41.8447, "cc": "USD",
"exchangedate": "27.12.2024", "special": null}`, the rate in hryvnias per one
unit. Measured on 2026-12-02 against the live API:

- every calendar day has an answer, Saturdays and 1 January included,
  carrying the rate that stands that day;
- a day the NBU has not set yet (tomorrow's, before the afternoon) and an
  unknown currency answer `[]`;
- a malformed date answers a body that is not JSON (`Wrong date format`).

A DAY WITH NO RATE

When the NBU answers `[]` for a day, the last rate it published before it is
carried forward, at most `CARRY_DAYS` back, and the row says so: `rate_date`
is the day that rate was published for, earlier than `date`. The reader
reports every such day (`rates.carried_forward`), so a converted figure never
hides where its rate came from. A carried row is asked again on later runs
while its day is within `RECHECK_DAYS`, and the NBU's own rate replaces it
when there is one. A day with no rate even `CARRY_DAYS` back is stored as
nothing, and the reader reports it as missing.

WHAT A RUN ASKS

The days a non-UAH account spent on that have no rate, or a carried one still
inside `RECHECK_DAYS`. At most `REQUESTS_PER_RUN` requests, one at a time,
`PAUSE_S` apart. A daily run asks for one new day per currency. The first run
after a USD account is backfilled asks for every day since 2023-12, about
1 100, which `REQUESTS_PER_RUN` covers in one run of about two minutes.

ONE WRITER

`ensure_rates` is the only writer of `bronze.nbu_rates`. It is called from the
job `meta_ads_sync` (`core/ad_spend.py`) after the spend is written, so a
failure here costs the conversion and never the spend.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple

import httpx

logger = logging.getLogger(__name__)

RATES_URL = "https://bank.gov.ua/NBUStatService/v1/statdirectory/exchange"
TABLE = "bronze.nbu_rates"
TIMEOUT_S = 20.0
ATTEMPTS = 3
RETRY_DELAY_S = 2.0
#: How far back a missing day's rate may be carried from.
CARRY_DAYS = 7
#: How long a carried rate is asked for again.
RECHECK_DAYS = 30
REQUESTS_PER_RUN = 1200
PAUSE_S = 0.05

_CURRENCY = re.compile(r"[A-Z]{3}")
_MAX_RATE = Decimal("999999999999.999999")  # NUMERIC(18,6)

Sleep = Callable[[float], Awaitable[None]]


class NbuUnavailable(Exception):
    """The NBU could not be asked, or answered something that is not a rate."""


@dataclass(frozen=True)
class Rate:
    currency: str
    date: date
    rate: Decimal
    #: The day the rate was published for: `date`, or an earlier day when
    #: the NBU published none for `date` and that rate was carried forward.
    rate_date: date

    @property
    def carried(self) -> bool:
        return self.rate_date < self.date


def parse_answer(text: str, currency: str) -> Optional[Tuple[Decimal, date]]:
    """`(rate, the day it was published for)` from one answer, or None when
    the NBU published none (`[]`). Anything else that is not a rate for
    `currency` raises `NbuUnavailable`."""
    try:
        body = json.loads(text, parse_float=Decimal)
    except ValueError:
        raise NbuUnavailable(f"the NBU answered something that is not JSON: {text[:60]!r}") from None
    if not isinstance(body, list):
        raise NbuUnavailable("the NBU answered something that is not a list")
    for entry in body:
        if not isinstance(entry, dict) or entry.get("cc") != currency:
            continue
        raw_rate, raw_day = entry.get("rate"), entry.get("exchangedate")
        try:
            rate = Decimal(str(raw_rate))
            published = datetime.strptime(str(raw_day), "%d.%m.%Y").date()
        except (InvalidOperation, ValueError):
            raise NbuUnavailable(f"an NBU rate that cannot be read: {str(entry)[:120]}") from None
        if not rate.is_finite() or rate <= 0 or rate > _MAX_RATE:
            raise NbuUnavailable(f"an NBU rate out of range: {rate}")
        return rate, published
    if body:
        raise NbuUnavailable(f"the NBU answered no rate for {currency}")
    return None


async def fetch_rate(http: httpx.AsyncClient, currency: str, day: date, *,
                     sleep: Sleep = asyncio.sleep) -> Optional[Tuple[Decimal, date]]:
    """The NBU's answer for `currency` on `day`: `(rate, published for)`, or
    None when it published none. A network error or a 5xx is retried
    `ATTEMPTS` times."""
    if not _CURRENCY.fullmatch(currency):
        raise ValueError(f"not a currency code: {currency!r}")
    params = {"valcode": currency, "date": day.strftime("%Y%m%d"), "json": ""}
    for attempt in range(1, ATTEMPTS + 1):
        try:
            response = await http.get(RATES_URL, params=params, timeout=TIMEOUT_S)
        except httpx.HTTPError as exc:
            failure = NbuUnavailable(f"the NBU is unreachable: {type(exc).__name__}")
        else:
            if response.status_code == 200:
                return parse_answer(response.text, currency)
            failure = NbuUnavailable(f"the NBU answered HTTP {response.status_code}")
            if response.status_code < 500:
                raise failure
        if attempt == ATTEMPTS:
            raise failure
        await sleep(RETRY_DELAY_S * attempt)
    raise AssertionError("unreachable")  # pragma: no cover


class _Asker:
    """One run's questions to the NBU, counted against `REQUESTS_PER_RUN`."""

    def __init__(self, http: httpx.AsyncClient, sleep: Sleep, limit: int) -> None:
        self._http = http
        self._sleep = sleep
        self._limit = limit
        self.asked = 0
        # (currency, day) -> what the NBU answered for it this run
        self.answers: Dict[Tuple[str, date], Optional[Tuple[Decimal, date]]] = {}

    @property
    def spent(self) -> bool:
        return self.asked >= self._limit

    async def ask(self, currency: str, day: date) -> Optional[Tuple[Decimal, date]]:
        key = (currency, day)
        if key not in self.answers:
            if self.asked:
                await self._sleep(PAUSE_S)
            self.asked += 1
            self.answers[key] = await fetch_rate(self._http, currency, day, sleep=self._sleep)
        return self.answers[key]


async def rate_for(asker: _Asker, currency: str, day: date,
                   published: Dict[Tuple[str, date], Decimal]) -> Optional[Rate]:
    """The rate of `day`: the NBU's own, else the last one published within
    `CARRY_DAYS` before it, else None. `published` holds the rates already
    known to be the NBU's own for their day, and grows with what is asked."""
    answer = await asker.ask(currency, day)
    if answer is not None:
        rate, on = answer
        if on == day:
            published[(currency, on)] = rate
            return Rate(currency, day, rate, day)
        if day - timedelta(days=CARRY_DAYS) <= on < day:
            # The NBU answered with an earlier day's rate: carried, and said so.
            return Rate(currency, day, rate, on)
        logger.warning("NBU: asked for %s on %s, answered the rate of %s; not kept",
                       currency, day, on)
        return None
    for back in range(1, CARRY_DAYS + 1):
        earlier = day - timedelta(days=back)
        if (currency, earlier) in published:
            return Rate(currency, day, published[(currency, earlier)], earlier)
        if asker.spent:
            return None
        found = await asker.ask(currency, earlier)
        if found is not None and found[1] == earlier:
            published[(currency, earlier)] = found[0]
            return Rate(currency, day, found[0], earlier)
    return None


# The days a non-UAH account spent on with no rate yet, or a carried one
# still inside the recheck window ($1 is its first day), oldest first.
_NEEDED_SQL = """
SELECT DISTINCT s.currency, s.date
FROM app.ad_spend_daily s
LEFT JOIN bronze.nbu_rates r ON r.currency = s.currency AND r.date = s.date
WHERE s.currency <> 'UAH' AND s.spend > 0
  AND (r.date IS NULL OR (r.rate_date < r.date AND s.date >= $1))
ORDER BY s.date, s.currency
LIMIT $2
"""

# The NBU's own rates already kept (not carried) in a window, for carrying.
_PUBLISHED_SQL = """
SELECT currency, date, rate FROM bronze.nbu_rates
WHERE rate_date = date AND currency = ANY($1::text[]) AND date BETWEEN $2 AND $3
"""

_UPSERT_SQL = """
INSERT INTO bronze.nbu_rates (currency, date, rate, rate_date, fetched_at)
SELECT r.currency, r.date, r.rate, r.rate_date, now()
FROM unnest($1::text[], $2::date[], $3::numeric[], $4::date[])
     AS r(currency, date, rate, rate_date)
ON CONFLICT (currency, date) DO UPDATE SET
    rate = EXCLUDED.rate,
    rate_date = EXCLUDED.rate_date,
    fetched_at = EXCLUDED.fetched_at
"""


async def _store(pool: Any, rates: Sequence[Rate]) -> None:
    if not rates:
        return
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SET LOCAL statement_timeout = '30s'")
            await conn.execute(_UPSERT_SQL, [r.currency for r in rates], [r.date for r in rates],
                               [r.rate for r in rates], [r.rate_date for r in rates])


async def ensure_rates(pool: Any, http: httpx.AsyncClient, *, today: date,
                       sleep: Sleep = asyncio.sleep,
                       limit: int = REQUESTS_PER_RUN) -> Dict[str, Any]:
    """Ask the NBU for the rate of every day a non-UAH account spent on that
    has none, or a carried one still inside `RECHECK_DAYS`, and keep what it
    answers. Raises `NbuUnavailable` when the NBU cannot be asked; what was
    answered before that is kept."""
    async with pool.acquire() as conn:
        needed = [(r["currency"], r["date"]) for r in await conn.fetch(
            _NEEDED_SQL, today - timedelta(days=RECHECK_DAYS), limit)]
        published: Dict[Tuple[str, date], Decimal] = {}
        if needed:
            currencies = sorted({c for c, _ in needed})
            first = min(d for _, d in needed) - timedelta(days=CARRY_DAYS)
            last = max(d for _, d in needed)
            published = {(r["currency"], r["date"]): r["rate"] for r in await conn.fetch(
                _PUBLISHED_SQL, currencies, first, last)}
    asker = _Asker(http, sleep, limit)
    found: List[Rate] = []
    missing: List[Tuple[str, date]] = []
    try:
        for currency, day in needed:
            if asker.spent:
                break
            rate = await rate_for(asker, currency, day, published)
            if rate is None:
                missing.append((currency, day))
            else:
                found.append(rate)
    finally:
        # What the NBU did answer is kept even when a later question failed.
        await _store(pool, found)
    carried = [r for r in found if r.carried]
    for rate in carried:
        logger.info("NBU: no %s rate for %s; carried %s from %s", rate.currency, rate.date,
                    rate.rate, rate.rate_date)
    if missing:
        logger.warning("NBU: no %s rate within %d days before %s",
                       ", ".join(sorted({c for c, _ in missing})), CARRY_DAYS,
                       ", ".join(d.isoformat() for _, d in missing[:5]))
    return {"needed": len(needed), "asked": asker.asked, "stored": len(found),
            "carried": len(carried), "missing": len(missing)}
