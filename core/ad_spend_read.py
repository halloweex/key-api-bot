"""What `GET /api/marketing/ad-spend` reads, and the answer it builds.

The spend is `app.ad_spend_daily` (revision 0042, written by
`core/ad_spend.py`), in each account's own currency, converted here, day by
day, at the NBU's rate of that day (`bronze.nbu_rates`). A UAH account's rate
is 1. Nothing converted is stored, so the original currency and amount are
never rewritten.

WHICH DAYS ARE ANSWERED

Only days the import has covered: from the earliest `synced_from` to the
last day every active account's import covers (`spend_through`). An active
account is one in `KS_META_AD_ACCOUNT_IDS`, or every stored account when none
is configured. A day inside that span with no row spent nothing. A day
outside it is unknown and is not answered as zero. The current month
therefore ends yesterday, in the account's own time zone, and the new
customers are counted over the same days, so the ratio never sets today's
newcomers against yesterday's spend.

The account's total is its `campaign_id IS NULL` row, which counts archived
and deleted campaigns. The campaigns, when asked for, are a breakdown, and
`unlisted` is the part of the total they do not account for. It is never the
other way round: the total is not the sum of the campaign rows.

NEW CUSTOMERS

The dashboard's people, by the first of CLAUDE.md's four definitions of a
first purchase: Silver's `is_new_customer`, which marks the buyer's earliest
non-return order on any source and of any sales type, on that day's
active-source orders. They are counted as `COUNT(DISTINCT buyer_id)` over
retail orders on active sources with returns left out, which is
`_INSIGHTS_PERIOD_SQL`'s predicate (`core/repositories/customers.py`),
grouped by day. A buyer is new on one day only, so a month's count is the sum
of its days' counts, and it equals what `/api/customers/insights` says for
that month. `tests/integration/test_ad_spend_pg.py` holds the two to each
other. Gold's `new_customers` roll-up counts the same people per day.

`cost_per_new_customer` is the spend in UAH over those people. It is null
when there were none, or when a day's rate is missing.

Days of spend are the ad account's own (Meta dates spend in the account's
time zone), and days of orders are Kyiv's. They are the same days when the
account's time zone is Kyiv, and `accounts[].timezone` says which it is.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from core.meta_ads import ACCOUNT_STATUSES

STATEMENT_TIMEOUT = "15s"
#: How many carried-forward or missing rate days the answer lists by name.
RATE_DAYS_LISTED = 62

_ACCOUNTS_SQL = """
SELECT platform, account_id, name, currency, timezone, account_status,
       synced_from, synced_through, last_seen_at
FROM app.ad_accounts
ORDER BY platform, account_id
"""

# Every row of the served days with its rate; the campaigns' rows only when
# asked for ($3).
_SPEND_SQL = """
SELECT s.platform, s.account_id, s.campaign_id, s.campaign_name, s.date,
       s.currency, s.spend, s.impressions, s.clicks,
       CASE WHEN s.currency = 'UAH' THEN 1::numeric ELSE r.rate END      AS rate,
       CASE WHEN s.currency = 'UAH' THEN s.date ELSE r.rate_date END     AS rate_date
FROM app.ad_spend_daily s
LEFT JOIN bronze.nbu_rates r ON r.currency = s.currency AND r.date = s.date
WHERE s.date BETWEEN $1 AND $2 AND (s.campaign_id IS NULL OR $3::boolean)
ORDER BY s.date, s.platform, s.account_id, s.campaign_id NULLS FIRST
"""

# `_INSIGHTS_PERIOD_SQL`'s new customers, retail, grouped by day.
_NEW_CUSTOMERS_SQL = """
SELECT s.order_date AS day, COUNT(DISTINCT s.buyer_id) AS people
FROM silver.orders s
WHERE s.order_date BETWEEN $1 AND $2
  AND NOT s.is_return
  AND s.is_active_source
  AND s.buyer_id IS NOT NULL
  AND s.sales_type = 'retail'
  AND s.is_new_customer
GROUP BY s.order_date
"""


@dataclass(frozen=True)
class Account:
    platform: str
    account_id: str
    name: Optional[str]
    currency: str
    timezone: str
    status: Optional[int]
    synced_from: Optional[date]
    synced_through: Optional[date]
    last_seen_at: Optional[datetime]


@dataclass(frozen=True)
class Line:
    """One row of `app.ad_spend_daily`, with the rate of its day."""
    platform: str
    account_id: str
    campaign_id: Optional[str]
    campaign_name: Optional[str]
    date: date
    currency: str
    spend: Decimal
    impressions: int
    clicks: int
    rate: Optional[Decimal]
    rate_date: Optional[date]

    @property
    def spend_uah(self) -> Optional[Decimal]:
        return None if self.rate is None else self.spend * self.rate


@dataclass(frozen=True)
class Readings:
    accounts: Tuple[Account, ...]
    #: The served days: None, None when the import covers none of the asked.
    first: Optional[date]
    last: Optional[date]
    lines: Tuple[Line, ...]
    new_customers: Dict[date, int]


def served_window(accounts: Sequence[Account], start: date, end: date,
                  active_ids: Sequence[str]) -> Tuple[Optional[date], Optional[date]]:
    """`start..end` cut to the days the import covers (the module docstring)."""
    spans: List[Tuple[str, date, date]] = []
    for account in accounts:
        if account.synced_from is not None and account.synced_through is not None:
            spans.append((account.account_id, account.synced_from, account.synced_through))
    active = [s for s in spans if s[0] in active_ids] or spans
    if not active:
        return None, None
    first = max(start, min(s[1] for s in active))
    last = min(end, min(s[2] for s in active))
    return (first, last) if first <= last else (None, None)


async def read(start: date, end: date, *, campaigns: bool,
               active_ids: Sequence[str]) -> Readings:
    """Everything the answer needs, in one read-only snapshot."""
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            accounts = tuple(Account(
                platform=r["platform"], account_id=r["account_id"], name=r["name"],
                currency=r["currency"], timezone=r["timezone"], status=r["account_status"],
                synced_from=r["synced_from"], synced_through=r["synced_through"],
                last_seen_at=r["last_seen_at"]) for r in await conn.fetch(_ACCOUNTS_SQL))
            first, last = served_window(accounts, start, end, active_ids)
            if first is None or last is None:
                return Readings(accounts, None, None, (), {})
            lines = tuple(Line(
                platform=r["platform"], account_id=r["account_id"],
                campaign_id=r["campaign_id"], campaign_name=r["campaign_name"],
                date=r["date"], currency=r["currency"], spend=r["spend"],
                impressions=int(r["impressions"]), clicks=int(r["clicks"]),
                rate=r["rate"], rate_date=r["rate_date"])
                for r in await conn.fetch(_SPEND_SQL, first, last, campaigns))
            people = {r["day"]: int(r["people"])
                      for r in await conn.fetch(_NEW_CUSTOMERS_SQL, first, last)}
    return Readings(accounts, first, last, lines, people)


# ─── The answer ──────────────────────────────────────────────────────────────


def _money(value: Optional[Decimal]) -> Optional[float]:
    return None if value is None else float(round(value, 2))


def buckets(first: date, last: date, granularity: str) -> List[Tuple[str, date, date]]:
    """`(period, from, to)` for every day, or every calendar month cut to
    `first..last`, oldest first."""
    out: List[Tuple[str, date, date]] = []
    day = first
    while day <= last:
        if granularity == "monthly":
            next_month = date(day.year + day.month // 12, day.month % 12 + 1, 1)
            end = min(last, next_month - timedelta(days=1))
            out.append((day.strftime("%Y-%m"), day, end))
        else:
            end = day
            out.append((day.isoformat(), day, day))
        day = end + timedelta(days=1)
    return out


class _Sum:
    """Spend summed per (platform, account, currency), and its UAH where every
    line had a rate."""

    def __init__(self) -> None:
        self.by_account: Dict[Tuple[str, str, str], List[Any]] = {}

    def add(self, line: Line) -> None:
        key = (line.platform, line.account_id, line.currency)
        entry = self.by_account.setdefault(key, [Decimal(0), Decimal(0), True])
        entry[0] += line.spend
        uah = line.spend_uah
        if uah is None:
            entry[2] = False
        else:
            entry[1] += uah

    def uah(self) -> Optional[Decimal]:
        if any(not known for _, _, known in self.by_account.values()):
            return None
        return sum((uah for _, uah, _ in self.by_account.values()), Decimal(0))

    def accounts(self) -> List[Dict[str, Any]]:
        return [{"platform": p, "account_id": a, "currency": c, "spend": _money(spend),
                 "spend_uah": _money(uah) if known else None}
                for (p, a, c), (spend, uah, known) in sorted(self.by_account.items())]


def _campaigns(lines: Sequence[Line]) -> List[Dict[str, Any]]:
    """The campaign rows of one period summed per campaign, by spend, and per
    account the part of its total no listed campaign accounts for: day by
    day, the total less the campaigns, converted at that day's rate."""
    per: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    # (platform, account, day) -> [total, listed, rate, currency]
    days: Dict[Tuple[str, str, date], List[Any]] = {}
    for line in lines:
        day = days.setdefault((line.platform, line.account_id, line.date),
                              [Decimal(0), Decimal(0), line.rate, line.currency])
        if line.campaign_id is None:
            day[0] += line.spend
            continue
        day[1] += line.spend
        key = (line.platform, line.account_id, line.campaign_id)
        entry = per.setdefault(key, {
            "platform": line.platform, "account_id": line.account_id,
            "campaign_id": line.campaign_id, "name": line.campaign_name,
            "currency": line.currency, "spend": Decimal(0), "spend_uah": Decimal(0),
            "uah_known": True, "impressions": 0, "clicks": 0})
        entry["name"] = line.campaign_name or entry["name"]
        entry["spend"] += line.spend
        entry["impressions"] += line.impressions
        entry["clicks"] += line.clicks
        uah = line.spend_uah
        if uah is None:
            entry["uah_known"] = False
        else:
            entry["spend_uah"] += uah
    out = []
    for entry in sorted(per.values(), key=lambda e: (-e["spend"], e["campaign_id"])):
        known = entry.pop("uah_known")
        entry["spend_uah"] = _money(entry["spend_uah"]) if known else None
        entry["spend"] = _money(entry["spend"])
        out.append(entry)
    # (platform, account) -> [rest, rest in UAH, every rate known, currency]
    rests: Dict[Tuple[str, str], List[Any]] = {}
    for (platform, account_id, _day), (total, listed, rate, currency) in sorted(days.items()):
        entry = rests.setdefault((platform, account_id), [Decimal(0), Decimal(0), True, currency])
        rest = total - listed
        entry[0] += rest
        if rate is None:
            entry[2] = False
        else:
            entry[1] += rest * rate
    for (platform, account_id), (rest, rest_uah, known, currency) in sorted(rests.items()):
        if rest >= Decimal("0.01"):
            out.append({"platform": platform, "account_id": account_id, "campaign_id": None,
                        "name": None, "unlisted": True, "currency": currency,
                        "spend": _money(rest), "spend_uah": _money(rest_uah) if known else None,
                        "impressions": None, "clicks": None})
    return out


def _cost(uah: Optional[Decimal], people: int) -> Optional[float]:
    if uah is None or people <= 0:
        return None
    return float(round(uah / people, 2))


def answer(readings: Readings, *, start: date, end: date, granularity: str,
           campaigns: bool, configured: bool) -> Dict[str, Any]:
    """The endpoint's JSON from what `read` found."""
    accounts = [{
        "platform": a.platform, "account_id": a.account_id, "name": a.name,
        "currency": a.currency, "timezone": a.timezone,
        "status": ACCOUNT_STATUSES.get(a.status) if a.status is not None else None,
        "synced_from": a.synced_from.isoformat() if a.synced_from else None,
        "synced_through": a.synced_through.isoformat() if a.synced_through else None,
        "last_seen_at": a.last_seen_at.isoformat() if a.last_seen_at else None,
    } for a in readings.accounts]
    out: Dict[str, Any] = {
        "configured": configured,
        "granularity": granularity,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "spend_from": readings.first.isoformat() if readings.first else None,
        "spend_through": readings.last.isoformat() if readings.last else None,
        "currency": "UAH",
        "new_customers_rule": "silver.is_new_customer, retail, active sources, returns excluded",
        "accounts": accounts,
        "points": [],
        "totals": {"spend_uah": None, "accounts": [], "new_customers": 0,
                   "cost_per_new_customer": None},
        "rates": {"source": "NBU", "carried_forward": [], "carried_forward_count": 0,
                  "missing": [], "missing_count": 0},
    }
    if readings.first is None or readings.last is None:
        return out

    by_day: Dict[date, List[Line]] = {}
    for line in readings.lines:
        by_day.setdefault(line.date, []).append(line)

    whole = _Sum()
    whole_people = 0
    for period, since, until in buckets(readings.first, readings.last, granularity):
        part = _Sum()
        people = 0
        period_lines: List[Line] = []
        day = since
        while day <= until:
            for line in by_day.get(day, ()):
                period_lines.append(line)
                if line.campaign_id is None:
                    part.add(line)
                    whole.add(line)
            people += readings.new_customers.get(day, 0)
            day += timedelta(days=1)
        whole_people += people
        uah = part.uah()
        point: Dict[str, Any] = {
            "period": period, "from": since.isoformat(), "to": until.isoformat(),
            "spend_uah": _money(uah), "accounts": part.accounts(),
            "new_customers": people, "cost_per_new_customer": _cost(uah, people),
        }
        if campaigns:
            point["campaigns"] = _campaigns(period_lines)
        out["points"].append(point)

    whole_uah = whole.uah()
    out["totals"] = {"spend_uah": _money(whole_uah), "accounts": whole.accounts(),
                     "new_customers": whole_people,
                     "cost_per_new_customer": _cost(whole_uah, whole_people)}

    carried_set: Set[Tuple[str, date, date]] = set()
    missing_set: Set[Tuple[str, date]] = set()
    for line in readings.lines:
        if line.campaign_id is not None:
            continue
        if line.rate is None:
            missing_set.add((line.currency, line.date))
        elif line.rate_date is not None and line.rate_date < line.date:
            carried_set.add((line.currency, line.date, line.rate_date))
    carried = sorted(carried_set, key=lambda t: (t[1], t[0]))
    missing = sorted(missing_set, key=lambda t: (t[1], t[0]))
    out["rates"] = {
        "source": "NBU",
        "carried_forward": [{"currency": c, "date": d.isoformat(), "rate_date": r.isoformat()}
                            for c, d, r in carried[:RATE_DAYS_LISTED]],
        "carried_forward_count": len(carried),
        "missing": [{"currency": c, "date": d.isoformat()} for c, d in missing[:RATE_DAYS_LISTED]],
        "missing_count": len(missing),
    }
    return out
