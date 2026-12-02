"""Ad spend imported daily from Meta: the job `meta_ads_sync` (revision 0041).

The owner wants to know what a new customer costs, and nothing in this system
knew the spend. This job keeps each ad account's daily spend in
`app.ad_spend_daily`, in the account's own currency, and the NBU rates that
convert it in `bronze.nbu_rates` (`core/nbu_rates.py`).
`GET /api/marketing/ad-spend` reads them (`core/ad_spend_read.py`).

WHAT A RUN DOES

For each ad account in `KS_META_AD_ACCOUNT_IDS`, in order:

1. asks Meta for the account's facts and records them in `app.ad_accounts`;
2. pulls the days its window needs (`plan`), a calendar month at a time and
   oldest first (`months`): the account's own daily total and the campaigns'
   daily rows (`MetaAdsClient.daily_spend`);
3. writes each month in one transaction: the rows upserted, the rows Meta no
   longer lists deleted (only inside the re-pull window), and the account's
   `synced_from` and `synced_through` moved. A run that stops halfway resumes
   from the last month it wrote.

Then it asks the NBU for the rates the new days need, and stamps the run in
`meta.mirror_state` under `STATE_ROW`.

WHICH DAYS (`plan`)

Meta dates spend in the ad account's own time zone (`timezone_name`), so
"yesterday" is the account's yesterday. Today is still spending and is never
pulled.

- First run for an account: from `BACKFILL_FROM` (2023-12-01, the month of
  KeyCRM's first order), or from the oldest day Meta still holds (37 months
  back plus `RETENTION_MARGIN_DAYS`) if that is later, to yesterday.
- Every run after: from the day after `synced_through`, or from `REPULL_DAYS`
  (7) days back if that is earlier, to yesterday. Meta revises recent spend,
  so the last 7 days are pulled again every day and replace what was kept.
  After an outage the window starts where the last completed pull stopped,
  so no day is skipped.
- Replaced, not only upserted: inside the re-pull window a row Meta no longer
  lists is deleted, unless the whole range came back empty (`write_month`).
  Older rows are never deleted: they are history, and past 37 months the
  only copy (revision 0041's docstring).

FAILURE

A failure becomes the run's stamp and its result's `error`, never an
exception. The stamp is one row of `meta.mirror_state` (`STATE_ROW`):
`failures_since_ok` counts the runs that failed in a row, and `last_error`
holds the class and a redacted message. One account's failure does not stop
the others, and a failure of the rates does not undo the spend. `/api/health`
publishes the stamp as `meta_ads`: ages, the count and the error's class,
never its text. The canary pages `meta_ads_sync_failing` once two runs in a
row have failed and the last success is more than a day old, or when no run
has succeeded for three days.

Without `KS_META_ACCESS_TOKEN` or `KS_META_AD_ACCOUNT_IDS` the job stands down
with nothing asked, written or stamped, as the GA4 capture does without its
key and `ch_sync` without `KS_CH_URL`. It takes no heavy lock: it reads Meta
and the NBU and writes only its own three tables.

WHAT IT COSTS, PER ACCOUNT

- A daily run: 1 request for the account's facts, 2 for the 7-day window (one
  page each while the account runs fewer than 70 campaigns a day), and 1 NBU
  request per new day of a non-UAH account. That is 3 or 4 requests a day.
- The backfill: 37 months at 2 requests a month, about 75 requests, plus a
  page for every 500 rows, and up to about 1 100 NBU requests for a USD
  account.

Meta counts its ads_insights quota per account per hour, and this uses a few
calls of it.
"""
from __future__ import annotations

import asyncio
import calendar
import contextlib
import logging
import os
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx

from core import meta_ads, nbu_rates

logger = logging.getLogger(__name__)

JOB_ID = "meta_ads_sync"
#: When the job fires, Kyiv time: clear of the 01/07/13/19 checks, 02:30-02:50
#: (the GA4 capture), 03:00-04:59 (a clock change can skip or repeat them),
#: 05:00-05:50, 07:20-07:45 and 08:55-09:55, and of 06:30 (the goal freeze).
RUN_AT = time(6, 10)
#: The job's row in `meta.mirror_state`.
STATE_ROW = "app.ad_spend_daily"
#: The first month the backfill asks for: KeyCRM's first order is 2023-12-02.
BACKFILL_FROM = date(2023, 12, 1)
#: How far back Meta keeps insights (error 3018 refuses an older start), and
#: the days kept clear of that edge.
RETENTION_MONTHS = 37
RETENTION_MARGIN_DAYS = 2
#: The recent days pulled again on every run, because Meta revises them.
REPULL_DAYS = 7
STATEMENT_TIMEOUT = "30s"
ACQUIRE_TIMEOUT_S = 20
KYIV = ZoneInfo("Europe/Kyiv")

_ERROR_CLASS = re.compile(r"([A-Za-z_][A-Za-z0-9_]*):")


# ─── Which days ──────────────────────────────────────────────────────────────


def retention_floor(today: date) -> date:
    """The oldest day it is safe to ask Meta for: 37 months before `today`,
    the day clamped into a short month, plus `RETENTION_MARGIN_DAYS`."""
    months = today.year * 12 + (today.month - 1) - RETENTION_MONTHS
    year, month = months // 12, months % 12 + 1
    day = min(today.day, calendar.monthrange(year, month)[1])
    return date(year, month, day) + timedelta(days=RETENTION_MARGIN_DAYS)


def plan(synced_through: Optional[date], today: date) -> Optional[Tuple[date, date]]:
    """The days one run pulls for an account whose completed pulls reach
    `synced_through` (None: never), `today` being the account's own. None
    when there is nothing to pull."""
    last = today - timedelta(days=1)
    if synced_through is None:
        first = BACKFILL_FROM
    else:
        first = min(synced_through + timedelta(days=1), today - timedelta(days=REPULL_DAYS))
    first = max(first, retention_floor(today))
    return (first, last) if first <= last else None


def months(first: date, last: date) -> List[Tuple[date, date]]:
    """`first..last` cut at the calendar months, oldest first."""
    out: List[Tuple[date, date]] = []
    start = first
    while start <= last:
        month_end = start.replace(day=calendar.monthrange(start.year, start.month)[1])
        end = min(month_end, last)
        out.append((start, end))
        start = end + timedelta(days=1)
    return out


def account_today(timezone_name: str, now: Optional[datetime] = None) -> date:
    """Today in the account's time zone; Kyiv's, with a warning, for a zone
    this machine does not know."""
    try:
        zone = ZoneInfo(timezone_name)
    except (ZoneInfoNotFoundError, ValueError, KeyError):
        logger.warning("Meta ads import: time zone %r is unknown here; counting days in Kyiv",
                       timezone_name)
        zone = KYIV
    return (now or datetime.now(timezone.utc)).astimezone(zone).date()


def kyiv_today(now: Optional[datetime] = None) -> date:
    return (now or datetime.now(timezone.utc)).astimezone(KYIV).date()


# ─── What is written ─────────────────────────────────────────────────────────

_ACCOUNT_SQL = """
INSERT INTO app.ad_accounts (platform, account_id, name, currency, timezone, account_status)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (platform, account_id) DO UPDATE SET
    name = EXCLUDED.name,
    currency = EXCLUDED.currency,
    timezone = EXCLUDED.timezone,
    account_status = EXCLUDED.account_status,
    last_seen_at = now()
RETURNING synced_from, synced_through, backfilled_at
"""

# The rows of `$3..$4` that the fresh answer ($5, $6: its keys) no longer
# lists. Run only inside the re-pull window.
_PRUNE_SQL = """
DELETE FROM app.ad_spend_daily d
WHERE d.platform = $1 AND d.account_id = $2 AND d.date BETWEEN $3 AND $4
  AND NOT EXISTS (
      SELECT 1 FROM unnest($5::text[], $6::date[]) AS k(campaign_id, date)
      WHERE k.campaign_id IS NOT DISTINCT FROM d.campaign_id AND k.date = d.date)
"""

_UPSERT_SQL = """
INSERT INTO app.ad_spend_daily
    (platform, account_id, campaign_id, date, campaign_name, currency, spend,
     impressions, clicks, fetched_at)
SELECT $1, $2, r.campaign_id, r.date, r.campaign_name, r.currency, r.spend,
       r.impressions, r.clicks, now()
FROM unnest($3::text[], $4::date[], $5::text[], $6::text[], $7::numeric[],
            $8::bigint[], $9::bigint[])
     AS r(campaign_id, date, campaign_name, currency, spend, impressions, clicks)
ON CONFLICT ON CONSTRAINT ad_spend_daily_key DO UPDATE SET
    campaign_name = EXCLUDED.campaign_name,
    currency = EXCLUDED.currency,
    spend = EXCLUDED.spend,
    impressions = EXCLUDED.impressions,
    clicks = EXCLUDED.clicks,
    fetched_at = EXCLUDED.fetched_at
"""

_ADVANCE_SQL = """
UPDATE app.ad_accounts SET
    synced_from = LEAST(COALESCE(synced_from, $3::date), $3::date),
    synced_through = GREATEST(COALESCE(synced_through, $4::date), $4::date),
    backfilled_at = CASE WHEN $5::boolean AND backfilled_at IS NULL THEN now()
                         ELSE backfilled_at END
WHERE platform = $1 AND account_id = $2
"""


@dataclass(frozen=True)
class Progress:
    synced_from: Optional[date]
    synced_through: Optional[date]
    backfilled_at: Optional[datetime]


async def _pool() -> Any:
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    return pool


async def record_account(pool: Any, account: meta_ads.AdAccount) -> Progress:
    """Meta's facts about the account, kept; its progress, returned."""
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        row = await conn.fetchrow(_ACCOUNT_SQL, meta_ads.PLATFORM, account.account_id,
                                  account.name, account.currency, account.timezone,
                                  account.status)
    return Progress(row["synced_from"], row["synced_through"], row["backfilled_at"])


async def write_month(pool: Any, account_id: str, since: date, until: date,
                      rows: Sequence[meta_ads.SpendRow], *, prune_from: date,
                      backfilled: bool) -> int:
    """One pulled range in one transaction: the rows Meta no longer lists
    deleted from `max(since, prune_from)` on, the rows upserted, and the
    account's progress moved to cover `since..until`. Returns the rows
    written.

    An empty answer deletes nothing. A range Meta answered with no row at
    all is as likely a glitch as a week revised to nothing, and a day
    deleted on a glitch at the edge of the re-pull window would never be
    pulled again. A week of spend really revised to zero therefore keeps its
    old rows; a revision of some of its days is still applied."""
    keys_ids = [r.campaign_id for r in rows]
    keys_days = [r.date for r in rows]
    prune_first = max(since, prune_from)
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            if rows and prune_first <= until:
                await conn.execute(_PRUNE_SQL, meta_ads.PLATFORM, account_id, prune_first,
                                   until, keys_ids, keys_days)
            if rows:
                await conn.execute(
                    _UPSERT_SQL, meta_ads.PLATFORM, account_id, keys_ids, keys_days,
                    [r.campaign_name for r in rows], [r.currency for r in rows],
                    [r.spend for r in rows], [r.impressions for r in rows],
                    [r.clicks for r in rows])
            await conn.execute(_ADVANCE_SQL, meta_ads.PLATFORM, account_id, since, until,
                               backfilled)
    return len(rows)


# ─── The run ─────────────────────────────────────────────────────────────────


def describe(exc: BaseException, secrets: Sequence[str] = ()) -> str:
    """`Class: message`, redacted, as the stamp and the result carry it."""
    return meta_ads.redact(f"{type(exc).__name__}: {exc}", secrets)[:2000]


async def sync_account(pool: Any, api: meta_ads.MetaAdsClient, account_id: str,
                       today: Optional[date] = None) -> Dict[str, Any]:
    """One account's run: its facts, then its window a month at a time."""
    account = await api.account(account_id)
    progress = await record_account(pool, account)
    day = today or account_today(account.timezone)
    window = plan(progress.synced_through, day)
    outcome: Dict[str, Any] = {"currency": account.currency, "timezone": account.timezone,
                               "window": None, "months": 0, "rows": 0}
    if window is None:
        return outcome
    first, last = window
    outcome["window"] = [first.isoformat(), last.isoformat()]
    backfilling = progress.synced_through is None
    written_any = False
    for since, until in months(first, last):
        try:
            rows = await api.daily_spend(account_id, since, until, currency=account.currency)
        except meta_ads.MetaRangeTooOld:
            if backfilling and not written_any:
                # The oldest month of a first backfill fell past Meta's edge:
                # the coverage starts with the next one.
                logger.warning("Meta ads import: act_%s %s..%s is older than Meta keeps; "
                               "the backfill starts after it", account_id, since, until)
                outcome["skipped_months"] = outcome.get("skipped_months", 0) + 1
                continue
            raise
        outcome["rows"] += await write_month(
            pool, account_id, since, until, rows,
            prune_from=day - timedelta(days=REPULL_DAYS),
            backfilled=backfilling and until == last)
        outcome["months"] += 1
        written_any = True
    return outcome


async def stamp(pool: Any, failure: Optional[BaseException], rows: int,
                secrets: Sequence[str] = ()) -> None:
    """The run's verdict in `meta.mirror_state`, with the mirror's own
    statements. A stamp that cannot be written is logged and nothing more."""
    from core.pg_landing import RECORD_FAILURE_SQL, WATERMARK_OK_SQL

    try:
        async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
            if failure is None:
                await conn.execute(WATERMARK_OK_SQL, STATE_ROW, rows)
            else:
                await conn.execute(RECORD_FAILURE_SQL, STATE_ROW, describe(failure, secrets))
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — a double fault, logged
        logger.error("Meta ads import: the run could not be stamped either: %s",
                     describe(exc, secrets))


async def run_sync(*, http: Optional[httpx.AsyncClient] = None, today: Optional[date] = None,
                   sleep: meta_ads.Sleep = asyncio.sleep) -> Dict[str, Any]:
    """Pull what every configured account's window needs, keep it, convert
    what needs converting, and stamp the run. Never raises, a cancellation
    apart. `http` is the tests' fake Meta and NBU; `today`, when given, is
    every account's today."""
    if not meta_ads.configured():
        return {"skipped": "Meta ad spend is not configured "
                           f"({meta_ads.TOKEN_ENV}, {meta_ads.ACCOUNTS_ENV})"}
    if not os.getenv("KS_PG_DSN", "").strip():
        return {"skipped": "KS_PG_DSN is not set"}
    token = meta_ads.access_token()
    secrets = (token, meta_ads.app_secret())
    try:
        pool = await _pool()
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — no store, no stamp: the health block says it
        logger.error("Meta ads import: Postgres cannot be asked: %s", describe(exc, secrets))
        return {"error": describe(exc, secrets)}

    result: Dict[str, Any] = {"accounts": {}, "rows": 0}
    failure: Optional[BaseException] = None
    # A client handed in (the tests' fake Meta and NBU) is used and left open.
    async with (httpx.AsyncClient() if http is None
                else contextlib.nullcontext(http)) as client:
        api = meta_ads.MetaAdsClient(client, token, secret=meta_ads.app_secret(),
                                     version=meta_ads.api_version(), sleep=sleep)
        for account_id in meta_ads.account_ids():
            try:
                outcome = await sync_account(pool, api, account_id, today)
                result["rows"] += outcome["rows"]
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — stamped, the next account goes on
                failure = failure or exc
                outcome = {"error": describe(exc, secrets)}
                if isinstance(exc, meta_ads.MetaError):
                    logger.error("Meta ads import: act_%s failed: %s", account_id,
                                 outcome["error"])
                else:
                    logger.error("Meta ads import: act_%s failed: %s", account_id,
                                 outcome["error"], exc_info=exc)
            result["accounts"][account_id] = outcome
        result["requests"] = api.requests
        result["waited_s"] = round(api.waited_s, 1)
        try:
            result["rates"] = await nbu_rates.ensure_rates(
                pool, client, today=today or kyiv_today(), sleep=sleep)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — the spend is kept; stamped
            failure = failure or exc
            result["rates"] = {"error": describe(exc, secrets)}
            logger.error("Meta ads import: the NBU rates failed: %s", result["rates"]["error"])

    if failure is not None:
        result["error"] = describe(failure, secrets)
    await stamp(pool, failure, result["rows"], secrets)
    (logger.warning if failure is not None else logger.info)("Meta ads import: %s", result)
    return result


# ─── What /api/health publishes ──────────────────────────────────────────────

_STATE_SQL = """
SELECT EXTRACT(EPOCH FROM now() - last_ok_at)::bigint        AS ok_age,
       EXTRACT(EPOCH FROM now() - last_attempted_at)::bigint AS attempt_age,
       failures_since_ok, last_error
FROM meta.mirror_state WHERE table_name = $1
"""

_THROUGH_SQL = """
SELECT min(synced_through) FROM app.ad_accounts
WHERE platform = $1 AND account_id = ANY($2::text[])
"""


def error_class(last_error: Optional[str]) -> Optional[str]:
    """The class name a stamp's `last_error` starts with, or None."""
    match = _ERROR_CLASS.match(last_error or "")
    return match.group(1) if match else None


async def health_state(pool: Any, account_ids: Sequence[str]) -> Dict[str, Any]:
    """The stamp and the coverage, for `/api/health`: ages in seconds, the
    run failures in a row, the last error's class (never its text), and the
    last day every configured account's import covers."""
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        row = await conn.fetchrow(_STATE_SQL, STATE_ROW)
        through = await conn.fetchval(_THROUGH_SQL, meta_ads.PLATFORM, list(account_ids))
    if row is None:
        return {"last_ok_age_s": None, "last_attempt_age_s": None, "failures_since_ok": 0,
                "last_error_class": None,
                "synced_through": through.isoformat() if through else None}
    failures = int(row["failures_since_ok"] or 0)
    return {
        "last_ok_age_s": row["ok_age"],
        "last_attempt_age_s": row["attempt_age"],
        "failures_since_ok": failures,
        "last_error_class": error_class(row["last_error"]) if failures else None,
        "synced_through": through.isoformat() if through else None,
    }
