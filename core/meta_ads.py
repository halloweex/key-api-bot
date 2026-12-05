"""Meta's Marketing API, read-only: what the shop's ad accounts spent, per day.

The owner wants the cost of a new customer: ad spend over the people who
bought for the first time. No spend was anywhere in this system, so the job
`meta_ads_sync` (`core/ad_spend.py`) asks Meta for it through this client and
keeps it in `app.ad_spend_daily` (revision 0042). This module talks HTTP and
nothing else: it reads no database and writes no file.

CONFIGURATION (all optional; without the first two the import stands down)

- `KS_META_ACCESS_TOKEN`: a system user's token with `ads_read`.
- `KS_META_AD_ACCOUNT_IDS`: comma-separated ad account ids, with or without
  `act_`. An entry that is not 1 to 20 digits is dropped with a warning, the
  way `KS_TRAFFIC_REPORT_RECIPIENTS` drops one: one typo must not cost the
  other accounts their import.
- `KS_META_APP_SECRET`: when set, every request carries `appsecret_proof`,
  HMAC-SHA256 of the token keyed by the app secret, hex, as Meta's
  "Securing Graph API Requests" computes it (`hash_hmac('sha256',
  $access_token, $app_secret)`).
- `KS_META_API_VERSION`: `v27.0` unless set. Meta's changelog lists v27.0 as
  the newest version, introduced 2026-11-04. A value that is not `vNN.N` is
  ignored with a warning.

THE TOKEN

It goes in the `Authorization: Bearer` header and nowhere else: never in a
URL, never in a log line, never in an exception's text. A `paging.next` URL
Meta hands back is followed only on graph.facebook.com, and only after any
`access_token` and `appsecret_proof` in it are removed. Meta has been seen to
quote a malformed token back in its error message, so every message taken
from an answer is redacted (`redact`) before it becomes an exception.
`tests/unit/test_meta_ads_client.py` asserts the token is in no log record
and no exception text.

THE REQUESTS

- the account's facts: `GET /{version}/act_{id}?fields=name,currency,
  timezone_name,account_status`;
- the account's daily spend, twice per range: `GET /{version}/act_{id}/insights`
  with `time_increment=1`, `time_range={since,until}` and `limit=500`, once at
  `level=account` (the account's own total) and once at `level=campaign`
  (the breakdown), each following `paging.next` to the end. Two levels
  because Meta's "Manage your ad object's status" says a parent's insights
  broken down by `level` leave archived and deleted children out, while the
  parent's own aggregate counts them. The total is therefore asked for, never
  summed from the campaigns.

THROTTLING AND ERRORS (Meta's "Rate Limiting", "Insights API: Limits and
Best Practices", and the error reference)

- Throttled: codes 4 (subcodes 1504022 and 1504039 are the Insights app
  limit), 17, 32, 341, 613 and 80000 to 80014 (business use case limits:
  80000 is ads_insights, 80004 ads_management). Retried with exponential
  backoff, `BASE_DELAY_S` doubling to `MAX_DELAY_S`, at most
  `THROTTLE_ATTEMPTS` tries. When `X-Business-Use-Case-Usage` names
  `estimated_time_to_regain_access` (minutes), that is the wait. A wait over
  `MAX_REGAIN_WAIT_S` is given up at once: the next daily run asks again,
  and a job holding the scheduler for an hour helps nobody. Every wait is
  counted against `WAIT_BUDGET_S` per client.
- Paced: `X-Business-Use-Case-Usage`, `X-FB-Ads-Insights-Throttle`,
  `X-Ad-Account-Usage` and `X-App-Usage` are read from every answer, and the
  highest share any of them reports past `PACE_FROM_PCT` slows the next
  request down. Meta's advice is to slow down near 100 % and not to wait for
  the error.
- Distinct refusals, never retried: `MetaAuthError` (190, 102: the token is
  invalid, expired or revoked), `MetaPermissionError` (10 and 200 to 299:
  no `ads_read`, or the system user is not on the account),
  `MetaAccountNotFound` (100 with subcode 33, or 803: no such account, or not
  one the token can see; Meta says both the same way), `MetaVersionDeprecated`
  (2635), `MetaRangeTooOld` (3018: the range starts more than 37 months
  back), `MetaRequestError` (any other refusal).
- Too much at once: 100 with subcode 1487534, code 1 saying "Please reduce
  the amount of data", or no answer within `TIMEOUT_S`, is
  `MetaTooMuchData`, and `daily_spend` halves the range and
  asks again, down to one day. Meta's advice is "try sync calls first and
  then use async calls in cases where sync calls timeout", and to break a
  query that times out into smaller ones by date range. A month of one
  account's campaigns is a few hundred rows, so the synchronous edge,
  split when it must be, is enough and the asynchronous report runs are not
  used.
- Transient: a network error, an HTTP 5xx, and codes 1 and 2 are retried
  `TRANSIENT_ATTEMPTS` times, then `MetaUnavailable`.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple
from urllib.parse import parse_qsl, urlsplit, urlunsplit

import httpx

logger = logging.getLogger(__name__)

PLATFORM = "meta"
GRAPH_HOST = "graph.facebook.com"
GRAPH_URL = f"https://{GRAPH_HOST}"
#: Meta's newest version on 2026-12-02 (changelog: introduced 2026-11-04).
DEFAULT_API_VERSION = "v27.0"

TOKEN_ENV = "KS_META_ACCESS_TOKEN"
ACCOUNTS_ENV = "KS_META_AD_ACCOUNT_IDS"
APP_SECRET_ENV = "KS_META_APP_SECRET"
VERSION_ENV = "KS_META_API_VERSION"

ACCOUNT_FIELDS = ("name", "currency", "timezone_name", "account_status")
#: The fields asked at each level. `reach` and `actions` are not asked: reach
#: does not add up across days and has a throttle of its own, and actions are
#: Meta's attribution claims, which move after the 7-day re-pull stops
#: reading them.
INSIGHT_FIELDS: Dict[str, Tuple[str, ...]] = {
    "account": ("account_id", "account_currency", "spend", "impressions",
                "clicks", "date_start", "date_stop"),
    "campaign": ("campaign_id", "campaign_name", "account_currency", "spend",
                 "impressions", "clicks", "date_start", "date_stop"),
}
LEVELS = tuple(INSIGHT_FIELDS)
PAGE_LIMIT = 500
#: A bound on one range's pagination: 200 pages of 500 rows.
MAX_PAGES = 200
TIMEOUT_S = 60.0

THROTTLE_ATTEMPTS = 5
TRANSIENT_ATTEMPTS = 3
BASE_DELAY_S = 5.0
MAX_DELAY_S = 120.0
MAX_REGAIN_WAIT_S = 300.0
WAIT_BUDGET_S = 600.0
#: Usage past this share of any quota slows the next request: by
#: `PACE_DELAY_S`, or `PACE_HEAVY_DELAY_S` past `PACE_HEAVY_PCT`.
PACE_FROM_PCT = 75.0
PACE_HEAVY_PCT = 90.0
PACE_DELAY_S = 10.0
PACE_HEAVY_DELAY_S = 60.0

THROTTLE_CODES = frozenset({4, 17, 32, 341, 613}) | frozenset(range(80000, 80015))
AUTH_CODES = frozenset({102, 190})
PERMISSION_CODES = frozenset({10}) | frozenset(range(200, 300))
TRANSIENT_CODES = frozenset({1, 2})
TOO_MUCH_DATA = (100, 1487534)
NOT_FOUND = frozenset({(100, 33)})
NOT_FOUND_CODES = frozenset({803})
VERSION_DEPRECATED_CODE = 2635
RANGE_TOO_OLD_CODE = 3018

#: Meta's `account_status`, as the Ad Account reference numbers it.
ACCOUNT_STATUSES: Dict[int, str] = {
    1: "active", 2: "disabled", 3: "unsettled", 7: "pending_risk_review",
    8: "pending_settlement", 9: "in_grace_period", 100: "pending_closure",
    101: "closed", 201: "any_active", 202: "any_closed",
}

_MONEY_MAX = Decimal("999999999999.99")  # NUMERIC(14,2)
_COUNT_MAX = 2 ** 63 - 1                  # BIGINT
_ACCOUNT_ID = re.compile(r"[0-9]{1,20}")
_CAMPAIGN_ID = re.compile(r"[0-9]{1,32}")
_CURRENCY = re.compile(r"[A-Z]{3}")
_VERSION = re.compile(r"v[0-9]{1,3}\.[0-9]{1,2}")
# Meta's user and system user tokens start "EAA"; one quoted back in an error
# message is removed even when it is not exactly ours.
_TOKEN_SHAPE = re.compile(r"EAA[A-Za-z0-9]{16,}")
_SECRET_PARAMS = re.compile(r"(access_token|appsecret_proof|client_secret)=[^&\s\"'<>]+",
                            re.IGNORECASE)
_BEARER = re.compile(r"(Bearer\s+)\S+", re.IGNORECASE)
_REDUCE = re.compile(r"reduce the amount of data", re.IGNORECASE)

_warned: Set[str] = set()


def _warn_once(key: str, message: str, *args: Any) -> None:
    if key not in _warned:
        _warned.add(key)
        logger.warning(message, *args)


# ─── Configuration ───────────────────────────────────────────────────────────


def access_token() -> str:
    return os.getenv(TOKEN_ENV, "").strip()


def app_secret() -> str:
    return os.getenv(APP_SECRET_ENV, "").strip()


def api_version() -> str:
    """`KS_META_API_VERSION` when it reads `vNN.N`, else `DEFAULT_API_VERSION`."""
    value = os.getenv(VERSION_ENV, "").strip()
    if not value:
        return DEFAULT_API_VERSION
    if _VERSION.fullmatch(value):
        return value
    _warn_once(f"version:{value}", "%s=%r is not a version like v27.0; asking %s",
               VERSION_ENV, value, DEFAULT_API_VERSION)
    return DEFAULT_API_VERSION


def parse_account_ids(raw: str) -> Tuple[str, ...]:
    """The ids in `raw`, comma-separated, `act_` dropped, in order, once each.
    An entry that is not 1 to 20 digits is dropped with a warning."""
    out: List[str] = []
    for entry in raw.split(","):
        value = entry.strip()
        if not value:
            continue
        if value.lower().startswith("act_"):
            value = value[4:]
        if not _ACCOUNT_ID.fullmatch(value):
            _warn_once(f"account:{entry.strip()}",
                       "%s: %r is not an ad account id; left out", ACCOUNTS_ENV, entry.strip())
            continue
        if value not in out:
            out.append(value)
    return tuple(out)


def account_ids() -> Tuple[str, ...]:
    return parse_account_ids(os.getenv(ACCOUNTS_ENV, ""))


def configured() -> bool:
    """A token and at least one well-formed account id. Whether Meta accepts
    them is asked by the job, never here."""
    return bool(access_token() and account_ids())


def appsecret_proof(token: str, secret: str) -> str:
    """HMAC-SHA256 of the token, keyed by the app secret, as lowercase hex."""
    return hmac.new(secret.encode("utf-8"), token.encode("utf-8"), hashlib.sha256).hexdigest()


def redact(text: str, secrets: Sequence[str] = ()) -> str:
    """`text` with every secret in `secrets`, anything shaped like a Meta
    token, and the value of any `access_token`, `appsecret_proof` or
    `client_secret` parameter or Bearer header replaced by `[redacted]`."""
    for secret in secrets:
        if secret:
            text = text.replace(secret, "[redacted]")
    text = _TOKEN_SHAPE.sub("[redacted]", text)
    text = _SECRET_PARAMS.sub(lambda m: f"{m.group(1)}=[redacted]", text)
    return _BEARER.sub(lambda m: f"{m.group(1)}[redacted]", text)


# ─── Errors ──────────────────────────────────────────────────────────────────


class MetaError(Exception):
    """Meta refused, or could not be asked. Its text is already redacted, and
    it is raised `from None`, so nothing chained to it carries a request."""

    def __init__(self, message: str, *, code: Optional[int] = None,
                 subcode: Optional[int] = None, http_status: Optional[int] = None,
                 fbtrace_id: Optional[str] = None) -> None:
        super().__init__(message)
        self.code = code
        self.subcode = subcode
        self.http_status = http_status
        self.fbtrace_id = fbtrace_id


class MetaAuthError(MetaError):
    """190 or 102: the token is invalid, expired or revoked. A new one is needed."""


class MetaPermissionError(MetaError):
    """10 or 200-299: the token lacks `ads_read`, or its system user is not
    assigned to the ad account."""


class MetaAccountNotFound(MetaError):
    """100 with subcode 33, or 803: no such ad account, or none the token can
    see. Meta answers a missing account and a hidden one the same way."""


class MetaVersionDeprecated(MetaError):
    """2635: the API version is retired. Set `KS_META_API_VERSION`."""


class MetaRangeTooOld(MetaError):
    """3018: the range starts more than 37 months back."""


class MetaTooMuchData(MetaError):
    """100 with subcode 1487534, or no answer in time: ask a shorter range."""


class MetaThrottled(MetaError):
    """Still throttled after the backoff, or told to wait longer than it may."""


class MetaUnavailable(MetaError):
    """Meta could not be reached, or failed on its side, after the retries."""


class MetaRequestError(MetaError):
    """Any other refusal."""


class MetaBadPayload(MetaError):
    """An answer this module cannot read as Meta documents it."""


def error_class(code: Optional[int], subcode: Optional[int], status: int) -> type[MetaError]:
    """Which `MetaError` an answer with this code, subcode and HTTP status is."""
    if code in AUTH_CODES or (code is None and status == 401):
        return MetaAuthError
    if code in THROTTLE_CODES or (code is None and status == 429):
        return MetaThrottled
    if code == VERSION_DEPRECATED_CODE:
        return MetaVersionDeprecated
    if code == RANGE_TOO_OLD_CODE:
        return MetaRangeTooOld
    if (code, subcode) == TOO_MUCH_DATA:
        return MetaTooMuchData
    if (code, subcode) in NOT_FOUND or code in NOT_FOUND_CODES:
        return MetaAccountNotFound
    if code in PERMISSION_CODES or (code is None and status == 403):
        return MetaPermissionError
    if code in TRANSIENT_CODES or status >= 500:
        return MetaUnavailable
    return MetaRequestError


# ─── What an answer says about the quotas ────────────────────────────────────


@dataclass(frozen=True)
class Usage:
    """The highest share of any quota an answer's headers reported (0 to 100
    and beyond), and Meta's estimate of when a throttled account is let back
    in, in seconds."""
    pct: float
    regain_s: Optional[float] = None


def _json_header(headers: Mapping[str, str], name: str) -> Any:
    raw = headers.get(name)
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return None


def _number(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def read_usage(headers: Mapping[str, str]) -> Optional[Usage]:
    """The usage headers of one answer, or None when it carried none.

    `X-Business-Use-Case-Usage` is `{business_id: [{type, call_count,
    total_cputime, total_time, estimated_time_to_regain_access, ...}]}`, the
    shares in percent and the estimate in minutes. `X-FB-Ads-Insights-Throttle`
    carries `app_id_util_pct` and `acc_id_util_pct`, `X-Ad-Account-Usage`
    `acc_id_util_pct`, and `X-App-Usage` the app's three shares."""
    shares: List[float] = []
    regain: Optional[float] = None
    buc = _json_header(headers, "x-business-use-case-usage")
    if isinstance(buc, dict):
        for entries in buc.values():
            for entry in entries if isinstance(entries, list) else [entries]:
                if not isinstance(entry, dict):
                    continue
                for key in ("call_count", "total_cputime", "total_time"):
                    share = _number(entry.get(key))
                    if share is not None:
                        shares.append(share)
                minutes = _number(entry.get("estimated_time_to_regain_access"))
                if minutes is not None and minutes > 0:
                    regain = max(regain or 0.0, minutes * 60.0)
    for name, keys in (("x-fb-ads-insights-throttle", ("app_id_util_pct", "acc_id_util_pct")),
                       ("x-ad-account-usage", ("acc_id_util_pct",)),
                       ("x-app-usage", ("call_count", "total_cputime", "total_time"))):
        body = _json_header(headers, name)
        if isinstance(body, dict):
            for key in keys:
                share = _number(body.get(key))
                if share is not None:
                    shares.append(share)
    if not shares and regain is None:
        return None
    return Usage(pct=max(shares) if shares else 0.0, regain_s=regain)


# ─── What is read ────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class AdAccount:
    account_id: str
    name: Optional[str]
    currency: str
    timezone: str
    status: Optional[int]

    @property
    def status_label(self) -> Optional[str]:
        return ACCOUNT_STATUSES.get(self.status) if self.status is not None else None


@dataclass(frozen=True)
class SpendRow:
    """One day of one campaign, or of the whole account (`campaign_id` None)."""
    campaign_id: Optional[str]
    campaign_name: Optional[str]
    date: date
    currency: str
    spend: Decimal
    impressions: int
    clicks: int


def _day(value: Any) -> Optional[date]:
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def _money(value: Any) -> Decimal:
    """Meta's spend, a decimal string, as cents. More than two places is
    rounded to two, with a warning once."""
    try:
        amount = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        raise MetaBadPayload(f"spend {str(value)[:40]!r} is not a number") from None
    if not amount.is_finite() or amount < 0 or amount > _MONEY_MAX:
        raise MetaBadPayload(f"spend {str(value)[:40]!r} is out of range")
    cents = amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)
    if cents != amount:
        _warn_once("money:places", "Meta reported a spend with more than two decimal "
                   "places (%s); kept to the cent", amount)
    return cents


def _count(value: Any) -> int:
    if value is None or value == "":
        return 0
    try:
        number = int(str(value).strip())
    except ValueError:
        raise MetaBadPayload(f"count {str(value)[:40]!r} is not a whole number") from None
    if not 0 <= number <= _COUNT_MAX:
        raise MetaBadPayload(f"count {number} is out of range")
    return number


def parse_account(account_id: str, body: Mapping[str, Any]) -> AdAccount:
    currency = body.get("currency")
    timezone = body.get("timezone_name")
    if not isinstance(currency, str) or not _CURRENCY.fullmatch(currency):
        raise MetaBadPayload(f"act_{account_id}: currency {str(currency)[:20]!r} is not a currency code")
    if not isinstance(timezone, str) or not 1 <= len(timezone) <= 64:
        raise MetaBadPayload(f"act_{account_id}: no time zone")
    name = body.get("name")
    status = body.get("account_status")
    return AdAccount(
        account_id=account_id,
        name=str(name)[:200] if name is not None else None,
        currency=currency,
        timezone=timezone,
        status=status if isinstance(status, int) and not isinstance(status, bool) else None,
    )


def parse_insights(raw: Sequence[Any], *, level: str, since: date, until: date,
                   currency: str) -> List[SpendRow]:
    """The rows of one insights answer, checked: each one day inside
    `since..until`, its money and counts in range, its campaign id digits.
    `account_currency` missing is the account's `currency`. The same row twice
    is read once; two different rows for one campaign and day are refused."""
    rows: Dict[Tuple[Optional[str], date], SpendRow] = {}
    for item in raw:
        if not isinstance(item, dict):
            raise MetaBadPayload("an insights row that is not an object")
        start, stop = _day(item.get("date_start")), _day(item.get("date_stop"))
        if start is None or start != stop:
            raise MetaBadPayload("an insights row that is not one day")
        if not since <= start <= until:
            raise MetaBadPayload(f"an insights row dated {start}, outside {since}..{until}")
        row_currency = item.get("account_currency") or currency
        if not isinstance(row_currency, str) or not _CURRENCY.fullmatch(row_currency):
            raise MetaBadPayload(f"currency {str(row_currency)[:20]!r} is not a currency code")
        campaign_id: Optional[str] = None
        name: Optional[str] = None
        if level == "campaign":
            campaign_id = str(item.get("campaign_id") or "")
            if not _CAMPAIGN_ID.fullmatch(campaign_id):
                raise MetaBadPayload(f"campaign id {campaign_id[:40]!r} is not digits")
            raw_name = item.get("campaign_name")
            name = str(raw_name)[:400] if raw_name is not None else None
        row = SpendRow(campaign_id, name, start, row_currency, _money(item.get("spend", "0")),
                       _count(item.get("impressions")), _count(item.get("clicks")))
        key = (campaign_id, start)
        if key in rows and rows[key] != row:
            raise MetaBadPayload(f"two different rows for campaign {campaign_id} on {start}")
        rows[key] = row
    return list(rows.values())


# ─── The client ──────────────────────────────────────────────────────────────


Sleep = Callable[[float], Awaitable[None]]


class MetaAdsClient:
    """One run's conversation with the Graph API, over an `httpx.AsyncClient`
    the caller owns (the tests hand in one on a `MockTransport`).

    `sleep` is the only clock it waits on, so a test passes one that records
    and returns at once. `requests` counts the answers received and `waited_s`
    the time spent waiting, both for the run's result."""

    def __init__(self, http: httpx.AsyncClient, token: str, *, secret: str = "",
                 version: str = DEFAULT_API_VERSION, sleep: Sleep = asyncio.sleep,
                 wait_budget_s: float = WAIT_BUDGET_S) -> None:
        if not token:
            raise ValueError("a Meta client needs a token")
        self._http = http
        self._token = token
        self._proof = appsecret_proof(token, secret) if secret else None
        self._secrets = tuple(s for s in (token, secret, self._proof) if s)
        self.version = version
        self._sleep = sleep
        self._budget_s = wait_budget_s
        self.requests = 0
        self.waited_s = 0.0
        self.usage: Optional[Usage] = None

    def __repr__(self) -> str:  # never the token
        return f"MetaAdsClient(version={self.version!r}, requests={self.requests})"

    def _url(self, path: str) -> str:
        return f"{GRAPH_URL}/{self.version}/{path}"

    async def _wait(self, seconds: float, why: str) -> None:
        if seconds <= 0:
            return
        if self.waited_s + seconds > self._budget_s:
            raise MetaThrottled(f"{why}: the run has waited {self.waited_s:.0f} s of its "
                                f"{self._budget_s:.0f} s budget")
        self.waited_s += seconds
        logger.info("Meta: waiting %.0f s (%s)", seconds, why)
        await self._sleep(seconds)

    async def _pace(self) -> None:
        usage = self.usage
        if usage is None or usage.pct < PACE_FROM_PCT:
            return
        delay = PACE_HEAVY_DELAY_S if usage.pct >= PACE_HEAVY_PCT else PACE_DELAY_S
        await self._wait(delay, f"usage at {usage.pct:.0f} %")

    def _refusal(self, response: httpx.Response) -> MetaError:
        try:
            body = response.json()
        except ValueError:
            body = None
        error = body.get("error") if isinstance(body, dict) else None
        code = subcode = None
        fbtrace = None
        text = f"HTTP {response.status_code}"
        if isinstance(error, dict):
            raw_code, raw_sub = error.get("code"), error.get("error_subcode")
            code = raw_code if isinstance(raw_code, int) else None
            subcode = raw_sub if isinstance(raw_sub, int) else None
            trace = error.get("fbtrace_id")
            fbtrace = str(trace)[:64] if trace is not None else None
            message = str(error.get("message") or "")
            text = f"HTTP {response.status_code}, code {code}" + (
                f"/{subcode}" if subcode is not None else "") + f": {message}"
        cls = error_class(code, subcode, response.status_code)
        if code in TRANSIENT_CODES and _REDUCE.search(text):
            # Code 1 "Please reduce the amount of data you're asking for":
            # a range to split, not a failure to retry as it stands.
            cls = MetaTooMuchData
        return cls(redact(text, self._secrets)[:400], code=code, subcode=subcode,
                   http_status=response.status_code, fbtrace_id=fbtrace)

    @staticmethod
    def _backoff(attempt: int) -> float:
        return min(MAX_DELAY_S, BASE_DELAY_S * (2 ** (attempt - 1)))

    async def _get(self, url: str, params: Mapping[str, str]) -> Dict[str, Any]:
        """One GET, retried as the module docstring says; the parsed body."""
        attempt = 0
        waited = False
        while True:
            attempt += 1
            if not waited:
                # A retry has just waited out the throttle; no second wait.
                await self._pace()
            waited = False
            query = dict(params)
            if self._proof:
                query["appsecret_proof"] = self._proof
            try:
                response = await self._http.get(
                    url, params=query, timeout=TIMEOUT_S,
                    headers={"Authorization": f"Bearer {self._token}"})
            except httpx.TimeoutException:
                raise MetaTooMuchData(f"no answer within {TIMEOUT_S:.0f} s") from None
            except httpx.HTTPError as exc:
                failure = MetaUnavailable(redact(f"Meta unreachable: {type(exc).__name__}",
                                                 self._secrets))
                if attempt >= TRANSIENT_ATTEMPTS:
                    raise failure from None
                await self._wait(self._backoff(attempt), str(failure))
                waited = True
                continue
            self.requests += 1
            # The latest answer's usage, or none: a throttled answer's 100 %
            # must not keep pacing every request after the one that got in.
            usage = read_usage(response.headers)
            self.usage = usage
            if response.status_code == 200:
                try:
                    body = response.json()
                except ValueError:
                    raise MetaBadPayload("an answer that is not JSON") from None
                if isinstance(body, dict) and "error" not in body:
                    return body
            refusal = self._refusal(response)
            if isinstance(refusal, MetaThrottled) and attempt < THROTTLE_ATTEMPTS:
                regain = usage.regain_s if usage is not None else None
                if regain is not None and regain > MAX_REGAIN_WAIT_S:
                    raise MetaThrottled(f"{refusal} (Meta asks for {regain / 60:.0f} min)",
                                        code=refusal.code, subcode=refusal.subcode,
                                        http_status=refusal.http_status,
                                        fbtrace_id=refusal.fbtrace_id) from None
                await self._wait(regain if regain else self._backoff(attempt), str(refusal))
                waited = True
                continue
            if isinstance(refusal, MetaUnavailable) and attempt < TRANSIENT_ATTEMPTS:
                await self._wait(self._backoff(attempt), str(refusal))
                waited = True
                continue
            raise refusal from None

    def _next_page(self, link: Any) -> Tuple[str, Dict[str, str]]:
        """`paging.next` as a URL and its parameters, with any token or proof
        in it taken out. Followed only on graph.facebook.com over https."""
        if not isinstance(link, str):
            raise MetaBadPayload("paging.next is not a link")
        parts = urlsplit(link)
        if parts.scheme != "https" or parts.hostname != GRAPH_HOST:
            raise MetaBadPayload(f"paging.next points away from {GRAPH_HOST}")
        params = {key: value for key, value in parse_qsl(parts.query, keep_blank_values=True)
                  if key not in ("access_token", "appsecret_proof")}
        return urlunsplit((parts.scheme, parts.netloc, parts.path, "", "")), params

    async def _paged(self, url: str, params: Mapping[str, str]) -> List[Any]:
        rows: List[Any] = []
        body = await self._get(url, params)
        pages = 1
        while True:
            data = body.get("data")
            if not isinstance(data, list):
                raise MetaBadPayload("an insights answer without a data list")
            rows.extend(data)
            paging = body.get("paging")
            link = paging.get("next") if isinstance(paging, dict) else None
            if not link:
                return rows
            if pages >= MAX_PAGES:
                raise MetaBadPayload(f"more than {MAX_PAGES} pages for one range")
            next_url, next_params = self._next_page(link)
            body = await self._get(next_url, next_params)
            pages += 1

    async def account(self, account_id: str) -> AdAccount:
        """The account's name, currency, time zone and status."""
        body = await self._get(self._url(f"act_{account_id}"),
                               {"fields": ",".join(ACCOUNT_FIELDS)})
        return parse_account(account_id, body)

    async def insights(self, account_id: str, since: date, until: date, *, level: str,
                       currency: str) -> List[SpendRow]:
        """One level's daily rows for `since..until`, every page of them."""
        if level not in INSIGHT_FIELDS:
            raise ValueError(f"unknown level {level!r}")
        params = {
            "level": level,
            "time_increment": "1",
            "time_range": json.dumps({"since": since.isoformat(), "until": until.isoformat()},
                                     separators=(",", ":")),
            "fields": ",".join(INSIGHT_FIELDS[level]),
            "limit": str(PAGE_LIMIT),
        }
        raw = await self._paged(self._url(f"act_{account_id}/insights"), params)
        return parse_insights(raw, level=level, since=since, until=until, currency=currency)

    async def daily_spend(self, account_id: str, since: date, until: date, *,
                          currency: str) -> List[SpendRow]:
        """Both levels for `since..until`. A range Meta finds too much is
        halved and each half asked again, down to one day."""
        try:
            totals = await self.insights(account_id, since, until, level="account",
                                         currency=currency)
            campaigns = await self.insights(account_id, since, until, level="campaign",
                                            currency=currency)
            return totals + campaigns
        except MetaTooMuchData as exc:
            if since >= until:
                raise
            middle = since + timedelta(days=(until - since).days // 2)
            logger.info("Meta: %s..%s was too much at once (%s); asking it in halves",
                        since, until, exc)
            first = await self.daily_spend(account_id, since, middle, currency=currency)
            second = await self.daily_spend(account_id, middle + timedelta(days=1), until,
                                            currency=currency)
            return first + second
