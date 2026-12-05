"""A Graph API and an NBU that answer from scripts, over `httpx.MockTransport`.

Nothing leaves the process: `FakeMeta` answers graph.facebook.com the way
Meta's Insights edge documents it (the account's facts, daily rows at
`level=account` and `level=campaign`, cursor pages with `paging.next`, and
the error envelope `{"error": {"message", "type", "code", "error_subcode",
"fbtrace_id"}}`), and `FakeNbu` answers bank.gov.ua the way the NBU's
`statdirectory/exchange` answered when it was measured on 2026-12-02: a list
of one object, `[]` for a day not published, every request remembered.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qsl, urlencode

import httpx

# Shaped like a Meta system user token, so the redaction is tested against
# the shape it must catch as well as the exact value.
TOKEN = "EAAtesttokenvalue1234567890abcdef"
APP_SECRET = "app-secret-for-tests"
# `printf '%s' TOKEN | openssl dgst -sha256 -hmac APP_SECRET`: OpenSSL's
# HMAC, not this repository's, keyed by the secret over the token.
PROOF = "e75aac585fb1e0db7ef76207197663621b65f19876930fbab2914ad109109f7e"
ACCOUNT = "1234567890"
VERSION = "v27.0"


def meta_error(code: int, subcode: Optional[int] = None, *, status: int = 400,
               message: str = "refused", headers: Optional[Dict[str, str]] = None) -> httpx.Response:
    error: Dict[str, Any] = {"message": message, "type": "OAuthException", "code": code,
                             "fbtrace_id": "AbCdEf123"}
    if subcode is not None:
        error["error_subcode"] = subcode
    return httpx.Response(status, json={"error": error}, headers=headers or {})


def buc_usage(*, pct: float = 10, regain_min: float = 0) -> Dict[str, str]:
    """An `X-Business-Use-Case-Usage` header as Meta's rate-limiting page shows it."""
    return {"x-business-use-case-usage": json.dumps({ACCOUNT: [{
        "type": "ads_insights", "call_count": pct, "total_cputime": 1, "total_time": 1,
        "estimated_time_to_regain_access": regain_min, "ads_api_access_tier": "standard_access"}]})}


@dataclass
class FakeMeta:
    """Answers `act_<ACCOUNT>` and its insights from `totals` and `campaigns`.

    `totals[day]` is the account's own row for a day, `campaigns[(id, day)]`
    a campaign's; a missing key is a day or campaign with no delivery, which
    Meta leaves out. `queued` answers are served first, one a request.
    `too_much_over` answers 100/1487534 for any range longer than that many
    days. `page_size` cuts the rows into pages whose `paging.next` carries a
    token, as Meta's do when the token is a query parameter."""
    currency: str = "USD"
    timezone: str = "Europe/Kyiv"
    name: str = "KoreanStory"
    totals: Dict[date, Tuple[str, int, int]] = field(default_factory=dict)
    campaigns: Dict[Tuple[str, date], Tuple[str, str, int, int]] = field(default_factory=dict)
    queued: List[httpx.Response] = field(default_factory=list)
    too_much_over: Optional[int] = None
    page_size: int = 500
    headers: Dict[str, str] = field(default_factory=dict)
    requests: List[httpx.Request] = field(default_factory=list)
    on_request: Optional[Callable[[httpx.Request], None]] = None

    def ranges(self, level: str) -> List[Tuple[date, date]]:
        """Every insights range asked at `level`, first page only."""
        out = []
        for request in self.requests:
            params = dict(request.url.params)
            if request.url.path.endswith("/insights") and params.get("level") == level \
                    and "after" not in params:
                window = json.loads(params["time_range"])
                out.append((date.fromisoformat(window["since"]), date.fromisoformat(window["until"])))
        return out

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.on_request is not None:
            self.on_request(request)
        if request.url.host != "graph.facebook.com":
            raise AssertionError(f"FakeMeta asked for {request.url.host}")
        if self.queued:
            return self.queued.pop(0)
        path = request.url.path
        if path == f"/{VERSION}/act_{ACCOUNT}":
            return httpx.Response(200, headers=self.headers, json={
                "name": self.name, "currency": self.currency,
                "timezone_name": self.timezone, "account_status": 1, "id": f"act_{ACCOUNT}"})
        if path == f"/{VERSION}/act_{ACCOUNT}/insights":
            return self._insights(request)
        return meta_error(100, 33, message=(
            "Unsupported get request. Object with ID 'act_x' does not exist, cannot be loaded "
            "due to missing permissions, or does not support this operation"))

    def _insights(self, request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        window = json.loads(params["time_range"])
        since, until = date.fromisoformat(window["since"]), date.fromisoformat(window["until"])
        if self.too_much_over is not None and (until - since).days + 1 > self.too_much_over:
            return meta_error(100, 1487534, message="Please reduce the amount of data")
        level = params["level"]
        rows: List[Dict[str, Any]] = []
        if level == "account":
            for day, (spend, impressions, clicks) in sorted(self.totals.items()):
                if since <= day <= until:
                    rows.append({"account_id": ACCOUNT, "account_currency": self.currency,
                                 "spend": spend, "impressions": str(impressions),
                                 "clicks": str(clicks), "date_start": day.isoformat(),
                                 "date_stop": day.isoformat()})
        else:
            for (cid, day), (name, spend, impressions, clicks) in sorted(self.campaigns.items()):
                if since <= day <= until:
                    rows.append({"campaign_id": cid, "campaign_name": name,
                                 "account_currency": self.currency, "spend": spend,
                                 "impressions": str(impressions), "clicks": str(clicks),
                                 "date_start": day.isoformat(), "date_stop": day.isoformat()})
        offset = int(params.get("after", "0"))
        page = rows[offset:offset + self.page_size]
        body: Dict[str, Any] = {"data": page, "paging": {"cursors": {
            "before": str(offset), "after": str(offset + len(page))}}}
        if offset + self.page_size < len(rows):
            nxt = dict(params)
            nxt["after"] = str(offset + self.page_size)
            # Meta writes the token into `next` when it came as a parameter;
            # the client must never send it back.
            nxt["access_token"] = TOKEN
            body["paging"]["next"] = (f"https://graph.facebook.com/{VERSION}/act_{ACCOUNT}/insights?"
                                      + urlencode(nxt))
        return httpx.Response(200, json=body, headers=self.headers)


@dataclass
class FakeNbu:
    """Answers bank.gov.ua's `statdirectory/exchange` from `rates`
    (`{(currency, day): rate}`); a day it lacks is `[]`."""
    rates: Dict[Tuple[str, date], Decimal] = field(default_factory=dict)
    requests: List[httpx.Request] = field(default_factory=list)
    queued: List[httpx.Response] = field(default_factory=list)

    def asked(self) -> List[Tuple[str, str]]:
        return [(dict(r.url.params)["valcode"], dict(r.url.params)["date"]) for r in self.requests]

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.queued:
            return self.queued.pop(0)
        params = dict(parse_qsl(request.url.query.decode(), keep_blank_values=True))
        currency = params["valcode"]
        day = date(int(params["date"][:4]), int(params["date"][4:6]), int(params["date"][6:]))
        rate = self.rates.get((currency, day))
        if rate is None:
            return httpx.Response(200, text="[\n]", headers={"content-type": "application/json"})
        body = [{"r030": 840, "txt": "Долар США", "rate": float(rate), "cc": currency,
                 "exchangedate": day.strftime("%d.%m.%Y"), "special": None}]
        return httpx.Response(200, text=json.dumps(body, ensure_ascii=False),
                              headers={"content-type": "application/json"})


def transport(meta: Optional[FakeMeta] = None, nbu: Optional[FakeNbu] = None) -> httpx.MockTransport:
    """One transport for both hosts; any other host is a failed test."""
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "graph.facebook.com" and meta is not None:
            return meta(request)
        if request.url.host == "bank.gov.ua" and nbu is not None:
            return nbu(request)
        raise AssertionError(f"a request to {request.url.host} nobody expected")
    return httpx.MockTransport(handler)


class Sleeps:
    """An injected `sleep` that records and returns at once."""

    def __init__(self) -> None:
        self.calls: List[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)
