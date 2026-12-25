"""How many requests this process sends KeyCRM, and what KeyCRM answers.

KeyCRM's own pages name two limits, 20 and 60 requests a minute, and nobody
knew how many we send, how often we are refused, or whether a listing brings
as many rows as it says it has. `METER` counts that in memory, fed by
`core.keycrm.KeyCRMClient`, which also holds a request back on it
(`MAX_REQUESTS_60S`); `/api/health` publishes it as `keycrm`. Nothing alerts
on it.

WHAT IT DOES NOT COUNT. This process alone, from `since`: a restart begins
again. `/api/health` is web's, so the bot's own requests are not in it, nor
those of `ks-tg-bot`, another project on the same key. KeyCRM counts them all.
The cabinet robot (`core/keycrm_cabinet.py`) asks another API.

WHAT IT MAY SAY. The endpoint is public, so no request count by endpoint (one
request a buyer: the number of new customers), no order count and no `total`.

WHAT IT HOLDS. One count per second of the last hour and one row per minute of
the last day, whatever the traffic; the ids of a listing until it ends, at
most its page cap (100 pages of 50).
"""
from __future__ import annotations

import functools
import re
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Deque, Dict, List, Mapping, Optional, Set

from core.observability import get_logger

logger = get_logger(__name__)

MINUTE_S = 60
HOUR_S = 60 * MINUTE_S
DAY_MINUTES = 24 * 60


def _never_raises(feed: Callable[..., None]) -> Callable[..., None]:
    """A meter that breaks costs a figure, never the request it counts."""
    @functools.wraps(feed)
    def guarded(*args: Any, **kwargs: Any) -> None:
        try:
            feed(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001
            logger.debug("KeyCRM meter: %s failed: %s", feed.__name__, type(exc).__name__)
    return guarded


def _leading_number(header: Optional[str]) -> Optional[int]:
    """`60` out of `60` or `60, 60;w=60`; None for anything else."""
    found = re.match(r"\s*(\d{1,9})\b", header or "")
    return int(found.group(1)) if found else None


@dataclass
class _Minute:
    """One minute of the last day: the largest windows that ended in it."""

    at: int
    max_60s: int = 0
    max_1h: int = 0
    refused: int = 0


class Listing:
    """One listing while it is paged: KeyCRM's `total` against the distinct
    ids collected. Compared only if every page gave a `total` and every row
    an id.

    One that KeyCRM changes meanwhile mostly gives two totals, and any count
    from one to the other passes: a row that left can hide one we skipped.
    """

    def __init__(self, meter: "KeyCRMMeter", endpoint: str) -> None:
        self._meter = meter
        self._endpoint = endpoint
        self._ids: Set[Any] = set()
        self._totals: Set[int] = set()
        self._readable = True

    @_never_raises
    def page(self, answer: Mapping[str, Any]) -> None:
        # Unreadable until this page is read to its end, whatever stops it.
        readable, self._readable = self._readable, False
        total = answer.get("total")
        ids = [row.get("id") for row in answer.get("data") or ()]
        if type(total) is not int or None in ids:
            return
        self._totals.add(total)
        self._ids.update(ids)
        self._readable = readable

    @_never_raises
    def ended(self) -> None:
        """The listing came to its own end: one that failed, was cut at the
        page cap or was left half-read is never compared."""
        if not self._readable or not self._totals:
            return
        got, low, high = len(self._ids), min(self._totals), max(self._totals)
        # Below zero: more rows than KeyCRM said it has.
        self._meter.compared(self._endpoint, low - got if got < low else min(high - got, 0))


class KeyCRMMeter:
    """The figures. The clock only goes forward: a wall clock put right would
    empty a window or fill one."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._since = datetime.now(timezone.utc)
        # `[second, requests]`, oldest first, and their sum.
        self._seconds: Deque[List[int]] = deque(maxlen=HOUR_S)
        self._hour_sum = 0
        self._minutes: Deque[_Minute] = deque(maxlen=DAY_MINUTES)
        self._limit: Optional[int] = None
        self._remaining: Optional[int] = None
        self._compared = 0
        self._differed = 0
        self._last_difference: Optional[Dict[str, Any]] = None

    @_never_raises
    def sent(self) -> None:
        """A request is about to leave: every attempt, retries included."""
        now = self._now()
        if self._seconds and self._seconds[-1][0] == now:
            self._seconds[-1][1] += 1
        else:
            self._seconds.append([now, 1])
        self._hour_sum += 1
        minute = self._minute(now)
        minute.max_60s = max(minute.max_60s, self._last_60s(now))
        minute.max_1h = max(minute.max_1h, self._hour_sum)

    def sent_60s(self) -> int:
        """Requests sent in the last 60 seconds. A meter that breaks says none,
        so it holds nobody back."""
        try:
            return self._last_60s(self._now())
        except Exception:  # noqa: BLE001
            return 0

    @_never_raises
    def answered(self, status: int, headers: Mapping[str, str]) -> None:
        """KeyCRM answered. `headers` are httpx's, which match in any case."""
        if status == 429:
            self._minute(self._now()).refused += 1
        limit = _leading_number(headers.get("X-RateLimit-Limit"))
        remaining = _leading_number(headers.get("X-RateLimit-Remaining"))
        if limit is not None or remaining is not None:
            self._limit, self._remaining = limit, remaining

    def listing(self, endpoint: str) -> Listing:
        return Listing(self, endpoint)

    def compared(self, endpoint: str, missing: int) -> None:
        self._compared += 1
        if missing:
            self._differed += 1
            self._last_difference = {
                "endpoint": endpoint, "missing": missing,
                "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}

    def published(self) -> Dict[str, Any]:
        """The `keycrm` block of `/api/health`."""
        now = self._now()
        return {
            "since": self._since.isoformat(timespec="seconds"),
            "requests_60s": self._last_60s(now),
            "requests_1h": self._hour_sum,
            "max_60s_24h": max((m.max_60s for m in self._minutes), default=0),
            "max_1h_24h": max((m.max_1h for m in self._minutes), default=0),
            "refused_429_24h": sum(m.refused for m in self._minutes),
            "rate_limit": self._limit,
            "rate_limit_remaining": self._remaining,
            "listings": {"compared": self._compared, "differed": self._differed,
                         "last_difference": self._last_difference},
        }

    def _now(self) -> int:
        """The second it is, with everything past its window dropped."""
        now = int(self._clock())
        while self._seconds and self._seconds[0][0] <= now - HOUR_S:
            self._hour_sum -= self._seconds.popleft()[1]
        while self._minutes and self._minutes[0].at <= now // MINUTE_S - DAY_MINUTES:
            self._minutes.popleft()
        return now

    def _last_60s(self, now: int) -> int:
        count = 0
        for second, requests in reversed(self._seconds):
            if second <= now - MINUTE_S:
                break
            count += requests
        return count

    def _minute(self, now: int) -> _Minute:
        at = now // MINUTE_S
        if not self._minutes or self._minutes[-1].at != at:
            self._minutes.append(_Minute(at))
        return self._minutes[-1]


# This process's, made when it starts.
METER = KeyCRMMeter()
