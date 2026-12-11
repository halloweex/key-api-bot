"""KeyCRM's web cabinet API, read through the robot's session.

KeyCRM's public API has no general expenses, no «Рух товарів» and no
suppliers' orders: KeyCRM's support confirmed it on 2026-12-08 and named the
feature requests (FR-2169, FR-2955, FR-3089), with no dates. The web cabinet
reads all of them from its own API, `https://<tenant>.api.keycrm.app`
(`GET /finance/payments`, `GET /stocks/movements`, `GET /suppliers/{id}/orders`
among 572 routes), with an employee's session. The owner chose, the same day,
to read them through a KeyCRM user's login kept on the server, the robot.
This module is that user's session, and it only reads, whatever the user's
rights in KeyCRM: it sends GET requests and the login's three calls, nothing
else (`tests/unit/test_keycrm_cabinet.py` walks it for that).

It is undocumented. KeyCRM can change it with any release of its cabinet, so
everything here fails loudly, by class, and nothing guesses: a shape it does
not know is an error naming what it got, not an empty answer. When KeyCRM
ships the public methods, the readers move to them and this module goes.

THE SESSION

- `POST /auth/login {username, password}` answers `access_token` and
  `refresh_token`, as the cabinet's own login form sends and reads them.
- Every request carries `Authorization: Bearer <access_token>`.
- A 401 is answered once by `POST /auth/refresh {token: <refresh_token>}`, as
  the cabinet's own interceptor does, then once by a fresh login. A third 401
  is `CabinetAuthError`.
- The session logs out when it closes (`POST /auth/logout`), so the robot's
  list of sessions in KeyCRM does not grow by one a run.
- `PAUSE_S` between requests, the first apart. KeyCRM states no limit for the
  cabinet; this is the pace of a person paging through a list.
- Every list stops at `PAGE_CAP` rows a page, whatever `per_page` asks
  (measured as the robot on 2026-12-08).

SECRETS

The username and the password come from `KEYCRM_ROBOT_USERNAME` and
`KEYCRM_ROBOT_PASSWORD`, which the owner writes into `.env` themselves. Neither
they nor any token ever reach a log line, an exception or a stamp: every text
that leaves this module passes `redact`, and KeyCRM's answers to a failed
login are never quoted, because they can echo the username.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
from dataclasses import dataclass
from typing import Any, AsyncIterator, Awaitable, Callable, Dict, List, Optional, Sequence

import httpx

USERNAME_ENV = "KEYCRM_ROBOT_USERNAME"
PASSWORD_ENV = "KEYCRM_ROBOT_PASSWORD"
URL_ENV = "KEYCRM_CABINET_URL"
#: The cabinet's API for this shop: the tenant's subdomain of api.keycrm.app,
#: as the cabinet's own files and KeyCRM's storage links name it.
DEFAULT_URL = "https://koreanstory.api.keycrm.app"
#: Seconds between requests, the first apart.
PAUSE_S = 3.0
#: The most rows a list page holds, whatever `per_page` asks.
PAGE_CAP = 50
TIMEOUT_S = 30.0
#: The longest Retry-After honoured, and how many 429s or 5xx one request rides out.
MAX_RETRY_AFTER_S = 60.0
RETRIES = 2

Sleep = Callable[[float], Awaitable[Any]]


class CabinetError(RuntimeError):
    """The cabinet answered something this module cannot use. The message is
    already redacted."""


class CabinetAuthError(CabinetError):
    """The robot could not log in, or stayed refused after a refresh and a
    fresh login: a changed password, a blocked user, two-factor login turned
    on for it, or rights taken away."""


class CabinetUnavailable(CabinetError):
    """The cabinet did not answer usefully: the network, a 5xx, or 429s past
    `RETRIES`."""


def configured() -> bool:
    return bool(os.getenv(USERNAME_ENV, "").strip()) and bool(os.getenv(PASSWORD_ENV, "").strip())


def base_url() -> str:
    return (os.getenv(URL_ENV, "").strip() or DEFAULT_URL).rstrip("/")


def redact(text: str, secrets: Sequence[Optional[str]]) -> str:
    """`text` with every secret replaced, the longest first so that one
    secret inside another cannot leave a piece behind."""
    out = text
    for secret in sorted({s for s in secrets if s}, key=len, reverse=True):
        out = out.replace(secret, "***")
    return out


def _retry_after(response: httpx.Response) -> float:
    try:
        return max(0.0, min(float(response.headers.get("Retry-After", "5")), MAX_RETRY_AFTER_S))
    except ValueError:
        return 5.0


@dataclass
class Page:
    """One page of a list answer: its rows, the page it says it is, its last
    page and the rows the whole list holds, each None where the answer does
    not say. `final` is set by `CabinetSession.pages` on the list's last page."""

    rows: List[Any]
    current: Optional[int]
    last: Optional[int]
    total: Optional[int]
    final: bool = False


def _count(value: Any) -> Optional[int]:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def pagination(answer: Any) -> Page:
    """A list answer as a `Page`, in either of the two shapes the cabinet
    uses: `meta.pagination` (`current_page`, `total_pages`, `total`), as the
    payments journal answers, or Laravel's own (`current_page`, `last_page`,
    `total` beside `data`), as the stock movements do. Rows that are not a
    list are a `CabinetError`."""
    if isinstance(answer, list):
        return Page(answer, None, None, None)
    if not isinstance(answer, dict) or not isinstance(answer.get("data"), list):
        raise CabinetError(f"a list answer without a `data` list: {type(answer).__name__} "
                           f"with {sorted(answer)[:10] if isinstance(answer, dict) else '-'}")
    meta = answer.get("meta")
    info = meta.get("pagination") if isinstance(meta, dict) else None
    source = info if isinstance(info, dict) else answer
    last = source.get("total_pages") if isinstance(info, dict) else source.get("last_page")
    return Page(answer["data"], _count(source.get("current_page")), _count(last),
                _count(source.get("total")))


class CabinetSession:
    """One logged-in session, as an async context manager: logs in on entry
    and out on exit. `http` and `sleep` are the tests' fakes."""

    def __init__(self, *, username: Optional[str] = None, password: Optional[str] = None,
                 url: Optional[str] = None, http: Optional[httpx.AsyncClient] = None,
                 pause: float = PAUSE_S, sleep: Sleep = asyncio.sleep):
        self.username = username if username is not None else os.getenv(USERNAME_ENV, "").strip()
        self.password = password if password is not None else os.getenv(PASSWORD_ENV, "").strip()
        self.url = (url or base_url()).rstrip("/")
        self._http = http
        self._own_http = http is None
        self.pause = pause
        self.sleep = sleep
        self.requests = 0
        self._access: Optional[str] = None
        self._refresh: Optional[str] = None

    # ── secrets ──────────────────────────────────────────────────────────

    def secrets(self) -> List[Optional[str]]:
        return [self.username, self.password, self._access, self._refresh]

    def _fail(self, cls: type, message: str) -> CabinetError:
        return cls(redact(message, self.secrets()))

    # ── the wire ─────────────────────────────────────────────────────────

    async def _send(self, method: str, path: str, *, params: Optional[Dict[str, Any]] = None,
                    body: Optional[Dict[str, Any]] = None, auth: bool = True) -> httpx.Response:
        """One request, paced, riding out 429s and 5xx up to `RETRIES`."""
        assert self._http is not None
        headers = {"Accept": "application/json"}
        if auth and self._access:
            headers["Authorization"] = "Bearer " + self._access
        for attempt in range(RETRIES + 1):
            if self.requests:
                await self.sleep(self.pause)
            self.requests += 1
            try:
                response = await self._http.request(method, self.url + path, params=params,
                                                    json=body, headers=headers, timeout=TIMEOUT_S)
            except httpx.HTTPError as exc:
                if attempt == RETRIES:
                    raise self._fail(CabinetUnavailable,
                                     f"{method} {path}: {type(exc).__name__}") from None
                continue
            if response.status_code == 429 or response.status_code >= 500:
                if attempt == RETRIES:
                    raise self._fail(CabinetUnavailable, f"{method} {path}: HTTP {response.status_code}")
                if response.status_code == 429:
                    await self.sleep(_retry_after(response))
                continue
            return response
        raise self._fail(CabinetUnavailable, f"{method} {path}: no answer")  # pragma: no cover

    @staticmethod
    def _json(response: httpx.Response) -> Any:
        try:
            return response.json()
        except ValueError:
            return None

    def _take_tokens(self, answer: Any, what: str) -> None:
        if not isinstance(answer, dict) or not isinstance(answer.get("access_token"), str) \
                or not answer["access_token"]:
            fields = sorted(answer)[:10] if isinstance(answer, dict) else type(answer).__name__
            raise self._fail(CabinetAuthError,
                             f"{what} answered without an access token (fields {fields}); "
                             "is two-factor login on for the robot?")
        self._access = answer["access_token"]
        refresh = answer.get("refresh_token")
        self._refresh = refresh if isinstance(refresh, str) and refresh else None

    async def login(self) -> None:
        if not self.username or not self.password:
            raise CabinetAuthError(f"{USERNAME_ENV} and {PASSWORD_ENV} must both be set")
        self._access = self._refresh = None
        response = await self._send("POST", "/auth/login", auth=False,
                                    body={"username": self.username, "password": self.password})
        if response.status_code != 200:
            # The body is never quoted: it can echo the username.
            raise self._fail(CabinetAuthError, f"login refused: HTTP {response.status_code}")
        self._take_tokens(self._json(response), "login")

    async def _refresh_tokens(self) -> bool:
        if not self._refresh:
            return False
        response = await self._send("POST", "/auth/refresh", auth=False,
                                    body={"token": self._refresh})
        if response.status_code != 200:
            return False
        try:
            self._take_tokens(self._json(response), "refresh")
        except CabinetAuthError:
            return False
        return True

    async def logout(self) -> None:
        """Best effort: a session that cannot log out expires on KeyCRM's
        side, and nothing here may fail a run over it."""
        if self._access is None:
            return
        with contextlib.suppress(CabinetError, httpx.HTTPError):
            await self._send("POST", "/auth/logout")
        self._access = self._refresh = None

    # ── reading ──────────────────────────────────────────────────────────

    async def get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Any:
        """A GET's JSON. A 401 is answered by a refresh, then by a fresh
        login; anything else that is not a 200 is a `CabinetError` naming the
        path and the status."""
        if self._access is None:
            await self.login()
        response = await self._send("GET", path, params=params)
        if response.status_code == 401:
            if not await self._refresh_tokens():
                await self.login()
            response = await self._send("GET", path, params=params)
            if response.status_code == 401:
                raise self._fail(CabinetAuthError, f"GET {path}: refused after a fresh login (HTTP 401)")
        if response.status_code == 403:
            raise self._fail(CabinetAuthError, f"GET {path}: HTTP 403, the robot's role lacks this right")
        if response.status_code != 200:
            raise self._fail(CabinetError, f"GET {path}: HTTP {response.status_code}")
        answer = self._json(response)
        if answer is None:
            raise self._fail(CabinetError, f"GET {path}: a 200 that is not JSON")
        return answer

    async def pages(self, path: str, params: Optional[Dict[str, Any]] = None, *,
                    per_page: int = PAGE_CAP, max_pages: int = 20,
                    first_page: int = 1) -> AsyncIterator[Page]:
        """A list's pages from `first_page`, at most `max_pages`, each as a
        `Page`, the last of the list marked `final`. Stops after that one, at
        the first empty page (yielded as nothing), or when `max_pages` is
        spent, its last page then not `final`."""
        page = first_page
        for _ in range(max_pages):
            answer = await self.get(path, {**(params or {}), "page": page, "per_page": per_page})
            out = pagination(answer)
            if not out.rows:
                return
            out.final = (out.last is not None and (out.current or page) >= out.last) or (
                out.last is None and len(out.rows) < min(per_page, PAGE_CAP))
            yield out
            if out.final:
                return
            page += 1

    # ── the context ──────────────────────────────────────────────────────

    async def __aenter__(self) -> "CabinetSession":
        if self._own_http:
            self._http = httpx.AsyncClient()
        try:
            await self.login()
        except BaseException:
            if self._own_http and self._http is not None:
                await self._http.aclose()
            raise
        return self

    async def __aexit__(self, *exc: Any) -> None:
        try:
            await self.logout()
        finally:
            if self._own_http and self._http is not None:
                await self._http.aclose()
                self._http = None
