"""The robot's session with KeyCRM's web cabinet (`core/keycrm_cabinet.py`),
over a fake cabinet (`httpx.MockTransport`). Every value is invented.

Each test names the mutation it kills.
"""
from __future__ import annotations

import ast
import asyncio
import json
import pathlib
from typing import Any, Dict, List

import httpx
import pytest

from core import keycrm_cabinet as kc

USER, PASSWORD = "robot@example.test", "pw-123456789"


class Fake:
    """A cabinet: logins hand out numbered tokens; `expire` makes the next
    authorised GET answer 401 once; `refresh_ok` decides the refresh."""

    def __init__(self, *, login_status: int = 200, refresh_ok: bool = True,
                 pages: Dict[int, List[int]] = None, shape: str = "meta"):
        self.calls: List[tuple] = []
        self.login_status = login_status
        self.refresh_ok = refresh_ok
        self.tokens = 0
        self.expire = False
        self.pages = pages or {1: [1, 2], 2: [3]}
        self.shape = shape

    def handler(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        self.calls.append((request.method, request.url.path, request.headers.get("authorization"), body))
        if request.url.path == "/auth/login":
            if self.login_status != 200:
                return httpx.Response(self.login_status, json={"message": f"no user {USER}"})
            self.tokens += 1
            return httpx.Response(200, json={"access_token": f"a{self.tokens}", "refresh_token": f"r{self.tokens}"})
        if request.url.path == "/auth/refresh":
            if not self.refresh_ok:
                return httpx.Response(401)
            self.tokens += 1
            return httpx.Response(200, json={"access_token": f"a{self.tokens}", "refresh_token": f"r{self.tokens}"})
        if request.url.path == "/auth/logout":
            return httpx.Response(200, json={})
        if self.expire:
            self.expire = False
            return httpx.Response(401)
        page = int(request.url.params.get("page", 1))
        rows = [{"id": i} for i in self.pages.get(page, [])]
        last = max(self.pages)
        total = sum(len(ids) for ids in self.pages.values())
        if self.shape == "meta":
            return httpx.Response(200, json={"data": rows, "meta": {"pagination": {
                "total": total, "count": len(rows), "current_page": page, "total_pages": last}}})
        return httpx.Response(200, json={"data": rows, "current_page": page, "last_page": last,
                                         "total": total})


async def _noop(_s: float) -> None:
    return None


def _session(fake: Fake, **kw: Any) -> kc.CabinetSession:
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handler))
    return kc.CabinetSession(username=USER, password=PASSWORD, url="https://cab.test",
                             http=http, sleep=kw.pop("sleep", _noop), **kw)


def _run(coro):
    return asyncio.run(coro)


def test_it_logs_in_sends_the_token_and_logs_out():
    """Kills: the token not sent, or a session left open in KeyCRM."""
    fake = Fake()

    async def go():
        async with _session(fake) as s:
            return await s.get("/finance/payments")
    answer = _run(go())
    assert answer["data"] == [{"id": 1}, {"id": 2}]
    assert fake.calls[0][:2] == ("POST", "/auth/login") and fake.calls[0][3] == {"username": USER, "password": PASSWORD}
    assert fake.calls[1][2] == "Bearer a1" and fake.calls[-1][:2] == ("POST", "/auth/logout")


def test_a_401_is_answered_by_a_refresh_then_the_request_again():
    fake = Fake()

    async def go():
        async with _session(fake) as s:
            fake.expire = True
            return await s.get("/stocks/movements")
    _run(go())
    paths = [c[1] for c in fake.calls]
    assert paths == ["/auth/login", "/stocks/movements", "/auth/refresh", "/stocks/movements", "/auth/logout"]
    assert fake.calls[3][2] == "Bearer a2"


def test_a_refused_refresh_falls_back_to_a_fresh_login():
    fake = Fake(refresh_ok=False)

    async def go():
        async with _session(fake) as s:
            fake.expire = True
            return await s.get("/suppliers")
    _run(go())
    assert [c[1] for c in fake.calls][:5] == ["/auth/login", "/suppliers", "/auth/refresh", "/auth/login", "/suppliers"]


def test_a_refused_login_names_neither_the_user_nor_the_password():
    """KeyCRM's answer can echo the username. Kills: the body quoted, or a
    secret in the message."""
    fake = Fake(login_status=422)

    async def go():
        async with _session(fake):
            pass
    with pytest.raises(kc.CabinetAuthError) as caught:
        _run(go())
    assert "HTTP 422" in str(caught.value)
    assert USER not in str(caught.value) and PASSWORD not in str(caught.value)


def test_a_login_without_a_token_is_an_auth_error_that_suspects_2fa():
    def handler(request):
        return httpx.Response(200, json={"two_factor": True})
    s = kc.CabinetSession(username=USER, password=PASSWORD, url="https://cab.test",
                          http=httpx.AsyncClient(transport=httpx.MockTransport(handler)), sleep=_noop)
    with pytest.raises(kc.CabinetAuthError, match="two-factor"):
        _run(s.login())


@pytest.mark.parametrize("shape", ["meta", "laravel"])
def test_pages_follow_either_pagination_to_the_last_page(shape):
    """The journal pages by `meta.pagination`, the stock history Laravel's
    way. Kills: a reader of one shape only, or a loop past the last page."""
    fake = Fake(pages={1: [1, 2], 2: [3, 4], 3: [5]}, shape=shape)

    async def go():
        async with _session(fake) as s:
            return [page async for page in s.pages("/finance/payments", per_page=2)]
    pages = _run(go())
    assert [row["id"] for page in pages for row in page.rows] == [1, 2, 3, 4, 5]
    assert [page.final for page in pages] == [False, False, True]
    assert {page.total for page in pages} == {5} and pages[-1].last == 3
    asked = [c for c in fake.calls if c[1] == "/finance/payments"]
    assert len(asked) == 3


def test_a_list_cut_by_max_pages_ends_on_a_page_that_is_not_final():
    """The journal prunes only a list read to its end. Kills: the last page
    read taken for the list's last."""
    fake = Fake(pages={1: [1, 2], 2: [3, 4], 3: [5]})

    async def go():
        async with _session(fake) as s:
            return [page async for page in s.pages("/finance/payments", per_page=2, max_pages=2)]
    pages = _run(go())
    assert len(pages) == 2 and not pages[-1].final


def test_an_empty_list_yields_no_page():
    fake = Fake(pages={1: []})

    async def go():
        async with _session(fake) as s:
            return [page async for page in s.pages("/finance/payments")]
    assert _run(go()) == []


def test_requests_are_paced_and_the_first_waits_for_nothing():
    fake = Fake()
    waits: List[float] = []

    async def sleep(s: float) -> None:
        waits.append(s)

    async def go():
        async with _session(fake, sleep=sleep) as s:
            await s.get("/finance/bills")
    _run(go())
    assert waits == [kc.PAUSE_S, kc.PAUSE_S] and kc.PAUSE_S >= 3


def test_a_list_without_data_is_refused_by_shape():
    with pytest.raises(kc.CabinetError, match="without a `data` list"):
        kc.pagination({"items": []})


def test_counts_that_are_not_counts_read_as_unknown():
    """Kills: a `true` or a negative total taken for a count."""
    page = kc.pagination({"data": [], "meta": {"pagination": {
        "total": True, "current_page": -1, "total_pages": "3"}}})
    assert (page.total, page.current, page.last) == (None, None, None)


def test_redact_hides_every_secret_longest_first():
    assert kc.redact("u=ab, p=abc", ["ab", "abc", None]) == "u=***, p=***"


def test_it_is_configured_only_with_both_variables(monkeypatch):
    monkeypatch.setenv(kc.USERNAME_ENV, USER)
    monkeypatch.delenv(kc.PASSWORD_ENV, raising=False)
    assert kc.configured() is False
    monkeypatch.setenv(kc.PASSWORD_ENV, PASSWORD)
    assert kc.configured() is True


# ─── It only reads ───────────────────────────────────────────────────────────
#
# The robot's login is a KeyCRM user's, and what that user may do in KeyCRM is
# KeyCRM's business: what keeps the robot to reading is this code. Read off
# the source, so a write added anywhere on the way to the wire fails here.

_TREES = ("core", "web", "bot", "scripts", "deploy")
_ROOT = pathlib.Path(kc.__file__).resolve().parents[1]
_HTTP_VERBS = {"request", "send", "stream", "get", "post", "put", "patch", "delete", "head",
               "options"}


def _session_tree() -> ast.Module:
    return ast.parse(pathlib.Path(kc.__file__).read_text(encoding="utf-8"))


def _imported(tree: ast.Module) -> set:
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module)
            names.update(f"{node.module}.{alias.name}" for alias in node.names)
    return names


def test_the_session_sends_gets_and_the_login_s_three_calls_and_nothing_else():
    """Kills: a POST, a PUT or a DELETE added to the session, or a method
    chosen at run time."""
    sends = []
    for node in ast.walk(_session_tree()):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "_send" and len(node.args) >= 2):
            method, path = node.args[0], node.args[1]
            sends.append((method.value if isinstance(method, ast.Constant) else None,
                          path.value if isinstance(path, ast.Constant) else "<a variable>"))
    assert sends and all(method is not None for method, _ in sends)
    assert {(m, p) for m, p in sends if m != "GET"} == {
        ("POST", "/auth/login"), ("POST", "/auth/refresh"), ("POST", "/auth/logout")}
    assert {m for m, _ in sends} == {"GET", "POST"}


def test_only_the_session_s_send_reaches_the_wire():
    """The walk above reads `_send`'s callers. Kills: a request made round
    it, straight on the client."""
    reaching = set()
    for function in ast.walk(_session_tree()):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for node in ast.walk(function):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr in _HTTP_VERBS
                    and isinstance(node.func.value, ast.Attribute)
                    and node.func.value.attr == "_http"):
                reaching.add(function.name)
    assert reaching == {"_send"}


def test_its_users_read_through_its_public_reads_and_bring_no_client():
    """The jobs use `get` and `pages`. Kills: a job reaching into `_send` or
    `_http`, or posting with a client of its own. A new user is to be read
    for the same, and added here."""
    users = []
    for tree_name in _TREES:
        for path in sorted((_ROOT / tree_name).rglob("*.py")):
            if path.name == "keycrm_cabinet.py":
                continue
            text = path.read_text(encoding="utf-8")
            if "keycrm_cabinet" not in text:
                continue
            tree = ast.parse(text)
            imported = _imported(tree)
            if not any(name.endswith("keycrm_cabinet") for name in imported):
                continue  # named in a comment only
            where = path.relative_to(_ROOT).as_posix()
            users.append(where)
            touched = {node.attr for node in ast.walk(tree)
                       if isinstance(node, ast.Attribute)} & {"_send", "_http"}
            assert not touched, f"{where} reaches into the session: {sorted(touched)}"
            assert not any(name.split(".")[0] in ("httpx", "requests", "aiohttp", "urllib")
                           for name in imported), f"{where} brings an HTTP client"
    assert users == ["core/finance_journal.py", "core/goods_movements.py"]
