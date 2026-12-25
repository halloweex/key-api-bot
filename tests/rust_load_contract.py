"""The contract `ks_worker::keycrm` (rust/crates/ks-worker/src/keycrm.rs) is
held to: what the load asks KeyCRM, and how the client asks it.

К5 moves the load from KeyCRM to the Rust worker, which must ask what Python
asks. `rust/contract/load.json` carries:

* `questions`: every listing and every single record the load reads. The
  endpoint, its parameters in their order, the page size, the page after which
  the client stops asking, and how many requests are in the air at once. A
  listing's first page always goes alone;
* `client`: the constants of `core/keycrm.py` and `core/resilience.py`;
* `target_cases` and `query_cases`: request targets and query strings, byte
  for byte as httpx writes them;
* `status_runs`: what the client makes of every status from 200 to 599;
* `retry_after_cases`: what it reads in a `Retry-After` header.

No question is written down here. The step of `core.sync_service` that asks it
runs, its store and its writes stubbed, over the real client and the real
httpx, and asks `Endless`, a KeyCRM whose listing never ends: what arrives
there is the question. `tests/unit/test_rust_load_contract.py` holds the file
to it, and `rust/crates/ks-worker` reads the file at build. Every value is
invented.

Regenerate (in the Python image CI uses, CPython 3.14):

    python tests/rust_load_contract.py
"""
from __future__ import annotations

import ast
import asyncio
import contextlib
import json
import logging
import pathlib
import sys
from typing import Any, Awaitable, Callable, Dict, Iterator, List, Optional, Tuple
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qsl, unquote_plus

import httpx

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "load.json"

BASE = "http://keycrm.test/v1"
# Under an hour, so a window whose listing never ends is not split in halves.
START, END = "2026-01-20 10:00:00", "2026-01-20 10:30:00"
IDS = list(range(1, 26))

Step = Callable[[Any, Any], Awaitable[Any]]


async def _order_windows(service: Any, client: Any) -> None:
    await service._fetch_orders_with_date_filter(client, START, END)


# The question, what its request target holds that no other of its step does,
# and the step that asks it.
STEPS: Dict[str, Tuple[str, Step]] = {
    "users": ("/users?", lambda service, client: service.sync_managers()),
    "products": ("/products?", lambda service, client:
                 service._catalogue_step_postgres(client, {})),
    "categories": ("/products/categories?", lambda service, client: service.full_sync(0)),
    "expense_types": ("/order/expense-type?", lambda service, client: service.full_sync(0)),
    "offers": ("/offers?", lambda service, client: service.sync_offers()),
    "stocks": ("/offers/stocks?", lambda service, client: service.sync_stocks()),
    "orders_created": ("filter[created_between]", _order_windows),
    "orders_updated": ("filter[updated_between]", _order_windows),
    "order": ("/order/", lambda service, client: service.repair_orders(IDS)),
    "buyer": ("/buyer/", lambda service, client: service.sync_missing_buyers()),
}

QUERIES: List[List[Tuple[str, str]]] = [
    [("filter[created_between]", "2026-01-20 10:00:00, 2026-01-21 12:05:00")],
    [("printable", "".join(map(chr, range(0x20, 0x7F))))],
    [("control", "\x01\t\n\r\x7f"), ("empty", "")],
    [("кирилиця", "Їжак, €"), ("emoji", "\U0001F338")],
    [("percent", "100% %41"), ("plus", "a+b c"), ("tilde~star*", "~*")],
    [("twice", "1"), ("twice", "2")],
]

RETRY_AFTER: List[Optional[str]] = [
    None, "", "0", "1", "7", "7.5", " 7 ", "59.9", "60", "61", "3600", "-1", "-0.0", "1e1", "1_0",
    "nan", "inf", "-inf", "soon", "7s", "7, 9", "0x10", "Wed, 21 Oct 2026 07:28:00 GMT",
]


class Endless(httpx.AsyncBaseTransport):
    """A KeyCRM with one listing that never ends, every page of it full, and
    nothing in any other. A record asked by id is there.

    `groups` holds the targets asked of that listing, those in the air
    together in one group: nothing is answered while more requests come."""

    def __init__(self, watched: str) -> None:
        self.watched = watched
        self.groups: List[List[str]] = []
        self._open: List[str] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        target = request.url.raw_path.decode("ascii")
        if self.watched not in unquote_plus(target):
            return httpx.Response(200, json={"data": []})
        group, held = self._open, 0
        group.append(target)
        while held != len(group):
            held = len(group)
            for _ in range(50):
                await asyncio.sleep(0)
        if group is self._open:
            self.groups.append(group)
            self._open = []
        last = target.partition("?")[0].rsplit("/", 1)[-1]
        if last.isdigit():
            return httpx.Response(200, json={"id": int(last)})
        page, size = (int(request.url.params[key]) for key in ("page", "limit"))
        return httpx.Response(200, json={
            "data": [{"id": page * 1000 + n} for n in range(size)], "total": 10 ** 6})


@contextlib.contextmanager
def _quiet() -> Iterator[None]:
    """No log, and no wait for the minute's room: what the client asks is the
    question here, not how fast."""
    from core import keycrm

    before = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        with patch.object(keycrm, "MAX_REQUESTS_60S", 10 ** 6):
            yield
    finally:
        logging.disable(before)


async def asked_by(step: Step, watched: str) -> List[List[str]]:
    """The targets `step` asks of a listing that never ends, by group."""
    from core import k2_executor, pg_orders_read, sync_service
    from core.exceptions import KeyCRMError
    from core.keycrm import KeyCRMClient

    keycrm = Endless(watched)
    client = KeyCRMClient(api_key="invented", base_url=BASE)
    client._client = httpx.AsyncClient(headers=client.headers, transport=keycrm)
    store = AsyncMock()
    store.get_last_sync_time.return_value = None
    store.get_missing_buyer_ids.return_value = IDS
    service = sync_service.SyncService(store)
    with (patch.object(sync_service, "get_async_client", AsyncMock(return_value=client)),
          patch.object(k2_executor, "waiting", AsyncMock(return_value=None)),
          patch.object(pg_orders_read, "postgres_now", AsyncMock(return_value=None)),
          patch.object(sync_service, "land_buyers", AsyncMock(return_value=0)),
          patch.object(service, "_upsert_orders_with_expenses", AsyncMock(return_value=(0, 0))),
          _quiet()):
        # A listing that never ends ends its step at the page cap.
        with contextlib.suppress(KeyCRMError):
            await step(service, client)
    await client.close()
    return keycrm.groups


def question_of(groups: List[List[str]]) -> Dict[str, Any]:
    """What the targets say, held to the only shape the port knows: the pages
    in order, `limit` and `page` last, the first page alone and then as many
    at once as there are."""
    together = max(map(len, groups))
    asked = [target.removeprefix("/v1/").partition("?") for group in groups for target in group]
    params = [parse_qsl(query, keep_blank_values=True) for _, _, query in asked]
    named = [[key, _name(value)] for key, value in params[0]]
    if asked[0][0].rsplit("/", 1)[-1] == str(IDS[0]):
        assert [path.rsplit("/", 1)[-1] for path, _, _ in asked] == list(map(str, IDS))
        assert len({query for _, _, query in asked}) == 1
        assert all(len(group) == together for group in groups[:-1])
        return {"endpoint": asked[0][0].rsplit("/", 1)[0] + "/{id}", "params": named,
                "at_once": together}
    (_, size), (_, _) = params[0][-2:]
    base = params[0][:-2]
    assert params == [[*base, ("limit", size), ("page", str(page))]
                      for page in range(1, len(asked) + 1)]
    assert len(groups[0]) == 1 and all(len(group) == together for group in groups[1:-1])
    return {"endpoint": asked[0][0], "params": named[:-2], "page_size": int(size),
            "max_pages": len(asked), "at_once": together}


def _name(value: str) -> str:
    return value.replace(START, "{start}").replace(END, "{end}")


async def _answer(status: int = 200, headers: Optional[Dict[str, str]] = None,
                  raises: Optional[Exception] = None) -> Any:
    """What one attempt of the client ends with: the answer, or the error."""
    from core.keycrm import KeyCRMClient

    def respond(request: httpx.Request) -> httpx.Response:
        if raises is not None:
            raise raises
        return httpx.Response(status, headers=headers, json={"data": []})

    client = KeyCRMClient(api_key="invented", base_url=BASE)
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    try:
        with _quiet():
            return await client._do_request("GET", "users")
    except Exception as error:  # noqa: BLE001 — which one it is, is the question
        return error
    finally:
        await client.close()


async def _status_runs() -> List[List[Any]]:
    """`[first, last, what]` over every status from 200 to 599."""
    from core.exceptions import KeyCRMAPIError, KeyCRMConnectionError

    runs: List[List[Any]] = []
    for status in range(200, 600):
        answer = await _answer(status)
        what = {dict: "answer", KeyCRMAPIError: "api", KeyCRMConnectionError: "connection"}[type(answer)]
        if runs and runs[-1][2] == what:
            runs[-1][1] = status
        else:
            runs.append([status, status, what])
    return runs


async def _retry_after_cases() -> List[List[Any]]:
    return [[text, (await _answer(429, None if text is None else {"Retry-After": text})).retry_after]
            for text in RETRY_AFTER]


def _env_defaults() -> Dict[str, Tuple[str, str]]:
    """`NAME = os.getenv(variable, default)` at the top of `core/keycrm.py`,
    from its text: a test run may have either variable set."""
    from core import keycrm

    found = {}
    for node in ast.parse(pathlib.Path(keycrm.__file__).read_text(encoding="utf-8")).body:
        if (isinstance(node, ast.Assign) and isinstance(node.value, ast.Call)
                and ast.unparse(node.value.func) == "os.getenv"):
            variable, default = map(ast.literal_eval, node.value.args)
            found[ast.unparse(node.targets[0])] = (variable, default)
    return found


async def _client() -> Dict[str, Any]:
    from core import keycrm

    client = keycrm.KeyCRMClient(api_key="invented", base_url=BASE)
    with patch.object(keycrm.httpx, "AsyncClient") as made:
        await client.connect()
    limits = made.call_args.kwargs["limits"]
    retry, breaker = keycrm.RETRY_CONFIG, keycrm.CIRCUIT_BREAKER_CONFIG
    base_env, base_url = _env_defaults()["KEYCRM_BASE_URL"]
    timed_out = await _answer(raises=httpx.ReadTimeout("silence"))
    refused = await _answer(raises=httpx.ConnectError("refused"))
    assert refused.retry_after is None
    return {
        "base_url": base_url, "base_url_env": base_env,
        "key_env": _env_defaults()["KEYCRM_API_KEY"][0],
        "timeout_s": made.call_args.kwargs["timeout"],
        "idle_connections": limits.max_keepalive_connections,
        "idle_s": limits.keepalive_expiry,
        "attempts": retry.max_attempts, "base_delay_s": retry.base_delay,
        "max_delay_s": retry.max_delay, "delay_factor": retry.exponential_base,
        "jitter": retry.jitter,
        "retry_after_max_s": keycrm.MAX_RETRY_AFTER_SECONDS,
        "retry_after_default_s": (await _answer(429)).retry_after,
        "retry_after_timeout_s": timed_out.retry_after,
        "breaker_failures": breaker.failure_threshold,
        "breaker_recovery_s": breaker.recovery_timeout,
        "breaker_trials": breaker.half_open_requests,
    }


async def _contract() -> Dict[str, Any]:
    questions, targets = {}, []
    for name, (watched, step) in STEPS.items():
        groups = await asked_by(step, watched)
        question = questions[name] = question_of(groups)
        flat = [target.removeprefix("/v1/") for group in groups for target in group]
        values = {key: value for key, value in (("start", START), ("end", END))
                  if any("{%s}" % key in text for _, text in question["params"])}
        for at in (1, 2, len(flat)):
            targets.append([name, values, at, flat[at - 1]])
    return {
        "about": "Generated by tests/rust_load_contract.py from core/sync_service.py, "
                 "core/keycrm.py and core/resilience.py; regenerate with "
                 "`python tests/rust_load_contract.py` (CPython 3.14). Do not edit.",
        "client": await _client(),
        "questions": questions,
        "status_runs": await _status_runs(),
        # [question, values, page or id, target]
        "target_cases": targets,
        # [[[key, value], ...], query string]
        "query_cases": [[pairs, httpx.Request("GET", BASE, params=httpx.QueryParams(pairs))
                         .url.query.decode("ascii")] for pairs in QUERIES],
        # [header, seconds]
        "retry_after_cases": await _retry_after_cases(),
    }


def render() -> str:
    """The contract as JSON, one question and one case a line."""
    contract = asyncio.run(_contract())
    lines = []
    for key, value in contract.items():
        if isinstance(value, dict):
            inner = [f"  {json.dumps(k)}: {json.dumps(v, ensure_ascii=False)}" for k, v in value.items()]
            lines.append(f" {json.dumps(key)}: {{\n" + ",\n".join(inner) + "\n }")
        elif isinstance(value, list):
            inner = [f"  {json.dumps(case, ensure_ascii=False)}" for case in value]
            lines.append(f" {json.dumps(key)}: [\n" + ",\n".join(inner) + "\n ]")
        else:
            lines.append(f" {json.dumps(key)}: {json.dumps(value, ensure_ascii=False)}")
    return "{\n" + ",\n".join(lines) + "\n}\n"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
