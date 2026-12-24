"""К5: the Rust worker asks KeyCRM what Python asks, and ends the same way.

Both clients run against one fake KeyCRM over real connections
(`tests/helpers/fake_keycrm.py`): `core.keycrm` here, `ks_worker::keycrm` in
the worker's binary through `ks-worker keycrm-ask`. Each runs a case on a
fresh one, and what is compared is everything it did: the requests in their
order (inside a batch of five or ten, which come in any, as a set), their
headers, the elements by value, `total`, how the question ended, and the
pauses, which nobody waits for: both clocks are the case's own.

The rule both are held to is that a part of a listing is never a whole one.
Where Python breaks it the two differ: at the answers it takes for a listing's
end ("Where the two differ" below has each), and where fewer rows came than
KeyCRM counted, which it only counts itself and is told here as `short`.

Skips without the binary; CI's k5 job and `rust/harness/k5.sh` run it.
"""
from __future__ import annotations

import asyncio
import datetime
import gzip
import json
import os
import random
import socket
import ssl
import subprocess
import threading
from collections import Counter
from dataclasses import replace
from itertools import groupby
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional
from unittest.mock import patch

import pytest

from core import keycrm, keycrm_meter, resilience
from core.exceptions import (KeyCRMAPIError, KeyCRMConnectionError, KeyCRMDataError,
                             KeyCRMTruncated)
from core.observability import correlation_context
from core.resilience import CircuitBreaker, CircuitOpenError
from tests.helpers.fake_keycrm import Answer, FakeKeyCRM
from tests.rust_load_contract import PATH

WORKER_BIN = os.getenv("KS_RUST_WORKER_BIN")
pytestmark = pytest.mark.skipif(
    not WORKER_BIN, reason="needs the Rust worker (KS_RUST_WORKER_BIN): CI's k5 job runs it")

QUESTIONS = json.loads(PATH.read_text(encoding="utf-8"))["questions"]
KEY = "invented-key-that-is-printed-nowhere"
WINDOW = {"start": "2026-01-10 00:00:00", "end": "2026-02-05 12:00:00"}
Script = Callable[[FakeKeyCRM], None]


def ask(question: str, **more: Any) -> Dict[str, Any]:
    return {"question": question, **more}


# ─── The two clients ─────────────────────────────────────────────────────────

class Meter(keycrm_meter.KeyCRMMeter):
    """Python's own count of what a listing came short by, and its `total`s."""

    def __init__(self) -> None:
        super().__init__()
        self.gates, self.totals, self.missing = 0, [], 0

    def sent(self) -> None:
        self.gates += 1

    def listing(self, endpoint: str) -> Any:
        listing = super().listing(endpoint)
        read = listing.page

        def page(answer: Any) -> None:
            self.totals.append(answer.get("total"))
            read(answer)
        listing.page = page
        return listing

    def compared(self, endpoint: str, missing: int) -> None:
        self.missing = max(missing, 0)


def _failure(error: BaseException) -> Dict[str, Any]:
    if isinstance(error, KeyCRMTruncated):
        return {"end": "truncated"}
    if "a page of the listing failed" in str(error):
        # `fetch_all` calls it a connection error whatever it was.
        assert error.__cause__ is not None
        error = error.__cause__
    for kind, end, detail in (
            (CircuitOpenError, "breaker", None), (KeyCRMConnectionError, "connection", "retry_after"),
            (KeyCRMAPIError, "api", "status_code"), (KeyCRMDataError, "data", None)):
        if isinstance(error, kind):
            value = getattr(error, detail) if detail else None
            # Seconds, which Python has as 5 or as 5.0.
            return {"end": end, "detail": float(value) if end == "connection" and value is not None else value}
    return {"end": type(error).__name__}


async def _python_end(client: keycrm.KeyCRMClient, meter: Meter, asked: Dict[str, Any]) -> Dict[str, Any]:
    question = QUESTIONS[asked["question"]]
    params = {key: value.format(**asked.get("values", {})) for key, value in question["params"]}
    try:
        if "ids" in asked:
            found, errors = [], []
            await client.fetch_buyers_by_ids(asked["ids"], errors_out=errors, raw_out=found)
            return {"end": "records", "found": found, "failed": list(map(_failure, errors))}
        if "id" in asked:
            return {"end": "record", "found": [await client.get_order(asked["id"], **params)]}
        size, cap, together = (question[key] for key in ("page_size", "max_pages", "at_once"))
        if together > 1:
            found = await client.fetch_all(question["endpoint"], params, size, cap, together)
        else:
            found = [row async for batch in client.paginate(question["endpoint"], params, size, cap)
                     for row in batch]
        end = {"end": "whole", "found": found, "totals": meter.totals}
        # Python ends such a listing all the same, and only counts it.
        return {**end, "end": "short", "missing": meter.missing} if meter.missing else end
    except Exception as error:  # noqa: BLE001 — which one it is, is the question
        return _failure(error)


async def _python(crm: FakeKeyCRM, asked: List[Dict[str, Any]], bounds: Dict[str, float]) -> List[Dict[str, Any]]:
    now, waits, ends = [0.0], [], []

    async def sleep(seconds: float) -> None:
        now[0] += seconds
        waits.append(seconds)

    with (patch.object(resilience, "time", SimpleNamespace(time=lambda: now[0])),
          patch.object(resilience, "asyncio", SimpleNamespace(Lock=asyncio.Lock, sleep=sleep)),
          patch.object(random, "random", lambda: 0.5),
          patch.object(keycrm, "KEYCRM_BASE_URL", crm.url), patch.object(keycrm, "KEYCRM_API_KEY", KEY),
          patch.object(keycrm, "_circuit_breaker", CircuitBreaker(config=keycrm.CIRCUIT_BREAKER_CONFIG))):
        timeout = bounds.get("silence_s", keycrm.REQUEST_TIMEOUT)
        for one in asked:
            now[0] += one.get("after_s", 0)
            # A client for each, as in the worker: the breaker is the process's.
            with patch.object(keycrm_meter, "METER", Meter()) as meter:
                async with keycrm.KeyCRMClient(timeout=timeout) as client:
                    end = await _python_end(client, meter, one)
            ends.append({**end, "waits": sorted(waits), "gates": meter.gates})
            waits.clear()
    return ends


def worker(file: Dict[str, Any], tmp_path: Any, **env: str) -> subprocess.CompletedProcess:
    """`ks-worker keycrm-ask`, with nothing in its environment but `env`."""
    path = tmp_path / "questions.json"
    path.write_text(json.dumps(file))
    done = subprocess.run([WORKER_BIN, "keycrm-ask", "--questions", str(path)],
                          env=env, capture_output=True, text=True, timeout=60)
    # Of every run in this file: neither the answers nor the log has the key.
    assert KEY not in done.stdout + done.stderr
    return done


def _rust(crm: FakeKeyCRM, asked: List[Dict[str, Any]], bounds: Dict[str, float], tmp_path: Any,
          **env: str) -> List[Dict[str, Any]]:
    done = worker({"ask": asked, **bounds}, tmp_path,
                  KEYCRM_BASE_URL=crm.url, KEYCRM_API_KEY=KEY, **env)
    assert done.returncode == 0, done.stderr
    ends = json.loads(done.stdout)
    for end in ends:
        texts = [text for page in end.pop("found", []) for text in page]
        # An element is KeyCRM's own text, to the byte.
        assert all(any(text in body for body in crm.served) for text in texts)
        if end["end"] in ("whole", "short", "record", "records"):
            end["found"] = [json.loads(text) for text in texts]
        end["waits"] = sorted(end["waits"])
    return ends


# ─── What they did, and holding one to the other ─────────────────────────────

def _batches(targets: List[str], asked: List[Dict[str, Any]]) -> List[Any]:
    """The targets in their order, those of one batch sorted."""
    ids = list(dict.fromkeys(n for one in asked for n in one.get("ids", ())))

    def batch(target: str) -> tuple:
        endpoint = target.partition("?")[0].removeprefix("/v1/")
        name, _, last = endpoint.rpartition("/")
        if last.isdigit():
            return name, ids.index(int(last)) // 10 if name == "buyer" else last
        page = int(target.rpartition("page=")[2])
        at_once = max(q["at_once"] for q in QUESTIONS.values() if q["endpoint"] == endpoint)
        return endpoint, 0 if page == 1 else 1 + (page - 2) // at_once
    return [(key, sorted(group)) for key, group in groupby(targets, batch)]


def run(client: str, asked: List[Dict[str, Any]], script: Optional[Script], bounds: Dict[str, float],
        tmp_path: Any) -> Dict[str, Any]:
    with FakeKeyCRM() as crm:
        if script:
            script(crm)
        ends = (asyncio.run(_python(crm, asked, bounds)) if client == "python"
                else _rust(crm, asked, bounds, tmp_path))
    assert crm.most <= max(QUESTIONS[one["question"]]["at_once"] for one in asked)
    said = {tuple(heard.get(name) for name in ("authorization", "accept", "content-type"))
            for heard in crm.heard}
    return {"ends": ends, "asked": _batches(crm.asked, asked), "said": said, "most": crm.most,
            "requests": len(crm.asked), "heard": crm.heard[-1] if crm.heard else {},
            "connections": crm.connections}


def both(asked: List[Dict[str, Any]], tmp_path: Any, script: Optional[Script] = None,
         **bounds: float) -> List[Dict[str, Any]]:
    """Runs both clients, holds Rust to Python, and says how it ended."""
    python, rust = (run(client, asked, script, bounds, tmp_path) for client in ("python", "rust"))
    ends = [dict(end) for end in rust["ends"]]
    for end in rust["ends"]:
        # What Rust says and Python does not: the words, the page, who was
        # absent, and which id failed.
        for more in ("error", "page", "absent"):
            end.pop(more, None)
        for _, failure in end.get("failed", ()):
            failure.pop("error")
        if "failed" in end:
            end["failed"] = [failure for _, failure in end["failed"]]
    # By JSON, where 1 is not 1.0 and not true.
    for part in ("ends", "asked"):
        told = [json.dumps(did[part], indent=1, sort_keys=True) for did in (rust, python)]
        assert told[0] == told[1]
    assert rust["said"] == python["said"] and len(rust["said"]) <= 1
    # The gate is passed once for every request, a repeated one too.
    assert rust["requests"] in (0, sum(end["gates"] for end in ends))
    return ends


# ─── Every question ──────────────────────────────────────────────────────────

@pytest.mark.parametrize("asked, rows, requests", [
    (ask("users"), 7, 1),
    (ask("products"), 120, 3),
    (ask("categories"), 100, 3),  # whole pages only: the third is empty
    (ask("expense_types"), 0, 1),
    (ask("offers"), 330, 11),  # seven pages, and four past the end
    (ask("stocks"), 330, 11),
    (ask("orders_created", values=WINDOW), 107, 3),
    (ask("orders_updated", values=WINDOW), 105, 3),
    (ask("order", id=9007), 1, 1),
    (ask("buyer", ids=[*range(1, 24), 3, 3, 999, 24, 25]), 25, 26),
], ids=lambda value: value["question"] if isinstance(value, dict) else None)
def test_every_question_of_the_load(asked, rows, requests, tmp_path):
    [end] = both([asked], tmp_path)
    assert end["end"] in ("whole", "record", "records")
    assert (len(end["found"]), end["gates"]) == (rows, requests)
    assert end.get("absent", []) == ([999] if "ids" in asked else [])


def test_the_order_window_goes_by_the_day_of_entry(tmp_path):
    """Half the fake's use: an order dated outside the window and entered in
    it comes, the other way round it does not."""
    [end] = both([ask("orders_created", values=WINDOW)], tmp_path)
    days = [(row["created_at"][:10], row["ordered_at"][:10]) for row in end["found"]]
    assert min(entered for entered, _ in days) >= "2026-01-10"
    assert min(dated for _, dated in days) < "2026-01-10"


def test_these_headers_differ_and_a_connection_is_shared(tmp_path):
    with correlation_context():  # as the sync job has it
        python = run("python", [ask("products")], None, {}, tmp_path)
    rust = run("rust", [ask("products")], None, {}, tmp_path)
    assert (python["connections"], rust["connections"]) == (1, 1)
    differ = {name for name in {**python["heard"], **rust["heard"]}
              if python["heard"].get(name) != rust["heard"].get(name)}
    # hyper says no `connection`: over HTTP/1.1 keeping it is the rule.
    assert differ == {"user-agent", "accept-encoding", "connection", "x-request-id", "host"}
    assert "x-request-id" not in rust["heard"]
    assert (python["heard"]["accept-encoding"], rust["heard"]["accept-encoding"]) == ("gzip, deflate", "gzip")
    assert rust["heard"]["user-agent"].startswith("ks-worker/")


@pytest.mark.parametrize("client", ["python", "rust"])
@pytest.mark.parametrize("asked, endings, at_once", [
    (ask("offers"), [f"page={page}" for page in range(2, 12)], 5),
    (ask("buyer", ids=list(range(1, 21))), [f"/buyer/{n}" for n in range(1, 21)], 10),
])
def test_a_batch_is_in_the_air_together(client, asked, endings, at_once, tmp_path):
    def script(crm: FakeKeyCRM) -> None:
        # Nobody of a batch is answered before the last of it has asked.
        everybody = threading.Barrier(at_once, timeout=20)
        for ending in endings:
            crm.on(ending, lambda answer: (everybody.wait(), answer)[1])
    done = run(client, [asked], script, {}, tmp_path)
    assert done["most"] == at_once
    assert done["ends"][0]["end"] in ("whole", "records")


# ─── Every failure, everywhere ───────────────────────────────────────────────

PLACES = {
    "the first page": (ask("users"), "page=1"),
    "a page of one by one": (ask("products"), "page=2"),
    "a page of five": (ask("offers"), "page=4"),
    "a page past the end": (ask("offers"), "page=9"),
    "an order": (ask("order", id=9007), "/order/9007?include=products.offer%2Cmanager%2Cbuyer%2Cexpenses"),
    "a buyer of ten": (ask("buyer", ids=list(range(1, 16))), "/buyer/13"),
}


def _spoiled(answer: Answer) -> Answer:
    middle = len(answer.body) // 2
    return replace(answer, body=answer.body[:middle] + b"\xff" * 9 + answer.body[middle + 9:])


PASSING = {
    "429 and a pause": lambda answer: Answer(status=429, headers={"Retry-After": "7"}),
    "429 and an hour": lambda answer: Answer(status=429, headers={"Retry-After": "3600"}),
    "429 and nothing": lambda answer: Answer(b"slow down", 429),
    "429 and no pause": lambda answer: Answer(status=429, headers={"Retry-After": "0"}),
    "500": lambda answer: replace(answer, status=500),
    "503 and HTML": lambda answer: Answer(b"<html>down</html>", 503),
    "cut short": lambda answer: replace(answer, sent=-9),
    "cut in the headers": lambda answer: replace(answer, sent=20),
    "closed unanswered": lambda answer: replace(answer, sent=0),
    "chunks cut short": lambda answer: replace(answer, chunked=True, sent=-9),
    # All of the text is there, and nothing that says so.
    "chunks without the last": lambda answer: replace(answer, chunked=True, sent=-5),
    "spoiled gzip": _spoiled,
}
SILENT = {
    "silence": lambda answer: replace(answer, sent=0, hangs=True),
    "silence in the middle": lambda answer: replace(answer, sent=-9, hangs=True),
}
FINAL = {
    "400": lambda answer: Answer(b"{}", 400),
    "401": lambda answer: Answer(f"Bearer {KEY}?".encode(), 401),
    "404": lambda answer: Answer(b'{"message":"Not found"}', 404),
    "422": lambda answer: Answer("я".encode() * 600, 422),
    "a page of HTML": lambda answer: Answer(b"<html>maintenance</html>"),
    "a redirect": lambda answer: Answer(b"<html>moved</html>", 302, {"Location": "/v1/users"}),
    "gzip cut whole": lambda answer: replace(answer, body=answer.body[:-30]),
}


@pytest.mark.parametrize("failure", [*PASSING, *FINAL])
@pytest.mark.parametrize("place", PLACES)
def test_a_failure_that_stays_ends_the_same_way(place, failure, tmp_path):
    asked, ending = PLACES[place]
    [end] = both([asked], tmp_path, lambda crm: crm.on(ending, (PASSING | FINAL)[failure], times=3))
    if place == "a page past the end":
        assert end["end"] == "whole"
    elif "ids" in asked:
        assert len(end["found"]) == 14
        assert (end["absent"], len(end["failed"])) == (([13], 0) if failure == "404" else ([], 1))
    else:
        assert end["end"] in ("connection", "api", "data")


@pytest.mark.parametrize("times", [1, 2])
@pytest.mark.parametrize("failure", PASSING)
def test_a_failure_that_passes_costs_its_pauses(failure, times, tmp_path):
    [end] = both([ask("products")], tmp_path, lambda crm: crm.on("page=2", PASSING[failure], times))
    assert (end["end"], len(end["found"]), len(end["waits"])) == ("whole", 120, times)


@pytest.mark.parametrize("times", [1, 3])
@pytest.mark.parametrize("failure", SILENT)
@pytest.mark.parametrize("asked, ending", [PLACES["a page of one by one"], PLACES["a page of five"]])
def test_silence_is_a_failure_that_asks_for_five_seconds(asked, ending, failure, times, tmp_path):
    [end] = both([asked], tmp_path, lambda crm: crm.on(ending, SILENT[failure], times), silence_s=0.5)
    assert end["end"] == ("whole" if times == 1 else "connection")
    assert end["waits"] == [5.0] * min(times, 2)


@pytest.mark.parametrize("scheme, queue, waiting", [("http", 1, 2), ("https", 9, 0)],
                         ids=["no connection", "no handshake"])
def test_silence_before_there_is_a_connection(scheme, queue, waiting, tmp_path):
    """Nobody takes a connection here: past a full queue the kernel does not
    answer, and in the queue a TLS handshake waits for ever."""
    with socket.create_server(("127.0.0.1", 0), backlog=queue) as server:
        address = server.getsockname()
        queued = [socket.create_connection(address) for _ in range(waiting)]

        def script(crm: FakeKeyCRM) -> None:
            crm.url = f"{scheme}://127.0.0.1:{address[1]}/v1"
        [end] = both([ask("users")], tmp_path, script, silence_s=0.3)
        assert len(queued) == waiting
    assert (end["end"], end["detail"], end["waits"]) == ("connection", 5.0, [5.0, 5.0])


@pytest.mark.parametrize("client", ["python", "rust"])
def test_a_server_that_closes_after_every_answer_costs_no_page(client, tmp_path):
    """Without a word, as any does to a connection it finds idle. Whether a
    client learns of it before its next request or by it is a race, so the
    pauses are not compared."""
    done = run(client, [ask("products")], lambda crm: crm.on(
        "", lambda answer: replace(answer, sent=1 << 20), times=9), {}, tmp_path)
    assert (done["ends"][0]["end"], len(done["ends"][0]["found"])) == ("whole", 120)
    assert done["connections"] >= 3


def test_nobody_listens(tmp_path):
    def script(crm: FakeKeyCRM) -> None:
        crm.url = "http://127.0.0.1:9/v1"
    ends = both([ask("users")] * 6, tmp_path, script)
    assert [end["end"] for end in ends] == ["connection"] * 5 + ["breaker"]


@pytest.mark.parametrize("change", [
    lambda answer: replace(answer, chunked=True),
    lambda answer: replace(answer, body=answer.body[:-8]),
], ids=["in chunks", "gzip without its trailer"])
def test_these_answers_are_whole_to_both(change, tmp_path):
    [end] = both([ask("products")], tmp_path, lambda crm: crm.on("page=2", change))
    assert (end["end"], len(end["found"]), end["waits"]) == ("whole", 120, [])


# ─── A listing that changes while it is read ─────────────────────────────────

def _rows(crm: FakeKeyCRM, endpoint: str, n: int) -> None:
    crm.lists[endpoint] = [{"id": i, "created_at": "2026-01-15 00:00:00"} for i in range(1, n + 1)]


@pytest.mark.parametrize("asked, endpoint, rows, requests", [
    (ask("orders_created", values=WINDOW), "order", 5001, 100),
    (ask("offers"), "offers", 2501, 50),
])
def test_a_listing_longer_than_the_last_page_is_cut_and_says_so(asked, endpoint, rows, requests, tmp_path):
    [end] = both([asked], tmp_path, lambda crm: _rows(crm, endpoint, rows))
    assert (end["end"], end["gates"]) == ("truncated", requests)


UPDATED = ask("orders_updated", values=WINDOW)  # 105 orders on three pages


def _after_the_first_page(change: Callable[[List[Any]], Any]) -> Script:
    def script(crm: FakeKeyCRM) -> None:
        crm.on("page=1", lambda answer: (change(crm.lists["order"]), answer)[1])
    return script


def test_the_total_may_change_between_pages(tmp_path):
    new = {"id": 1, "updated_at": "2026-01-15 00:00:00"}
    [end] = both([UPDATED], tmp_path, _after_the_first_page(lambda orders: orders.append(new)))
    assert (end["end"], end["totals"], len(end["found"])) == ("whole", [105, 106, 106], 106)


def test_an_order_that_moves_to_a_page_already_read_leaves_the_listing_short(tmp_path):
    """Python counts one missing and hands the rest over as the whole."""
    [end] = both([UPDATED], tmp_path,
                 _after_the_first_page(lambda orders: orders.insert(0, orders.pop(100))))
    assert (end["end"], end["missing"], end["totals"]) == ("short", 1, [105, 105, 105])
    seen = Counter(order["id"] for order in end["found"])
    assert (len(end["found"]), max(seen.values())) == (105, 2) and 9101 not in seen


@pytest.mark.parametrize("another", [False, True], ids=["one leaves", "one leaves and another comes"])
def test_an_order_that_leaves_pushes_one_past_us(another, tmp_path):
    """Changed while it is read, it is out of a window that has ended, and one
    order moves up onto the page already read. The total falls by one, which
    is all right with Python's meter and not here. If another order comes
    meanwhile the total stands still, and no count can show the gap. The
    minute sync's window ends ahead of the clock: there it stays inside."""
    def change(orders: List[Any]) -> None:
        orders[60].update(updated_at="2026-03-01 00:00:00")
        orders.extend([{"id": 1, "updated_at": "2026-01-15 00:00:00"}] * another)
    [whole] = both([UPDATED], tmp_path)
    python, rust = (run(client, [UPDATED], _after_the_first_page(change), {}, tmp_path)["ends"][0]
                    for client in ("python", "rust"))
    assert (python["end"], python["found"]) == ("whole", rust["found"])
    assert (rust["end"], rust["totals"]) == (("whole", [105] * 3) if another else ("short", [105, 104, 104]))
    assert rust.get("missing") == (None if another else 1)
    missed = [order["id"] for order in whole["found"] if order not in rust["found"]]
    assert missed == [whole["found"][50]["id"]]


@pytest.mark.parametrize("left, got", [(0, 50), (30, 80)])
@pytest.mark.parametrize("asked, ending", [PLACES["a page of one by one"], (ask("offers"), "page=2")])
def test_a_short_page_in_the_middle_is_not_the_end(asked, ending, left, got, tmp_path):
    def script(crm: FakeKeyCRM) -> None:
        total = 120 if asked["question"] == "products" else 330
        rows = crm.lists[asked["question"]][50:50 + left]
        crm.on(ending, lambda answer: Answer(json.dumps({"total": total, "data": rows}).encode()))
    [end] = both([asked], tmp_path, script)
    assert (end["end"], len(end["found"])) == ("short", got)


# ─── The breaker, by its clock ───────────────────────────────────────────────

DOWN, WELL = PASSING["503 and HTML"], lambda answer: answer
FIVE = [ask("users")] * 5


def _in_turn(*answers: tuple[int, Callable[[Answer], Answer]]) -> Script:
    def script(crm: FakeKeyCRM) -> None:
        for times, change in answers:
            crm.on("page=1", change, times)
    return script


@pytest.mark.parametrize("asked, script, ended", [
    ([*FIVE, ask("users"), ask("users", after_s=59.5), ask("users", after_s=0.5), ask("users")],
     _in_turn((15, DOWN)), "connection*5 breaker*2 whole*2"),
    ([*FIVE, ask("users", after_s=60), ask("users", after_s=59), ask("users", after_s=1)],
     _in_turn((18, DOWN)), "connection*6 breaker whole"),
    ([*FIVE, ask("users", after_s=60), ask("users"), ask("users"), ask("users", after_s=60)],
     _in_turn((15, DOWN), (2, FINAL["404"])), "connection*5 api*2 breaker whole"),
    ([*FIVE, ask("users", after_s=60), ask("users"), ask("users"), ask("users", after_s=60)],
     _in_turn((15, DOWN), (2, FINAL["a page of HTML"])), "connection*5 data*2 breaker whole"),
    # A refusal says nothing of KeyCRM's health, an answer all is well.
    ([ask("users")] * 7, _in_turn((12, DOWN), (1, FINAL["404"]), (3, DOWN)), "connection*4 api connection breaker"),
    ([ask("users")] * 10, _in_turn((12, DOWN), (1, WELL), (15, DOWN)), "connection*4 whole connection*5"),
    # Half-open lets two of ten through at once.
    ([*FIVE, ask("buyer", ids=list(range(1, 11)), after_s=60), ask("offers")],
     _in_turn((15, DOWN)), "connection*5 records whole"),
], ids=["opens for a minute", "a failed trial", "trials refused", "trials without JSON", "a 404 between",
        "an answer between", "ten at half-open"])
def test_the_breaker(asked, script, ended, tmp_path):
    ends = [end["end"] for end in both(asked, tmp_path, script)]
    runs = [(kind, len(list(same))) for kind, same in groupby(ends)]
    assert " ".join(kind if n == 1 else f"{kind}*{n}" for kind, n in runs) == ended


# ─── Where the two differ ────────────────────────────────────────────────────

def _body(text: str | bytes, status: int = 200) -> Callable[[Answer], Answer]:
    return lambda answer: Answer(text if isinstance(text, bytes) else text.encode(), status)


ROW = '{"total": 1, "data": [{"id": 1, "n": %s}]}'
SILENCE_IN_PYTHON = {
    # Python takes what stands here for the listing's end...
    "an empty body": (_body(""), "whole", "data"),
    "a 204": (_body("", 204), "whole", "data"),
    "a redirect without a body": (_body("", 302), "whole", "data"),
    "no data": (_body('{"status": "success"}'), "whole", "data"),
    "data is null": (_body('{"data": null, "total": 9}'), "whole", "data"),
    "data is an object": (_body('{"data": {"id": 1}}'), "whole", "data"),
    # ...dies of this one...
    "a list alone": (_body('[{"id": 1}]'), "AttributeError", "data"),
    # ...and reads as JSON what is not.
    "NaN": (_body(ROW % "NaN"), "whole", "data"),
    "a byte order mark": (_body(b"\xef\xbb\xbf" + (ROW % 1).encode()), "whole", "data"),
}


@pytest.mark.parametrize("asked, ending", [
    (ask("products"), "page=1"), (ask("products"), "page=2"), (ask("offers"), "page=3")])
@pytest.mark.parametrize("what", SILENCE_IN_PYTHON)
def test_where_python_ends_in_silence(what, asked, ending, tmp_path):
    change, in_python, in_rust = SILENCE_IN_PYTHON[what]
    python, rust = (run(client, [asked], lambda crm: crm.on(ending, change), {}, tmp_path)["ends"][0]
                    for client in ("python", "rust"))
    # Short by Python's count, where the pages before had a total.
    assert python["end"] in ((in_python, "short") if in_python == "whole" else (in_python,))
    assert (rust["end"], rust["page"]) == (in_rust, int(ending[-1])), rust["error"]


@pytest.mark.parametrize("asked, ending, rows", [(ask("products"), "page=2", 120), (ask("offers"), "page=3", 330)])
@pytest.mark.parametrize("page", [
    '{"total": 0, "data": []}', '{"data": []}', '{"data": [{"id": 0}]}', '{"total": %s, "data": [{"n": 1}]}'],
    ids=["nothing is there", "bare and empty", "no total", "a row without an id"])
def test_an_odd_page_in_the_middle_does_not_hide_the_rest(page, asked, ending, rows, tmp_path):
    """Python's meter goes by the smallest `total`, and by none where one page
    has none or one row has no id. The other pages have said how many there
    are."""
    page = page.replace("%s", str(rows))
    python, rust = (run(client, [asked], lambda crm: crm.on(ending, _body(page)), {}, tmp_path)["ends"][0]
                    for client in ("python", "rust"))
    assert (python["end"], python["found"]) == ("whole", rust["found"])
    assert (rust["end"], rust["missing"]) == ("short", rows - len(rust["found"])) and len(rust["found"]) < rows


def test_an_empty_answer_says_nothing_of_keycrms_health(tmp_path):
    """Python calls it a success, and its five failures in a row begin again."""
    asked, script = [ask("users")] * 7, _in_turn((12, DOWN), (1, _body("")), (3, DOWN))
    python, rust = ([end["end"] for end in run(client, asked, script, {}, tmp_path)["ends"]]
                    for client in ("python", "rust"))
    assert python == ["connection"] * 4 + ["whole", "connection", "whole"]
    assert rust == ["connection"] * 4 + ["data", "connection", "breaker"]


@pytest.mark.parametrize("what", ["an empty body", "a list alone", "no data"])
def test_what_is_no_record_is_not_handed_over_as_one(what, tmp_path):
    change = SILENCE_IN_PYTHON[what][0]

    def script(crm: FakeKeyCRM) -> None:
        crm.on("expenses", change)
        crm.on("/buyer/2", change)
    asked = [ask("order", id=9001), ask("buyer", ids=[1, 2, 3])]
    python, rust = (run(client, asked, script, {}, tmp_path)["ends"] for client in ("python", "rust"))
    assert (python[0]["end"], len(python[1]["found"]), python[1]["failed"]) == ("record", 3, [])
    assert (rust[0]["end"], len(rust[1]["found"])) == ("data", 2)
    assert [(n, failure["end"]) for n, failure in rust[1]["failed"]] == [(2, "data")]


@pytest.mark.parametrize("ending, change, bounds, ended", [
    # Python waits as long as something comes, and reads as much as there is.
    ("page=2", lambda answer: replace(answer, drip=0.1), {"silence_s": 0.5, "attempt_s": 0.6}, "connection"),
    # The first page: were its own bound not kept, the second would meet the other.
    ("page=1", WELL, {"body": 1500}, "data"),
    ("page=1", lambda answer: replace(answer, headers={}, body=gzip.decompress(answer.body)),
     {"body": 1500}, "data"),
], ids=["too slow", "too large unpacked", "too large as sent"])
def test_the_two_bounds_python_lacks(ending, change, bounds, ended, tmp_path):
    python, rust = (run(client, [ask("products")], lambda crm: crm.on(ending, change, 3), bounds,
                        tmp_path)["ends"][0] for client in ("python", "rust"))
    assert (python["end"], len(python["found"])) == ("whole", 120)
    assert (rust["end"], rust["page"]) == (ended, int(ending[-1]))


# ─── The address, the certificate and the key ────────────────────────────────

@pytest.fixture(scope="module")
def certificate(tmp_path_factory):
    """A server for `localhost` and the CA that vouches for it, made now."""
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    folder = tmp_path_factory.mktemp("tls")
    pem = serialization.Encoding.PEM

    def issued(name: str, ca: Optional[tuple]) -> tuple:
        key = ec.generate_private_key(ec.SECP256R1())
        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
        now, day = datetime.datetime.now(datetime.timezone.utc), datetime.timedelta(days=1)
        signs = (ca[1] if ca else key)
        made = (x509.CertificateBuilder().subject_name(subject)
                .issuer_name(ca[0].subject if ca else subject).public_key(key.public_key())
                .serial_number(x509.random_serial_number())
                .not_valid_before(now - day).not_valid_after(now + day)
                .add_extension(x509.BasicConstraints(ca=ca is None, path_length=None), critical=True)
                .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
                .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(signs.public_key()),
                               critical=False))
        if ca is None:
            made = made.add_extension(x509.KeyUsage(
                digital_signature=True, key_cert_sign=True, crl_sign=True, content_commitment=False,
                key_encipherment=False, data_encipherment=False, key_agreement=False,
                encipher_only=False, decipher_only=False), critical=True)
        else:
            made = made.add_extension(x509.SubjectAlternativeName([x509.DNSName(name)]), critical=False)
        return made.sign(signs, hashes.SHA256()), key

    ours, other = issued("Invented CA", None), issued("Another CA", None)
    served = issued("localhost", ours)
    (folder / "server.pem").write_bytes(served[0].public_bytes(pem) + served[1].private_bytes(
        pem, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    for name, ca in (("ours", ours), ("other", other)):
        (folder / f"{name}.pem").write_bytes(ca[0].public_bytes(pem))
    return folder


@pytest.mark.parametrize("roots, host, ended", [
    ("ours", "localhost", "whole"),
    ("ours", "127.0.0.1", "connection"),  # not a name in the certificate
    ("other", "localhost", "connection"),
])
def test_the_certificate_is_checked_against_ssl_cert_file(certificate, roots, host, ended, monkeypatch, tmp_path):
    monkeypatch.setenv("SSL_CERT_FILE", str(certificate / f"{roots}.pem"))
    for client in ("python", "rust"):
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(certificate / "server.pem")
        with FakeKeyCRM(tls, host) as crm:
            asked = [ask("products")]
            [end] = (asyncio.run(_python(crm, asked, {})) if client == "python" else
                     _rust(crm, asked, {}, tmp_path, SSL_CERT_FILE=os.environ["SSL_CERT_FILE"]))
        assert (end["end"], len(crm.asked)) == (ended, 3 if ended == "whole" else 0), client


@pytest.mark.parametrize("env, says", [
    ({"KEYCRM_BASE_URL": "http://127.0.0.1:9/v1"}, "KEYCRM_API_KEY is required"),
    ({"KEYCRM_BASE_URL": "http://127.0.0.1:9/v1", "KEYCRM_API_KEY": f"{KEY}\n"}, "KEYCRM_API_KEY fits no header"),
    # Nothing here sends a request anywhere but to this machine.
    ({"KEYCRM_API_KEY": KEY}, "not a KeyCRM on this machine"),
    ({"KEYCRM_API_KEY": KEY, "KEYCRM_BASE_URL": ""}, "not a KeyCRM on this machine"),
    ({"KEYCRM_API_KEY": KEY, "KEYCRM_BASE_URL": "http://keycrm.test/v1"}, "not a KeyCRM on this machine"),
    ({"KEYCRM_API_KEY": KEY, "KEYCRM_BASE_URL": "http://127.0.0.1@keycrm.test/v1"}, "not a KeyCRM on this machine"),
    ({"KEYCRM_API_KEY": KEY, "KEYCRM_BASE_URL": "ftp://localhost/v1"}, "KEYCRM_BASE_URL is not an http"),
    ({"KEYCRM_API_KEY": KEY, "KEYCRM_BASE_URL": "https://localhost/v1", "SSL_CERT_FILE": "/no/such"},
     "the CA roots of /no/such are not read"),
])
def test_a_client_that_cannot_ask_says_why(env, says, tmp_path):
    done = worker({"ask": [ask("users")]}, tmp_path, **env)
    assert (done.returncode, done.stdout) == (2, "") and says in done.stderr


def test_the_key_is_in_no_output(tmp_path):
    """`worker` looks for it after every run of this file. Here KeyCRM echoes
    it in a refusal and the log has a line of every kind."""
    def script(crm: FakeKeyCRM) -> None:
        crm.on("page=1", FINAL["401"])
        crm.on("page=1", _body(f"Bearer {KEY}", 500), 15)
    with FakeKeyCRM() as crm:
        script(crm)
        done = worker({"ask": [ask("users")] * 8}, tmp_path, KEYCRM_BASE_URL=crm.url, KEYCRM_API_KEY=KEY)
    refused, *failed = json.loads(done.stdout)
    assert "Bearer <key>?" in refused["error"]
    assert [end["end"] for end in failed] == ["connection"] * 5 + ["breaker"] * 2
    assert "KeyCRM did not answer: HTTP 500" in done.stderr and "breaker opens" in done.stderr
    assert {heard["authorization"] for heard in crm.heard} == {f"Bearer {KEY}"}
