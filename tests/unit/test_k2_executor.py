"""К2 step 4's hand-over, on a scripted connection: who writes a batch, and
what Python does when the worker does not answer (core/k2_executor.py)."""
from __future__ import annotations

import asyncio
import json
import re
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, patch

import pytest

from core import job_lease, k2_executor, k2_journal

ROOT = Path(__file__).resolve().parents[2]
LIVE_RS = ROOT / "rust" / "crates" / "ks-worker" / "src" / "k2_live.rs"

UNANSWERED: Dict[str, Any] = {"answered": False, "answer": None}


def _answered(answer: Dict[str, Any]) -> Dict[str, Any]:
    return {"answered": True, "answer": json.dumps(answer)}


class _Conn:
    """Answers each statement the module sends from a script; records them.

    `answer` is what the worker stamps: None never, a dict at the first read,
    or `after_take_back` only once Python has tried to take the batch back."""

    def __init__(self, switch: Optional[str], answer: Optional[Dict[str, Any]] = None, *,
                 take_back: Any = "UPDATE 1", append: Any = 7,
                 after_take_back: Optional[Dict[str, Any]] = None):
        self.switch = switch
        self.answer = answer
        self.take_back = take_back
        self.append = append
        self.after_take_back = after_take_back
        self.sent: List[str] = []

    @asynccontextmanager
    async def transaction(self):
        yield self

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.sent.append(sql)
        if sql == job_lease.READ_SWITCH_SQL:
            assert args == (k2_executor.switch_key("orders"),)
            return self.switch
        if sql == k2_executor._APPEND:
            if isinstance(self.append, Exception):
                raise self.append
            return self.append
        raise AssertionError(sql)

    async def fetch(self, sql: str, *args: Any) -> list:
        self.sent.append(sql)
        assert sql == k2_journal._KNOWN
        return []

    async def fetchrow(self, sql: str, *args: Any) -> Dict[str, Any]:
        self.sent.append(sql)
        assert sql == k2_executor._READ
        if self.after_take_back is not None and k2_executor._TAKE_BACK in self.sent:
            return _answered(self.after_take_back)
        return _answered(self.answer) if self.answer is not None else UNANSWERED

    async def executemany(self, sql: str, rows: list) -> None:
        self.sent.append(sql)

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append(sql)
        if sql == k2_executor._TAKE_BACK:
            if isinstance(self.take_back, Exception):
                raise self.take_back
            return self.take_back
        return "OK"


class _Pool:
    def __init__(self, conn: _Conn):
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    monkeypatch.setattr(k2_executor, "WAIT_S", 0.05)
    monkeypatch.setattr(k2_executor, "POLL_S", 0.005)
    monkeypatch.setattr(k2_executor, "CLAIM_WAIT_S", 0.05)
    monkeypatch.setattr(k2_executor, "_down_until", 0.0)
    monkeypatch.setattr(k2_executor, "LIVE_LANDINGS", ("orders",))


def _hand_over(conn: _Conn) -> Any:
    with patch("core.pg.get_pool", new=AsyncMock(return_value=_Pool(conn))):
        return asyncio.run(k2_executor.hand_over("orders", [{"id": 1}], force_update=True))


def test_a_landing_not_switched_is_written_by_python_and_nothing_is_journalled():
    for switch in (None, "python", "Rust", ""):
        conn = _Conn(switch)
        assert _hand_over(conn) is None
        assert conn.sent == [job_lease.READ_SWITCH_SQL]


def test_the_workers_answer_is_returned():
    conn = _Conn("rust", {"orders": 1})
    assert _hand_over(conn) == {"orders": 1}
    assert k2_executor._APPEND in conn.sent
    assert k2_executor._OK in conn.sent
    assert k2_executor._TAKE_BACK not in conn.sent


def test_no_answer_takes_the_batch_back_python_writes_it_and_stops_asking():
    conn = _Conn("rust", take_back="UPDATE 1")
    assert _hand_over(conn) is None
    assert k2_executor._TAKE_BACK in conn.sent
    assert k2_executor._FELL_BACK in conn.sent
    assert k2_executor._down_until > 0
    # While the worker is taken for down, Python writes without journalling.
    again = _Conn("rust")
    assert _hand_over(again) is None
    assert k2_executor._APPEND not in again.sent
    assert k2_executor._FELL_BACK in again.sent


def test_a_take_back_that_finds_the_batch_answered_returns_the_workers_answer():
    conn = _Conn("rust", take_back="UPDATE 0", after_take_back={"orders": 2})
    assert _hand_over(conn) == {"orders": 2}
    assert k2_executor._FELL_BACK not in conn.sent
    assert k2_executor._down_until == 0.0


def test_a_batch_the_worker_refuses_is_written_by_python():
    conn = _Conn("rust", {k2_executor.REFUSED: "a payload it does not read"})
    assert _hand_over(conn) is None
    assert k2_executor._FELL_BACK in conn.sent
    assert k2_executor._OK not in conn.sent


def test_a_batch_the_worker_claimed_and_never_answered_raises():
    conn = _Conn("rust", take_back="UPDATE 0")
    with pytest.raises(k2_executor.WorkerHoldsBatch):
        _hand_over(conn)
    assert k2_executor._FELL_BACK not in conn.sent


def test_a_landing_the_worker_does_not_write_live_is_pythons_whatever_its_switch(
        monkeypatch):
    monkeypatch.setattr(k2_executor, "LIVE_LANDINGS", ())
    conn = _Conn("rust")
    assert _hand_over(conn) is None
    assert conn.sent == []


def test_a_batch_that_cannot_be_journalled_is_written_by_python():
    conn = _Conn("rust", append=OSError("disk"))
    assert _hand_over(conn) is None
    assert k2_executor._FELL_BACK in conn.sent


def test_a_switch_that_cannot_be_read_leaves_the_write_to_python():
    with patch("core.pg.get_pool", new=AsyncMock(side_effect=OSError("down"))):
        assert asyncio.run(k2_executor.hand_over("orders", [{"id": 1}])) is None


def test_a_name_that_is_not_a_landing_is_a_callers_bug():
    with pytest.raises(ValueError):
        asyncio.run(k2_executor.hand_over("order", []))


def test_the_switch_is_k0s_row_for_each_landing():
    assert k2_executor.switch_key("orders") == "executor:k2:orders"
    assert k2_executor.switch_key("expense-types") == "executor:k2:expense-types"
    assert {k2_executor.switch_name(n) for n in k2_journal.LANDINGS} == {
        f"k2:{n}" for n in k2_journal.LANDINGS}


def _rust_const(name: str) -> str:
    found = re.search(rf"pub const {name}: [^=]+= (.+?);", LIVE_RS.read_text())
    assert found, name
    return found.group(1).strip()


def test_python_and_the_worker_agree_on_the_protocol():
    """Kills: a worker that takes a row Python has already taken back (its
    freshness longer than Python's wait), or one that looks for a batch so
    seldom that Python takes most of them back first."""
    assert float(_rust_const("FRESH_S")) == 30.0
    poll = re.fullmatch(r"Duration::from_secs\((\d+)\)", _rust_const("POLL"))
    assert poll, _rust_const("POLL")
    assert int(poll.group(1)) * 10 <= 30.0
    assert _rust_const("REFUSED") == f'"{k2_executor.REFUSED}"'
    assert _rust_const("SWITCH_PREFIX") == f'"{job_lease.SWITCH_PREFIX}k2:"'


def test_the_workers_retries_end_well_inside_pythons_wait_for_a_claimed_batch():
    """Kills: a worker that keeps writing a batch again after a failure that
    passes (step 5a) past the moment Python gives up on its answer and fails
    the tick — the claimed batch then neither written by Python nor answered."""
    import ast

    tree = ast.parse((ROOT / "core" / "k2_executor.py").read_text())
    waits = [node.value for node in tree.body if isinstance(node, ast.Assign)
             and any(getattr(t, "id", None) == "CLAIM_WAIT_S" for t in node.targets)]
    assert len(waits) == 1
    assert float(_rust_const("CLAIM_WAIT_S")) == ast.literal_eval(waits[0])
    budget = re.fullmatch(r"Duration::from_secs\((\d+)\)", _rust_const("RETRY_BUDGET"))
    assert budget, _rust_const("RETRY_BUDGET")
    assert int(budget.group(1)) * 2 <= ast.literal_eval(waits[0])


def test_the_wait_is_the_workers_freshness():
    """The module's own WAIT_S, read from its source: the fixture patches the
    attribute for speed."""
    import ast

    tree = ast.parse((ROOT / "core" / "k2_executor.py").read_text())
    waits = [node.value for node in tree.body if isinstance(node, ast.Assign)
             and any(getattr(t, "id", None) == "WAIT_S" for t in node.targets)]
    assert len(waits) == 1
    assert ast.literal_eval(waits[0]) == float(_rust_const("FRESH_S"))


def test_python_takes_a_batch_back_only_while_it_is_unanswered_and_unclaimed():
    assert "WHERE id = $1 AND replayed_at IS NULL AND claimed_at IS NULL" in (
        k2_executor._TAKE_BACK)
    assert "live" in k2_executor._APPEND and "TRUE" in k2_executor._APPEND
