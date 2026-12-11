"""К2's hand-over, on a scripted connection: who writes a batch, and what
Python does when the worker does not answer (core/k2_executor.py). A landing
in `TAKES_BACK` keeps step 4's reserve; every other waits for the worker
(step 5b)."""
from __future__ import annotations

import asyncio
import json
import re
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple
from unittest.mock import AsyncMock, patch

import pytest

from core import job_lease, k2_executor, k2_journal

ROOT = Path(__file__).resolve().parents[2]
LIVE_RS = ROOT / "rust" / "crates" / "ks-worker" / "src" / "k2_live.rs"

UNANSWERED: Dict[str, Any] = {"answered": False, "claimed": False, "answer": None}


def _answered(answer: Dict[str, Any]) -> Dict[str, Any]:
    return {"answered": True, "claimed": True, "answer": json.dumps(answer)}


class _Conn:
    """Answers each statement the module sends from a script; records them.

    `answer` is what the worker stamps: None never, a dict at the first read,
    or `after_take_back` / `after_leave` only once Python has tried to take
    the batch back or leave it. `waiting` is the row `_WAITING` finds, `late`
    what `_COLLECT` returns."""

    def __init__(self, switch: Optional[str], answer: Optional[Dict[str, Any]] = None, *,
                 take_back: Any = "UPDATE 1", append: Any = 7, claimed: bool = False,
                 after_take_back: Optional[Dict[str, Any]] = None,
                 leave: str = "UPDATE 1", after_leave: Optional[Dict[str, Any]] = None,
                 waiting: Optional[Dict[str, Any]] = None,
                 late: Sequence[Tuple[int, Dict[str, Any]]] = (),
                 stand_aside: str = "UPDATE 0"):
        self.switch = switch
        self.answer = answer
        self.take_back = take_back
        self.append = append
        self.claimed = claimed
        self.after_take_back = after_take_back
        self.leave = leave
        self.after_leave = after_leave
        self.waiting = waiting
        self.late = list(late)
        self.stand_aside = stand_aside
        self.sent: List[str] = []
        self.args: Dict[str, Tuple[Any, ...]] = {}

    @asynccontextmanager
    async def transaction(self):
        yield self

    def _note(self, sql: str, args: Tuple[Any, ...]) -> None:
        self.sent.append(sql)
        self.args[sql] = args

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self._note(sql, args)
        if sql == job_lease.READ_SWITCH_SQL:
            assert args == (k2_executor.switch_key("orders"),)
            if isinstance(self.switch, Exception):
                raise self.switch
            return self.switch
        if sql == k2_executor._APPEND:
            if isinstance(self.append, Exception):
                raise self.append
            return self.append
        raise AssertionError(sql)

    async def fetch(self, sql: str, *args: Any) -> list:
        self._note(sql, args)
        if sql == k2_executor._COLLECT:
            late, self.late = self.late, []
            return [{"id": entry, "answer": json.dumps(answer)} for entry, answer in late]
        assert sql == k2_journal._KNOWN
        return []

    async def fetchrow(self, sql: str, *args: Any) -> Optional[Dict[str, Any]]:
        self._note(sql, args)
        if sql == k2_executor._WAITING:
            return self.waiting
        assert sql == k2_executor._READ
        if self.after_take_back is not None and k2_executor._TAKE_BACK in self.sent:
            return _answered(self.after_take_back)
        if self.after_leave is not None and k2_executor._LEAVE in self.sent:
            return _answered(self.after_leave)
        if self.answer is not None:
            return _answered(self.answer)
        return {**UNANSWERED, "claimed": self.claimed}

    async def executemany(self, sql: str, rows: list) -> None:
        self._note(sql, ())

    async def execute(self, sql: str, *args: Any) -> str:
        self._note(sql, args)
        if sql == k2_executor._TAKE_BACK:
            if isinstance(self.take_back, Exception):
                raise self.take_back
            return self.take_back
        if sql == k2_executor._LEAVE:
            return self.leave
        if sql == k2_executor._STAND_ASIDE:
            return self.stand_aside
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
    monkeypatch.setattr(k2_executor, "_seen_waiting", set())
    monkeypatch.setattr(k2_executor, "LIVE_LANDINGS", ("orders",))
    monkeypatch.setattr(k2_executor, "TAKES_BACK", ())


@pytest.fixture(autouse=True)
def alerts():
    """The alert gate, stood in for: what was raised and resolved."""
    raised, resolved = AsyncMock(return_value=1), AsyncMock(return_value=0)
    with patch("core.alerting.raise_alert", new=raised), \
            patch("core.alerting.resolve_group", new=resolved):
        yield raised, resolved


@pytest.fixture
def reserve(monkeypatch):
    """`orders` as a landing Python still takes back (step 4's protocol)."""
    monkeypatch.setattr(k2_executor, "TAKES_BACK", ("orders",))


def _hand_over(conn: _Conn) -> Any:
    with patch("core.pg.get_pool", new=AsyncMock(return_value=_Pool(conn))):
        return asyncio.run(k2_executor.hand_over("orders", [{"id": 1}], force_update=True))


def _waiting(conn: _Conn) -> Any:
    with patch("core.pg.get_pool", new=AsyncMock(return_value=_Pool(conn))):
        return asyncio.run(k2_executor.waiting("orders"))


# ─── A landing with a reserve (`TAKES_BACK`): step 4, unchanged ─────────────

@pytest.mark.usefixtures("reserve")
class TestTheReserve:
    def test_a_landing_not_switched_is_written_by_python_and_nothing_is_journalled(self):
        for switch in (None, "python", "Rust", ""):
            conn = _Conn(switch)
            assert _hand_over(conn) is None
            assert conn.sent == [job_lease.READ_SWITCH_SQL]

    def test_the_workers_answer_is_returned(self):
        conn = _Conn("rust", {"orders": 1})
        assert _hand_over(conn) == {"orders": 1}
        assert k2_executor._APPEND in conn.sent
        assert k2_executor._OK in conn.sent
        assert k2_executor._TAKE_BACK not in conn.sent
        assert conn.args[k2_executor._APPEND][-1] is None, "no `waits` mark: taken back"

    def test_no_answer_takes_the_batch_back_python_writes_it_and_stops_asking(self):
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

    def test_a_take_back_that_finds_the_batch_answered_returns_the_workers_answer(self):
        conn = _Conn("rust", take_back="UPDATE 0", after_take_back={"orders": 2})
        assert _hand_over(conn) == {"orders": 2}
        assert k2_executor._FELL_BACK not in conn.sent
        assert k2_executor._down_until == 0.0

    def test_a_batch_the_worker_refuses_is_written_by_python(self):
        conn = _Conn("rust", {k2_executor.REFUSED: "a payload it does not read"})
        assert _hand_over(conn) is None
        assert k2_executor._FELL_BACK in conn.sent
        assert k2_executor._OK not in conn.sent

    def test_a_batch_the_worker_claimed_and_never_answered_raises(self):
        conn = _Conn("rust", take_back="UPDATE 0")
        with pytest.raises(k2_executor.WorkerHoldsBatch):
            _hand_over(conn)
        assert k2_executor._FELL_BACK not in conn.sent

    def test_a_batch_that_cannot_be_journalled_is_written_by_python(self):
        conn = _Conn("rust", append=OSError("disk"))
        assert _hand_over(conn) is None
        assert k2_executor._FELL_BACK in conn.sent

    def test_a_switch_that_cannot_be_read_leaves_the_write_to_python(self):
        with patch("core.pg.get_pool", new=AsyncMock(side_effect=OSError("down"))):
            assert asyncio.run(k2_executor.hand_over("orders", [{"id": 1}])) is None

    def test_a_step_never_waits_on_a_reserve_landing(self):
        k2_executor._seen_waiting.add("orders")
        assert _waiting(_Conn("rust", waiting={"id": 3, "waited_s": 5.0,
                                                "claimed": False})) is None


# ─── A landing with no reserve (step 5b): the worker's alone ───────────────

def test_a_landing_not_switched_is_written_by_python_and_its_left_batches_stand_aside():
    for switch in (None, "python", "Rust", ""):
        conn = _Conn(switch, stand_aside="UPDATE 1")
        assert _hand_over(conn) is None
        assert conn.sent == [job_lease.READ_SWITCH_SQL, k2_executor._STAND_ASIDE]
        landing, stamp, claimed_s = conn.args[k2_executor._STAND_ASIDE]
        assert landing == "orders" and claimed_s == k2_executor.CLAIM_WAIT_S
        assert json.loads(stamp) == k2_executor.STOOD_ASIDE
        assert json.loads(stamp)[k2_executor.REASON] == k2_executor.SWITCH_SET_BACK


def test_a_batch_left_with_the_worker_carries_the_mark_and_its_answer_comes_back_bare(
        alerts):
    _, resolved = alerts
    conn = _Conn("rust", {"orders": 1, k2_executor.WAITS: "worker"})
    assert _hand_over(conn) == {"orders": 1}
    assert json.loads(conn.args[k2_executor._APPEND][-1]) == {k2_executor.WAITS: "worker"}
    assert k2_executor._OK in conn.sent
    for statement in (k2_executor._TAKE_BACK, k2_executor._LEAVE, k2_executor._FELL_BACK):
        assert statement not in conn.sent
    resolved.assert_awaited_once_with(k2_executor.alert_group("orders"))


def test_no_claim_in_the_wait_leaves_the_batch_and_holds_the_step():
    conn = _Conn("rust")
    with pytest.raises(k2_executor.BatchWaits) as raised:
        _hand_over(conn)
    assert raised.value.journalled and raised.value.entry == 7
    assert k2_executor._LEAVE in conn.sent
    for statement in (k2_executor._TAKE_BACK, k2_executor._FELL_BACK, k2_executor._OK):
        assert statement not in conn.sent
    assert k2_executor._down_until == 0.0, "no reserve: nothing stops asking"
    assert "orders" in k2_executor._seen_waiting


def test_a_claimed_batch_is_waited_for_and_then_left_unanswered():
    conn = _Conn("rust", claimed=True)
    with pytest.raises(k2_executor.BatchWaits):
        _hand_over(conn)
    reads = conn.sent.count(k2_executor._READ)
    assert reads > 2, "the claim wait read the row again"
    assert k2_executor._LEAVE in conn.sent


def test_an_answer_that_beats_the_leaving_is_the_answer():
    conn = _Conn("rust", leave="UPDATE 0", after_leave={"orders": 3})
    assert _hand_over(conn) == {"orders": 3}
    assert k2_executor._OK in conn.sent


def test_a_batch_already_waiting_journals_nothing_and_holds_the_step(alerts):
    raised, _ = alerts
    conn = _Conn("rust", waiting={"id": 3, "waited_s": 12.0, "claimed": False})
    with pytest.raises(k2_executor.BatchWaits) as held:
        _hand_over(conn)
    assert not held.value.journalled and held.value.entry == 3
    assert k2_executor._APPEND not in conn.sent and k2_executor._COLLECT not in conn.sent
    assert conn.args[k2_executor._WAITING] == ("orders", k2_executor.WAIT_S)
    raised.assert_not_awaited()


def test_a_batch_waiting_past_ten_minutes_is_raised_once_per_landing(alerts):
    raised, _ = alerts
    conn = _Conn("rust", waiting={"id": 3, "waited_s": 601.0, "claimed": True})
    with pytest.raises(k2_executor.BatchWaits):
        _hand_over(conn)
    raised.assert_awaited_once()
    (text,), kwargs = raised.await_args
    assert kwargs["conditions"] == [k2_executor.WAITS_CONDITION]
    assert kwargs["bucket"] == f"{k2_executor.WAITS_CONDITION}:orders"
    assert kwargs["group"] == k2_executor.alert_group("orders")
    lines = text.split("\n")
    assert len(lines) == 3 and lines[0].endswith("— 10 min") and lines[2].startswith("→ ")
    assert "claimed and unanswered" in lines[1]


def test_a_refusal_is_nobodys_write_and_is_raised(alerts):
    raised, _ = alerts
    conn = _Conn("rust", {k2_executor.REFUSED: "the write failed", k2_executor.REASON: "write"})
    with pytest.raises(k2_executor.BatchRefused) as refused:
        _hand_over(conn)
    assert refused.value.why == "the write failed"
    for statement in (k2_executor._OK, k2_executor._FELL_BACK, k2_executor._TAKE_BACK):
        assert statement not in conn.sent
    (text,), kwargs = raised.await_args
    assert kwargs["conditions"] == [k2_executor.REFUSED_CONDITION]
    assert kwargs["bucket"] == f"{k2_executor.REFUSED_CONDITION}:orders"
    lines = text.split("\n")
    assert len(lines) == 3 and lines[1] == "the write failed" and lines[2].startswith("→ ")


@pytest.mark.parametrize("reason", ["switch", "owner"])
def test_the_switch_set_back_and_a_chain_not_latched_are_pythons_write(alerts, reason):
    """Only Python takes a chain's latch, by its first write (decision 3 of
    step 14). Kills: either refused as nobody's write."""
    raised, _ = alerts
    assert reason in k2_executor.PYTHON_WRITES
    conn = _Conn("rust", {k2_executor.REFUSED: "not the worker's", k2_executor.REASON: reason})
    assert _hand_over(conn) is None
    raised.assert_not_awaited()


def test_any_other_refusal_is_nobodys_write():
    assert set(k2_executor.PYTHON_WRITES) == {"switch", "owner"}
    for reason in ("write", "payloads", "unported"):
        conn = _Conn("rust", {k2_executor.REFUSED: "no", k2_executor.REASON: reason})
        with pytest.raises(k2_executor.BatchRefused):
            _hand_over(conn)


def test_late_answers_are_collected_once_and_handed_to_the_caller(alerts):
    raised, resolved = alerts
    written = {"orders": 2, "changed_ids": [5], k2_executor.WAITS: "worker"}
    refused = {k2_executor.REFUSED: "no", k2_executor.REASON: "payloads",
               k2_executor.WAITS: "worker"}
    conn = _Conn("rust", {"orders": 1}, late=[(4, written), (5, refused)])
    answer = _hand_over(conn)
    assert answer == {"orders": 1, k2_executor.LATE: [{"orders": 2, "changed_ids": [5]}]}
    assert conn.args[k2_executor._COLLECT] == ("orders",)
    assert conn.sent.count(k2_executor._OK) == 2, "the late batch and this one"
    raised.assert_awaited_once()
    assert raised.await_args.kwargs["conditions"] == [k2_executor.REFUSED_CONDITION]
    assert resolved.await_count == 2


def test_a_batch_that_cannot_be_journalled_fails_the_step():
    conn = _Conn("rust", append=OSError("disk"))
    with pytest.raises(OSError):
        _hand_over(conn)
    assert k2_executor._FELL_BACK not in conn.sent


def test_a_switch_that_cannot_be_read_fails_the_step():
    with patch("core.pg.get_pool", new=AsyncMock(side_effect=OSError("down"))), \
            pytest.raises(OSError):
        asyncio.run(k2_executor.hand_over("orders", [{"id": 1}]))


def test_a_step_asks_postgres_only_after_meeting_a_waiting_batch():
    assert _waiting(_Conn("rust", waiting={"id": 3, "waited_s": 1.0, "claimed": False})) is None
    k2_executor._seen_waiting.add("orders")
    conn = _Conn("rust", waiting={"id": 3, "waited_s": 1.0, "claimed": False})
    held = _waiting(conn)
    assert isinstance(held, k2_executor.BatchWaits) and held.entry == 3
    assert "orders" in k2_executor._seen_waiting
    assert _waiting(_Conn("rust")) is None
    assert "orders" not in k2_executor._seen_waiting, "answered: no more asking"


def test_a_step_asking_with_the_switch_set_back_goes_on():
    k2_executor._seen_waiting.add("orders")
    assert _waiting(_Conn("python", waiting={"id": 3, "waited_s": 1.0,
                                             "claimed": False})) is None
    assert "orders" not in k2_executor._seen_waiting


def test_a_step_that_cannot_ask_goes_on_to_the_hand_over():
    k2_executor._seen_waiting.add("orders")
    with patch("core.pg.get_pool", new=AsyncMock(side_effect=OSError("down"))):
        assert asyncio.run(k2_executor.waiting("orders")) is None


def test_the_reserve_is_two_landings_until_their_first_live_write():
    assert k2_executor.TAKES_BACK == ()  # the fixture's
    import ast

    tree = ast.parse((ROOT / "core" / "k2_executor.py").read_text())
    takes_back = [node.value for node in tree.body if isinstance(node, ast.AnnAssign)
                  and getattr(node.target, "id", None) == "TAKES_BACK"]
    assert len(takes_back) == 1
    assert ast.literal_eval(takes_back[0]) == ("categories", "expense-types")


# ─── Common to both ─────────────────────────────────────────────────────────

def test_a_landing_the_worker_does_not_write_live_is_pythons_whatever_its_switch(
        monkeypatch):
    monkeypatch.setattr(k2_executor, "LIVE_LANDINGS", ())
    conn = _Conn("rust")
    assert _hand_over(conn) is None
    assert conn.sent == []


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


def _rust_sql(name: str) -> str:
    """A statement of k2_live.rs as the compiler joins it: `\\` and the
    whitespace after it gone."""
    found = re.search(rf'const {name}: &str = "(.+?)";', LIVE_RS.read_text(), re.S)
    assert found, name
    return re.sub(r"\\\n\s*", "", found.group(1))


def test_python_and_the_worker_agree_on_the_protocol():
    """Kills: a worker that takes a row Python has already taken back (its
    freshness longer than Python's wait), one that looks for a batch so
    seldom that Python takes most of them back first, or one that does not
    know the mark of a batch left with it."""
    assert float(_rust_const("FRESH_S")) == 30.0
    poll = re.fullmatch(r"Duration::from_secs\((\d+)\)", _rust_const("POLL"))
    assert poll, _rust_const("POLL")
    assert int(poll.group(1)) * 10 <= 30.0
    assert _rust_const("REFUSED") == f'"{k2_executor.REFUSED}"'
    assert _rust_const("WAITS") == f'"{k2_executor.WAITS}"'
    assert _rust_const("SWITCH_PREFIX") == f'"{job_lease.SWITCH_PREFIX}k2:"'


def test_python_waits_on_exactly_the_rows_the_worker_may_claim():
    """Kills: a step held by a row the worker will never claim (an old
    unmarked one), or one that journals beside a row the worker still may —
    a claim left by a worker that stopped included, which the next one
    claims again."""
    claim = _rust_sql("CLAIM_SQL")
    predicate = (f"answer ? '{k2_executor.WAITS}' OR journalled_at > now() - "
                 "make_interval(secs => {})")
    assert f"(claimed_at IS NULL AND ({predicate.format('$1')}))" in claim
    assert f"OR (answer ? '{k2_executor.WAITS}' AND claimed_at < $2))" in claim
    # Python's wait covers both: claimed or not, an unanswered row it may claim.
    assert predicate.format("$2") in k2_executor._WAITING
    assert "claimed_at IS NULL" not in k2_executor._WAITING
    for both in ("live", "replayed_at IS NULL"):
        assert both in claim and both in k2_executor._WAITING
    assert "FOR UPDATE SKIP LOCKED" in claim


def test_the_workers_answer_keeps_the_marks_python_reads():
    """Kills: a stamp that overwrites `left`, so a late answer is never
    collected, or `waits`, so the night cannot tell a batch left with the
    worker."""
    assert "answer = COALESCE(answer, '{}'::jsonb) || $2::jsonb" in _rust_sql("STAMP_SQL")
    assert "|| jsonb_build_object('left', now())" in k2_executor._LEAVE
    assert "AND replayed_at IS NULL" in k2_executor._LEAVE
    assert "SET answer = answer - 'left'" in k2_executor._COLLECT


def test_a_batch_stands_aside_only_while_the_worker_will_not_answer_it():
    sql = k2_executor._STAND_ASIDE
    assert "replayed_at IS NULL" in sql and f"answer ? '{k2_executor.WAITS}'" in sql
    assert "(claimed_at IS NULL OR claimed_at < now() - make_interval(secs => $3))" in sql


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


def test_the_two_conditions_are_registered_and_named_by_the_night():
    from core import rust_k2_shadow
    from core.alerting import REGISTRY

    for condition in (k2_executor.WAITS_CONDITION, k2_executor.REFUSED_CONDITION):
        assert condition in REGISTRY
        assert condition in rust_k2_shadow.CONDITIONS
